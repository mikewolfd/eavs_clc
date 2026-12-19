"""Unit tests for Wave 0 companion scaffolding, tier isolation, PII guards, and pagination."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat

import httpx
import pandas as pd
import pytest

from companions.common import (
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_arcgis_paginated,
    fetch_socrata_paginated,
    fetch_with_content_guard,
    load_env_key,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)


def test_paths_for_strict_tier_isolation(tmp_path: Path) -> None:
    p_a = paths_for(tmp_path, tier="A", subdir="benchmarks")
    p_b = paths_for(tmp_path, tier="B", subdir="policy")
    p_c = paths_for(tmp_path, tier="C", subdir="cvr")

    assert p_a.raw_dir == tmp_path.resolve() / "raw" / "companions" / "benchmarks"
    assert p_b.external_dir == tmp_path.resolve() / "external" / "companions_api" / "policy"
    assert p_c.enriched_dir == tmp_path.resolve() / "enriched" / "companions_local" / "cvr"

    with pytest.raises(ValueError, match="Invalid companion subdir"):
        paths_for(tmp_path, tier="A", subdir="../processed")


def test_tier_a_url_guard_blocks_api_hosts() -> None:
    assert_tier_a_url_safe("https://www2.census.gov/programs-surveys/acs/data.zip")
    for blocked in (
        "https://api.census.gov/data/2024/acs/acs5",
        "https://api.legiscan.com/?op=getDatasetList",
        "https://v3.openstates.org/bills",
        "https://api.ipums.org/metadata/cps",
    ):
        with pytest.raises(ValueError, match="Tier A zero-key connector"):
            assert_tier_a_url_safe(blocked)


def test_entity_grain_pii_guard_enforces_global_and_grain_rules() -> None:
    # Global hard block catches DOB / voter ID / user_ip across ALL grains
    for grain in ("voter_aggregate", "public_facility", "election_office", "public_official"):
        bad_df = pd.DataFrame({"county_fips_2022": ["01001"], "date_of_birth": ["1990-01-01"]})
        with pytest.raises(ValueError, match="global PII block"):
            assert_entity_grain_pii_clean(bad_df, entity_grain=grain)

    # voter_aggregate blocks voter names, emails, addresses
    agg_bad = pd.DataFrame({"county_fips_2022": ["01001"], "first_name": ["Jane"]})
    with pytest.raises(ValueError, match="voter_aggregate PII block"):
        assert_entity_grain_pii_clean(agg_bad, entity_grain="voter_aggregate")

    # public_facility permits facility_street_address, blocks unprefixed first_name
    fac_ok = pd.DataFrame(
        {"county_fips_2022": ["11001"], "facility_street_address": ["1015 Half St SE"]}
    )
    assert_entity_grain_pii_clean(fac_ok, entity_grain="public_facility")

    fac_bad = pd.DataFrame({"county_fips_2022": ["11001"], "first_name": ["Clerk"]})
    with pytest.raises(ValueError, match="unprefixed PII column"):
        assert_entity_grain_pii_clean(fac_bad, entity_grain="public_facility")

    # public_official permits legislator_first_name
    off_ok = pd.DataFrame({"State_Abbr": ["VA"], "legislator_first_name": ["Alex"]})
    assert_entity_grain_pii_clean(off_ok, entity_grain="public_official")


def test_entity_grain_pii_guard_blocks_staff_poc_gis_and_bare_contact_columns() -> None:
    """Hardened PII guard blocks staff/POC/GIS audit fields on every grain and bare contact cols."""
    always_blocked = (
        "contact_name",
        "contact_phone",
        "contact_email",
        "Contact Name",
        "pocname",
        "pocemail",
        "pocphone",
        "poc_name",
        "poc_email",
        "poc_phone",
        "Editor",
        "Creator",
        "last_edited_user",
        "last_edited_user_1",
        "created_user",
        "modified_by",
        "Last Edited By",
    )
    for grain in ("voter_aggregate", "public_facility", "election_office", "public_official"):
        for col in always_blocked:
            bad_df = pd.DataFrame({"county_fips_2022": ["06075"], col: ["staff_val"]})
            with pytest.raises(ValueError, match="global PII block"):
                assert_entity_grain_pii_clean(bad_df, entity_grain=grain)

        # Bare email/phone/telephone are blocked across all grains (require prefixed names)
        for bare_col in ("email", "phone", "telephone"):
            bad_bare = pd.DataFrame({"county_fips_2022": ["06075"], bare_col: ["a@example.gov"]})
            with pytest.raises(ValueError, match="PII"):
                assert_entity_grain_pii_clean(bad_bare, entity_grain=grain)

    # Prefixed legitimate columns still pass their designated grains
    assert_entity_grain_pii_clean(
        pd.DataFrame({"county_fips_2022": ["06037"], "facility_phone": ["(213) 555-0100"]}),
        entity_grain="public_facility",
    )
    assert_entity_grain_pii_clean(
        pd.DataFrame(
            {
                "State_Abbr": ["VA"],
                "office_email": ["registrar@example.gov"],
                "office_phone": ["(757) 555-0100"],
            }
        ),
        entity_grain="election_office",
    )
    assert_entity_grain_pii_clean(
        pd.DataFrame(
            {
                "State_Abbr": ["VA"],
                "office_email": ["senator@example.gov"],
                "office_phone": ["(202) 555-0100"],
            }
        ),
        entity_grain="public_official",
    )

    # Non-PII lookalikes (edit timestamps, CA contact-county reject bucket, POC VAP share) pass
    benign_df = pd.DataFrame(
        {
            "county_fips_2022": ["06037"],
            "EditDate": [1762128000000],
            "last_edited_date": ["2026-11-03T12:00:00Z"],
            "rej_contact_county_other": [4],
            "poc_vap_share": [0.42],
        }
    )
    for grain in ("voter_aggregate", "public_facility", "election_office", "public_official"):
        assert_entity_grain_pii_clean(benign_df, entity_grain=grain)


def test_project_allowlist_columns_drops_pii_preserves_order_and_enforces_strict() -> None:
    """project_allowlist_columns keeps only explicit columns in declared order without mutating."""
    raw = pd.DataFrame(
        {
            "vendor_canonical": ["DOMINION"],
            "contact_name": ["Jane Staff"],
            "pocemail": ["jane@county.gov"],
            "Editor": ["gis_admin"],
            "email": ["purchasing@county.gov"],
            "award_or_paid_usd": [175000.0],
            "jurisdiction_fips": ["06075"],
        }
    )
    orig_cols = list(raw.columns)

    projected = project_allowlist_columns(
        raw,
        ["jurisdiction_fips", "vendor_canonical", "award_or_paid_usd", "optional_missing"],
    )
    assert list(projected.columns) == [
        "jurisdiction_fips",
        "vendor_canonical",
        "award_or_paid_usd",
    ]
    assert list(raw.columns) == orig_cols
    assert_entity_grain_pii_clean(projected, entity_grain="voter_aggregate")

    # Mutating projected output never mutates caller DataFrame
    projected["award_or_paid_usd"] = 0.0
    assert raw["award_or_paid_usd"].iloc[0] == 175000.0

    # Duplicate names in allowed_columns are deduplicated while preserving order
    deduped = project_allowlist_columns(
        raw,
        ["jurisdiction_fips", "vendor_canonical", "jurisdiction_fips"],
    )
    assert list(deduped.columns) == ["jurisdiction_fips", "vendor_canonical"]

    # strict=True fails closed on missing required allowlisted columns
    with pytest.raises(ValueError, match="Missing required allowlisted column"):
        project_allowlist_columns(
            raw,
            ["jurisdiction_fips", "required_but_absent"],
            strict=True,
        )

    # Empty allowlist fails closed
    with pytest.raises(ValueError, match="allowed_columns must be non-empty"):
        project_allowlist_columns(raw, [])

    # Duplicate allowlisted columns in input DataFrame fail closed
    dup_df = pd.DataFrame([[1, 2, 3]], columns=["jurisdiction_fips", "jurisdiction_fips", "Editor"])
    with pytest.raises(ValueError, match="Duplicate allowlisted column"):
        project_allowlist_columns(dup_df, ["jurisdiction_fips"])


def test_parquet_receipt_roundtrip_and_tamper_detection(tmp_path: Path) -> None:
    df = pd.DataFrame({"Year": [2024], "State_Abbr": ["VA"], "turnout_vep": [0.68]})
    out_pq = tmp_path / "external" / "companions_local" / "sample.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=["https://example.org/data.csv"],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256="abc123",
    )
    assert pq_path.is_file() and rec_path.is_file()
    if os.name == "posix":
        assert stat.S_IMODE(pq_path.stat().st_mode) == 0o644
        assert stat.S_IMODE(rec_path.stat().st_mode) == 0o644

    receipt = verify_parquet_receipt(pq_path)
    assert receipt["row_count"] == 1
    assert receipt["tier"] == "C"

    # Tampering invalidates receipt verification
    rec_data = json.loads(rec_path.read_text(encoding="utf-8"))
    rec_data["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec_data), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        verify_parquet_receipt(pq_path)


def test_fetch_with_content_guard_rejects_waf_html_and_caches_valid_zip(tmp_path: Path) -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        if "waf" in str(request.url):
            return httpx.Response(200, text="<!DOCTYPE html><html><title>Just a moment...</title>")
        return httpx.Response(200, content=b"PK\x03\x04dummyzipcontent")

    transport = httpx.MockTransport(_handler)
    with pytest.raises(ValueError, match="Expected ZIP/XLSX magic"):
        fetch_with_content_guard(
            "https://example.org/waf.zip",
            tmp_path / "waf.zip",
            tier="A",
            expected_kind="zip",
            transport=transport,
        )

    ok_path, digest = fetch_with_content_guard(
        "https://example.org/ok.zip",
        tmp_path / "ok.zip",
        tier="A",
        expected_kind="zip",
        transport=transport,
    )
    assert ok_path.is_file() and len(digest) == 64
    # Offline reuse succeeds on cached file without network
    cached_path, digest2 = fetch_with_content_guard(
        "https://example.org/ok.zip",
        tmp_path / "ok.zip",
        tier="A",
        expected_kind="zip",
        offline=True,
    )
    assert cached_path == ok_path and digest2 == digest


def test_socrata_and_arcgis_pagination(tmp_path: Path) -> None:
    def _soda_handler(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["$offset"])
        if offset == 0:
            return httpx.Response(200, json=[{"id": 1}, {"id": 2}])
        return httpx.Response(200, json=[{"id": 3}])

    soda_rows = fetch_socrata_paginated(
        "https://data.example.gov/resource/abcd-1234.json",
        page_size=2,
        transport=httpx.MockTransport(_soda_handler),
    )
    assert [r["id"] for r in soda_rows] == [1, 2, 3]

    def _agis_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["outSR"] == "4326"
        offset = int(request.url.params["resultOffset"])
        if offset == 0:
            return httpx.Response(
                200,
                json={"features": [{"attributes": {"id": 10}}], "exceededTransferLimit": True},
            )
        return httpx.Response(
            200,
            json={"features": [{"attributes": {"id": 20}}], "exceededTransferLimit": False},
        )

    feats = fetch_arcgis_paginated(
        "https://gis.example.gov/FeatureServer/0",
        page_size=1,
        transport=httpx.MockTransport(_agis_handler),
    )
    assert [f["attributes"]["id"] for f in feats] == [10, 20]


def test_key_normalization_and_env_loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert normalize_state_abbr(pd.Series([" va ", "dc"])).tolist() == ["VA", "DC"]
    assert normalize_county_fips(pd.Series(["1001", "51059.0", "2301700000"])).tolist() == [
        "01001",
        "51059",
        "23017",
    ]
    assert assert_disk_headroom(tmp_path, min_free_gib=0.001) > 0.0

    env_file = tmp_path / ".env"
    env_file.write_text('TEST_DUMMY_API_KEY="secret_val_123"\n', encoding="utf-8")
    monkeypatch.delenv("TEST_DUMMY_API_KEY", raising=False)
    assert load_env_key("TEST_DUMMY_API_KEY", env_file=env_file) == "secret_val_123"
