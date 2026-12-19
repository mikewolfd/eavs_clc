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
