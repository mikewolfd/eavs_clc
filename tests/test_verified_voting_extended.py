"""Offline unit tests for Verified Voting 2006-2026 bulk CSV extensions & Audit Laws (2022-2026)."""

from __future__ import annotations

import io
import json
from pathlib import Path
import subprocess
import sys
import warnings
import zipfile

import httpx
import pandas as pd
import pyarrow as pa
import pytest

from companions.common import paths_for, verify_parquet_receipt
from eavs.fips import EAVS_STATE_ABBRS, STATE_FIPS_TO_ABBR
from verified_voting.audit import (
    audit_paperless_dre,
    is_dre_audit_supported_year,
    run_dre_audit,
)
from verified_voting.audit_laws import (
    AUDIT_LAW_YEARS,
    COMPANION_SUBDIR,
    CONNECTOR_TIER,
    ENTITY_GRAIN,
    build_audit_law_url,
    build_audit_laws_dataset,
    parse_audit_law_payload,
    scrub_audit_law_payload,
)
from verified_voting.clean import clean_verifier_panel, clean_verifier_zip
from verified_voting.config import (
    ALL_VERIFIER_YEARS,
    DEFAULT_VERIFIER_YEARS,
    EAVS_DRE_AUDIT_SKIP_YEARS,
)
from verified_voting.download import (
    MANIFEST_PATH,
    MIN_VERIFIER_PACING_SECONDS,
    MIN_VERIFIER_TIMEOUT_SECONDS,
    VERIFIER_JURISDICTIONS_MEMBER,
    VERIFIER_MACHINES_MEMBER,
    VERIFIER_TIMEOUT_SECONDS,
    _build_verifier_http_client,
    download_verifier_snapshot,
    download_verifier_snapshots,
    load_manifest,
    validate_verifier_url,
)

MACHINES_HEADER = (
    "FIPS code,State,Jurisdiction,Equipment Type,Manufacturer,Model,"
    "First Year in Use,QR/Barcode,VVPAT,Election Day Standard,Election Day Accessible,"
    "Early Voting Standard,Early Voting Accessible,Mail Ballot/Absentee Equipment,Notes on usage"
)
JURISDICTIONS_HEADER = (
    "FIPS code,State,Jurisdiction,Registered Voters,Precincts,Voting Location,"
    "All Mail Ballot?,Election Day Marking Method,Election Day Tabulation"
)


def _make_cycle_zip(
    year: int,
    *,
    header_trailing_comma: bool = False,
    row_trailing_comma: bool = True,
) -> bytes:
    """Create a realistic Verifier ZIP for any even year 2006-2026 with trailing-comma quirks."""
    banner = f"The Verifier - November {year}. Data as of December 18, 2026."
    h_suffix = "," if header_trailing_comma else ""
    r_suffix = "," if row_trailing_comma else ""

    machine_rows = [
        [
            "2200100000",
            "Louisiana",
            "Acadia Parish",
            "DRE-Push Button",
            "Sequoia",
            "AVC Advantage",
            "2005",
            "No",
            "No",
            "Yes",
            "Yes",
            "No",
            "No",
            "No",
            "",
        ],
        [
            "5105900000",
            "Virginia",
            "Fairfax County",
            "Hand-Fed Optical Scanner",
            "ES&S",
            "DS200",
            "2016",
            "N/A",
            "N/A",
            "Yes",
            "No",
            "Yes",
            "No",
            "No",
            "",
        ],
    ]
    juris_rows = [
        [
            "2200100000",
            "Louisiana",
            "Acadia Parish",
            "38000",
            "40",
            "Assigned Polling Place",
            "No",
            "DREs without VVPAT for all voters",
            "DRE",
        ],
        [
            "5105900000",
            "Virginia",
            "Fairfax County",
            "780000",
            "260",
            "Assigned Polling Place",
            "No",
            "Hand marked paper ballots",
            "Optical Scan",
        ],
    ]

    def _encode(header: str, rows: list[list[str]]) -> bytes:
        lines = [banner, header + h_suffix]
        for row in rows:
            lines.append(",".join(f'"{c}"' for c in row) + r_suffix)
        return ("\n".join(lines) + "\n").encode("utf-8")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(VERIFIER_MACHINES_MEMBER, _encode(MACHINES_HEADER, machine_rows))
        zf.writestr(VERIFIER_JURISDICTIONS_MEMBER, _encode(JURISDICTIONS_HEADER, juris_rows))
    return buf.getvalue()


def _make_audit_law_payload(
    year: int,
    *,
    include_user_ip: bool = True,
    include_non_us_fips: bool = False,
    empty_legend: bool = False,
    all_null_audit: bool = False,
) -> dict[str, object]:
    """Build a realistic 56/56 Verified Voting auditLaw GeoJSON API payload."""
    features: list[dict[str, object]] = []
    for fips, abbr in sorted(STATE_FIPS_TO_ABBR.items()):
        if all_null_audit:
            audit_main = None
            audit_binding = None
            audit_comp = None
        elif abbr in {"CO", "GA", "MD", "NV", "RI", "VA"}:
            audit_main = {"code": "ARLA", "text": "Risk-Limiting Audit", "color": "255D2D"}
            audit_binding = {"code": "ABIN", "text": "Binding", "color": "752F9D"}
            audit_comp = {
                "code": "ACOA",
                "text": "All Ballots Subject to Audit",
                "color": "AF9036",
            }
        elif abbr in {"AL", "LA", "OK", "AS"}:
            audit_main = {
                "code": "ANON",
                "text": "No Post-Election Audit Law",
                "color": "BFBFBF",
            }
            audit_binding = {
                "code": "ANON",
                "text": "No Post-Election Audit Law",
                "color": "BFBFBF",
            }
            audit_comp = {
                "code": "ANON",
                "text": "No Post-Election Audit Law",
                "color": "BFBFBF",
            }
        else:
            audit_main = {"code": "APEA", "text": "Post-Election Audit", "color": "47A054"}
            audit_binding = {"code": "ABNT", "text": "Not Binding", "color": "DBC8DC"}
            audit_comp = {"code": "ACOS", "text": "Some, But Not All", "color": "E4BC37"}

        features.append(
            {
                "type": "Feature",
                "FIPS": fips,
                "geometry": {"type": "Polygon", "coordinates": []},
                "properties": {
                    "STATE": fips,
                    "NAME": f"State {abbr}",
                    "audit_main": audit_main,
                    "audit_binding": audit_binding,
                    "audit_comprehensiveness": audit_comp,
                },
            }
        )

    if include_non_us_fips:
        non_us_rows = (
            ("64", "Federated States of Micronesia"),
            ("68", "Marshall Islands"),
        )
        for non_us_fips, label in non_us_rows:
            features.append(
                {
                    "type": "Feature",
                    "FIPS": non_us_fips,
                    "geometry": {"type": "Polygon", "coordinates": []},
                    "properties": {
                        "STATE": non_us_fips,
                        "NAME": label,
                        "audit_main": {
                            "code": "ANON",
                            "text": "No Post-Election Audit Law",
                            "color": "BFBFBF",
                        },
                    },
                }
            )

    payload: dict[str, object] = {
        "header": {"code": 0, "time": 2.21},
        "level": "national",
        "year": str(year),
        "area": json.dumps({"type": "FeatureCollection", "features": features}),
        "map": {
            "map_code": "auditLaw",
            "map_type": "audit",
            "timestamp": "2026-12-18 00:00:00",
            **({"legend_codes": []} if empty_legend else {}),
        },
        "popover_codes": {"ARLA": {"code": "ARLA", "text": "Risk-Limiting Audit"}},
    }
    if include_user_ip:
        payload["user_ip"] = "203.0.113.42"
        payload["header"] = {"code": 0, "time": 2.21, "remote_addr": "198.51.100.7"}
    return payload


def test_manifest_covers_2006_to_2026_and_enforces_timeout_and_pacing(tmp_path: Path) -> None:
    manifest = load_manifest(MANIFEST_PATH)
    snapshots = manifest["snapshots"]
    assert ALL_VERIFIER_YEARS == (
        2006,
        2008,
        2010,
        2012,
        2014,
        2016,
        2018,
        2020,
        2022,
        2024,
        2026,
    )
    assert DEFAULT_VERIFIER_YEARS == (2016, 2018, 2020, 2022, 2024)
    for yr in ALL_VERIFIER_YEARS:
        entry = snapshots[str(yr)]
        assert entry["year"] == yr
        assert entry["live_database"] is True
        assert validate_verifier_url(entry["url"], year=yr) == entry["url"]

    # Timeout guard: must be >= 120s for dynamic ZIP generation (31-41s live).
    assert VERIFIER_TIMEOUT_SECONDS >= MIN_VERIFIER_TIMEOUT_SECONDS == 120.0
    client = _build_verifier_http_client(timeout=120.0)
    try:
        assert client.timeout.read == 120.0
    finally:
        client.close()

    with pytest.raises(ValueError, match="timeout must be >= 120s"):
        download_verifier_snapshot(year=2024, raw_dir=tmp_path / "raw", timeout=60.0)

    # Pacing guard: must be >= 1.0s between live multi-year fetches.
    with pytest.raises(ValueError, match="pacing must be >= 1.0s"):
        download_verifier_snapshots(
            years=(2006, 2026),
            raw_dir=tmp_path / "raw",
            pacing_seconds=0.5,
        )

    requested_years: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        yr = int(request.url.params["year"])
        requested_years.append(yr)
        return httpx.Response(200, content=_make_cycle_zip(yr))

    sleeps: list[float] = []
    paths_map = download_verifier_snapshots(
        years=(2006, 2024, 2026),
        raw_dir=tmp_path / "raw",
        transport=httpx.MockTransport(handler),
        pacing_seconds=MIN_VERIFIER_PACING_SECONDS,
        sleep_fn=sleeps.append,
    )
    assert set(paths_map.keys()) == {2006, 2024, 2026}
    assert requested_years == [2006, 2024, 2026]
    # Sleep strictly between consecutive live requests (2 gaps for 3 live fetches).
    assert sleeps == [1.0, 1.0]

    # Cache hit & offline verification perform zero HTTP calls and zero sleeps.
    sleeps.clear()
    requested_years.clear()
    cached_map = download_verifier_snapshots(
        years=(2006, 2024, 2026),
        raw_dir=tmp_path / "raw",
        transport=httpx.MockTransport(handler),
        offline=True,
        sleep_fn=sleeps.append,
    )
    assert cached_map == paths_map
    assert requested_years == []
    assert sleeps == []


def test_clean_verifier_2006_2026_trailing_commas_and_panel(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    for yr, hdr_comma in ((2006, False), (2024, True), (2026, False)):
        zpath = raw_dir / str(yr) / f"verifier_{yr}.zip"
        zpath.parent.mkdir(parents=True, exist_ok=True)
        zpath.write_bytes(
            _make_cycle_zip(yr, header_trailing_comma=hdr_comma, row_trailing_comma=True)
        )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        df_2006 = clean_verifier_zip(raw_dir / "2006" / "verifier_2006.zip", year=2006)
        panel = clean_verifier_panel(
            years=(2006, 2024, 2026),
            raw_dir=raw_dir,
            out_dir=tmp_path / "external",
            panel_out_path=tmp_path / "external" / "verified_voting_panel.parquet",
        )
    assert not [
        w for w in caught if issubclass(w.category, (pd.errors.ParserWarning, FutureWarning))
    ]
    assert len(df_2006) == 2
    assert df_2006["fips_10_digit"].tolist() == ["2200100000", "5105900000"]
    assert df_2006["State_Abbr"].tolist() == ["LA", "VA"]
    assert not any(c.startswith("Unnamed:") for c in df_2006.columns)

    assert len(panel) == 6
    assert sorted(panel["Year"].unique().tolist()) == [2006, 2024, 2026]
    assert (tmp_path / "external" / "verified_voting_2006.parquet").is_file()
    assert (tmp_path / "external" / "verified_voting_2026.parquet").is_file()
    assert (tmp_path / "external" / "verified_voting_panel.parquet").is_file()


def test_dre_audit_skips_2006_and_2026_without_eavs_denominator(tmp_path: Path) -> None:
    assert EAVS_DRE_AUDIT_SKIP_YEARS == frozenset({2006, 2026})
    assert is_dre_audit_supported_year(2006) is False
    assert is_dre_audit_supported_year(2026) is False
    for yr in (2008, 2010, 2012, 2014, 2016, 2018, 2020, 2022, 2024):
        assert is_dre_audit_supported_year(yr) is True

    # run_dre_audit returns None for 2006 and 2026 without reading missing inputs or writing files.
    out_dir = tmp_path / "enriched"
    assert (
        run_dre_audit(
            year=2006,
            verifier_parquet=tmp_path / "nonexistent_2006.parquet",
            timeseries_parquet=tmp_path / "nonexistent_ts.parquet",
            out_dir=out_dir,
        )
        is None
    )
    assert (
        run_dre_audit(
            year=2026,
            verifier_parquet=tmp_path / "nonexistent_2026.parquet",
            timeseries_parquet=tmp_path / "nonexistent_ts.parquet",
            out_dir=out_dir,
        )
        is None
    )
    assert not out_dir.exists()

    # audit_paperless_dre skips 2006 and 2026 rows inside mixed-year DataFrames.
    mixed = pd.DataFrame(
        {
            "Year": [2006, 2024, 2026],
            "State_Abbr": ["LA", "LA", "LA"],
            "drenovvpat_use": [pd.NA, 1, pd.NA],
            "verifier_has_paperless_dre": [True, True, True],
            "verifier_has_standalone_paperless_dre": [True, True, True],
            "verifier_has_hybrid_paperless_dre": [False, False, False],
        }
    )
    j_mixed, s_mixed = audit_paperless_dre(mixed)
    assert j_mixed["Year"].tolist() == [2024]
    assert s_mixed["Year"].tolist() == [2024]
    assert s_mixed.loc[0, "agree_paperless_dre"] == 1

    # Pure 2006/2026 DataFrame yields empty audit tables cleanly.
    j_only, s_only = audit_paperless_dre(mixed[mixed["Year"].isin([2006, 2026])])
    assert j_only.empty and s_only.empty


def test_audit_laws_scrubs_user_ip_before_disk_skips_2020_and_parses_56_states(
    tmp_path: Path,
) -> None:
    assert CONNECTOR_TIER == "A"
    assert ENTITY_GRAIN == "voter_aggregate"
    assert COMPANION_SUBDIR == "verified_voting/audit_laws"
    assert AUDIT_LAW_YEARS == (2022, 2024, 2026)

    with pytest.raises(ValueError, match="unsupported"):
        build_audit_law_url(2020)

    # Scrubber strips nested user_ip and remote_addr keys in memory.
    dirty = {"year": "2024", "user_ip": "10.0.0.1", "nested": [{"remote_addr": "1.2.3.4", "ok": 1}]}
    cleaned, removed = scrub_audit_law_payload(dirty)
    assert removed == 2
    assert "user_ip" not in json.dumps(cleaned)
    assert "remote_addr" not in json.dumps(cleaned)

    seen_years: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["map"] == "auditLaw"
        assert request.url.params["map_type"] == "audit"
        yr = int(request.url.params["db_year"])
        seen_years.append(yr)
        return httpx.Response(
            200,
            json=_make_audit_law_payload(yr, include_user_ip=True, include_non_us_fips=True),
        )

    sleeps: list[float] = []
    df, pq_path, rec_path = build_audit_laws_dataset(
        years=(2020, 2022, 2024, 2026),
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        sleep_fn=sleeps.append,
    )
    # 2020 was skipped BEFORE any network request!
    assert seen_years == [2022, 2024, 2026]
    assert sleeps == [1.0, 1.0]

    # Tier A isolated paths under data/raw/companions/verified_voting/audit_laws
    cpaths = paths_for(tmp_path, tier="A", subdir="verified_voting/audit_laws")
    assert pq_path == cpaths.external_dir / "verified_voting_audit_laws.parquet"
    assert rec_path.is_file()

    # CRITICAL PII GUARD: zero user_ip / remote_addr written to any raw JSON on disk!
    for yr in (2022, 2024, 2026):
        raw_json_path = cpaths.raw_dir / f"audit_laws_{yr}.json"
        assert raw_json_path.is_file()
        raw_text = raw_json_path.read_text(encoding="utf-8")
        assert "user_ip" not in raw_text
        assert "203.0.113.42" not in raw_text
        assert "remote_addr" not in raw_text
        assert "198.51.100.7" not in raw_text

    # 56/56 EAVS states & territories x 3 cycles = 168 rows (non-US 64/68 excluded!).
    assert len(df) == 56 * 3
    for yr in (2022, 2024, 2026):
        sub = df[df["Year"] == yr]
        assert set(sub["State_Abbr"].tolist()) == EAVS_STATE_ABBRS
    assert df["Year"].dtype == pd.ArrowDtype(pa.int64())
    va_2024 = df[(df["Year"] == 2024) & (df["State_Abbr"] == "VA")].iloc[0]
    assert va_2024["audit_main_code"] == "ARLA"
    assert bool(va_2024["has_audit_law"]) is True
    assert bool(va_2024["has_rla"]) is True
    assert bool(va_2024["is_binding"]) is True
    assert bool(va_2024["all_ballots_audited"]) is True
    al_2024 = df[(df["Year"] == 2024) & (df["State_Abbr"] == "AL")].iloc[0]
    assert al_2024["audit_main_code"] == "ANON"
    assert bool(al_2024["has_audit_law"]) is False

    # Receipt verification & offline cache reuse with zero HTTP traffic.
    receipt = verify_parquet_receipt(pq_path)
    assert receipt["row_count"] == 168
    assert receipt["entity_grain"] == "voter_aggregate"
    assert receipt["tier"] == "A"
    assert receipt["extra_meta"]["skipped_years"] == [2020]

    seen_years.clear()
    df_offline, _, _ = build_audit_laws_dataset(
        years=(2022, 2024, 2026),
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        offline=True,
    )
    assert seen_years == []
    assert len(df_offline) == 168

    # Unscrubbed cached JSON on disk MUST fail closed!
    poisoned = cpaths.raw_dir / "audit_laws_2024.json"
    poisoned.write_text(
        json.dumps(_make_audit_law_payload(2024, include_user_ip=True)),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unscrubbed PII key"):
        build_audit_laws_dataset(years=(2024,), data_dir=tmp_path, offline=True)

    # Reject empty legend_codes=[] and all-null audit_main payloads fail-closed.
    with pytest.raises(ValueError, match="empty legend_codes"):
        parse_audit_law_payload(
            _make_audit_law_payload(2022, empty_legend=True),
            expected_year=2022,
        )
    with pytest.raises(ValueError, match="null audit_main"):
        parse_audit_law_payload(
            _make_audit_law_payload(2022, all_null_audit=True), expected_year=2022
        )

    # Reject soft-200 HTML WAF response before disk write.
    with pytest.raises(ValueError, match="HTML/WAF"):
        build_audit_laws_dataset(
            years=(2024,),
            data_dir=tmp_path / "waf_test",
            transport=httpx.MockTransport(
                lambda _: httpx.Response(200, text="<!DOCTYPE html><html>Just a moment...</html>")
            ),
        )

    # CLI --help runs cleanly under -W error.
    res = subprocess.run(
        [sys.executable, "-W", "error", "-m", "verified_voting.audit_laws", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert res.stderr == ""
