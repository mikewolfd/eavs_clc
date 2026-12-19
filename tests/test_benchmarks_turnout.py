"""Comprehensive offline unit tests for Wave 1 turnout & results benchmark connectors.

Covers:
- ``companions.benchmarks.turnout_uf_vep`` (UF Election Lab 1980-2024 VEP/VAP turnout)
- ``companions.benchmarks.turnout_mit_epi`` (MIT EPI 2020/2022/2024 Harvard Dataverse)
- ``companions.benchmarks.turnout_fec`` (FEC 2024 pres matrix & 2022 federal 11-sheet xlsx)
- ``companions.benchmarks.turnout_medsl_state`` (MEDSL State Pres & Senate Dataverse)

Note: ``openpyxl`` is imported here ONLY inside ``tests/`` to synthesize realistic ``.xlsx``
fixtures; packaged code in ``companions/`` reads Excel strictly via ``calamine``.
"""

from __future__ import annotations

import csv
import io
import os
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pandas as pd
import pyarrow as pa
import pytest

from companions.benchmarks import (
    turnout_fec,
    turnout_medsl_state,
    turnout_mit_epi,
    turnout_uf_vep,
)
from companions.common import verify_parquet_receipt
from eavs.fips import EAVS_STATE_ABBRS, TERRITORY_ABBRS

US_51_STATES: list[str] = sorted(EAVS_STATE_ABBRS - TERRITORY_ABBRS)


def _resolve_harvest_dir() -> Path | None:
    raw = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    return Path(raw).expanduser() if raw else None


HARVEST_ROOT: Path | None = _resolve_harvest_dir()
UF_HARVEST_HIST: Path | None = (
    HARVEST_ROOT / "uf_election_lab" / "Turnout_1980_2022_v1.2.csv"
    if HARVEST_ROOT is not None
    else None
)
UF_HARVEST_2024: Path | None = (
    HARVEST_ROOT / "uf_election_lab" / "Turnout_2024G_v0.4.csv"
    if HARVEST_ROOT is not None
    else None
)
MIT_EPI_HARVEST_CSV: Path | None = (
    HARVEST_ROOT / "mit_epi" / "epi_indicators-all_years.csv" if HARVEST_ROOT is not None else None
)

XHTML_THROTTLE_BODY = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" '
    '"http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">\n'
    '<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Dataverse Throttle</title></head>'
    "<body><p>Too many requests. Please slow down.</p>" + ("x" * 5800) + "</body></html>"
)


# ---------------------------------------------------------------------------
# Shared connector contract checks
# ---------------------------------------------------------------------------


def test_benchmark_modules_expose_required_metadata_and_entrypoints() -> None:
    specs = [
        (turnout_uf_vep, "benchmarks/uf_vep", "download_uf_vep", "clean_uf_vep", "run_uf_vep"),
        (
            turnout_mit_epi,
            "benchmarks/mit_epi",
            "download_mit_epi",
            "clean_mit_epi",
            "run_mit_epi",
        ),
        (turnout_fec, "benchmarks/fec", "download_fec", "clean_fec", "run_fec"),
        (
            turnout_medsl_state,
            "benchmarks/medsl_state",
            "download_medsl_state",
            "clean_medsl_state",
            "run_medsl_state",
        ),
    ]
    for mod, expected_subdir, dl_name, cl_name, run_name in specs:
        assert isinstance(mod.CONNECTOR_NAME, str) and mod.CONNECTOR_NAME
        assert mod.CONNECTOR_TIER == "A"
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert mod.CONNECTOR_SUBDIR == expected_subdir
        assert callable(getattr(mod, dl_name))
        assert callable(getattr(mod, cl_name))
        assert callable(getattr(mod, run_name))


# ---------------------------------------------------------------------------
# 1. UF Election Lab VEP Turnout
# ---------------------------------------------------------------------------


def _build_uf_hist_csv(years: tuple[int, ...] = (2018, 2020, 2022)) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "YEAR",
            "STATE",
            "STATE_ABV",
            "TOTAL_BALLOTS_COUNTED",
            "VOTE_FOR_HIGHEST_OFFICE",
            "VAP",
            "NONCITIZEN_PCT",
            "INELIGIBLE_PRISON",
            "INELIGIBLE_PROBATION",
            "INELIGIBLE_PAROLE",
            "INELIGIBLE_FELONS_TOTAL",
            "ELIGIBLE_OVERSEAS",
            "VEP",
            "VEP_TURNOUT_RATE",
            "VAP_TURNOUT_RATE",
        ]
    )
    for yr in years:
        # National aggregate row with blank STATE_ABV
        writer.writerow(
            [
                yr,
                "United States",
                "",
                "150,000,000",
                "" if yr == 2020 else "148,000,000",
                "260,000,000",
                "7.50%",
                "1,100,000",
                "900,000",
                "400,000",
                "2,400,000",
                "4,000,000",
                "240,000,000",
                "62.50%",
                "57.69%",
            ]
        )
        for idx, st in enumerate(US_51_STATES, start=1):
            state_label = f"State {st}*" if (yr == 2020 and st in {"MT", "PA"}) else f"State {st}"
            abv_label = f"{st}*" if (yr == 2020 and st == "PA") else st
            if yr == 2022:
                highest_col = f"https://results.example.gov/{st.lower()}/2022"
            elif yr == 2020:
                highest_col = ""
            else:
                highest_col = f"{100_000 + idx * 1000:,}"
            writer.writerow(
                [
                    yr,
                    state_label,
                    abv_label,
                    f"{110_000 + idx * 1000:,}",
                    highest_col,
                    f"{220_000 + idx * 2000:,}",
                    "5.25%",
                    "1,200",
                    "800",
                    "300",
                    "2,300",
                    "",
                    f"{200_000 + idx * 2000:,}",
                    "55.00%",
                    "50.00%",
                ]
            )
    return buf.getvalue()


def _build_uf_2024_csv(states: list[str] | None = None) -> str:
    active_states = US_51_STATES if states is None else states
    buf = io.StringIO()
    writer = csv.writer(buf)
    # Real 2024G quirk: missing YEAR column and blank 4th column header `,,`
    writer.writerow(
        [
            "STATE",
            "STATE_ABV",
            "TOTAL_BALLOTS_COUNTED",
            "",
            "VAP",
            "NONCITIZEN_PCT",
            "INELIGIBLE_PRISON",
            "INELIGIBLE_PROBATION",
            "INELIGIBLE_PAROLE",
            "INELIGIBLE_FELONS_TOTAL",
            "ELIGIBLE_OVERSEAS",
            "VEP",
            "VEP_TURNOUT_RATE",
            "VAP_TURNOUT_RATE",
        ]
    )
    # National aggregate row with STATE_ABV == "US"
    writer.writerow(
        [
            "United States",
            "US",
            "156766239",
            "",
            "264,798,961",
            "8.20%",
            "1,149,655",
            "1,072,610",
            "387,300",
            "2,609,565",
            "3,325,217",
            "243,803,423",
            "64.30%",
            "59.20%",
        ]
    )
    for idx, st in enumerate(active_states, start=1):
        abv = f"{st}*" if st == "MT" else st
        writer.writerow(
            [
                f"State {st}*" if st == "MT" else f"State {st}",
                abv,
                str(130_000 + idx * 1000),
                f"https://results.example.gov/{st.lower()}/2024",
                f"{230_000 + idx * 2000:,}",
                "6.10%",
                "1,000",
                "500",
                "200",
                "1,700",
                "",
                f"{210_000 + idx * 2000:,}",
                "64.50%",
                "58.25%",
            ]
        )
    return buf.getvalue()


def test_uf_vep_end_to_end_quirks_and_offline_reuse(tmp_path: Path) -> None:
    hist_csv = _build_uf_hist_csv(years=(2018, 2020, 2022))
    g24_csv = _build_uf_2024_csv()
    seen_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "Turnout_1980_2022" in str(request.url):
            return httpx.Response(200, text=hist_csv, headers={"content-type": "text/csv"})
        if "Turnout_2024G" in str(request.url):
            return httpx.Response(200, text=g24_csv, headers={"content-type": "text/csv"})
        return httpx.Response(404)

    out = turnout_uf_vep.run_uf_vep(tmp_path, transport=httpx.MockTransport(_handler))
    assert len(seen_urls) == 2
    assert out["parquet"].is_file() and out["receipt"].is_file()
    assert "companions/benchmarks/uf_vep" in out["parquet"].as_posix()

    receipt = verify_parquet_receipt(out["parquet"])
    assert receipt["tier"] == "A"
    assert receipt["entity_grain"] == "voter_aggregate"
    assert receipt["row_count"] == 4 * 51

    df = pd.read_parquet(out["parquet"])
    assert len(df) == 4 * 51
    assert sorted(df["Year"].unique().tolist()) == [2018, 2020, 2022, 2024]
    assert "US" not in set(df["State_Abbr"].tolist())
    assert df.groupby("Year").size().to_dict() == {2018: 51, 2020: 51, 2022: 51, 2024: 51}

    # Footnote `*` stripped from both State_Abbr and state_name
    mt24 = df[(df["Year"] == 2024) & (df["State_Abbr"] == "MT")].iloc[0]
    assert mt24["state_name"] == "State MT"
    assert mt24["source_url"] == "https://results.example.gov/mt/2024"
    assert pd.isna(mt24["highest_office_votes"])
    assert mt24["vep_turnout_rate"] == pytest.approx(0.645)
    assert mt24["vap_turnout_rate"] == pytest.approx(0.5825)
    assert mt24["noncitizen_pct"] == pytest.approx(0.061)

    # 2022 URL in VOTE_FOR_HIGHEST_OFFICE routed to source_url instead of crashing
    al22 = df[(df["Year"] == 2022) & (df["State_Abbr"] == "AL")].iloc[0]
    assert al22["source_url"] == "https://results.example.gov/al/2022"
    assert pd.isna(al22["highest_office_votes"])

    # 2018 integer VOTE_FOR_HIGHEST_OFFICE preserved cleanly
    ak18 = df[(df["Year"] == 2018) & (df["State_Abbr"] == "AK")].iloc[0]
    assert int(ak18["highest_office_votes"]) == 101_000

    # Offline rerun succeeds with zero HTTP requests
    out_offline = turnout_uf_vep.run_uf_vep(tmp_path, offline=True)
    assert out_offline["parquet"] == out["parquet"]
    assert len(seen_urls) == 2

    # Offline fails closed when cache is absent
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        turnout_uf_vep.run_uf_vep(tmp_path / "empty_dir", offline=True)


def test_uf_vep_fails_closed_on_incomplete_cycle_or_waf_html(tmp_path: Path) -> None:
    incomplete_csv = _build_uf_2024_csv(states=US_51_STATES[:50])
    csv_path = tmp_path / "incomplete_2024.csv"
    csv_path.write_text(incomplete_csv, encoding="utf-8")

    with pytest.raises(ValueError, match="failed 51-jurisdiction check"):
        turnout_uf_vep.clean_uf_vep(general_2024_path=csv_path, validate_complete_cycles=True)

    waf_transport = httpx.MockTransport(
        lambda _req: httpx.Response(200, text="<!DOCTYPE html><html>Just a moment...</html>")
    )
    with pytest.raises(ValueError, match="HTML/WAF"):
        turnout_uf_vep.download_uf_vep(tmp_path / "waf", transport=waf_transport)


@pytest.mark.real_data
@pytest.mark.skipif(
    UF_HARVEST_HIST is None
    or UF_HARVEST_2024 is None
    or not (UF_HARVEST_HIST.is_file() and UF_HARVEST_2024.is_file()),
    reason="Set EAVS_HARVEST_DIR with UF Election Lab sample CSVs to run",
)
def test_uf_vep_parses_real_harvested_files() -> None:
    assert UF_HARVEST_HIST is not None and UF_HARVEST_2024 is not None
    df = turnout_uf_vep.clean_uf_vep(
        historical_path=UF_HARVEST_HIST,
        general_2024_path=UF_HARVEST_2024,
        validate_complete_cycles=True,
    )
    # 22 historical cycles (1980-2022) + 2024 = 23 cycles * 51 = 1,173 rows
    assert len(df) == 23 * 51
    assert df["Year"].min() == 1980 and df["Year"].max() == 2024
    assert "US" not in set(df["State_Abbr"].tolist())
    assert not df["state_name"].str.endswith("*").any()

    al24 = df[(df["Year"] == 2024) & (df["State_Abbr"] == "AL")].iloc[0]
    assert int(al24["total_ballots_counted"]) == 2_270_000
    assert int(al24["vep"]) == 3_867_406
    assert al24["vep_turnout_rate"] == pytest.approx(0.5870)
    assert str(al24["source_url"]).startswith("https://")

    al22 = df[(df["Year"] == 2022) & (df["State_Abbr"] == "AL")].iloc[0]
    assert pd.isna(al22["highest_office_votes"])
    assert "2022_EAVS_Report" in str(al22["source_url"])

    al16 = df[(df["Year"] == 2016) & (df["State_Abbr"] == "AL")].iloc[0]
    assert int(al16["highest_office_votes"]) == 2_123_372


# ---------------------------------------------------------------------------
# 2. MIT Election Performance Index (EPI)
# ---------------------------------------------------------------------------


def _csv_text(rows: list[list[object]]) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerows(rows)
    return buf.getvalue()


def _make_dataverse_dataset_json(file_id: int, filename: str, **extra_df: Any) -> dict[str, Any]:
    df_meta = {"id": file_id, "filename": filename, **extra_df}
    return {
        "status": "OK",
        "data": {
            "latestVersion": {
                "files": [
                    {
                        "label": "epi_methodology.pdf",
                        "dataFile": {"id": 99999, "filename": "x.pdf"},
                    },
                    {"label": filename, "dataFile": df_meta},
                ]
            }
        },
    }


def test_mit_epi_dataverse_resolution_dedup_and_offline(tmp_path: Path) -> None:
    # 2020 release: single-year TSV without `year` column (injects Year=2020)
    tsv_2020 = (
        "state_abbv\tn_vep_turnout\tn_wait\tstate\tindex\n"
        '"VA"\t.710\t.800\t"Virginia"\t.750\n'
        '"AK"\t.680\t.820\t"Alaska"\t.770\n'
    )
    # 2022 release: multi-year panel overlapping 2020 VA (revised upward) + 2022 VA/AK
    tsv_2022 = (
        "state_abbv\tyear\tn_vep_turnout\tn_wait\tstate\tindex\n"
        '"VA"\t2020\t.725\t.810\t"Virginia"\t.765\n'
        '"VA"\t2022\t.540\t.850\t"Virginia"\t.790\n'
        '"AK"\t2022\t.620\t.\t"Alaska"\t.810\n'
    )
    # 2024 release: multi-year panel overlapping 2022 VA (latest release wins!) + 2024 VA/AK
    tsv_2024 = (
        "state_abbv\tyear\tn_vep_turnout\tn_wait\tn_residual\tstate\tindex\n"
        '"VA"\t2022\t.555\t.860\t\t"Virginia"\t.805\n'
        '"VA"\t2024\t.715\t.880\t.940\t"Virginia"\t.830\n'
        '"AK"\t2024\t.572\t.667\t.822\t"Alaska"\t.804\n'
    )

    request_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        request_urls.append(url)
        if "MRQWAE" in url:
            return httpx.Response(
                200, json=_make_dataverse_dataset_json(6081626, "all_indicators_epi_2020.tab")
            )
        if "Z1BAQD" in url:
            return httpx.Response(
                200, json=_make_dataverse_dataset_json(9656249, "all_indicators_epi_2022.tab")
            )
        if "8S3YPX" in url:
            return httpx.Response(
                200, json=_make_dataverse_dataset_json(13673760, "all_indicators_epi_2024.tab")
            )
        if "/datafile/6081626" in url:
            return httpx.Response(
                200, text=tsv_2020, headers={"content-type": "text/tab-separated-values"}
            )
        if "/datafile/9656249" in url:
            return httpx.Response(
                200, text=tsv_2022, headers={"content-type": "text/tab-separated-values"}
            )
        if "/datafile/13673760" in url:
            return httpx.Response(
                200, text=tsv_2024, headers={"content-type": "text/tab-separated-values"}
            )
        return httpx.Response(404)

    out = turnout_mit_epi.run_mit_epi(
        tmp_path,
        transport=httpx.MockTransport(_handler),
        sleep_seconds=0.0,
    )
    assert len(request_urls) == 6  # 3 metadata lookups + 3 datafile downloads
    receipt = verify_parquet_receipt(out["parquet"])
    assert receipt["tier"] == "A"
    assert receipt["entity_grain"] == "voter_aggregate"

    df = pd.read_parquet(out["parquet"])
    assert len(df) == 6  # (2020,2022,2024) x (AK,VA) deduplicated uniquely!

    # Overlapping 2020 VA row prefers 2022 DOI release over 2020 DOI release
    va20 = df[(df["Year"] == 2020) & (df["State_Abbr"] == "VA")].iloc[0]
    assert int(va20["epi_release_year"]) == 2022
    assert va20["epi_index"] == pytest.approx(0.765)
    assert va20["state_fips"] == "51"

    # Overlapping 2022 VA row prefers 2024 DOI release over 2022 DOI release
    va22 = df[(df["Year"] == 2022) & (df["State_Abbr"] == "VA")].iloc[0]
    assert int(va22["epi_release_year"]) == 2024
    assert va22["epi_index"] == pytest.approx(0.805)

    # Stata `.` missing value parsed cleanly as NA
    ak22 = df[(df["Year"] == 2022) & (df["State_Abbr"] == "AK")].iloc[0]
    assert pd.isna(ak22["n_wait"])
    assert ak22["state_fips"] == "02"

    # Offline rerun makes zero HTTP requests
    out_off = turnout_mit_epi.run_mit_epi(tmp_path, offline=True, sleep_seconds=0.0)
    assert out_off["parquet"] == out["parquet"]
    assert len(request_urls) == 6


def test_mit_epi_rejects_dataverse_throttle_and_paces_requests(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. HTTP 206 application/xhtml+xml throttle page rejected
    t206 = httpx.MockTransport(
        lambda _req: httpx.Response(
            206,
            text=XHTML_THROTTLE_BODY,
            headers={"content-type": "application/xhtml+xml; charset=UTF-8"},
        )
    )
    with pytest.raises(ValueError, match="HTTP 206"):
        turnout_mit_epi.download_mit_epi(
            tmp_path / "t206",
            transport=t206,
            sleep_seconds=0.0,
            dois={2024: turnout_mit_epi.MIT_EPI_DOIS[2024]},
        )

    # 2. HTTP 200 application/xhtml+xml throttle page rejected
    t200_xhtml = httpx.MockTransport(
        lambda _req: httpx.Response(
            200,
            text=XHTML_THROTTLE_BODY,
            headers={"content-type": "application/xhtml+xml"},
        )
    )
    with pytest.raises(ValueError, match="HTML/XHTML throttle"):
        turnout_mit_epi.download_mit_epi(
            tmp_path / "t200_xhtml",
            transport=t200_xhtml,
            sleep_seconds=0.0,
            dois={2024: turnout_mit_epi.MIT_EPI_DOIS[2024]},
        )

    # 3. HTTP 200 text/plain carrying XHTML body rejected and leaves no poisoned file
    def _poison_handler(request: httpx.Request) -> httpx.Response:
        if "persistentId" in str(request.url):
            return httpx.Response(200, json=_make_dataverse_dataset_json(13673760, "epi_2024.tab"))
        return httpx.Response(200, text=XHTML_THROTTLE_BODY, headers={"content-type": "text/plain"})

    poison_root = tmp_path / "t200_body"
    with pytest.raises(ValueError, match="HTML/WAF|HTML/XHTML"):
        turnout_mit_epi.download_mit_epi(
            poison_root,
            transport=httpx.MockTransport(_poison_handler),
            sleep_seconds=0.0,
            dois={2024: turnout_mit_epi.MIT_EPI_DOIS[2024]},
        )
    assert not list(poison_root.rglob("*.tab"))

    # 4. Pacing invokes sleep between consecutive live requests when sleep_seconds >= 1.5
    sleeps: list[float] = []
    monkeypatch.setattr(turnout_mit_epi.time, "sleep", lambda s: sleeps.append(s))

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        if "persistentId" in str(request.url):
            return httpx.Response(200, json=_make_dataverse_dataset_json(13673760, "epi_2024.tab"))
        return httpx.Response(
            200,
            text="state_abbv\tn_vep_turnout\tstate\tindex\nVA\t0.71\tVirginia\t0.81\n",
            headers={"content-type": "text/tab-separated-values"},
        )

    turnout_mit_epi.download_mit_epi(
        tmp_path / "paced",
        transport=httpx.MockTransport(_ok_handler),
        sleep_seconds=1.5,
        dois={2024: turnout_mit_epi.MIT_EPI_DOIS[2024]},
    )
    # 2 live requests (metadata + datafile) => 1 inter-request sleep close to 1.5s
    assert len(sleeps) == 1
    assert sleeps[0] > 1.0


@pytest.mark.real_data
@pytest.mark.skipif(
    MIT_EPI_HARVEST_CSV is None or not MIT_EPI_HARVEST_CSV.is_file(),
    reason="Set EAVS_HARVEST_DIR with MIT EPI sample CSV to run",
)
def test_mit_epi_parses_real_harvested_historical_csv() -> None:
    assert MIT_EPI_HARVEST_CSV is not None
    df = turnout_mit_epi.clean_mit_epi({2018: MIT_EPI_HARVEST_CSV})
    assert len(df) == 6 * 51  # 2008, 2010, 2012, 2014, 2016, 2018 x 51
    assert sorted(df["Year"].unique().tolist()) == [2008, 2010, 2012, 2014, 2016, 2018]
    ak08 = df[(df["Year"] == 2008) & (df["State_Abbr"] == "AK")].iloc[0]
    assert ak08["state_name"] == "Alaska"
    assert ak08["state_fips"] == "02"
    assert ak08["vep_turnout"] == pytest.approx(0.6827726)
    # Idaho 2012 had literal `.` in website_provisional_status -> cleaned to NA
    id12 = df[(df["Year"] == 2012) & (df["State_Abbr"] == "ID")].iloc[0]
    assert pd.isna(id12["website_provisional_status"])


# ---------------------------------------------------------------------------
# 3. FEC Certified Results (calamine-only runtime parsing)
# ---------------------------------------------------------------------------


def _build_fec_2024_pres_xlsx_bytes() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "OFFICIAL 2024 PRES GE RESULTS"
    # Wide 31-col candidate matrix matching real FEC 2024 workbook layout (no party col)
    headers = [
        "STATE",
        "ELECTORAL VOTES",
        "ELECTORAL VOTE: TRUMP (R)",
        "ELECTORAL VOTE: HARRIS (D)",
        "AYYADURAI",
        "BOWMAN",
        "DE LA CRUZ",
        "DUNCAN",
        "EBKE",
        "EVERYLOVE",
        "FRUIT",
        "GARRITY",
        "HARRIS",
        "HUBER",
        "KENNEDY",
        "KISHORE",
        "OLIVER",
        "PRESTON",
        "SKOUSEN",
        "SONSKI",
        "STEIN",
        "STODDEN",
        "SUPREME",
        "TERRY",
        "TRUMP",
        "WELLS",
        "WEST",
        "WOOD",
        "NONE OF THESE CANDIDATES",
        "WRITE-INS (SCATTERED)",
        "TOTAL VOTES",
    ]
    assert len(headers) == 31
    ws.append(headers)

    def _row(
        st: str,
        ev: int,
        ev_t: int | None,
        ev_h: int | None,
        harris: int,
        trump: int,
        oliver: int,
        none_votes: int | None,
        writeins: int | None,
        total: int,
    ) -> list[Any]:
        vals: list[Any] = [None] * 31
        vals[0] = st
        vals[1] = ev
        vals[2] = ev_t
        vals[3] = ev_h
        vals[12] = harris
        vals[16] = oliver
        vals[24] = trump
        vals[28] = none_votes
        vals[29] = writeins
        vals[30] = total
        return vals

    ws.append(_row("AL", 9, 9, None, 772_412, 1_462_616, 4_930, None, 8_738, 2_248_696))
    ws.append(_row("NV", 6, 6, None, 705_197, 751_205, 6_059, 19_662, None, 1_482_123))
    ws.append(_row("DC", 3, None, 3, 294_185, 21_076, None, None, 3_622, 318_883))
    # Footer rows matching real FEC workbook
    ws.append(["Total:", 538, 312, 226] + [None] * 26 + [4_049_702])
    ws.append(["Percentage:"] + [None] * 29 + [1])
    ws.append([None, "Office of Communications"])
    ws.append([None, "pubrec@fec.gov"])

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_fec_2022_fed_xlsx_bytes(*, alt_sheet_names: bool = False) -> bytes:
    wb = openpyxl.Workbook()
    ws0 = wb.active
    assert ws0 is not None
    ws0.title = "1. 2022 Publication Information"
    ws0.append(["Excel Tabs:", None])
    for name in [
        "2. Table 1 GE Vote for S & H",
        "3. Table 2 GE VotesCastbyParty",
        "4. Table 3 P&GVotesCastforCong",
        "5. Table 4 Senate by Party",
        "6. Table 5 House by Party",
    ]:
        ws_tbl = wb.create_sheet(name)
        ws_tbl.append([name, None])

    sen_name = "U.S. Senate" if alt_sheet_names else "7. US Senate Results by State"
    ws_sen = wb.create_sheet(sen_name)
    # Leading integer col 0 (`1`), trailing space on `'GENERAL VOTES '`, plus first/last PII cols
    sen_headers = [
        1,
        "STATE ABBREVIATION",
        "STATE",
        "DISTRICT",
        "FEC ID",
        "(I) INCUMBENT INDICATOR",
        "CANDIDATE NAME (First)",
        "CANDIDATE NAME (Last)",
        "CANDIDATE NAME",
        "TOTAL VOTES",
        "PARTY",
        "PRIMARY VOTES",
        "GENERAL VOTES ",
        "GENERAL %",
        "GE RUNOFF ELECTION VOTES (GA)",
        "COMBINED GE PARTY TOTALS (when applicable)",
        "GE WINNER INDICATOR",
    ]
    ws_sen.append(sen_headers)
    # Blank spacer row
    ws_sen.append([2] + [None] * 16)
    # AL primary loser (blank GENERAL VOTES -> excluded from general candidates)
    ws_sen.append(
        [
            3,
            "AL",
            "Alabama",
            "S",
            "S8AL00381",
            None,
            "Mo",
            "Brooks",
            "Brooks, Mo",
            None,
            "R",
            188539,
            None,
            None,
            None,
            None,
            None,
        ]
    )
    # AL general winner + Scattered write-in with FEC ID == 'n/a' + subtotal rows with 'n/a'
    ws_sen.append(
        [
            4,
            "AL",
            "Alabama",
            "S",
            "S2AL00145",
            None,
            "Katie",
            "Britt",
            "Britt, Katie",
            None,
            "R",
            289425,
            942154,
            0.6662,
            None,
            None,
            "W",
        ]
    )
    ws_sen.append(
        [
            5,
            "AL",
            "Alabama",
            "S",
            "S2AL00999",
            None,
            "Will",
            "Boyd",
            "Boyd, Will",
            None,
            "D",
            100000,
            436746,
            0.3088,
            None,
            None,
            None,
        ]
    )
    ws_sen.append(
        [
            6,
            "AL",
            "Alabama",
            "S ",
            "n/a",
            None,
            None,
            "Scattered",
            "Scattered",
            None,
            "W",
            None,
            2459,
            0.0017,
            None,
            None,
            None,
        ]
    )
    ws_sen.append(
        [
            7,
            "AL",
            "Alabama",
            "S",
            "n/a",
            None,
            None,
            None,
            None,
            "Party Votes:",
            "R",
            636152,
            None,
            None,
            None,
            None,
            None,
        ]
    )
    ws_sen.append(
        [
            8,
            "AL",
            "Alabama",
            "S",
            "n/a",
            None,
            None,
            None,
            None,
            "Total State Votes:",
            None,
            None,
            1381359,
            None,
            None,
            None,
            None,
        ]
    )
    # CT fusion candidate: D + WF + Combined Parties subtotal (must NOT double count!)
    ws_sen.append(
        [
            9,
            "CT",
            "Connecticut",
            "S",
            "S0CT00177",
            "(I)",
            "Richard",
            "Blumenthal",
            "Blumenthal, Richard",
            None,
            "D",
            None,
            700000,
            0.555,
            None,
            None,
            "W",
        ]
    )
    ws_sen.append(
        [
            10,
            "CT",
            "Connecticut",
            "S",
            "S0CT00177",
            "(I)",
            "Richard",
            "Blumenthal",
            "Blumenthal, Richard",
            None,
            "WF",
            None,
            23864,
            0.019,
            None,
            None,
            None,
        ]
    )
    ws_sen.append(
        [
            11,
            "CT",
            "Connecticut",
            "S",
            "S0CT00177",
            "(I)",
            "Richard",
            "Blumenthal",
            "Blumenthal, Richard",
            None,
            "Combined Parties:",
            None,
            None,
            None,
            None,
            723864,
            "W",
        ]
    )
    # CA concurrent Full Term & Unexpired Term (Unexpired must NOT double-count state turnout!)
    ws_sen.append(
        [
            12,
            "CA",
            "California",
            "S-Full Term",
            "S2CA00955",
            "(I)",
            "Alex",
            "Padilla",
            "Padilla, Alex",
            None,
            "D",
            3725544,
            6621621,
            0.6106,
            None,
            None,
            "W",
        ]
    )
    ws_sen.append(
        [
            13,
            "CA",
            "California",
            "S-Unexpired Term",
            "S2CA00955",
            "(I)",
            "Alex",
            "Padilla",
            "Padilla, Alex",
            None,
            "D",
            3740582,
            6559308,
            0.6089,
            None,
            None,
            "W",
        ]
    )

    hou_name = "U.S. House" if alt_sheet_names else "8. US House Results by State"
    ws_hou = wb.create_sheet(hou_name)
    hou_headers = [
        1,
        "STATE ABBREVIATION",
        "STATE",
        "DISTRICT",
        "FEC ID",
        "(I) INCUMBENT INDICATOR",
        "CANDIDATE NAME (First)",
        "CANDIDATE NAME (Last)",
        "CANDIDATE NAME",
        "TOTAL VOTES",
        "PARTY",
        "PRIMARY VOTES",
        "GENERAL VOTES ",
        "GENERAL %",
        "GE RUNOFF ELECTION VOTES (when applicable)",
        "COMBINED GE PARTY TOTALS (when applicable)",
        "GE WINNER INDICATOR",
    ]
    ws_hou.append(hou_headers)
    # Section banner row with FEC ID == 'n/a'
    ws_hou.append(
        [
            2,
            "AL",
            "Alabama",
            None,
            "n/a",
            None,
            None,
            None,
            "DISTRICT 1",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ]
    )
    ws_hou.append(
        [
            3,
            "AL",
            "Alabama",
            "01",
            "H0AL01055",
            "(I)",
            "Jerry",
            "Carl",
            "Carl, Jerry",
            None,
            "R",
            "Unopposed",
            140592,
            0.8361,
            None,
            None,
            "W",
        ]
    )
    ws_hou.append(
        [
            4,
            "AL",
            "Alabama",
            "01",
            "n/a",
            None,
            None,
            "Scattered",
            "Scattered",
            None,
            "W",
            None,
            1189,
            0.0071,
            None,
            None,
            None,
        ]
    )
    ws_hou.append(
        [
            5,
            "AL",
            "Alabama",
            "01",
            "n/a",
            None,
            None,
            None,
            None,
            "District Votes:",
            None,
            None,
            141781,
            None,
            None,
            None,
            None,
        ]
    )
    # FL-05 Unopposed string in GENERAL VOTES + whitespace-only cell on another row
    ws_hou.append(
        [
            6,
            "FL",
            "Florida",
            "05",
            "H6FL04105",
            "(I)",
            "John",
            "Rutherford",
            "Rutherford, John H.",
            None,
            "R",
            40000,
            "Unopposed",
            None,
            None,
            None,
            "W",
        ]
    )
    ws_hou.append(
        [
            7,
            "FL",
            "Florida",
            "05",
            "H2FL05001",
            None,
            "Jane",
            "Doe",
            "Doe, Jane",
            None,
            "D",
            10000,
            "            ",
            None,
            None,
            None,
            None,
        ]
    )
    ws_hou.append(
        [
            8,
            "FL",
            "Florida",
            "06",
            "H8FL06101",
            "(I)",
            "Michael",
            "Waltz",
            "Waltz, Michael",
            None,
            "R",
            50000,
            226548,
            0.753,
            None,
            None,
            "W",
        ]
    )
    # IN-02 concurrent Full Term + Unexpired Term
    ws_hou.append(
        [
            9,
            "IN",
            "Indiana",
            "02-Full Term",
            "H2IN02999",
            None,
            "Rudy",
            "Yakym",
            "Yakym, Rudy",
            None,
            "R",
            None,
            125390,
            0.645,
            None,
            None,
            "W",
        ]
    )
    ws_hou.append(
        [
            10,
            "IN",
            "Indiana",
            "02-Unexpired Term",
            "H2IN02999",
            None,
            "Rudy",
            "Yakym",
            "Yakym, Rudy",
            None,
            "R",
            None,
            120000,
            0.638,
            None,
            None,
            "W",
        ]
    )

    for extra_name in [
        "9. 2022 Party Labels",
        "10. 2022 Primary Dates",
        "11. Special Elections 2021-2023",
    ]:
        ws_ex = wb.create_sheet(extra_name)
        ws_ex.append([extra_name])

    assert len(wb.sheetnames) == 11
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


_XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def test_fec_end_to_end_calamine_parsing_and_quirks(tmp_path: Path) -> None:
    pres_bytes = _build_fec_2024_pres_xlsx_bytes()
    fed_bytes = _build_fec_2022_fed_xlsx_bytes(alt_sheet_names=False)
    seen_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        if "2024presgeresults" in str(request.url):
            return httpx.Response(
                200,
                content=pres_bytes,
                headers={"content-type": _XLSX_MIME},
            )
        if "federalelections2022" in str(request.url):
            return httpx.Response(
                200,
                content=fed_bytes,
                headers={"content-type": _XLSX_MIME},
            )
        return httpx.Response(404)

    out = turnout_fec.run_fec(tmp_path, transport=httpx.MockTransport(_handler))
    assert len(seen_urls) == 2

    for key in (
        "state_summary_parquet",
        "pres_2024_candidates_parquet",
        "congress_2022_candidates_parquet",
    ):
        receipt = verify_parquet_receipt(out[key])
        assert receipt["tier"] == "A"
        assert receipt["entity_grain"] == "voter_aggregate"

    summary = pd.read_parquet(out["state_summary_parquet"])
    pres_cands = pd.read_parquet(out["pres_2024_candidates_parquet"])
    cong_cands = pd.read_parquet(out["congress_2022_candidates_parquet"])

    # Verify NO PII first_name / last_name columns leaked into any output table
    for frame in (summary, pres_cands, cong_cands):
        cols_low = {c.lower() for c in frame.columns}
        assert not any("first_name" in c or "last_name" in c for c in cols_low)

    # 2024 Presidential summary checks
    al24 = summary[(summary["Year"] == 2024) & (summary["State_Abbr"] == "AL")].iloc[0]
    assert int(al24["fec_pres_total_votes"]) == 2_248_696
    assert al24["top_candidate"] == "TRUMP"
    assert int(al24["top_candidate_votes"]) == 1_462_616
    assert al24["top_candidate_share"] == pytest.approx(1_462_616 / 2_248_696)
    assert al24["runner_up_candidate"] == "HARRIS"
    assert int(al24["writein_votes"]) == 8_738
    assert int(al24["electoral_votes"]) == 9

    nv24 = summary[(summary["Year"] == 2024) & (summary["State_Abbr"] == "NV")].iloc[0]
    assert int(nv24["none_of_these_votes"]) == 19_662
    assert int(nv24["writein_votes"]) == 0
    assert len(pres_cands[pres_cands["State_Abbr"] == "NV"]) == 4  # Trump, Harris, Oliver, None

    # 2022 Senate & House quirks checks
    al22 = summary[(summary["Year"] == 2022) & (summary["State_Abbr"] == "AL")].iloc[0]
    assert int(al22["fec_senate_total_votes"]) == 942_154 + 436_746 + 2_459  # includes Scattered!
    assert int(al22["fec_house_total_votes"]) == 140_592 + 1_189
    assert int(al22["fec_highest_office_votes"]) == 1_381_359

    # CT fusion Combined Parties NOT double-counted, and WF is NOT marked write-in
    ct22 = summary[(summary["Year"] == 2022) & (summary["State_Abbr"] == "CT")].iloc[0]
    assert int(ct22["fec_senate_total_votes"]) == 700_000 + 23_864
    ct_wf = cong_cands[(cong_cands["State_Abbr"] == "CT") & (cong_cands["party"] == "WF")].iloc[0]
    assert bool(ct_wf["is_writein"]) is False

    # CA & IN unexpired-term races NOT double-counted in state totals
    ca22 = summary[(summary["Year"] == 2022) & (summary["State_Abbr"] == "CA")].iloc[0]
    assert int(ca22["fec_senate_total_votes"]) == 6_621_621
    assert int(ca22["fec_senate_unexpired_votes"]) == 6_559_308

    in22 = summary[(summary["Year"] == 2022) & (summary["State_Abbr"] == "IN")].iloc[0]
    assert int(in22["fec_house_total_votes"]) == 125_390

    # FL-05 Unopposed handled cleanly without crash; whitespace-only loser excluded
    fl22 = summary[(summary["Year"] == 2022) & (summary["State_Abbr"] == "FL")].iloc[0]
    assert int(fl22["fec_house_unopposed_districts"]) == 1
    assert int(fl22["fec_house_total_votes"]) == 226_548
    fl_unopp = cong_cands[(cong_cands["State_Abbr"] == "FL") & (cong_cands["district"] == "05")]
    assert len(fl_unopp) == 1
    assert bool(fl_unopp.iloc[0]["general_unopposed"]) is True
    assert pd.isna(fl_unopp.iloc[0]["general_votes"])

    # Alternate sheet names ('U.S. Senate', 'U.S. House') also parse cleanly
    alt_path = tmp_path / "alt_2022.xlsx"
    alt_path.write_bytes(_build_fec_2022_fed_xlsx_bytes(alt_sheet_names=True))
    alt_sum, _ = turnout_fec.clean_fec_2022_congress(alt_path)
    assert len(alt_sum) == 5

    # Offline rerun succeeds with zero HTTP requests
    out_off = turnout_fec.run_fec(tmp_path, offline=True)
    assert out_off["state_summary_parquet"] == out["state_summary_parquet"]
    assert len(seen_urls) == 2


# ---------------------------------------------------------------------------
# 4. MEDSL State Presidential & Senate Returns (2024 schema drift + residuals)
# ---------------------------------------------------------------------------


def test_medsl_state_2024_schema_drift_residuals_and_dataverse(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pres_csv = _csv_text(
        [
            [
                "year",
                "state",
                "state_po",
                "state_fips",
                "state_cen",
                "state_ic",
                "office",
                "candidate",
                "party_detailed",
                "writein",
                "candidatevotes",
                "totalvotes",
                "version",
                "notes",
                "party_simplified",
            ],
            # 2020 legacy version format YYYYMMDD, 1-digit unpadded state_fips
            [
                2020,
                "ALABAMA",
                "AL",
                1,
                63,
                41,
                "US PRESIDENT",
                "BIDEN, JOSEPH R. JR",
                "DEMOCRAT",
                False,
                849624,
                2323282,
                "20210113",
                "",
                "DEMOCRAT",
            ],
            [
                2020,
                "ALABAMA",
                "AL",
                1,
                63,
                41,
                "US PRESIDENT",
                "TRUMP, DONALD J.",
                "REPUBLICAN",
                False,
                1441170,
                2323282,
                "20210113",
                "",
                "REPUBLICAN",
            ],
            # 2024 ISO version format YYYY-MM-DD, HI with UNDERVOTES + OVERVOTES in totalvotes
            [
                2024,
                "HAWAII",
                "HI",
                15,
                95,
                82,
                "US PRESIDENT",
                "HARRIS, KAMALA",
                "DEMOCRATIC",
                False,
                313044,
                522236,
                "2025-11-20",
                "",
                "DEMOCRAT",
            ],
            [
                2024,
                "HAWAII",
                "HI",
                15,
                95,
                82,
                "US PRESIDENT",
                "TRUMP, DONALD J.",
                "REPUBLICAN",
                False,
                193661,
                522236,
                "2025-11-20",
                "",
                "REPUBLICAN",
            ],
            [
                2024,
                "HAWAII",
                "HI",
                15,
                95,
                82,
                "US PRESIDENT",
                "OTHER CAND",
                "GREEN",
                False,
                9996,
                522236,
                "2025-11-20",
                "",
                "OTHER",
            ],
            [
                2024,
                "HAWAII",
                "HI",
                15,
                95,
                82,
                "US PRESIDENT",
                "UNDERVOTES",
                "",
                False,
                5010,
                522236,
                "2025-11-20",
                "",
                "OTHER",
            ],
            [
                2024,
                "HAWAII",
                "HI",
                15,
                95,
                82,
                "US PRESIDENT",
                "OVERVOTES",
                "",
                False,
                525,
                522236,
                "2025-11-20",
                "",
                "OTHER",
            ],
            # 2024 DC edge case: totalvotes == cand_sum (excludes reported residuals!)
            [
                2024,
                "DISTRICT OF COLUMBIA",
                "DC",
                11,
                53,
                55,
                "US PRESIDENT",
                "HARRIS, KAMALA",
                "DEMOCRAT",
                False,
                294185,
                315261,
                "2025-11-20",
                "",
                "DEMOCRAT",
            ],
            [
                2024,
                "DISTRICT OF COLUMBIA",
                "DC",
                11,
                53,
                55,
                "US PRESIDENT",
                "TRUMP, DONALD J.",
                "REPUBLICAN",
                False,
                21076,
                315261,
                "2025-11-20",
                "",
                "REPUBLICAN",
            ],
            [
                2024,
                "DISTRICT OF COLUMBIA",
                "DC",
                11,
                53,
                55,
                "US PRESIDENT",
                "UNDERVOTES",
                "",
                False,
                2075,
                315261,
                "2025-11-20",
                "",
                "OTHER",
            ],
            [
                2024,
                "DISTRICT OF COLUMBIA",
                "DC",
                11,
                53,
                55,
                "US PRESIDENT",
                "OVERVOTES",
                "",
                False,
                460,
                315261,
                "2025-11-20",
                "",
                "OTHER",
            ],
        ]
    )
    senate_csv = _csv_text(
        [
            [
                "year",
                "state",
                "state_po",
                "state_fips",
                "state_cen",
                "state_ic",
                "office",
                "district",
                "stage",
                "special",
                "candidate",
                "party_detailed",
                "writein",
                "mode",
                "candidatevotes",
                "totalvotes",
                "unofficial",
                "version",
                "party_simplified",
            ],
            # Legacy lowercase gen/total + YYYYMMDD version
            [
                2020,
                "ALABAMA",
                "AL",
                1,
                63,
                41,
                "US SENATE",
                "statewide",
                "gen",
                False,
                "DOUG JONES",
                "DEMOCRAT",
                False,
                "total",
                920478,
                2316445,
                False,
                "20210114",
                "DEMOCRAT",
            ],
            [
                2020,
                "ALABAMA",
                "AL",
                1,
                63,
                41,
                "US SENATE",
                "statewide",
                "gen",
                False,
                "TOMMY TUBERVILLE",
                "REPUBLICAN",
                False,
                "total",
                1392076,
                2316445,
                False,
                "20210114",
                "REPUBLICAN",
            ],
            # 2024 drift: GEN, TOTAL, DEMOCRATIC, MM/DD/YY, float strings, FIPS 9, CT fusion
            [
                2024,
                "CONNECTICUT",
                "CT",
                9,
                16,
                1,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "CHRISTOPHER S. MURPHY",
                "DEMOCRATIC",
                False,
                "TOTAL",
                "953646.0",
                "1708259.0",
                False,
                "11/20/25",
                "DEMOCRAT",
            ],
            [
                2024,
                "CONNECTICUT",
                "CT",
                9,
                16,
                1,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "CHRISTOPHER S. MURPHY",
                "WORKING FAMILIES",
                False,
                "TOTAL",
                "47049.0",
                "1708259.0",
                False,
                "11/20/25",
                "OTHER",
            ],
            [
                2024,
                "CONNECTICUT",
                "CT",
                9,
                16,
                1,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "MATTHEW M. COREY",
                "REPUBLICAN",
                False,
                "TOTAL",
                "677564.0",
                "1708259.0",
                False,
                "11/20/25",
                "REPUBLICAN",
            ],
            [
                2024,
                "CONNECTICUT",
                "CT",
                9,
                16,
                1,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "UNDERVOTES",
                "",
                False,
                "TOTAL",
                "30000.0",
                "1708259.0",
                False,
                "11/20/25",
                "OTHER",
            ],
            # 2024 CA concurrent regular (special=False) and special (special=True) Senate races
            [
                2024,
                "CALIFORNIA",
                "CA",
                6,
                93,
                71,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "ADAM B. SCHIFF",
                "DEMOCRAT",
                False,
                "TOTAL",
                "9036252.0",
                "15348846.0",
                False,
                "11/20/25",
                "DEMOCRAT",
            ],
            [
                2024,
                "CALIFORNIA",
                "CA",
                6,
                93,
                71,
                "US SENATE",
                "statewide",
                "GEN",
                False,
                "STEVE GARVEY",
                "REPUBLICAN",
                False,
                "TOTAL",
                "6312594.0",
                "15348846.0",
                False,
                "11/20/25",
                "REPUBLICAN",
            ],
            [
                2024,
                "CALIFORNIA",
                "CA",
                6,
                93,
                71,
                "US SENATE",
                "statewide",
                "GEN",
                True,
                "ADAM B. SCHIFF",
                "DEMOCRAT",
                False,
                "TOTAL",
                "8837051.0",
                "15041688.0",
                True,
                "20241212",
                "DEMOCRAT",
            ],
            [
                2024,
                "CALIFORNIA",
                "CA",
                6,
                93,
                71,
                "US SENATE",
                "statewide",
                "GEN",
                True,
                "STEVE GARVEY",
                "REPUBLICAN",
                False,
                "TOTAL",
                "6204637.0",
                "15041688.0",
                True,
                "20241212",
                "REPUBLICAN",
            ],
        ]
    )

    seen_urls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        seen_urls.append(url)
        if "42MVDX" in url:
            return httpx.Response(
                200,
                json=_make_dataverse_dataset_json(
                    13887042, "1976-2024-president.csv", contentType="text/comma-separated-values"
                ),
            )
        if "PEJ5QU" in url:
            return httpx.Response(
                200,
                json=_make_dataverse_dataset_json(
                    13887039,
                    "1976-2024-senate-state.tab",
                    originalFileName="1976-2024-senate-state.csv",
                    contentType="text/tab-separated-values",
                ),
            )
        if "/datafile/13887042" in url:
            return httpx.Response(200, text=pres_csv, headers={"content-type": "text/csv"})
        if "/datafile/13887039" in url:
            assert "format=original" in url
            return httpx.Response(200, text=senate_csv, headers={"content-type": "text/csv"})
        return httpx.Response(404)

    out = turnout_medsl_state.run_medsl_state(
        tmp_path,
        transport=httpx.MockTransport(_handler),
        sleep_seconds=0.0,
    )
    assert len(seen_urls) == 4
    assert any("13887039?format=original" in u for u in seen_urls)

    for key in ("candidates_parquet", "summary_parquet"):
        receipt = verify_parquet_receipt(out[key])
        assert receipt["tier"] == "A"
        assert receipt["entity_grain"] == "voter_aggregate"

    cands = pd.read_parquet(out["candidates_parquet"])
    summ = pd.read_parquet(out["summary_parquet"])

    # Case & dtype normalization checks
    assert set(cands["stage"].unique().tolist()) == {"GEN"}
    assert set(cands["mode"].unique().tolist()) == {"TOTAL"}
    assert "DEMOCRATIC" not in set(cands["party_detailed"].dropna().unique().tolist())
    assert "DEMOCRATIC" not in set(cands["party_simplified"].dropna().unique().tolist())
    assert cands["candidatevotes"].dtype == pd.ArrowDtype(pa.int64())
    assert cands["totalvotes"].dtype == pd.ArrowDtype(pa.int64())
    # All state_fips zero-padded to exact length 2
    assert set(cands["state_fips"].str.len().unique().tolist()) == {2}
    assert set(cands[cands["State_Abbr"] == "AL"]["state_fips"].tolist()) == {"01"}
    assert set(cands[cands["State_Abbr"] == "CT"]["state_fips"].tolist()) == {"09"}
    assert set(cands[cands["State_Abbr"] == "CA"]["state_fips"].tolist()) == {"06"}
    # Version dates normalized across YYYYMMDD, YYYY-MM-DD, MM/DD/YY
    assert set(cands["version_date"].unique().tolist()) == {
        "2021-01-13",
        "2021-01-14",
        "2024-12-12",
        "2025-11-20",
    }

    # HI 2024 presidential residual-vote accounting (residuals excluded from other_votes!)
    hi24 = summ[
        (summ["Year"] == 2024) & (summ["State_Abbr"] == "HI") & (summ["office"] == "US PRESIDENT")
    ].iloc[0]
    assert int(hi24["total_votes"]) == 522_236
    assert int(hi24["other_votes"]) == 9_996  # NOT polluted by UNDERVOTES/OVERVOTES!
    assert int(hi24["undervotes"]) == 5_010
    assert int(hi24["overvotes"]) == 525
    assert int(hi24["residual_votes"]) == 5_535
    assert hi24["residual_vote_rate"] == pytest.approx(5_535 / 522_236)
    assert bool(hi24["has_reported_residual"]) is True

    # DC 2024 edge case: totalvotes excludes residuals -> denom = cand_sum + residual_votes
    dc24 = summ[
        (summ["Year"] == 2024) & (summ["State_Abbr"] == "DC") & (summ["office"] == "US PRESIDENT")
    ].iloc[0]
    assert int(dc24["residual_votes"]) == 2_535
    assert dc24["residual_vote_rate"] == pytest.approx(2_535 / (315_261 + 2_535))

    # CT 2024 Senate fusion candidate votes combined for top_candidate_votes
    ct24 = summ[
        (summ["Year"] == 2024) & (summ["State_Abbr"] == "CT") & (summ["office"] == "US SENATE")
    ].iloc[0]
    assert ct24["top_candidate"] == "CHRISTOPHER S. MURPHY"
    assert int(ct24["top_candidate_votes"]) == 953_646 + 47_049
    assert int(ct24["undervotes"]) == 30_000
    assert pd.isna(ct24["overvotes"])
    assert ct24["residual_vote_rate"] == pytest.approx(30_000 / 1_708_259)

    # CA 2024 keeps regular (special=False) and special (special=True) as separate summary rows
    ca24_sen = summ[
        (summ["Year"] == 2024) & (summ["State_Abbr"] == "CA") & (summ["office"] == "US SENATE")
    ]
    assert len(ca24_sen) == 2
    assert set(ca24_sen["special"].tolist()) == {False, True}

    # Offline rerun makes zero HTTP requests
    out_off = turnout_medsl_state.run_medsl_state(tmp_path, offline=True, sleep_seconds=0.0)
    assert out_off["summary_parquet"] == out["summary_parquet"]
    assert len(seen_urls) == 4

    # Fractional vote string rejected fail-closed
    bad_csv = tmp_path / "bad_frac.csv"
    bad_csv.write_text(
        _csv_text(
            [
                [
                    "year",
                    "state",
                    "state_po",
                    "state_fips",
                    "office",
                    "stage",
                    "special",
                    "candidate",
                    "party_detailed",
                    "writein",
                    "mode",
                    "candidatevotes",
                    "totalvotes",
                    "version",
                    "party_simplified",
                ],
                [
                    2024,
                    "ALABAMA",
                    "AL",
                    1,
                    "US SENATE",
                    "GEN",
                    False,
                    "TEST",
                    "DEMOCRAT",
                    False,
                    "TOTAL",
                    "12.5",
                    "100.0",
                    "11/20/25",
                    "DEMOCRAT",
                ],
            ]
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Non-integer numeric value"):
        turnout_medsl_state.clean_medsl_state(senate_path=bad_csv)

    # Dataverse throttle guard rejects HTTP 206 XHTML and paces live requests
    t206 = httpx.MockTransport(
        lambda _req: httpx.Response(
            206,
            text=XHTML_THROTTLE_BODY,
            headers={"content-type": "application/xhtml+xml"},
        )
    )
    with pytest.raises(ValueError, match="HTTP 206"):
        turnout_medsl_state.download_medsl_state(
            tmp_path / "throttled",
            transport=t206,
            sleep_seconds=0.0,
            dois={"senate": turnout_medsl_state.MEDSL_SENATE_STATE_DOI},
        )

    sleeps: list[float] = []
    monkeypatch.setattr(turnout_medsl_state.time, "sleep", lambda s: sleeps.append(s))
    turnout_medsl_state.download_medsl_state(
        tmp_path / "paced",
        transport=httpx.MockTransport(_handler),
        sleep_seconds=1.5,
        dois={"senate": turnout_medsl_state.MEDSL_SENATE_STATE_DOI},
    )
    assert len(sleeps) == 1
    assert sleeps[0] > 1.0
