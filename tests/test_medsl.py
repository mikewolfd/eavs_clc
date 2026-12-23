"""Offline unit/integration tests (+ opt-in network test) for the MIT MEDSL connector."""

from __future__ import annotations

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import warnings

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    RAW_DATA_DIR,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.geo_bridge import build_geo_bridge
from medsl import config as medsl_config
from medsl.clean import (
    NON_CANDIDATE_LABELS,
    _clean_medsl_frame,
    clean_medsl_countypres,
    join_medsl_to_eavs,
    normalize_medsl_join_fips,
    run_medsl_clean,
    summarize_eavs_medsl_coverage,
)
from medsl.clean import (
    main as medsl_cli_main,
)
from medsl.download import (
    DEFAULT_GUESTBOOK_PAYLOAD,
    MANIFEST_PATH,
    download_medsl_countypres,
    load_manifest,
)
from medsl.download import (
    main as medsl_download_main,
)

_TSV_HEADER = (
    "state\tcounty_name\tyear\tstate_po\tcounty_fips\toffice\t"
    "candidate\tparty\tcandidatevotes\ttotalvotes\tversion\tmode"
)


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _r(
    state_po: str,
    county: str,
    year: int,
    fips: str | None,
    candidate: str,
    party: str | None,
    votes: object,
    total: int,
    mode: str | None = "TOTAL",
) -> tuple[object, ...]:
    return (
        state_po,
        county,
        year,
        state_po,
        fips,
        "US PRESIDENT",
        candidate,
        party,
        votes,
        total,
        20260225,
        mode,
    )


def _write_tsv(path: Path, rows: list[tuple[object, ...]]) -> Path:
    lines = [_TSV_HEADER]
    for row in rows:
        lines.append("\t".join("" if val is None else str(val) for val in row))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _write_test_manifest(path: Path, payload: bytes, *, version: str = "20260225") -> Path:
    manifest = {
        "dataset": "medsl_countypres_2000_2024",
        "doi": "doi:10.7910/DVN/VOQCHQ",
        "version": version,
        "file_id": 13573089,
        "filename": "countypres_2000-2024.tab",
        "datafile_url": "https://dataverse.example.test/api/access/datafile/13573089",
        "size_bytes": len(payload),
        "sha256sum": _sha256(payload),
        "md5_tab": "00000000000000000000000000000000",
    }
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_pinned_manifest_integrity() -> None:
    manifest = load_manifest(MANIFEST_PATH)
    assert manifest["dataset"] == "medsl_countypres_2000_2024"
    assert manifest["doi"] == "doi:10.7910/DVN/VOQCHQ"
    assert manifest["version"] == "20260225"
    assert manifest["file_id"] == 13573089
    assert manifest["filename"] == "countypres_2000-2024.tab"
    assert manifest["datafile_url"] == "https://dataverse.harvard.edu/api/access/datafile/13573089"
    assert manifest["size_bytes"] == 9845506
    assert (
        manifest["sha256sum"] == "aac3d9acf9c5b1bd152a3e9b331f4f18dedfac5907cd617886d4f43308d927d1"
    )
    assert {"TOTAL VOTES CAST", "UNDERVOTES", "OVERVOTES", "SPOILED"}.issubset(NON_CANDIDATE_LABELS)


def test_download_2step_post_signed_url_and_local_cache_skip_post(tmp_path: Path) -> None:
    row_line = "\t".join(
        [
            "ALABAMA",
            "AUTAUGA",
            "2024",
            "AL",
            "1001",
            "US PRESIDENT",
            "A",
            "DEMOCRAT",
            "10",
            "20",
            "20260225",
            "TOTAL",
        ]
    )
    payload = f"{_TSV_HEADER}\n{row_line}\n".encode("utf-8")
    manifest_path = _write_test_manifest(tmp_path / "manifest.json", payload)
    seen_requests: list[tuple[str, str, str]] = []
    signed_url = "https://dataverse.example.test/api/v1/access/datafile/13573089?token=signed123"

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append((request.method, str(request.url), request.headers["user-agent"]))
        if request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            assert body == DEFAULT_GUESTBOOK_PAYLOAD
            return httpx.Response(200, json={"status": "OK", "data": {"signedUrl": signed_url}})
        if request.method == "GET" and str(request.url) == signed_url:
            return httpx.Response(200, content=payload)
        return httpx.Response(400, text="Unexpected request")

    dest = download_medsl_countypres(
        raw_dir=tmp_path / "raw",
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )

    assert dest == tmp_path / "raw" / "20260225" / "countypres_2000-2024.tab"
    assert dest.read_bytes() == payload
    assert not list((tmp_path / "raw").rglob("*.tmp"))
    assert len(seen_requests) == 2
    assert seen_requests[0][0] == "POST"
    assert seen_requests[1] == ("GET", signed_url, DEFAULT_USER_AGENT)
    assert all(ua == DEFAULT_USER_AGENT for _, _, ua in seen_requests)

    # Second run verifies local SHA-256 with ZERO network requests (skips POST & GET).
    def fail_if_called(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Expected 0 network calls on cache hit, got {request.method}")

    cached = download_medsl_countypres(
        raw_dir=tmp_path / "raw",
        manifest_path=manifest_path,
        transport=httpx.MockTransport(fail_if_called),
    )
    assert cached == dest

    # Corrupted cached file fails closed locally without making network requests.
    dest.write_bytes(b"corrupted-medsl-bytes")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_medsl_countypres(
            raw_dir=tmp_path / "raw",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(fail_if_called),
        )


def test_download_fail_closed_sha_host_scheme_and_interrupt(tmp_path: Path) -> None:
    expected_payload = b"valid-medsl-tab-payload"
    manifest_path = _write_test_manifest(tmp_path / "manifest.json", expected_payload)
    signed_url = "https://dataverse.example.test/signed/13573089"

    # 1. SHA-256 mismatch cleans up .tmp and fails closed.
    def bad_sha_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"data": {"signedUrl": signed_url}})
        return httpx.Response(200, content=b"tampered-payload")

    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_medsl_countypres(
            raw_dir=tmp_path / "raw_bad_sha",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(bad_sha_handler),
        )
    assert not (tmp_path / "raw_bad_sha" / "20260225" / "countypres_2000-2024.tab").exists()
    assert not list((tmp_path / "raw_bad_sha").rglob("*.tmp"))

    # 2. Missing data.signedUrl fails closed.
    with pytest.raises(ValueError, match="signedUrl"):
        download_medsl_countypres(
            raw_dir=tmp_path / "raw_no_signed",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"status": "OK"})),
        )

    # 3. Non-HTTPS or cross-host signedUrl fails closed before streaming GET.
    for bad_url in (
        "http://dataverse.example.test/signed/13573089",
        "https://evil.example.test/signed/13573089",
    ):
        with pytest.raises(ValueError, match="HTTPS/host check"):
            download_medsl_countypres(
                raw_dir=tmp_path / "raw_bad_url",
                manifest_path=manifest_path,
                transport=httpx.MockTransport(
                    lambda _, u=bad_url: httpx.Response(200, json={"data": {"signedUrl": u}})
                ),
            )

    # 4. HTTP 400 on POST fails closed.
    with pytest.raises(httpx.HTTPStatusError):
        download_medsl_countypres(
            raw_dir=tmp_path / "raw_400",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(400, text="guestbookID 458")),
        )

    # 5. Mid-stream KeyboardInterrupt cleans up .tmp via BaseException handler.
    class _InterruptStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b"partial-medsl-chunk"
            raise KeyboardInterrupt

    def interrupt_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"data": {"signedUrl": signed_url}})
        return httpx.Response(200, stream=_InterruptStream())

    with pytest.raises(KeyboardInterrupt):
        download_medsl_countypres(
            raw_dir=tmp_path / "raw_interrupt",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(interrupt_handler),
        )
    assert not (tmp_path / "raw_interrupt" / "20260225" / "countypres_2000-2024.tab").exists()
    assert not list((tmp_path / "raw_interrupt").rglob("*.tmp"))


def test_clean_filters_synthetic_rows_and_collapses_modes_correctly(tmp_path: Path) -> None:
    rows = [
        # SC 2024: has BOTH split modes + TOTAL AND synthetic TOTAL VOTES CAST.
        _r("SC", "ABBEVILLE", 2024, "45001", "KAMALA D HARRIS", "DEMOCRAT", 200, 1000, "ABSENTEE"),
        _r("SC", "ABBEVILLE", 2024, "45001", "DONALD J TRUMP", "REPUBLICAN", 300, 1000, "ABSENTEE"),
        _r("SC", "ABBEVILLE", 2024, "45001", "KAMALA D HARRIS", "DEMOCRAT", 400, 1000, "TOTAL"),
        _r("SC", "ABBEVILLE", 2024, "45001", "DONALD J TRUMP", "REPUBLICAN", 580, 1000, "TOTAL"),
        _r("SC", "ABBEVILLE", 2024, "45001", "OTHER", "OTHER", 20, 1000, "TOTAL"),
        _r("SC", "ABBEVILLE", 2024, "45001", "TOTAL VOTES CAST", None, 1000, 1000, "TOTAL"),
        # WV 2024: mode=NaN + synthetic TOTAL VOTES CAST (no 2x doubling).
        _r("WV", "KANAWHA", 2024, "54039", "DONALD J TRUMP", "REPUBLICAN", 45000, 75000, None),
        _r("WV", "KANAWHA", 2024, "54039", "KAMALA D HARRIS", "DEMOCRAT", 29000, 75000, None),
        _r("WV", "KANAWHA", 2024, "54039", "OTHER", "OTHER", 1000, 75000, None),
        _r("WV", "KANAWHA", 2024, "54039", "TOTAL VOTES CAST", None, 75000, 75000, None),
        # DC 2024: OVERVOTES and UNDERVOTES tagged party=OTHER.
        _r("DC", "DC", 2024, "11001", "KAMALA D HARRIS", "DEMOCRAT", 294185, 325879, "TOTAL"),
        _r("DC", "DC", 2024, "11001", "DONALD J TRUMP", "REPUBLICAN", 21076, 325879, "TOTAL"),
        _r("DC", "DC", 2024, "11001", "OTHER", "OTHER", 10618, 325879, "TOTAL"),
        _r("DC", "DC", 2024, "11001", "OVERVOTES", "OTHER", 460, 325879, "TOTAL"),
        _r("DC", "DC", 2024, "11001", "UNDERVOTES", "OTHER", 2075, 325879, "TOTAL"),
        # TX 2024 hybrid: TOTAL + EARLY + mode=NaN TOTAL VOTES CAST.
        _r("TX", "ANDERSON", 2024, "48001", "TOTAL VOTES CAST", None, 19358, 19358, None),
        _r("TX", "ANDERSON", 2024, "48001", "DONALD J TRUMP", "REPUBLICAN", 11566, 19358, "EARLY"),
        _r("TX", "ANDERSON", 2024, "48001", "DONALD J TRUMP", "REPUBLICAN", 15597, 19358, "TOTAL"),
        _r("TX", "ANDERSON", 2024, "48001", "KAMALA D HARRIS", "DEMOCRAT", 3635, 19358, "TOTAL"),
        _r("TX", "ANDERSON", 2024, "48001", "CHASE OLIVER", "LIBERTARIAN", 76, 19358, "TOTAL"),
        _r("TX", "ANDERSON", 2024, "48001", "OTHER", "OTHER", 50, 19358, "TOTAL"),
        # GA 2020 split-mode-only + stray TOTAL VOTES CAST with mode=TOTAL (P2-7 regression):
        # stray non-candidate TOTAL row must NOT drop the split-mode real candidates!
        _r("GA", "FULTON", 2020, "13121", "TOTAL VOTES CAST", None, 524659, 524659, "TOTAL"),
        _r("GA", "FULTON", 2020, "13121", "JOSEPH R BIDEN JR", "DEMOCRAT", 150000, 524659, "MAIL"),
        _r("GA", "FULTON", 2020, "13121", "JOSEPH R BIDEN JR", "DEMOCRAT", 230212, 524659, "EDAY"),
        _r("GA", "FULTON", 2020, "13121", "DONALD J TRUMP", "REPUBLICAN", 40000, 524659, "MAIL"),
        _r("GA", "FULTON", 2020, "13121", "DONALD J TRUMP", "REPUBLICAN", 97247, 524659, "EDAY"),
        _r("GA", "FULTON", 2020, "13121", "JO JORGENSEN", "LIBERTARIAN", 7200, 524659, "EDAY"),
        # NC & WA 2024 mode=NaN states.
        _r("NC", "WAKE", 2024, "37183", "KAMALA D HARRIS", "DEMOCRAT", 400000, 653580, None),
        _r("NC", "WAKE", 2024, "37183", "DONALD J TRUMP", "REPUBLICAN", 233751, 653580, None),
        _r("NC", "WAKE", 2024, "37183", "OTHER", "OTHER", 19829, 653580, None),
        _r("WA", "KING", 2024, "53033", "KAMALA D HARRIS", "DEMOCRAT", 800000, 1100000, None),
        _r("WA", "KING", 2024, "53033", "DONALD J TRUMP", "REPUBLICAN", 280000, 1100000, None),
        _r("WA", "KING", 2024, "53033", "OTHER", "OTHER", 20000, 1100000, None),
        # NM 2024 minor candidate with NA candidatevotes.
        _r("NM", "DE BACA", 2024, "35011", "DONALD J TRUMP", "REPUBLICAN", 650, 867, "TOTAL"),
        _r("NM", "DE BACA", 2024, "35011", "KAMALA D HARRIS", "DEMOCRAT", 200, 867, "TOTAL"),
        _r("NM", "DE BACA", 2024, "35011", "CHASE OLIVER", "LIBERTARIAN", "NA", 867, "TOTAL"),
        _r("NM", "DE BACA", 2024, "35011", "OTHER", "OTHER", 17, 867, "TOTAL"),
    ]
    tsv = _write_tsv(tmp_path / "medsl.tab", rows)
    cleaned_raw = clean_medsl_countypres(tsv)
    # P1-5: canonical columns only, no redundant alias columns.
    for dropped in ("medsl_totalvotes", "pres_margin_votes", "pres_margin_pct"):
        assert dropped not in cleaned_raw.columns
    cleaned = cleaned_raw.set_index(["year", "medsl_join_fips"])

    sc = cleaned.loc[(2024, "45001")]
    assert sc["dem_votes"] == 400.0
    assert sc["rep_votes"] == 580.0
    assert sc["other_votes"] == 20.0
    assert sc["total_pres_votes"] == 1000.0
    assert sc["top_candidate_votes"] == 580.0
    assert sc["runner_up_votes"] == 400.0
    assert sc["margin_votes"] == 180.0
    assert sc["margin_pct"] == pytest.approx(0.18)

    wv = cleaned.loc[(2024, "54039")]
    assert wv["dem_votes"] + wv["rep_votes"] + wv["other_votes"] == 75000.0
    assert wv["total_pres_votes"] == 75000.0

    dc = cleaned.loc[(2024, "11001")]
    assert dc["other_votes"] == 10618.0
    assert dc["total_pres_votes"] == 325879.0

    tx = cleaned.loc[(2024, "48001")]
    assert tx["rep_votes"] == 15597.0
    assert tx["dem_votes"] == 3635.0
    assert tx["other_votes"] == 126.0
    assert tx["total_pres_votes"] == 19358.0

    # GA 2020: split modes survived stray TOTAL VOTES CAST (mode=TOTAL).
    ga = cleaned.loc[(2020, "13121")]
    assert ga["dem_votes"] == 380212.0
    assert ga["rep_votes"] == 137247.0
    assert ga["other_votes"] == 7200.0
    assert ga["total_pres_votes"] == 524659.0
    assert ga["margin_votes"] == 242965.0

    assert cleaned.loc[(2024, "37183"), "margin_votes"] == 166249.0
    assert cleaned.loc[(2024, "53033"), "total_pres_votes"] == 1100000.0
    assert cleaned.loc[(2024, "35011"), "other_votes"] == 17.0
    assert cleaned.loc[(2024, "35011"), "margin_votes"] == 450.0


def test_total_pres_votes_recovers_ia_vt_residuals_and_excludes_other_from_ranking(
    tmp_path: Path,
) -> None:
    """P0-2 & P1-4 regression: IA/VT candidate-sum residuals + 2016 DC combined OTHER."""
    rows = [
        # IA 2024 (Adair 19001): raw totalvotes (4104) includes 22 UNDERVOTES + 2 OVERVOTES.
        _r("IA", "ADAIR", 2024, "19001", "DONALD J TRUMP", "REPUBLICAN", 2916, 4104),
        _r("IA", "ADAIR", 2024, "19001", "KAMALA D HARRIS", "DEMOCRAT", 1086, 4104),
        _r("IA", "ADAIR", 2024, "19001", "CHASE OLIVER", "LIBERTARIAN", 20, 4104),
        _r("IA", "ADAIR", 2024, "19001", "OTHER", "OTHER", 58, 4104),
        _r("IA", "ADAIR", 2024, "19001", "UNDERVOTES", "OTHER", 22, 4104),
        _r("IA", "ADAIR", 2024, "19001", "OVERVOTES", "OTHER", 2, 4104),
        # VT 2024 (Addison 50001): raw totalvotes (22832) includes 19 SPOILED + 206 UNDERVOTES.
        _r("VT", "ADDISON", 2024, "50001", "KAMALA D HARRIS", "DEMOCRAT", 14500, 22832),
        _r("VT", "ADDISON", 2024, "50001", "DONALD J TRUMP", "REPUBLICAN", 7500, 22832),
        _r("VT", "ADDISON", 2024, "50001", "OTHER", "OTHER", 607, 22832),
        _r("VT", "ADDISON", 2024, "50001", "SPOILED", None, 19, 22832),
        _r("VT", "ADDISON", 2024, "50001", "UNDERVOTES", None, 206, 22832),
        # 2016 DC: combined OTHER (15,715) > Donald Trump (12,723) — OTHER must NOT be runner-up!
        _r("DC", "DC", 2016, "11001", "HILLARY CLINTON", "DEMOCRAT", 282830, 311268),
        _r("DC", "DC", 2016, "11001", "DONALD TRUMP", "REPUBLICAN", 12723, 311268),
        _r("DC", "DC", 2016, "11001", "OTHER", "OTHER", 15715, 311268),
        # Null candidatevotes fallback: falls back to raw totalvotes cleanly.
        _r("WY", "ALBANY", 2024, "56001", "DONALD J TRUMP", "REPUBLICAN", "NA", 500, None),
        _r("WY", "ALBANY", 2024, "56001", "KAMALA D HARRIS", "DEMOCRAT", "NA", 500, None),
    ]
    medsl = clean_medsl_countypres(_write_tsv(tmp_path / "p0_p1.tab", rows))
    by_key = medsl.set_index(["year", "medsl_join_fips"])

    # P0-2: IA & VT total_pres_votes excludes OVERVOTES/UNDERVOTES/SPOILED.
    ia = by_key.loc[(2024, "19001")]
    assert ia["total_pres_votes"] == 4080.0
    assert ia["margin_votes"] == 1830.0
    assert ia["margin_pct"] == pytest.approx(1830.0 / 4080.0)

    vt = by_key.loc[(2024, "50000")]
    assert vt["county_name"] == "VERMONT"
    assert vt["total_pres_votes"] == 22607.0
    assert vt["other_votes"] == 607.0

    # P1-4: 2016 DC runner_up_votes is Donald Trump (12,723), NOT combined OTHER (15,715).
    dc16 = by_key.loc[(2016, "11001")]
    assert dc16["other_votes"] == 15715.0
    assert dc16["total_pres_votes"] == 311268.0
    assert dc16["top_candidate_votes"] == 282830.0
    assert dc16["runner_up_votes"] == 12723.0
    assert dc16["margin_votes"] == 270107.0

    # All-null candidatevotes falls back to raw totalvotes (500.0).
    assert by_key.loc[(2024, "56001"), "total_pres_votes"] == 500.0

    # Joining IA & VT (rolled up to statewide 50000) to EAVS recovers true non-zero residuals.
    ts = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["IA", "VT"],
            "FIPSCode": ["1900100000", "5000100000"],
            "Jurisdiction_Name": ["ADAIR COUNTY", "ADDISON COUNTY"],
            "turnout_tot": [4104, 22832],
            "regist_tot": [5500, 29000],
            "mail_ret": [500, 10000],
            "mail_rej_tot": [5, 20],
            "prov_rej": [2, 1],
            "prov_tot": [10, 5],
        }
    )
    joined = join_medsl_to_eavs(medsl, ts, years=(2024,)).set_index("medsl_join_fips")
    assert joined.loc["19001", "residual_vote_count"] == pytest.approx(24.0)
    assert joined.loc["19001", "residual_vote_rate"] == pytest.approx(24.0 / 4104.0)
    assert joined.loc["50000", "residual_vote_count"] == pytest.approx(225.0)
    assert joined.loc["50000", "residual_vote_rate"] == pytest.approx(225.0 / 22832.0)


def test_fips_aliases_mo_kc_sd_ak_vt_wi_rollup_and_ri_null_fips(tmp_path: Path) -> None:
    norm = normalize_medsl_join_fips(
        pd.Series(
            [
                "1001",
                "9001.0",
                "2938000",
                "36000",
                "29095",
                "46113",
                "2001",
                "2099",
                "50003",
                "50007",
                "55025",
                "55079",
                None,
            ]
        ),
        pd.Series(["AL", "CT", "MO", "MO", "MO", "SD", "AK", "AK", "VT", "VT", "WI", "WI", "RI"]),
    )
    assert norm.iloc[:12].tolist() == [
        "01001",
        "09001",
        "29380",
        "29380",
        "29095",
        "46102",
        "02000",
        "02000",
        "50000",
        "50000",
        "55000",
        "55000",
    ]
    assert pd.isna(norm.iloc[12])

    rows = [
        # MO KC 2020 (2938000) & 2024 (36000) + Jackson County 2024 (29095)
        _r("MO", "KANSAS CITY", 2020, "2938000", "JOSEPH R BIDEN JR", "DEMOCRAT", 100000, 136645),
        _r("MO", "KANSAS CITY", 2020, "2938000", "DONALD J TRUMP", "REPUBLICAN", 34000, 136645),
        _r("MO", "KANSAS CITY", 2024, "36000", "KAMALA D HARRIS", "DEMOCRAT", 95000, 124288),
        _r("MO", "KANSAS CITY", 2024, "36000", "DONALD J TRUMP", "REPUBLICAN", 25565, 124288),
        _r("MO", "JACKSON", 2024, "29095", "DONALD J TRUMP", "REPUBLICAN", 99000, 193729),
        _r("MO", "JACKSON", 2024, "29095", "KAMALA D HARRIS", "DEMOCRAT", 90981, 193729),
        # SD 2024 legacy 46113 -> 46102
        _r("SD", "OGLALA LAKOTA", 2024, "46113", "KAMALA D HARRIS", "DEMOCRAT", 2600, 3062),
        _r("SD", "OGLALA LAKOTA", 2024, "46113", "DONALD J TRUMP", "REPUBLICAN", 439, 3062),
        # AK 2024: 3 districts with flipped district winners -> 1 statewide "02000" row.
        _r("AK", "DISTRICT 01", 2024, "2001", "DONALD J TRUMP", "REPUBLICAN", 5000, 8500),
        _r("AK", "DISTRICT 01", 2024, "2001", "KAMALA D HARRIS", "DEMOCRAT", 3400, 8500),
        _r("AK", "DISTRICT 01", 2024, "2001", "OTHER", "OTHER", 100, 8500),
        _r("AK", "DISTRICT 02", 2024, "2002", "KAMALA D HARRIS", "DEMOCRAT", 4600, 9500),
        _r("AK", "DISTRICT 02", 2024, "2002", "DONALD J TRUMP", "REPUBLICAN", 4500, 9500),
        _r("AK", "DISTRICT 02", 2024, "2002", "OTHER", "OTHER", 400, 9500),
        _r("AK", "DISTRICT 99", 2024, "2099", "KAMALA D HARRIS", "DEMOCRAT", 200, 350),
        _r("AK", "DISTRICT 99", 2024, "2099", "DONALD J TRUMP", "REPUBLICAN", 150, 350),
        # VT 2024: multiple counties roll up cleanly to statewide "50000" (mitigates EAC S* shift).
        _r("VT", "BENNINGTON", 2024, "50003", "KAMALA D HARRIS", "DEMOCRAT", 12000, 20710),
        _r("VT", "BENNINGTON", 2024, "50003", "DONALD J TRUMP", "REPUBLICAN", 8200, 20710),
        _r("VT", "BENNINGTON", 2024, "50003", "OTHER", "OTHER", 510, 20710),
        _r("VT", "CHITTENDEN", 2024, "50007", "KAMALA D HARRIS", "DEMOCRAT", 70000, 97329),
        _r("VT", "CHITTENDEN", 2024, "50007", "DONALD J TRUMP", "REPUBLICAN", 25000, 97329),
        _r("VT", "CHITTENDEN", 2024, "50007", "OTHER", "OTHER", 2329, 97329),
        # WI 2024 (P0-1): multiple counties with mode=NaN + TOTAL VOTES CAST -> statewide "55000".
        _r("WI", "DANE", 2024, "55025", "KAMALA D HARRIS", "DEMOCRAT", 250000, 350000, None),
        _r("WI", "DANE", 2024, "55025", "DONALD J TRUMP", "REPUBLICAN", 95000, 350000, None),
        _r("WI", "DANE", 2024, "55025", "OTHER", "OTHER", 5000, 350000, None),
        _r("WI", "DANE", 2024, "55025", "TOTAL VOTES CAST", None, 350000, 350000, None),
        _r("WI", "WAUKESHA", 2024, "55133", "DONALD J TRUMP", "REPUBLICAN", 180000, 260000, None),
        _r("WI", "WAUKESHA", 2024, "55133", "KAMALA D HARRIS", "DEMOCRAT", 78000, 260000, None),
        _r("WI", "WAUKESHA", 2024, "55133", "OTHER", "OTHER", 2000, 260000, None),
        _r("WI", "WAUKESHA", 2024, "55133", "TOTAL VOTES CAST", None, 260000, 260000, None),
        # RI 2020 FEDERAL PRECINCT with null county_fips -> excluded from county join table.
        _r("RI", "FEDERAL PRECINCT", 2020, None, "JOSEPH R BIDEN JR", "DEMOCRAT", 1200, 1374),
        _r("RI", "FEDERAL PRECINCT", 2020, None, "DONALD J TRUMP", "REPUBLICAN", 174, 1374),
    ]
    cleaned = clean_medsl_countypres(_write_tsv(tmp_path / "aliases.tab", rows)).set_index(
        ["year", "medsl_join_fips"]
    )

    assert (2020, "29380") in cleaned.index
    assert (2024, "29380") in cleaned.index
    assert (2024, "29095") in cleaned.index
    assert (2024, "46102") in cleaned.index
    assert "RI" not in set(cleaned["state_po"].tolist())

    # AK statewide rollup sums all 3 districts and computes statewide top1/top2.
    ak = cleaned.loc[(2024, "02000")]
    assert ak["medsl_unit_count"] == 3
    assert ak["county_name"] == "ALASKA"
    assert ak["total_pres_votes"] == 18350.0
    assert ak["top_candidate_votes"] == 9650.0
    assert ak["runner_up_votes"] == 8200.0
    assert ak["margin_votes"] == 1450.0

    # VT statewide rollup combines counties under 50000 ("VERMONT") with zero county rows.
    assert (2024, "50003") not in cleaned.index
    assert (2024, "50007") not in cleaned.index
    vt = cleaned.loc[(2024, "50000")]
    assert vt["medsl_unit_count"] == 2
    assert vt["county_name"] == "VERMONT"
    assert vt["dem_votes"] == 82000.0
    assert vt["rep_votes"] == 33200.0
    assert vt["other_votes"] == 2839.0
    assert vt["total_pres_votes"] == 118039.0
    assert vt["margin_votes"] == 48800.0

    # WI statewide rollup combines both counties without TOTAL VOTES CAST doubling.
    wi = cleaned.loc[(2024, "55000")]
    assert wi["medsl_unit_count"] == 2
    assert wi["county_name"] == "WISCONSIN"
    assert wi["dem_votes"] == 328000.0
    assert wi["rep_votes"] == 275000.0
    assert wi["other_votes"] == 7000.0
    assert wi["total_pres_votes"] == 610000.0
    assert wi["margin_votes"] == 53000.0


def test_active_constituent_rejection_completeness_gate_knox_il_and_inactive_me(
    tmp_path: Path,
) -> None:
    """P1-3 regression: Knox County IL missing Galesburg mail_rej vs inactive ME township."""
    medsl_rows = [
        _r("IL", "KNOX", 2024, "17095", "DONALD J TRUMP", "REPUBLICAN", 12000, 22200),
        _r("IL", "KNOX", 2024, "17095", "KAMALA D HARRIS", "DEMOCRAT", 10200, 22200),
        _r("ME", "HANCOCK", 2024, "23009", "KAMALA D HARRIS", "DEMOCRAT", 3000, 4950),
        _r("ME", "HANCOCK", 2024, "23009", "DONALD J TRUMP", "REPUBLICAN", 1950, 4950),
    ]
    medsl = clean_medsl_countypres(_write_tsv(tmp_path / "gate.tab", medsl_rows), years=(2024,))

    ts = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024, 2024],
            "State_Abbr": ["IL", "IL", "ME", "ME"],
            "FIPSCode": ["1709500000", "1728326000", "2300908780", "2300999999"],
            "Jurisdiction_Name": [
                "KNOX COUNTY",
                "GALESBURG CITY",
                "BUCKSPORT",
                "INACTIVE UNORG TWP",
            ],
            "turnout_tot": [12000, 10472, 5000, -88],
            "regist_tot": [16000, 14000, 6200, -88],
            "mail_ret": [1200, 2000, 1000, -88],
            # Galesburg City is active (turnout > 0) with missing (-99) mail_rej_tot!
            "mail_rej_tot": [10, -99, 18, -88],
            "prov_rej": [3, 4, -88, -88],
            "prov_tot": [20, 30, -88, -88],
        }
    )
    joined = join_medsl_to_eavs(medsl, ts, years=(2024,)).set_index("medsl_join_fips")

    # Knox IL (17095): active Galesburg City missing mail_rej_tot gates county mail_rej_tot to NA.
    knox = joined.loc["17095"]
    assert knox["eavs_jurisdiction_count"] == 2
    assert knox["turnout_tot"] == pytest.approx(22472.0)
    assert pd.isna(knox["mail_rej_tot"])
    assert knox["prov_rej"] == pytest.approx(7.0)
    assert bool(knox["both_rejection_modes_reported"]) is False
    assert pd.isna(knox["total_ballots_rejected"])
    assert knox["known_ballots_rejected"] == pytest.approx(7.0)
    assert pd.isna(knox["rejection_to_margin_ratio"])
    assert pd.isna(knox["material_rejection_flag"])

    # Hancock ME (23009): inactive -88 township (turnout_tot=NA) does NOT suppress mail_rej_tot.
    hancock = joined.loc["23009"]
    assert hancock["eavs_jurisdiction_count"] == 2
    assert hancock["mail_rej_tot"] == pytest.approx(18.0)
    assert pd.isna(hancock["prov_rej"])
    assert bool(hancock["both_rejection_modes_reported"]) is False
    assert hancock["known_ballots_rejected"] == pytest.approx(18.0)


def test_active_constituent_na_turnout_and_zero_turnout_rejection_gate(
    tmp_path: Path,
) -> None:
    """R4 B1: turnout_tot=NA + activity is an active constituent; turnout_tot==0 stays excluded."""
    medsl_rows = [
        # Knox IL (17095): active Galesburg has turnout_tot=-99 (NA) + regist_tot>0, missing
        # mail_rej, reported prov_rej -> gates mail_rej_tot to NA while retaining prov_rej sum.
        _r("IL", "KNOX", 2024, "17095", "DONALD J TRUMP", "REPUBLICAN", 12000, 22000),
        _r("IL", "KNOX", 2024, "17095", "KAMALA D HARRIS", "DEMOCRAT", 10000, 22000),
        # Cook IL (17031): active Chicago City has turnout_tot=-99 (NA) + positive mail/prov ->
        # retains both mail_rej_tot and prov_rej sums while gating turnout_tot to NA.
        _r("IL", "COOK", 2024, "17031", "KAMALA D HARRIS", "DEMOCRAT", 42000, 80000),
        _r("IL", "COOK", 2024, "17031", "DONALD J TRUMP", "REPUBLICAN", 38000, 80000),
        # Hancock ME (23009): explicit zero-turnout row (turnout_tot==0, regist_tot>0, rej NA) ->
        # stays excluded from active-constituent gate so sibling rejections are preserved.
        _r("ME", "HANCOCK", 2024, "23009", "KAMALA D HARRIS", "DEMOCRAT", 3000, 4950),
        _r("ME", "HANCOCK", 2024, "23009", "DONALD J TRUMP", "REPUBLICAN", 1950, 4950),
    ]
    medsl = clean_medsl_countypres(_write_tsv(tmp_path / "gate_r4.tab", medsl_rows), years=(2024,))

    ts = pd.DataFrame(
        {
            "Year": [2024] * 6,
            "State_Abbr": ["IL", "IL", "IL", "IL", "ME", "ME"],
            "FIPSCode": [
                "1709500000",
                "1728326000",
                "1703100000",
                "1714000000",
                "2300908780",
                "2300999999",
            ],
            "Jurisdiction_Name": [
                "KNOX COUNTY",
                "GALESBURG CITY",
                "COOK COUNTY",
                "CHICAGO CITY",
                "BUCKSPORT",
                "ZERO TURNOUT TWP",
            ],
            "turnout_tot": [12_000, -99, 40_000, -99, 5_000, 0],
            "regist_tot": [16_000, 14_000, 50_000, 60_000, 6_200, 50],
            "mail_ret": [1_200, 2_000, 5_000, 7_000, 1_000, -99],
            "mail_rej_tot": [10, -99, 25, 35, 18, -99],
            "prov_rej": [3, 4, 8, 12, 2, -99],
            "prov_tot": [20, 30, 50, 80, 10, -99],
        }
    )
    joined = join_medsl_to_eavs(medsl, ts, years=(2024,)).set_index("medsl_join_fips")

    # Knox IL (17095): Galesburg has turnout_tot=NA + activity & missing mail_rej_tot ->
    # county mail_rej_tot is gated to NA while complete prov_rej (3 + 4 = 7) is retained.
    knox = joined.loc["17095"]
    assert pd.isna(knox["turnout_tot"])
    assert pd.isna(knox["mail_rej_tot"])
    assert knox["prov_rej"] == pytest.approx(7.0)
    assert bool(knox["both_rejection_modes_reported"]) is False
    assert knox["known_ballots_rejected"] == pytest.approx(7.0)

    # Cook IL (17031): Chicago City has turnout_tot=NA + positive mail/prov counts ->
    # complete mail_rej_tot (60) and prov_rej (20) are retained while turnout_tot is gated NA.
    cook = joined.loc["17031"]
    assert pd.isna(cook["turnout_tot"])
    assert cook["mail_rej_tot"] == pytest.approx(60.0)
    assert cook["prov_rej"] == pytest.approx(20.0)
    assert bool(cook["both_rejection_modes_reported"]) is True
    assert cook["total_ballots_rejected"] == pytest.approx(80.0)

    # Hancock ME (23009): explicit turnout_tot==0 constituent stays excluded from active gate.
    hancock = joined.loc["23009"]
    assert hancock["turnout_tot"] == pytest.approx(5_000.0)
    assert hancock["mail_rej_tot"] == pytest.approx(18.0)
    assert hancock["prov_rej"] == pytest.approx(2.0)
    assert bool(hancock["both_rejection_modes_reported"]) is True
    assert hancock["total_ballots_rejected"] == pytest.approx(20.0)


def test_join_medsl_to_eavs_geo_rollups_wi_statewide_materiality_and_guards(tmp_path: Path) -> None:
    medsl_rows = [
        # Bucks PA 2024 (8.69x material rejection ratio)
        _r("PA", "BUCKS", 2024, "42017", "DONALD J TRUMP", "REPUBLICAN", 198722, 401028),
        _r("PA", "BUCKS", 2024, "42017", "KAMALA D HARRIS", "DEMOCRAT", 198431, 401028),
        _r("PA", "BUCKS", 2024, "42017", "OTHER", "OTHER", 3875, 401028),
        # Washoe NV 2024 (-0.22% negative residual, 1.16x material rejection ratio)
        _r("NV", "WASHOE", 2024, "32031", "KAMALA D HARRIS", "DEMOCRAT", 130071, 263734),
        _r("NV", "WASHOE", 2024, "32031", "DONALD J TRUMP", "REPUBLICAN", 127443, 263734),
        _r("NV", "WASHOE", 2024, "32031", "OTHER", "OTHER", 6220, 263734),
        # Maricopa AZ 2024 (0.45x non-material)
        _r("AZ", "MARICOPA", 2024, "4013", "DONALD J TRUMP", "REPUBLICAN", 1051531, 2061574),
        _r("AZ", "MARICOPA", 2024, "4013", "KAMALA D HARRIS", "DEMOCRAT", 980016, 2061574),
        _r("AZ", "MARICOPA", 2024, "4013", "OTHER", "OTHER", 30027, 2061574),
        # MO Kansas City (36000 -> 29380) & Jackson County (29095)
        _r("MO", "KANSAS CITY", 2024, "36000", "KAMALA D HARRIS", "DEMOCRAT", 95000, 124288),
        _r("MO", "KANSAS CITY", 2024, "36000", "DONALD J TRUMP", "REPUBLICAN", 25565, 124288),
        _r("MO", "KANSAS CITY", 2024, "36000", "OTHER", "OTHER", 3723, 124288),
        _r("MO", "JACKSON", 2024, "29095", "DONALD J TRUMP", "REPUBLICAN", 99000, 193729),
        _r("MO", "JACKSON", 2024, "29095", "KAMALA D HARRIS", "DEMOCRAT", 90981, 193729),
        _r("MO", "JACKSON", 2024, "29095", "OTHER", "OTHER", 3748, 193729),
        # IL Cook County (receives Cook County + Chicago City board rollup)
        _r("IL", "COOK", 2024, "17031", "KAMALA D HARRIS", "DEMOCRAT", 1450000, 2079239),
        _r("IL", "COOK", 2024, "17031", "DONALD J TRUMP", "REPUBLICAN", 586031, 2079239),
        _r("IL", "COOK", 2024, "17031", "OTHER", "OTHER", 43208, 2079239),
        # CT Fairfield legacy county (09001; receives CT towns via county_fips_2020)
        _r("CT", "FAIRFIELD", 2024, "9001", "KAMALA D HARRIS", "DEMOCRAT", 60000, 100000),
        _r("CT", "FAIRFIELD", 2024, "9001", "DONALD J TRUMP", "REPUBLICAN", 39000, 100000),
        _r("CT", "FAIRFIELD", 2024, "9001", "OTHER", "OTHER", 1000, 100000),
        # AK districts rolling up to 02000
        _r("AK", "DISTRICT 01", 2024, "2001", "DONALD J TRUMP", "REPUBLICAN", 10000, 15000),
        _r("AK", "DISTRICT 01", 2024, "2001", "KAMALA D HARRIS", "DEMOCRAT", 5000, 15000),
        # VT counties rolling up to statewide 50000 (mitigates EAC S*-town county FIPS shift!).
        _r("VT", "BENNINGTON", 2024, "50003", "KAMALA D HARRIS", "DEMOCRAT", 12000, 20000),
        _r("VT", "BENNINGTON", 2024, "50003", "DONALD J TRUMP", "REPUBLICAN", 8000, 20000),
        _r("VT", "CHITTENDEN", 2024, "50007", "KAMALA D HARRIS", "DEMOCRAT", 70000, 97000),
        _r("VT", "CHITTENDEN", 2024, "50007", "DONALD J TRUMP", "REPUBLICAN", 27000, 97000),
        _r("VT", "FRANKLIN", 2024, "50011", "DONALD J TRUMP", "REPUBLICAN", 15000, 27000),
        _r("VT", "FRANKLIN", 2024, "50011", "KAMALA D HARRIS", "DEMOCRAT", 12000, 27000),
        # WI counties rolling up to statewide 55000 (combines single- & multi-county MCDs!)
        _r("WI", "MILWAUKEE", 2024, "55079", "KAMALA D HARRIS", "DEMOCRAT", 8000, 12000, None),
        _r("WI", "MILWAUKEE", 2024, "55079", "DONALD J TRUMP", "REPUBLICAN", 4000, 12000, None),
        _r("WI", "OUTAGAMIE", 2024, "55087", "DONALD J TRUMP", "REPUBLICAN", 4500, 7934, None),
        _r("WI", "OUTAGAMIE", 2024, "55087", "KAMALA D HARRIS", "DEMOCRAT", 3434, 7934, None),
        # SD legacy 46113 -> 46102
        _r("SD", "OGLALA LAKOTA", 2024, "46113", "KAMALA D HARRIS", "DEMOCRAT", 2600, 3062),
        _r("SD", "OGLALA LAKOTA", 2024, "46113", "DONALD J TRUMP", "REPUBLICAN", 439, 3062),
        _r("SD", "OGLALA LAKOTA", 2024, "46113", "OTHER", "OTHER", 23, 3062),
        # Edge case 1: exact tie (margin_votes == 0) -> rejection_to_margin_ratio must be NA.
        _r("AL", "AUTAUGA", 2024, "1001", "DONALD J TRUMP", "REPUBLICAN", 500, 1000),
        _r("AL", "AUTAUGA", 2024, "1001", "KAMALA D HARRIS", "DEMOCRAT", 500, 1000),
        # Edge case 2: zero turnout & missing prov_rej (-88 sentinel) -> clean NA guards.
        _r("ME", "HANCOCK", 2024, "23009", "KAMALA D HARRIS", "DEMOCRAT", 600, 1000),
        _r("ME", "HANCOCK", 2024, "23009", "DONALD J TRUMP", "REPUBLICAN", 400, 1000),
    ]
    medsl_tsv = _write_tsv(tmp_path / "medsl_join.tab", medsl_rows)
    medsl_df = clean_medsl_countypres(medsl_tsv, years=(2024,))

    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 18,
            "State_Abbr": [
                "PA",
                "NV",
                "AZ",
                "MO",
                "MO",
                "IL",
                "IL",
                "CT",
                "CT",
                "AK",
                "SD",
                "AL",
                "ME",
                "WI",
                "WI",
                "VT",
                "VT",
                "VT",
            ],
            "FIPSCode": [
                "4201700000",
                "3203100000",
                "0401300000",
                "2938000000",
                "2909500000",
                "1703100000",
                "1714000000",
                "0900108070",
                "0900173070",
                "0200000000",
                "4610200000",
                "0100100000",
                "2300908780",
                "53000",
                "02375",
                "5000362875",
                "5000764300",
                "5001161750",
            ],
            "Jurisdiction_Name": [
                "BUCKS COUNTY",
                "WASHOE COUNTY",
                "MARICOPA COUNTY",
                "KANSAS CITY CITY",
                "JACKSON COUNTY",
                "COOK COUNTY",
                "CHICAGO CITY",
                "BRIDGEPORT TOWN",
                "STAMFORD TOWN",
                "ALASKA",
                "OGLALA LAKOTA COUNTY",
                "AUTAUGA COUNTY",
                "BUCKSPORT",
                "MILWAUKEE CITY - MILWAUKEE COUNTY",
                "APPLETON CITY - MULTIPLE COUNTIES",
                "SANDGATE",
                "SHELBURNE",
                "ST. ALBANS TOWN",
            ],
            "turnout_tot": [
                403746,
                263154,
                2078460,
                125942,
                196230,
                1100000,
                1031337,
                42000,
                60000,
                15200,
                3037,
                1050,
                0,
                15000,
                5000,
                25000,
                86000,
                30000,
            ],
            "regist_tot": [
                500000,
                350000,
                2600000,
                200000,
                250000,
                1600000,
                1500000,
                70000,
                80000,
                25000,
                5000,
                1500,
                1200,
                20000,
                7000,
                32000,
                105000,
                38000,
            ],
            "mail_ret": [
                100000,
                120000,
                1500000,
                20000,
                30000,
                300000,
                250000,
                10000,
                12000,
                3000,
                300,
                100,
                50,
                1500,
                500,
                10000,
                40000,
                12000,
            ],
            "mail_rej_tot": [
                1337,
                2041,
                9992,
                75,
                303,
                2000,
                1603,
                100,
                120,
                40,
                3,
                25,
                15,
                20,
                10,
                50,
                120,
                30,
            ],
            "prov_rej": [
                1192,
                1006,
                22428,
                272,
                71,
                1500,
                1311,
                5,
                10,
                10,
                22,
                15,
                -88,
                6,
                5,
                2,
                5,
                1,
            ],
            "prov_tot": [
                5000,
                4000,
                80000,
                900,
                500,
                10000,
                8000,
                100,
                200,
                300,
                50,
                40,
                -88,
                40,
                20,
                10,
                20,
                5,
            ],
        }
    )

    bridge = build_geo_bridge(ts_df, out_path=None)
    kc_bridge = bridge[bridge["Jurisdiction_Name"] == "KANSAS CITY CITY"].iloc[0]
    assert kc_bridge["canonical_geo_id"] == "2938000000"
    assert kc_bridge["geo_resolution"] == "municipal_board"
    assert kc_bridge["county_fips_2020"] == "29095"

    row_id_lookup = bridge.set_index("Jurisdiction_Name")["eavs_row_id"]
    ts_with_id = ts_df.assign(eavs_row_id=ts_df["Jurisdiction_Name"].map(row_id_lookup).to_numpy())

    out_pq = tmp_path / "enriched" / "eavs_medsl_presidential.parquet"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        joined = join_medsl_to_eavs(medsl_df, ts_with_id, bridge, years=(2024,), out_path=out_pq)
    assert not [w for w in caught if issubclass(w.category, (RuntimeWarning, FutureWarning))]

    # P1-5: canonical columns only, no redundant aliases.
    for dropped in ("medsl_totalvotes", "pres_margin_votes", "pres_margin_pct", "residual_votes"):
        assert dropped not in joined.columns

    # Verify 4-tuple fallback (ts_df without eavs_row_id) yields identical results.
    joined_fallback = join_medsl_to_eavs(medsl_df, ts_df, bridge, years=(2024,))
    pd.testing.assert_frame_equal(joined, joined_fallback)

    # Verify Parquet compression, sorting, and round-trip.
    assert out_pq.exists()
    pf = pq.ParquetFile(out_pq)
    assert pf.metadata.num_row_groups == 1
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    roundtrip = pd.read_parquet(out_pq)
    sorted_keys = roundtrip.sort_values(["Year", "State_Abbr", "medsl_join_fips"]).reset_index(
        drop=True
    )[["Year", "State_Abbr", "medsl_join_fips"]]
    assert roundtrip[["Year", "State_Abbr", "medsl_join_fips"]].equals(sorted_keys)

    by_fips = joined.set_index("medsl_join_fips")

    # Bucks PA: 2529 / 291 = 8.69072... -> material!
    bucks = by_fips.loc["42017"]
    assert bucks["residual_vote_count"] == pytest.approx(2718.0)
    assert bucks["residual_vote_rate"] == pytest.approx(2718.0 / 403746.0)
    assert bucks["margin_votes"] == pytest.approx(291.0)
    assert bucks["total_ballots_rejected"] == pytest.approx(2529.0)
    assert bool(bucks["both_rejection_modes_reported"]) is True
    assert bucks["rejection_to_margin_ratio"] == pytest.approx(2529.0 / 291.0)
    assert bool(bucks["material_rejection_flag"]) is True
    assert bool(bucks["negative_residual_flag"]) is False

    # Washoe NV: negative residual -580 (-0.22%) preserved, 3047 / 2628 = 1.1594x material!
    washoe = by_fips.loc["32031"]
    assert washoe["residual_vote_count"] == pytest.approx(-580.0)
    assert washoe["residual_vote_rate"] == pytest.approx(-580.0 / 263154.0)
    assert bool(washoe["negative_residual_flag"]) is True
    assert washoe["rejection_to_margin_ratio"] == pytest.approx(3047.0 / 2628.0)
    assert bool(washoe["material_rejection_flag"]) is True

    # Maricopa AZ: 32420 / 71515 = 0.4533x -> non-material.
    maricopa = by_fips.loc["04013"]
    assert maricopa["rejection_to_margin_ratio"] == pytest.approx(32420.0 / 71515.0)
    assert bool(maricopa["material_rejection_flag"]) is False

    # MO KC (29380) and Jackson County (29095) stay strictly separate!
    assert by_fips.loc["29380", "eavs_jurisdiction_count"] == 1
    assert by_fips.loc["29380", "turnout_tot"] == pytest.approx(125942.0)
    assert by_fips.loc["29380", "total_pres_votes"] == pytest.approx(124288.0)
    assert by_fips.loc["29095", "eavs_jurisdiction_count"] == 1
    assert by_fips.loc["29095", "turnout_tot"] == pytest.approx(196230.0)
    assert by_fips.loc["29095", "total_pres_votes"] == pytest.approx(193729.0)

    # IL Cook County & CT Fairfield rollups.
    assert by_fips.loc["17031", "eavs_jurisdiction_count"] == 2
    assert by_fips.loc["17031", "turnout_tot"] == pytest.approx(2131337.0)
    assert by_fips.loc["09001", "eavs_jurisdiction_count"] == 2
    assert by_fips.loc["09001", "turnout_tot"] == pytest.approx(102000.0)

    # VT statewide "50000" cancels S*-town cross-county FIPS shift into one truthful row!
    assert not any(f in by_fips.index for f in ("50003", "50007", "50011"))
    vt = by_fips.loc["50000"]
    assert vt["county_name"] == "VERMONT"
    assert vt["eavs_jurisdiction_count"] == 3
    assert vt["medsl_unit_count"] == 3
    assert vt["turnout_tot"] == pytest.approx(141000.0)
    assert vt["total_pres_votes"] == pytest.approx(144000.0)
    assert vt["residual_vote_count"] == pytest.approx(-3000.0)
    assert vt["residual_vote_rate"] == pytest.approx(-3000.0 / 141000.0)
    assert bool(vt["negative_residual_flag"]) is True
    assert vt["total_ballots_rejected"] == pytest.approx(208.0)

    # WI statewide "55000" combines BOTH single-county and multi-county MCDs (P0-1)!
    wi = by_fips.loc["55000"]
    assert wi["eavs_jurisdiction_count"] == 2
    assert wi["medsl_unit_count"] == 2
    assert wi["turnout_tot"] == pytest.approx(20000.0)
    assert wi["total_pres_votes"] == pytest.approx(19934.0)
    assert wi["residual_vote_count"] == pytest.approx(66.0)
    assert wi["residual_vote_rate"] == pytest.approx(66.0 / 20000.0)
    assert wi["total_ballots_rejected"] == pytest.approx(41.0)
    assert bool(wi["both_rejection_modes_reported"]) is True

    # AK & SD 46113 -> 46102 joined cleanly.
    assert by_fips.loc["02000", "total_pres_votes"] == pytest.approx(15000.0)
    assert by_fips.loc["46102", "total_pres_votes"] == pytest.approx(3062.0)

    # Exact tie (AL 01001, margin == 0) & zero turnout/sentinel (ME 23009) clean null guards.
    assert pd.isna(by_fips.loc["01001", "rejection_to_margin_ratio"])
    assert pd.isna(by_fips.loc["01001", "material_rejection_flag"])
    me = by_fips.loc["23009"]
    assert pd.isna(me["residual_vote_rate"])
    assert pd.isna(me["prov_rej"])
    assert bool(me["both_rejection_modes_reported"]) is False
    assert pd.isna(me["total_ballots_rejected"])
    assert me["known_ballots_rejected"] == pytest.approx(15.0)
    assert pd.isna(me["rejection_to_margin_ratio"])

    # Coverage: 100% matched across all 13 mapped units (including VT & WI statewide rollups!).
    cov = summarize_eavs_medsl_coverage(joined, ts_df, years=(2024,))
    assert cov.loc[0, "matched_units"] == 13
    assert cov.loc[0, "turnout_match_share"] == pytest.approx(1.0)

    # End-to-end run_medsl_clean() smoke check writing both cleaned MEDSL & joined enriched Parquet.
    ts_pq = tmp_path / "cleaned" / "timeseries.parquet"
    ts_pq.parent.mkdir(parents=True, exist_ok=True)
    ts_df.to_parquet(ts_pq, index=False)
    bridge_pq = tmp_path / "cleaned" / "eavs_geo_bridge.parquet"
    bridge.to_parquet(bridge_pq, index=False)
    main_out = tmp_path / "main_out" / "eavs_medsl_presidential.parquet"
    res = run_medsl_clean(
        raw_path=medsl_tsv,
        ts_path=ts_pq,
        geo_bridge_path=bridge_pq,
        medsl_out_path=tmp_path / "main_out" / "medsl_clean.parquet",
        out_path=main_out,
        years=(2024,),
    )
    assert main_out.exists()
    assert len(res) == len(joined)


def test_turnout_completeness_gate_and_residual_vote_outlier_flag(tmp_path: Path) -> None:
    """R2-1 m1 & NOTE #2: active-constituent turnout gate + residual_vote_outlier_flag."""
    medsl_rows = [
        # Cook IL: multi-jurisdiction where active Chicago City omits turnout_tot (-99).
        _r("IL", "COOK", 2024, "17031", "KAMALA D HARRIS", "DEMOCRAT", 140000, 200000),
        _r("IL", "COOK", 2024, "17031", "DONALD J TRUMP", "REPUBLICAN", 60000, 200000),
        # Aroostook ME: inactive -88 consolidated township (all counts NA) keeps county turnout.
        _r("ME", "AROOSTOOK", 2024, "23003", "DONALD J TRUMP", "REPUBLICAN", 20000, 35000),
        _r("ME", "AROOSTOOK", 2024, "23003", "KAMALA D HARRIS", "DEMOCRAT", 15000, 35000),
        # Positive outlier (> +5%): +20% residual (MO-style F1a discrepancy).
        _r("MO", "PULASKI", 2024, "29169", "DONALD J TRUMP", "REPUBLICAN", 12000, 16000),
        _r("MO", "PULASKI", 2024, "29169", "KAMALA D HARRIS", "DEMOCRAT", 4000, 16000),
        # Negative outlier (< -5%): -25% residual (SD-style F1a discrepancy).
        _r("SD", "POTTER", 2024, "46107", "DONALD J TRUMP", "REPUBLICAN", 1000, 1250),
        _r("SD", "POTTER", 2024, "46107", "KAMALA D HARRIS", "DEMOCRAT", 250, 1250),
        # Exact 5.0% boundary (strict > 0.05 -> False).
        _r("VA", "ALBEMARLE", 2024, "51003", "KAMALA D HARRIS", "DEMOCRAT", 6000, 9500),
        _r("VA", "ALBEMARLE", 2024, "51003", "DONALD J TRUMP", "REPUBLICAN", 3500, 9500),
    ]
    medsl = clean_medsl_countypres(_write_tsv(tmp_path / "m1_note2.tab", medsl_rows), years=(2024,))

    ts = pd.DataFrame(
        {
            "Year": [2024] * 7,
            "State_Abbr": ["IL", "IL", "ME", "ME", "MO", "SD", "VA"],
            "FIPSCode": [
                "1703100000",
                "1714000000",
                "2300310565",
                "2300313900",
                "2916900000",
                "4610700000",
                "5100300000",
            ],
            "Jurisdiction_Name": [
                "COOK COUNTY",
                "CHICAGO CITY",
                "CARIBOU",
                "CONNOR TWP",
                "PULASKI COUNTY",
                "POTTER COUNTY",
                "ALBEMARLE COUNTY",
            ],
            "turnout_tot": [100_000, -99, 35_400, -88, 20_000, 1_000, 10_000],
            "regist_tot": [150_000, 200_000, 45_000, -88, 28_000, 1_600, 13_000],
            "mail_ret": [20_000, 30_000, 6_000, -88, 1_500, 200, 2_000],
            "mail_rej_tot": [50, 100, 14, -88, 10, 2, 15],
            "prov_rej": [20, 40, -88, -88, 5, 1, 8],
            "prov_tot": [100, 200, -88, -88, 20, 5, 30],
        }
    )

    joined = join_medsl_to_eavs(medsl, ts, years=(2024,))
    assert joined["residual_vote_outlier_flag"].dtype == pd.ArrowDtype(pa.bool_())
    by_fips = joined.set_index("medsl_join_fips")

    # Cook IL (17031): active Chicago City omits turnout_tot -> county turnout & residuals NA.
    cook = by_fips.loc["17031"]
    assert cook["eavs_jurisdiction_count"] == 2
    assert pd.isna(cook["turnout_tot"])
    assert pd.isna(cook["residual_vote_count"])
    assert pd.isna(cook["residual_vote_rate"])
    assert pd.isna(cook["negative_residual_flag"])
    assert pd.isna(cook["residual_vote_outlier_flag"])

    # Aroostook ME (23003): inactive -88 consolidated township does NOT null county turnout.
    aroostook = by_fips.loc["23003"]
    assert aroostook["turnout_tot"] == pytest.approx(35_400.0)
    assert aroostook["residual_vote_count"] == pytest.approx(400.0)
    assert bool(aroostook["residual_vote_outlier_flag"]) is False

    # Outliers: MO (+20%) and SD (-25%) flagged True; VA exact +5.0% boundary is False.
    assert by_fips.loc["29169", "residual_vote_rate"] == pytest.approx(0.20)
    assert bool(by_fips.loc["29169", "residual_vote_outlier_flag"]) is True
    assert by_fips.loc["46107", "residual_vote_rate"] == pytest.approx(-0.25)
    assert bool(by_fips.loc["46107", "residual_vote_outlier_flag"]) is True
    assert bool(by_fips.loc["46107", "negative_residual_flag"]) is True
    assert by_fips.loc["51003", "residual_vote_rate"] == pytest.approx(0.05)
    assert bool(by_fips.loc["51003", "residual_vote_outlier_flag"]) is False

    # Wave 2 regression: partial rejection where known_ballots_rejected >= margin -> True,
    # partial rejection where known < margin -> NA, and turnout_tot == 0 with pres > 0 -> outlier.
    partial_medsl = clean_medsl_countypres(
        _write_tsv(
            tmp_path / "partial_wave2.tab",
            [
                _r("KS", "DECATUR", 2020, "20039", "DONALD J TRUMP", "REPUBLICAN", 1200, 1500),
                _r("KS", "DECATUR", 2020, "20039", "JOSEPH R BIDEN JR", "DEMOCRAT", 300, 1500),
                _r("MI", "CLOSE", 2020, "26001", "DONALD J TRUMP", "REPUBLICAN", 5050, 10000),
                _r("MI", "CLOSE", 2020, "26001", "JOSEPH R BIDEN JR", "DEMOCRAT", 4950, 10000),
                _r("MI", "WIDE", 2020, "26003", "DONALD J TRUMP", "REPUBLICAN", 7000, 10000),
                _r("MI", "WIDE", 2020, "26003", "JOSEPH R BIDEN JR", "DEMOCRAT", 3000, 10000),
            ],
        ),
        years=(2020,),
    )
    partial_ts = pd.DataFrame(
        {
            "Year": [2020, 2020, 2020],
            "State_Abbr": ["KS", "MI", "MI"],
            "FIPSCode": ["2003900000", "2600100000", "2600300000"],
            "Jurisdiction_Name": ["DECATUR", "CLOSE COUNTY", "WIDE COUNTY"],
            "turnout_tot": [0, 10200, 10200],
            "regist_tot": [2000, 15000, 15000],
            "mail_ret": [500, 3000, 3000],
            "mail_rej_tot": [5, 250, 50],
            "prov_rej": [0, -99, -99],
            "prov_tot": [0, -99, -99],
        }
    )
    pj = join_medsl_to_eavs(partial_medsl, partial_ts, years=(2020,)).set_index("medsl_join_fips")
    # KS 20039 Decatur pattern: turnout_tot=0 & total_pres_votes=1500 -> outlier=True, clean=NA
    assert bool(pj.loc["20039", "residual_vote_outlier_flag"]) is True
    assert pd.isna(pj.loc["20039", "residual_vote_rate_clean"])
    # MI 26001: partial rejection (prov_rej NA), known_ballots_rejected=250 >= margin=100 -> True!
    assert bool(pj.loc["26001", "both_rejection_modes_reported"]) is False
    assert bool(pj.loc["26001", "material_rejection_flag"]) is True
    # MI 26003: partial rejection (prov_rej NA), known_ballots_rejected=50 < margin=4000 -> NA!
    assert bool(pj.loc["26003", "both_rejection_modes_reported"]) is False
    assert pd.isna(pj.loc["26003", "material_rejection_flag"])

    # Canonical Int64 enforcement on all _EAVS_SUM_COLS + ODCS contract parity + fractional guard.
    import pyarrow.parquet as pq

    from companions.odcs import (
        DatasetSpec,
        assert_odcs_arrow_parity,
        build_odcs_contract_from_parquet,
    )
    from eavs.io import write_parquet_atomic

    medsl_out = write_parquet_atomic(joined, tmp_path / "eavs_medsl_presidential.parquet")
    schema = pq.read_schema(medsl_out)
    for col in ("turnout_tot", "regist_tot", "mail_ret", "mail_rej_tot", "prov_rej", "prov_tot"):
        assert schema.field(col).type == pa.int64()
    spec = DatasetSpec(
        dataset_id="eavs_medsl_presidential",
        table_name="eavs_medsl_presidential",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
    )
    contract = build_odcs_contract_from_parquet(medsl_out, spec)
    assert_odcs_arrow_parity(medsl_out, contract)

    ts_frac = ts.copy()
    ts_frac["mail_rej_tot"] = ts_frac["mail_rej_tot"].astype("float64")
    ts_frac.loc[0, "mail_rej_tot"] = 50.5
    with pytest.raises(TypeError, match="non-equivalent float"):
        join_medsl_to_eavs(medsl, ts_frac, years=(2024,))


def test_legacy_5digit_mo_kc_auto_bridge_empty_and_zero_match_coverage(tmp_path: Path) -> None:
    """Covers legacy 5-digit MO KC, auto geo bridge, empty frames, and P1-6 pd.NA coverage."""
    medsl_rows = [
        _r("MO", "KANSAS CITY", 2024, "36000", "KAMALA D HARRIS", "DEMOCRAT", 900, 1000),
        _r("MO", "KANSAS CITY", 2024, "36000", "DONALD J TRUMP", "REPUBLICAN", 100, 1000),
        _r("MO", "JACKSON", 2024, "29095", "DONALD J TRUMP", "REPUBLICAN", 600, 1000),
        _r("MO", "JACKSON", 2024, "29095", "KAMALA D HARRIS", "DEMOCRAT", 400, 1000),
    ]
    medsl_df = clean_medsl_countypres(_write_tsv(tmp_path / "kc5.tab", medsl_rows), years=(2024,))
    ts_legacy = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["MO", "MO"],
            "FIPSCode": ["29380", "29095"],
            "Jurisdiction_Name": ["KANSAS CITY CITY", "JACKSON COUNTY"],
            "turnout_tot": [1050, 1020],
            "regist_tot": [1500, 1400],
            "mail_ret": [200, 250],
            "mail_rej_tot": [5, 10],
            "prov_rej": [3, 4],
            "prov_tot": [20, 30],
        }
    )
    joined_raw = join_medsl_to_eavs(medsl_df, ts_legacy, geo_bridge_df=None, years=(2024,))
    joined = joined_raw.set_index("medsl_join_fips")
    assert set(joined.index) == {"29380", "29095"}
    assert joined.loc["29380", "turnout_tot"] == pytest.approx(1050.0)
    assert joined.loc["29380", "margin_votes"] == pytest.approx(800.0)
    assert joined.loc["29095", "turnout_tot"] == pytest.approx(1020.0)
    assert joined.loc["29095", "margin_votes"] == pytest.approx(200.0)

    # Empty year slice returns empty DataFrame with identical columns & Arrow dtypes.
    empty = join_medsl_to_eavs(medsl_df, ts_legacy, years=(2016,))
    assert empty.empty
    assert list(empty.columns) == list(joined_raw.columns)
    assert empty.dtypes.equals(joined_raw.dtypes)

    # P1-6: summarize_eavs_medsl_coverage must NEVER crash on pd.NA sums (empty or zero-match).
    cov_empty = summarize_eavs_medsl_coverage(empty, ts_legacy, years=(2016,))
    assert cov_empty.loc[0, "eavs_50state_dc_turnout"] == 0.0
    assert cov_empty.loc[0, "matched_units"] == 0
    assert cov_empty.loc[0, "matched_turnout"] == 0.0
    assert pd.isna(cov_empty.loc[0, "turnout_match_share"])

    cov_zero_match = summarize_eavs_medsl_coverage(empty, ts_legacy, years=(2024,))
    assert cov_zero_match.loc[0, "eavs_50state_dc_turnout"] == pytest.approx(2070.0)
    assert cov_zero_match.loc[0, "matched_turnout"] == 0.0
    assert cov_zero_match.loc[0, "turnout_match_share"] == pytest.approx(0.0)


def test_clean_medsl_frame_handles_null_state_po_without_crashing() -> None:
    """R1-3 WARNING #4(a): null state_po must never crash groupby/transform/cumcount."""
    raw = pd.DataFrame(
        [
            # Valid row alongside two null-state_po units (one with valid FIPS, one with null FIPS).
            {
                "year": 2024,
                "state_po": "AL",
                "county_name": "AUTAUGA",
                "county_fips": "1001",
                "candidate": "DONALD J TRUMP",
                "party": "REPUBLICAN",
                "candidatevotes": 700,
                "totalvotes": 1000,
                "mode": "TOTAL",
            },
            {
                "year": 2024,
                "state_po": "AL",
                "county_name": "AUTAUGA",
                "county_fips": "1001",
                "candidate": "KAMALA D HARRIS",
                "party": "DEMOCRAT",
                "candidatevotes": 300,
                "totalvotes": 1000,
                "mode": "TOTAL",
            },
            # Null state_po + non-null county_fips + split modes (no TOTAL row).
            {
                "year": 2024,
                "state_po": None,
                "county_name": "OVERSEAS COUNTY",
                "county_fips": "99001",
                "candidate": "KAMALA D HARRIS",
                "party": "DEMOCRAT",
                "candidatevotes": 120,
                "totalvotes": 200,
                "mode": "MAIL",
            },
            {
                "year": 2024,
                "state_po": None,
                "county_name": "OVERSEAS COUNTY",
                "county_fips": "99001",
                "candidate": "DONALD J TRUMP",
                "party": "REPUBLICAN",
                "candidatevotes": 80,
                "totalvotes": 200,
                "mode": "EDAY",
            },
            # Null state_po + null county_fips (excluded cleanly during null-FIPS filter).
            {
                "year": 2024,
                "state_po": None,
                "county_name": "UNKNOWN UNIT",
                "county_fips": None,
                "candidate": "KAMALA D HARRIS",
                "party": "DEMOCRAT",
                "candidatevotes": 10,
                "totalvotes": 10,
                "mode": "TOTAL",
            },
        ]
    )
    cleaned = _clean_medsl_frame(raw, years=(2024,))
    by_fips = cleaned.set_index("medsl_join_fips")
    assert set(by_fips.index) == {"01001", "99001"}
    assert by_fips.loc["01001", "margin_votes"] == pytest.approx(400.0)
    assert pd.isna(by_fips.loc["99001", "state_po"])
    assert by_fips.loc["99001", "dem_votes"] == pytest.approx(120.0)
    assert by_fips.loc["99001", "rep_votes"] == pytest.approx(80.0)
    assert by_fips.loc["99001", "total_pres_votes"] == pytest.approx(200.0)
    assert by_fips.loc["99001", "margin_votes"] == pytest.approx(40.0)


def test_join_medsl_to_eavs_handles_partial_null_and_blank_eavs_row_id(tmp_path: Path) -> None:
    """R1-3 WARNING #4(b): partial-null / blank eavs_row_id must align all rows cleanly."""
    medsl_rows = [
        _r("CT", "FAIRFIELD", 2024, "9001", "KAMALA D HARRIS", "DEMOCRAT", 60000, 100000),
        _r("CT", "FAIRFIELD", 2024, "9001", "DONALD J TRUMP", "REPUBLICAN", 40000, 100000),
        _r("MO", "KANSAS CITY", 2024, "36000", "KAMALA D HARRIS", "DEMOCRAT", 95000, 120000),
        _r("MO", "KANSAS CITY", 2024, "36000", "DONALD J TRUMP", "REPUBLICAN", 25000, 120000),
        _r("IL", "COOK", 2024, "17031", "KAMALA D HARRIS", "DEMOCRAT", 1450000, 2000000),
        _r("IL", "COOK", 2024, "17031", "DONALD J TRUMP", "REPUBLICAN", 550000, 2000000),
    ]
    medsl_df = clean_medsl_countypres(
        _write_tsv(tmp_path / "part_id.tab", medsl_rows), years=(2024,)
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["CT", "MO", "IL"],
            "FIPSCode": ["0900108070", "2938000000", "1714000000"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN", "KANSAS CITY CITY", "CHICAGO CITY"],
            "turnout_tot": [101000, 121000, 2010000],
            "regist_tot": [150000, 180000, 2800000],
            "mail_ret": [20000, 25000, 400000],
            "mail_rej_tot": [100, 75, 1600],
            "prov_rej": [20, 270, 1300],
            "prov_tot": [200, 900, 8000],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)
    # Give custom non-deterministic bridge IDs so 4-tuple fallback is also exercised directly.
    bridge_custom = bridge.assign(eavs_row_id=["b_ct", "b_il", "b_mo"])

    for bad_ids in (
        [None, "2024|MO|2938000000|KANSAS CITY CITY|1", None],
        ["   ", "b_mo", None],
    ):
        ts_partial = ts_df.assign(eavs_row_id=bad_ids)
        for br in (bridge, bridge_custom):
            joined = join_medsl_to_eavs(medsl_df, ts_partial, br, years=(2024,)).set_index(
                "medsl_join_fips"
            )
            assert set(joined.index) == {"09001", "29380", "17031"}
            assert joined["medsl_matched"].all()
            assert joined.loc["09001", "turnout_tot"] == pytest.approx(101000.0)
            assert joined.loc["29380", "turnout_tot"] == pytest.approx(121000.0)
            assert joined.loc["17031", "turnout_tot"] == pytest.approx(2010000.0)


def test_medsl_clean_cli_auto_bridge_and_config_paths(tmp_path: Path) -> None:
    assert medsl_config.RAW_DATA_DIR == RAW_DATA_DIR
    assert medsl_config.CLEANED_DATA_DIR == CLEANED_DATA_DIR
    assert medsl_config.EXTERNAL_DATA_DIR == EXTERNAL_DATA_DIR
    assert medsl_config.ENRICHED_DATA_DIR == ENRICHED_DATA_DIR
    for removed in ("PROJ_CLEANED_DATA_DIR", "PROJ_ENRICHED_DATA_DIR", "PARQUET_KWARGS"):
        assert not hasattr(medsl_config, removed)

    medsl_rows = [
        _r("AL", "AUTAUGA", 2024, "1001", "DONALD J TRUMP", "REPUBLICAN", 700, 1000),
        _r("AL", "AUTAUGA", 2024, "1001", "KAMALA D HARRIS", "DEMOCRAT", 300, 1000),
    ]
    raw_tsv = _write_tsv(tmp_path / "cov.tab", medsl_rows)
    ts_pq = tmp_path / "ts.parquet"
    pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["AL"],
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA COUNTY"],
            "turnout_tot": [1050],
            "regist_tot": [1500],
            "mail_ret": [100],
            "mail_rej_tot": [5],
            "prov_rej": [2],
            "prov_tot": [20],
        }
    ).to_parquet(ts_pq, index=False)

    # Explicit missing geo_bridge_path fails closed via load_or_build_geo_bridge.
    with pytest.raises(FileNotFoundError, match="geo bridge not found"):
        run_medsl_clean(
            raw_path=raw_tsv,
            ts_path=ts_pq,
            geo_bridge_path=tmp_path / "missing_bridge.parquet",
            medsl_out_path=tmp_path / "clean_fail.parquet",
            out_path=tmp_path / "joined_fail.parquet",
            years=(2024,),
        )

    # Custom ts_path with geo_bridge_path=None builds bridge in memory (never leaks global bridge).
    messages: list[str] = []
    sink_id = logger.add(messages.append, level="INFO")
    try:
        run_medsl_clean(
            raw_path=raw_tsv,
            ts_path=ts_pq,
            geo_bridge_path=None,
            medsl_out_path=tmp_path / "clean.parquet",
            out_path=tmp_path / "joined.parquet",
            years=(2024,),
        )
    finally:
        logger.remove(sink_id)

    assert any("MEDSL coverage 2024:" in msg and "100.0000%" in msg for msg in messages)

    # Unified CLI entrypoint emits zero warnings on --help and executes cleanly.
    res = subprocess.run(
        [sys.executable, "-W", "error", "-m", "medsl.clean", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"medsl.clean --help failed: {res.stderr}"
    assert res.stderr == ""
    assert "--ts-path" in res.stdout

    cli_out = tmp_path / "cli_joined.parquet"
    medsl_cli_main(
        [
            "--raw-path",
            str(raw_tsv),
            "--ts-path",
            str(ts_pq),
            "--medsl-out-path",
            str(tmp_path / "cli_clean.parquet"),
            "--out-path",
            str(cli_out),
            "--years",
            "2024",
        ]
    )
    assert cli_out.exists()
    assert len(pd.read_parquet(cli_out)) == 1


def test_medsl_download_offline_mode_and_join_duplicate_keys_fail_closed(tmp_path: Path) -> None:
    payload = f"{_TSV_HEADER}\n".encode("utf-8")
    manifest_path = _write_test_manifest(tmp_path / "manifest.json", payload)
    offline_raw = tmp_path / "medsl_offline_raw"

    # Missing file in offline mode fails closed with FileNotFoundError and zero HTTP traffic.
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        download_medsl_countypres(
            raw_dir=offline_raw,
            manifest_path=manifest_path,
            offline=True,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )
    assert not offline_raw.exists()

    # Cached valid file passes SHA-256 verification via CLI --skip-downloads with zero HTTP.
    cached = offline_raw / "20260225" / "countypres_2000-2024.tab"
    cached.parent.mkdir(parents=True)
    cached.write_bytes(payload)
    verified = download_medsl_countypres(
        raw_dir=offline_raw,
        manifest_path=manifest_path,
        offline=True,
        transport=httpx.MockTransport(lambda _: httpx.Response(500)),
    )
    assert verified == cached
    medsl_download_main(
        ["--raw-dir", str(offline_raw), "--manifest", str(manifest_path), "--skip-downloads"]
    )

    # Corrupted cached file fails closed offline.
    cached.write_bytes(b"corrupted-medsl")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_medsl_countypres(raw_dir=offline_raw, manifest_path=manifest_path, offline=True)

    # CLI --help exposes --skip-downloads with zero warnings.
    res = subprocess.run(
        [sys.executable, "-W", "error", "-m", "medsl.download", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"medsl.download --help failed: {res.stderr}"
    assert res.stderr == ""
    assert "--skip-downloads" in res.stdout

    # Duplicate (Year, State_Abbr, medsl_join_fips) keys in medsl_df fail closed on merge.
    dup_medsl = pd.DataFrame(
        {
            "year": [2024, 2024],
            "state_po": ["AL", "AL"],
            "medsl_join_fips": ["01001", "01001"],
            "county_name": ["AUTAUGA", "AUTAUGA"],
            "medsl_unit_count": [1, 1],
            "dem_votes": [300.0, 310.0],
            "rep_votes": [700.0, 690.0],
            "other_votes": [0.0, 0.0],
            "total_pres_votes": [1000.0, 1000.0],
            "top_candidate_votes": [700.0, 690.0],
            "runner_up_votes": [300.0, 310.0],
            "margin_votes": [400.0, 380.0],
            "margin_pct": [0.40, 0.38],
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["AL"],
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA COUNTY"],
            "turnout_tot": [1050],
            "regist_tot": [1500],
            "mail_ret": [100],
            "mail_rej_tot": [5],
            "prov_rej": [2],
            "prov_tot": [20],
        }
    )
    with pytest.raises(ValueError, match=r"duplicate \(Year, State_Abbr, medsl_join_fips\)"):
        join_medsl_to_eavs(dup_medsl, ts_df, years=(2024,))


@pytest.mark.network
def test_live_medsl_dataverse_download_and_real_eavs_join(tmp_path: Path) -> None:
    """Opt-in network test: live 2-step Dataverse download + real 2020/2024 EAVS join gate."""
    downloaded = download_medsl_countypres(raw_dir=tmp_path / "medsl_raw")
    assert downloaded.exists()
    assert downloaded.stat().st_size == 9845506

    medsl = clean_medsl_countypres(downloaded, years=(2016, 2020, 2024))
    assert not medsl.duplicated(subset=["year", "state_po", "medsl_join_fips"]).any()

    # Guard SC/WI/WV 2024 against 2x TOTAL VOTES CAST doubling.
    for st in ("SC", "WI", "WV"):
        sub = medsl[(medsl["year"] == 2024) & (medsl["state_po"] == st)]
        cand_sum = (sub["dem_votes"] + sub["rep_votes"] + sub["other_votes"]).sum()
        assert cand_sum == pytest.approx(sub["total_pres_votes"].sum())

    # 2016 DC named-candidate ranking excludes combined OTHER (15,715) from runner_up_votes.
    dc16 = medsl[(medsl["year"] == 2016) & (medsl["state_po"] == "DC")].iloc[0]
    assert dc16["runner_up_votes"] == pytest.approx(12723.0)
    assert dc16["margin_votes"] == pytest.approx(270107.0)

    # AK 41-district -> 02000; VT 14-county -> 50000; WI 72-county -> 55000; MO KC -> 29380.
    m24 = medsl[medsl["year"] == 2024].set_index("medsl_join_fips")
    assert m24.loc["02000", "medsl_unit_count"] == 41
    assert m24.loc["50000", "medsl_unit_count"] == 14
    assert m24.loc["50000", "county_name"] == "VERMONT"
    assert "50001" not in m24.index
    assert m24.loc["55000", "medsl_unit_count"] == 72
    assert "29380" in m24.index and "29095" in m24.index
    assert "46102" in m24.index and "46113" not in m24.index

    ts_env = os.environ.get("EAVS_TIMESERIES_PATH")
    ts_path = Path(ts_env) if ts_env else CLEANED_DATA_DIR / "timeseries.parquet"
    if not ts_path.exists():
        pytest.skip(f"Local EAVS timeseries parquet not present at {ts_path}")

    ts_df = pd.read_parquet(ts_path)
    ts_2024 = ts_df[ts_df["Year"].isin([2020, 2024])].copy()
    bridge = build_geo_bridge(ts_2024, out_path=None)
    joined = join_medsl_to_eavs(medsl, ts_2024, bridge, years=(2020, 2024))

    # P0-1: 99.99%+ 50-state+DC turnout match with WI statewide 55000!
    cov = summarize_eavs_medsl_coverage(joined, ts_2024, years=(2020, 2024)).set_index("Year")
    assert cov.loc[2020, "turnout_match_share"] >= 0.9999
    assert cov.loc[2024, "turnout_match_share"] >= 0.9999

    j20 = joined[joined["Year"] == 2020].set_index("medsl_join_fips")
    j24 = joined[joined["Year"] == 2024].set_index("medsl_join_fips")

    # P0-1: WI statewide reconciles to +0.33% residual votes in both 2020 and 2024.
    assert j20.loc["55000", "residual_vote_rate"] == pytest.approx(0.003319, abs=1e-4)
    assert j24.loc["55000", "residual_vote_rate"] == pytest.approx(0.003281, abs=1e-4)

    # VT statewide 50000 rollup eliminates EAC S*-town county FIPS shift artifacts.
    assert len(joined[(joined["Year"] == 2020) & (joined["State_Abbr"] == "VT")]) == 1
    assert len(joined[(joined["Year"] == 2024) & (joined["State_Abbr"] == "VT")]) == 1
    assert "50001" not in j20.index and "50001" not in j24.index
    assert j20.loc["50000", "medsl_unit_count"] == 14
    assert j24.loc["50000", "medsl_unit_count"] == 14
    assert j20.loc["50000", "residual_vote_rate"] == pytest.approx(-0.007474, abs=1e-4)
    assert bool(j20.loc["50000", "negative_residual_flag"]) is True
    assert j24.loc["50000", "residual_vote_rate"] == pytest.approx(-0.021620, abs=1e-4)
    assert bool(j24.loc["50000", "negative_residual_flag"]) is True

    # P0-2: IA/AZ recover true non-zero county residual votes.
    assert j24.loc["19001", "residual_vote_count"] == pytest.approx(24.0)
    assert j24.loc["04001", "residual_vote_count"] == pytest.approx(584.0)

    # P1-3: Knox IL 2024 missing Galesburg mail_rej_tot sets both_rejection_modes_reported=False.
    assert bool(j24.loc["17095", "both_rejection_modes_reported"]) is False
    assert pd.isna(j24.loc["17095", "mail_rej_tot"])
    assert j24.loc["23009", "mail_rej_tot"] > 0.0

    # Bucks PA (~8.69x), Washoe NV (-0.22%, ~1.16x), Maricopa AZ (~0.45x).
    assert j24.loc["42017", "rejection_to_margin_ratio"] == pytest.approx(8.690722, abs=1e-3)
    assert bool(j24.loc["42017", "material_rejection_flag"]) is True
    assert j24.loc["32031", "residual_vote_rate"] == pytest.approx(-0.002204, abs=1e-4)
    assert bool(j24.loc["32031", "negative_residual_flag"]) is True
    assert j24.loc["32031", "rejection_to_margin_ratio"] == pytest.approx(1.159437, abs=1e-3)
    assert j24.loc["04013", "rejection_to_margin_ratio"] == pytest.approx(0.453331, abs=1e-3)
    assert bool(j24.loc["04013", "material_rejection_flag"]) is False


def test_residual_vote_rate_clean_masks_outliers_and_preserves_raw_rate(tmp_path: Path) -> None:
    """residual_vote_rate stays raw while residual_vote_rate_clean masks outlier rows to NA."""
    medsl_rows = [
        # Normal county: ~2% residual vote rate (non-outlier)
        _r("VA", "ARLINGTON", 2024, "51013", "KAMALA D HARRIS", "DEMOCRAT", 78_000, 98_000),
        _r("VA", "ARLINGTON", 2024, "51013", "DONALD J TRUMP", "REPUBLICAN", 20_000, 98_000),
        # Outlier county: +25% residual vote rate (> 10% outlier threshold)
        _r("VA", "FAIRFAX", 2024, "51059", "KAMALA D HARRIS", "DEMOCRAT", 45_000, 75_000),
        _r("VA", "FAIRFAX", 2024, "51059", "DONALD J TRUMP", "REPUBLICAN", 30_000, 75_000),
    ]
    medsl_tsv = _write_tsv(tmp_path / "medsl_clean_rate.tab", medsl_rows)
    medsl_df = clean_medsl_countypres(medsl_tsv, years=(2024,))
    ts_df = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["VA", "VA"],
            "FIPSCode": ["5101300000", "5105900000"],
            "county_fips": ["51013", "51059"],
            "Jurisdiction_Name": ["ARLINGTON", "FAIRFAX"],
            "turnout_tot": [100_000.0, 100_000.0],
            "mail_rej_tot": [100.0, 100.0],
            "prov_rej": [50.0, 50.0],
            "prov_tot": [200.0, 200.0],
        }
    )
    joined = join_medsl_to_eavs(medsl_df, ts_df, years=(2024,)).set_index("medsl_join_fips")

    # Non-outlier keeps exact raw rate in both columns.
    assert bool(joined.loc["51013", "residual_vote_outlier_flag"]) is False
    assert float(joined.loc["51013", "residual_vote_rate"]) == pytest.approx(0.02)
    assert float(joined.loc["51013", "residual_vote_rate_clean"]) == pytest.approx(0.02)

    # Outlier preserves raw residual_vote_rate (0.25) while masking residual_vote_rate_clean to NA.
    assert bool(joined.loc["51059", "residual_vote_outlier_flag"]) is True
    assert float(joined.loc["51059", "residual_vote_rate"]) == pytest.approx(0.25)
    assert pd.isna(joined.loc["51059", "residual_vote_rate_clean"])


def test_medsl_2020_ma_me_blanks_folded_into_other_flag_and_residual_mask(tmp_path: Path) -> None:
    """2020 MA & ME flag blanks-in-OTHER and mask spurious 0.0 residuals while keeping raw votes."""
    rows = [
        # 2020 MA (Suffolk 25025): blanks folded into OTHER -> total_pres_votes == turnout_tot.
        _r("MA", "SUFFOLK", 2020, "25025", "JOSEPH R BIDEN JR", "DEMOCRAT", 270_000, 340_000),
        _r("MA", "SUFFOLK", 2020, "25025", "DONALD J TRUMP", "REPUBLICAN", 60_000, 340_000),
        _r("MA", "SUFFOLK", 2020, "25025", "OTHER", "OTHER", 10_000, 340_000),
        # 2020 ME (Cumberland 23005): blanks folded into OTHER.
        _r("ME", "CUMBERLAND", 2020, "23005", "JOSEPH R BIDEN JR", "DEMOCRAT", 120_000, 185_000),
        _r("ME", "CUMBERLAND", 2020, "23005", "DONALD J TRUMP", "REPUBLICAN", 60_000, 185_000),
        _r("ME", "CUMBERLAND", 2020, "23005", "OTHER", "OTHER", 5_000, 185_000),
        # 2020 VA (Arlington 51013): NOT folded -> residual computed normally.
        _r("VA", "ARLINGTON", 2020, "51013", "JOSEPH R BIDEN JR", "DEMOCRAT", 100_000, 125_000),
        _r("VA", "ARLINGTON", 2020, "51013", "DONALD J TRUMP", "REPUBLICAN", 22_000, 125_000),
        _r("VA", "ARLINGTON", 2020, "51013", "OTHER", "OTHER", 3_000, 125_000),
        # 2024 MA (Suffolk 25025) & 2024 ME (Cumberland 23005): NOT 2020 -> flag False & unmasked.
        _r("MA", "SUFFOLK", 2024, "25025", "KAMALA D HARRIS", "DEMOCRAT", 250_000, 320_000),
        _r("MA", "SUFFOLK", 2024, "25025", "DONALD J TRUMP", "REPUBLICAN", 65_000, 320_000),
        _r("MA", "SUFFOLK", 2024, "25025", "OTHER", "OTHER", 5_000, 320_000),
        _r("ME", "CUMBERLAND", 2024, "23005", "KAMALA D HARRIS", "DEMOCRAT", 115_000, 180_000),
        _r("ME", "CUMBERLAND", 2024, "23005", "DONALD J TRUMP", "REPUBLICAN", 60_000, 180_000),
        _r("ME", "CUMBERLAND", 2024, "23005", "OTHER", "OTHER", 5_000, 180_000),
    ]
    medsl_tsv = _write_tsv(tmp_path / "medsl_blanks_folded.tab", rows)
    cleaned = clean_medsl_countypres(medsl_tsv, years=(2020, 2024))
    assert cleaned["medsl_blanks_folded_into_other_flag"].dtype == pd.ArrowDtype(pa.bool_())
    c_idx = cleaned.set_index(["year", "medsl_join_fips"])
    assert bool(c_idx.loc[(2020, "25025"), "medsl_blanks_folded_into_other_flag"]) is True
    assert bool(c_idx.loc[(2020, "23005"), "medsl_blanks_folded_into_other_flag"]) is True
    assert bool(c_idx.loc[(2020, "51013"), "medsl_blanks_folded_into_other_flag"]) is False
    assert bool(c_idx.loc[(2024, "25025"), "medsl_blanks_folded_into_other_flag"]) is False
    assert bool(c_idx.loc[(2024, "23005"), "medsl_blanks_folded_into_other_flag"]) is False

    ts = pd.DataFrame(
        {
            "Year": [2020, 2020, 2020, 2024, 2024],
            "State_Abbr": ["MA", "ME", "VA", "MA", "ME"],
            "FIPSCode": [
                "2502507000",
                "2300560545",
                "5101300000",
                "2502507000",
                "2300560545",
            ],
            "Jurisdiction_Name": [
                "BOSTON CITY",
                "PORTLAND",
                "ARLINGTON COUNTY",
                "BOSTON CITY",
                "PORTLAND",
            ],
            "turnout_tot": [340_000, 185_000, 127_000, 323_000, 182_000],
            "regist_tot": [450_000, 230_000, 160_000, 460_000, 235_000],
            "mail_ret": [150_000, 90_000, 50_000, 120_000, 80_000],
            "mail_rej_tot": [400, 150, 100, 300, 120],
            "prov_rej": [50, -88, 25, 40, -88],
            "prov_tot": [500, -88, 200, 400, -88],
        }
    )
    joined = join_medsl_to_eavs(cleaned, ts, years=(2020, 2024))
    assert joined["medsl_blanks_folded_into_other_flag"].dtype == pd.ArrowDtype(pa.bool_())
    j_idx = joined.set_index(["Year", "medsl_join_fips"])

    for yr, fips, exp_dem, exp_rep, exp_oth, exp_tot, exp_turn in (
        (2020, "25025", 270_000.0, 60_000.0, 10_000.0, 340_000.0, 340_000),
        (2020, "23005", 120_000.0, 60_000.0, 5_000.0, 185_000.0, 185_000),
    ):
        row = j_idx.loc[(yr, fips)]
        assert bool(row["medsl_blanks_folded_into_other_flag"]) is True
        # Raw counts remain intact and transparent.
        assert row["dem_votes"] == pytest.approx(exp_dem)
        assert row["rep_votes"] == pytest.approx(exp_rep)
        assert row["other_votes"] == pytest.approx(exp_oth)
        assert row["total_pres_votes"] == pytest.approx(exp_tot)
        assert int(row["turnout_tot"]) == exp_turn
        # Spurious zero residual metrics and flags are masked to NULL (<NA>).
        assert pd.isna(row["residual_vote_count"])
        assert pd.isna(row["residual_vote_rate"])
        assert pd.isna(row["residual_vote_rate_clean"])
        assert pd.isna(row["negative_residual_flag"])
        assert pd.isna(row["residual_vote_outlier_flag"])

    # Non-affected rows (2020 VA, 2024 MA, 2024 ME) retain exact residual metrics.
    for yr, fips, exp_resid in (
        (2020, "51013", 2_000.0),
        (2024, "25025", 3_000.0),
        (2024, "23005", 2_000.0),
    ):
        row = j_idx.loc[(yr, fips)]
        assert bool(row["medsl_blanks_folded_into_other_flag"]) is False
        assert row["residual_vote_count"] == pytest.approx(exp_resid)
        assert not pd.isna(row["residual_vote_rate"])
        assert bool(row["residual_vote_outlier_flag"]) is False
        assert bool(row["negative_residual_flag"]) is False

    # Verify ODCS Arrow parity and SQL quality rules pass on both output Parquets.
    from companions.odcs import (
        CORE_DATASET_SPECS,
        assert_odcs_arrow_parity,
        build_odcs_contract_from_parquet,
    )
    from eavs.io import write_parquet_atomic

    clean_pq = write_parquet_atomic(cleaned, tmp_path / "medsl_countypres_clean.parquet")
    assert_odcs_arrow_parity(
        clean_pq,
        build_odcs_contract_from_parquet(clean_pq, CORE_DATASET_SPECS["medsl_countypres_clean"]),
    )
    join_pq = write_parquet_atomic(joined, tmp_path / "eavs_medsl_presidential.parquet")
    assert_odcs_arrow_parity(
        join_pq,
        build_odcs_contract_from_parquet(join_pq, CORE_DATASET_SPECS["eavs_medsl_presidential"]),
    )
