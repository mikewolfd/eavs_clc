"""Tests for Voteshield/reggie state schema presets and optional Splink/Fellegi-Sunter linkage.

Run strictly inside ``kits/voter_panel_partner_kit`` via ``uv run pytest -v``.
"""

from __future__ import annotations

import ast
import csv
import json
from pathlib import Path
import sys

import export_partner_churn as kit
import pyarrow.parquet as pq
import pytest
import splink_linkage
import state_schema_presets as presets

KIT_DIR = Path(__file__).resolve().parents[1]


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def test_state_schema_presets_pure_stdlib_and_zero_network() -> None:
    """state_schema_presets.py must import strictly Python stdlib (zero third-party/network)."""
    src = KIT_DIR / "state_schema_presets.py"
    tree = ast.parse(src.read_text(encoding="utf-8"), filename=str(src))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                found.add(node.module.split(".", 1)[0])
    allowed = set(sys.stdlib_module_names)
    forbidden = {"eavs", "companions", "httpx", "requests", "urllib", "socket", "yaml", "pandas"}
    assert not (found - allowed), f"Non-stdlib import(s): {sorted(found - allowed)}"
    assert not (found & forbidden), f"Forbidden import(s): {sorted(found & forbidden)}"


def test_reggie_builtin_presets_and_race_certification_boundary() -> None:
    """Built-in reggie state presets certify self-reported race ONLY for self-reported states."""
    names = presets.list_reggie_presets()
    assert len(names) >= 16
    assert {"reggie_fl", "reggie_nc", "reggie_oh", "reggie_pa", "reggie_mi", "reggie_wi"} <= set(
        names
    )
    for name in names:
        cfg = presets.resolve_state_preset(name)
        st = cfg["state_abbr"]
        if st in presets.SELF_REPORTED_RACE_STATES:
            assert cfg["self_reported_race_certified"] is True
        else:
            assert cfg["self_reported_race_certified"] is False
            assert cfg["race"] is None


def test_reggie_yaml_file_loader_ohio_and_export(tmp_path: Path) -> None:
    """Load an upstream Voteshield/reggie configs/data/ohio.yaml file and run export cleanly."""
    reggie_oh_yaml = tmp_path / "ohio.yaml"
    reggie_oh_yaml.write_text(
        """
# Sample Voteshield/reggie ohio.yaml
file_type: csv
state: ohio
abbreviation: oh
voter_id: SOS_VOTERID
county_identifier: COUNTY_NUMBER
birthday_identifier: DATE_OF_BIRTH
voter_status: VOTER_STATUS
voter_status_active:
  - ACTIVE
voter_status_inactive:
  - CONFIRMATION
party_identifier: PARTY_AFFILIATION
democratic_party: D
republican_party: R
no_party_affiliation: 'NULL'
demographic_fields_available:
  - age
  - party
  - status
date_format: '%Y-%m-%d'
match_fields:
  - FIRST_NAME
  - LAST_NAME
  - DATE_OF_BIRTH
address_fields:
  - RESIDENTIAL_ZIP
""",
        encoding="utf-8",
    )

    col_map = kit.load_column_mapping(reggie_config_file=reggie_oh_yaml)
    assert col_map.voter_id == "SOS_VOTERID"
    assert col_map.county_fips == "COUNTY_NUMBER"
    assert col_map.county_fips_prefix == "39"
    assert col_map.status_map["CONFIRMATION"] == "INACTIVE"
    assert col_map.party_map["D"] == "DEM"
    assert col_map.self_reported_race_certified is False
    assert col_map.first_name == "FIRST_NAME"
    assert col_map.last_name == "LAST_NAME"
    assert col_map.zip5 == "RESIDENTIAL_ZIP"

    fields = [
        "SOS_VOTERID",
        "COUNTY_NUMBER",
        "VOTER_STATUS",
        "DATE_OF_BIRTH",
        "PARTY_AFFILIATION",
        "FIRST_NAME",
        "LAST_NAME",
        "RESIDENTIAL_ZIP",
    ]
    t0_rows = [
        {
            "SOS_VOTERID": f"OH{i:06d}",
            # Real Ohio SOS sequential code 25 -> Franklin County (39049), NOT 39025 Clermont!
            "COUNTY_NUMBER": "25",
            "VOTER_STATUS": "ACTIVE" if i < 30 else "CONFIRMATION",
            "DATE_OF_BIRTH": "1980-05-15",
            "PARTY_AFFILIATION": "D" if i % 2 == 0 else "R",
            "FIRST_NAME": f"VOTER{i}",
            "LAST_NAME": f"SMITH{i}",
            "RESIDENTIAL_ZIP": "43215",
        }
        for i in range(45)
    ]
    t1_rows = [
        {
            "SOS_VOTERID": f"OH{i:06d}",
            "COUNTY_NUMBER": "025",
            "VOTER_STATUS": "ACTIVE",
            "DATE_OF_BIRTH": "1980-05-15",
            "PARTY_AFFILIATION": "D" if i % 2 == 0 else "R",
            "FIRST_NAME": f"VOTER{i}",
            "LAST_NAME": f"SMITH{i}",
            "RESIDENTIAL_ZIP": "43215",
        }
        for i in range(30)
    ]
    p0 = _write_csv(tmp_path / "oh_t0.csv", fields, t0_rows)
    p1 = _write_csv(tmp_path / "oh_t1.csv", fields, t1_rows)

    res = kit.export_partner_churn(
        p0,
        p1,
        tmp_path / "out_oh",
        state_abbr="OH",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        reggie_config_file=reggie_oh_yaml,
    )
    assert res.race_table_emitted is False
    tbl = pq.read_table(res.parquets["county_status_transitions"]).to_pylist()
    assert all(r["county_fips_2022"] == "39049" for r in tbl)
    by_tr = {r["status_transition"]: r["voter_count"] for r in tbl}
    assert by_tr["active_to_active"] == 30
    assert by_tr["inactive_to_dropped_from_file"] == 15


def test_reggie_fl_preset_emits_certified_self_reported_race(tmp_path: Path) -> None:
    """Built-in reggie_fl preset maps FL headers, status codes, and self-reported race codes."""
    fields = [
        "Voter_ID",
        "County_Code",
        "Voter_Status",
        "Birth_Date",
        "Party_Affiliation",
        "Race",
        "Public_Records_Exemption_Flag",
    ]
    t0_rows = [
        {
            "Voter_ID": f"FL{i:06d}",
            # Real FL Division of Elections 3-letter alpha code DAD -> Miami-Dade (12086)
            "County_Code": "DAD",
            "Voter_Status": "ACT",
            "Birth_Date": "1975-03-12",
            "Party_Affiliation": "DEM" if i % 2 == 0 else "NPA",
            "Race": "4" if i < 20 else "5",
            "Public_Records_Exemption_Flag": "N",
        }
        for i in range(40)
    ]
    t1_rows = list(t0_rows)
    p0 = _write_csv(tmp_path / "fl_t0.csv", fields, t0_rows)
    p1 = _write_csv(tmp_path / "fl_t1.csv", fields, t1_rows)

    res = kit.export_partner_churn(
        p0,
        p1,
        tmp_path / "out_fl",
        state_abbr="FL",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="reggie_fl",
        allow_self_reported_race=True,
    )
    assert res.race_table_emitted is True
    race_rows = pq.read_table(res.parquets["county_race_transitions"]).to_pylist()
    assert all(r["county_fips_2022"] == "12086" for r in race_rows)
    counts = {
        r["self_reported_race"]: r["voter_count"]
        for r in race_rows
        if r["status_transition"] == "active_to_active"
    }
    assert counts == {"HISPANIC": 20, "WHITE": 20}


def test_reggie_raw_sos_county_codes_and_fail_closed_unmapped(tmp_path: Path) -> None:
    """Verify real SOS sequential/alpha codes map accurately and unknown codes fail closed."""
    # Direct verified mapping assertions across sequential, alpha, and name-coded states
    expected_pairs = [
        ("reggie_tx", "101", "48201"),  # Harris County (NOT 48101 King County!)
        ("reggie_oh", "25", "39049"),  # Franklin County (NOT 39025 Clermont!)
        ("reggie_ga", "060", "13121"),  # Fulton County (accounts for skipped 13041)
        ("reggie_fl", "DAD", "12086"),  # Miami-Dade
        ("reggie_wa", "KI", "53033"),  # King County
        ("reggie_de", "N", "10003"),  # New Castle
        ("reggie_co", "64", "08014"),  # Broomfield (64 in SCORE)
        ("reggie_wi", "40", "55078"),  # Menominee (40 in WEC HINDI)
        ("reggie_pa", "ALLEGHENY", "42003"),  # Allegheny
    ]
    for preset_name, raw_code, expected_fips in expected_pairs:
        cm = kit.load_column_mapping(preset=preset_name)
        assert cm.allow_fips_suffix_padding is False
        norm_k = raw_code.lstrip("0") if raw_code.isdigit() else raw_code
        assert cm.county_code_map[norm_k] == expected_fips, (
            f"{preset_name} failed on {raw_code!r}: got {cm.county_code_map.get(norm_k)!r}"
        )

    # End-to-end export with real TX SOS code 101 (Harris -> 48201), GA 060 (Fulton -> 13121),
    # WA KI (King -> 53033), and DE N (New Castle -> 10003).
    e2e_cases = [
        ("reggie_tx", "TX", "VUID", "COUNTY_CODE", "STATUS_CODE", "101", "V", "48201"),
        (
            "reggie_ga",
            "GA",
            "REGISTRATION_NUMBER",
            "COUNTY_CODE",
            "VOTER_STATUS",
            "060",
            "A",
            "13121",
        ),
        ("reggie_wa", "WA", "StateVoterID", "CountyCode", "StatusCode", "KI", "ACTIVE", "53033"),
        ("reggie_de", "DE", "VOTER_ID", "COUNTY", "STATUS", "N", "A", "10003"),
    ]
    for preset_name, st, id_c, cnty_c, stat_c, raw_code, raw_stat, exp_fips in e2e_cases:
        rows = [{id_c: f"{st}{i:05d}", cnty_c: raw_code, stat_c: raw_stat} for i in range(25)]
        p0 = _write_csv(tmp_path / f"{st}_t0.csv", [id_c, cnty_c, stat_c], rows)
        p1 = _write_csv(tmp_path / f"{st}_t1.csv", [id_c, cnty_c, stat_c], rows)
        res = kit.export_partner_churn(
            p0,
            p1,
            tmp_path / f"out_{st}",
            state_abbr=st,
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            preset=preset_name,
        )
        out_rows = pq.read_table(res.parquets["county_status_transitions"]).to_pylist()
        assert out_rows and all(r["county_fips_2022"] == exp_fips for r in out_rows)

    # Fail closed on out-of-range raw SOS code in TX (must NOT fabricate 48999!)
    bad_tx = [{"VUID": f"TXB{i}", "COUNTY_CODE": "999", "STATUS_CODE": "V"} for i in range(15)]
    p_bad = _write_csv(tmp_path / "bad_tx.csv", ["VUID", "COUNTY_CODE", "STATUS_CODE"], bad_tx)
    with pytest.raises(ValueError, match="malformed or missing 5-digit county_fips_2022"):
        kit.export_partner_churn(
            p_bad,
            p_bad,
            tmp_path / "out_bad_tx",
            state_abbr="TX",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            preset="reggie_tx",
        )

    # Fail closed when loading an unknown-state reggie YAML with raw sequential codes (no map!)
    ut_yaml = tmp_path / "utah.yaml"
    ut_yaml.write_text(
        """
state: utah
abbreviation: ut
voter_id: VOTER_ID
county_identifier: COUNTY_ID
voter_status: STATUS
voter_status_active:
  - Active
""",
        encoding="utf-8",
    )
    ut_rows = [{"VOTER_ID": f"UT{i}", "COUNTY_ID": "18", "STATUS": "Active"} for i in range(15)]
    p_ut = _write_csv(tmp_path / "ut.csv", ["VOTER_ID", "COUNTY_ID", "STATUS"], ut_rows)
    with pytest.raises(ValueError, match="malformed or missing 5-digit county_fips_2022"):
        kit.export_partner_churn(
            p_ut,
            p_ut,
            tmp_path / "out_ut",
            state_abbr="UT",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            reggie_config_file=ut_yaml,
        )


def test_splink_temp_table_cleanup_on_direct_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Direct callers keeping DuckDB `con` open see zero leftover __splink__* or PII temp tables."""
    import duckdb

    con = duckdb.connect(":memory:")
    try:
        con.execute(
            """
            CREATE TEMP TABLE norm_t0 AS
            SELECT 1::BIGINT AS row_uid, 'A1' AS voter_key, '39049' AS county_fips_2022,
                   'MARIA' AS first_name_norm, 'GARCIA' AS last_name_norm,
                   1980 AS birth_year_int, '43215' AS zip5_norm
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE norm_t1 AS
            SELECT 1::BIGINT AS row_uid, 'B1' AS voter_key, '39049' AS county_fips_2022,
                   'MARIA' AS first_name_norm, 'GARCIA' AS last_name_norm,
                   1980 AS birth_year_int, '43215' AS zip5_norm
            """
        )

        def _fake_splink_backend(conn: duckdb.DuckDBPyConnection, *, match_threshold: float) -> int:
            _ = match_threshold
            conn.execute("CREATE TEMP TABLE __splink__df_concat AS SELECT 1 AS x")
            conn.execute("CREATE TEMP VIEW __splink__df_blocked AS SELECT 1 AS x")
            conn.execute("INSERT INTO prob_candidate_pairs VALUES (1, 1, 0.99)")
            return 1

        monkeypatch.setattr(splink_linkage, "is_splink_available", lambda: True)
        monkeypatch.setattr(splink_linkage, "_run_splink_duckdb_backend", _fake_splink_backend)

        summary = splink_linkage.build_probabilistic_link_table(
            con, linkage_engine="splink", match_threshold=0.90
        )
        assert summary.probabilistic_matches == 1
        leftover_tbls = [
            r[0]
            for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()
            if str(r[0]).startswith("__splink__")
            or str(r[0]) in {"link_unmatched_t0", "link_unmatched_t1", "prob_candidate_pairs"}
        ]
        leftover_views = [
            r[0]
            for r in con.execute("SELECT view_name FROM duckdb_views()").fetchall()
            if str(r[0]).startswith("__splink__")
        ]
        assert leftover_tbls == []
        assert leftover_views == []
    finally:
        con.close()


def test_probabilistic_fellegi_sunter_recovers_changed_voter_ids_zero_pii(tmp_path: Path) -> None:
    """Fellegi-Sunter DuckDB engine links voters whose IDs rotated, preserving zero-PII & k>=11."""
    fields = [
        "SOS_VOTERID",
        "COUNTY_NUMBER",
        "VOTER_STATUS",
        "DATE_OF_BIRTH",
        "PARTY_AFFILIATION",
        "FIRST_NAME",
        "LAST_NAME",
        "RESIDENTIAL_ZIP",
    ]
    # 30 voters: 15 retain identical SOS_VOTERID; 15 get new IDs (with minor typo on 3)
    t0_rows = []
    t1_rows = []
    for i in range(30):
        fn = f"MARIA{i}" if i % 2 == 0 else f"ROBERT{i}"
        ln = f"GARCIA{i:02d}" if i % 3 == 0 else f"JOHNSON{i:02d}"
        by = 1955 + (i % 35)
        zp = f"432{10 + (i % 5):02d}"
        t0_rows.append(
            {
                "SOS_VOTERID": f"OLD_{i:04d}",
                "COUNTY_NUMBER": "25",
                "VOTER_STATUS": "ACTIVE",
                "DATE_OF_BIRTH": f"{by}-06-15",
                "PARTY_AFFILIATION": "D" if i < 15 else "R",
                "FIRST_NAME": fn,
                "LAST_NAME": ln,
                "RESIDENTIAL_ZIP": zp,
            }
        )
        # First 15 keep same ID; next 15 rotate ID (exact or 1-char typo in last name)
        new_id = f"OLD_{i:04d}" if i < 15 else f"NEW_{i:04d}"
        ln_t1 = (ln[:-1] + "X") if (15 <= i < 18) else ln
        t1_rows.append(
            {
                "SOS_VOTERID": new_id,
                "COUNTY_NUMBER": "25",
                "VOTER_STATUS": "ACTIVE",
                "DATE_OF_BIRTH": f"{by}-06-15",
                "PARTY_AFFILIATION": "D" if i < 15 else "R",
                "FIRST_NAME": fn,
                "LAST_NAME": ln_t1,
                "RESIDENTIAL_ZIP": zp,
            }
        )
    # Add 2 protected confidential voters who MUST be excluded and trigger Step 4b masking
    for p in range(2):
        t0_rows.append(
            {
                "SOS_VOTERID": f"PROT_{p}",
                "COUNTY_NUMBER": "25",
                "VOTER_STATUS": "voters_removed_at_risk",
                "DATE_OF_BIRTH": "1985-01-01",
                "PARTY_AFFILIATION": "D",
                "FIRST_NAME": f"SAFE{p}",
                "LAST_NAME": f"PROTECTED{p}",
                "RESIDENTIAL_ZIP": "43210",
            }
        )

    p0 = _write_csv(tmp_path / "prob_t0.csv", fields, t0_rows)
    p1 = _write_csv(tmp_path / "prob_t1.csv", fields, t1_rows)

    # Exact mode misses the 15 rotated IDs -> 15 active_to_active + 15 dropped + 15 new_active
    res_exact = kit.export_partner_churn(
        p0,
        p1,
        tmp_path / "out_exact",
        state_abbr="OH",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="reggie_oh",
        linkage_engine="exact",
    )
    t1_ex = {
        r["status_transition"]: r
        for r in pq.read_table(res_exact.parquets["county_status_transitions"]).to_pylist()
    }
    assert t1_ex["active_to_active"]["county_t0_total"] is None  # Step 4b protected masking!

    # Probabilistic Fellegi-Sunter DuckDB recovers ALL 30 links -> 0 false drops & 0 false entrants!
    res_prob = kit.export_partner_churn(
        p0,
        p1,
        tmp_path / "out_prob",
        state_abbr="OH",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="reggie_oh",
        linkage_engine="fellegi_sunter_duckdb",
        splink_match_threshold=0.90,
    )
    assert res_prob.effective_linkage_backend == "fellegi_sunter_duckdb"

    # Verify ZERO PII columns in every emitted Parquet
    for name, pq_path in res_prob.parquets.items():
        schema_names = pq.read_schema(pq_path).names
        kit.assert_voter_aggregate_pii_clean(schema_names, context=name)
        assert "first_name" not in [c.lower() for c in schema_names]
        assert "last_name" not in [c.lower() for c in schema_names]

    t1_pr = {
        r["status_transition"]: r
        for r in pq.read_table(res_prob.parquets["county_status_transitions"]).to_pylist()
    }
    # All 30 matched -> active_to_dropped_from_file == 0 and new_active == 0!
    assert t1_pr["active_to_dropped_from_file"]["voter_count"] == 0
    assert t1_pr["new_active"]["voter_count"] == 0
    # Step 4b masked county_t0_total AND suppressed active_to_active so protected count cannot leak!
    assert t1_pr["active_to_active"]["county_t0_total"] is None
    assert t1_pr["active_to_active"]["is_suppressed"] is True

    rec = json.loads(res_prob.receipts["county_status_transitions"].read_text(encoding="utf-8"))
    assert rec["extra_meta"]["linkage_engine"] == "fellegi_sunter_duckdb"


def test_splink_mode_graceful_missing_or_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """--linkage-engine splink fails clearly when splink absent, or falls back when allowed."""
    fields = [
        "voter_id",
        "county_fips_2022",
        "registration_status",
        "first_name",
        "last_name",
        "birth_year",
    ]
    t0 = [
        {
            "voter_id": f"A{i}",
            "county_fips_2022": "37051",
            "registration_status": "ACTIVE",
            "first_name": f"JANE{i}",
            "last_name": f"DOE{i}",
            "birth_year": "1985",
        }
        for i in range(20)
    ]
    t1 = [
        {
            "voter_id": f"B{i}",
            "county_fips_2022": "37051",
            "registration_status": "ACTIVE",
            "first_name": f"JANE{i}",
            "last_name": f"DOE{i}",
            "birth_year": "1985",
        }
        for i in range(20)
    ]
    p0 = _write_csv(tmp_path / "s0.csv", fields, t0)
    p1 = _write_csv(tmp_path / "s1.csv", fields, t1)

    monkeypatch.setattr(splink_linkage, "is_splink_available", lambda: False)

    with pytest.raises(ImportError, match="Optional dependency 'splink' is not installed"):
        kit.export_partner_churn(
            p0,
            p1,
            tmp_path / "out_strict",
            state_abbr="NC",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            linkage_engine="splink",
            splink_allow_duckdb_fallback=False,
        )

    res_fb = kit.export_partner_churn(
        p0,
        p1,
        tmp_path / "out_fb",
        state_abbr="NC",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        linkage_engine="splink",
        splink_allow_duckdb_fallback=True,
    )
    assert res_fb.effective_linkage_backend == "fellegi_sunter_duckdb_fallback"
    t1_fb = {
        r["status_transition"]: r["voter_count"]
        for r in pq.read_table(res_fb.parquets["county_status_transitions"]).to_pylist()
    }
    assert t1_fb["active_to_active"] == 20
    assert t1_fb["active_to_dropped_from_file"] == 0
    assert t1_fb["new_active"] == 0


def test_splink_em_exception_narrowed_and_logged(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """EM ValueError/ZeroDivisionError/SplinkException warns; unexpected errors propagate."""
    import logging
    import types

    import duckdb

    class _FakeSplinkException(Exception):
        pass

    class _FakePreds:
        physical_name = "fake_splink_preds"

    def _install_fake_splink(con: duckdb.DuckDBPyConnection, em_exc: Exception) -> None:
        con.execute(
            """
            CREATE TEMP TABLE fake_splink_preds AS
            SELECT 1::BIGINT AS row_uid_l, 1::BIGINT AS row_uid_r, 0.99::DOUBLE AS match_probability
            """
        )

        class _FakeTraining:
            def estimate_probability_two_random_records_match(
                self, *args: object, **kwargs: object
            ) -> None:
                _ = (args, kwargs)

            def estimate_u_using_random_sampling(self, *args: object, **kwargs: object) -> None:
                _ = (args, kwargs)

            def estimate_parameters_using_expectation_maximisation(self, *args: object) -> None:
                _ = args
                raise em_exc

        class _FakeInference:
            def predict(self, *, threshold_match_probability: float) -> _FakePreds:
                _ = threshold_match_probability
                return _FakePreds()

        class _FakeLinker:
            def __init__(self, *args: object, **kwargs: object) -> None:
                _ = (args, kwargs)
                self.training = _FakeTraining()
                self.inference = _FakeInference()

        class _FakeComparisonLibrary:
            @staticmethod
            def JaroWinklerAtThresholds(
                col: str, thresholds: list[float]
            ) -> tuple[str, list[float]]:
                return (col, thresholds)

            @staticmethod
            def ExactMatch(col: str) -> str:
                return col

        fake_splink = types.SimpleNamespace(
            DuckDBAPI=lambda *, connection: connection,
            Linker=_FakeLinker,
            SettingsCreator=lambda **kwargs: kwargs,
            block_on=lambda *cols: cols,
        )
        fake_cl = _FakeComparisonLibrary()
        fake_exc = types.SimpleNamespace(SplinkException=_FakeSplinkException)

        def _fake_import(name: str) -> object:
            if name == "splink":
                return fake_splink
            if name == "splink.comparison_library":
                return fake_cl
            if name == "splink.exceptions":
                return fake_exc
            raise ImportError(name)

        monkeypatch.setattr(splink_linkage.importlib, "import_module", _fake_import)

    for expected_exc in (
        ValueError("insufficient EM pairs"),
        ZeroDivisionError("division by zero"),
        _FakeSplinkException("EM did not converge"),
    ):
        con = duckdb.connect(":memory:")
        try:
            con.execute(
                "CREATE TEMP TABLE prob_candidate_pairs "
                "(t0_uid BIGINT, t1_uid BIGINT, match_prob DOUBLE)"
            )
            _install_fake_splink(con, expected_exc)
            caplog.clear()
            with caplog.at_level(logging.WARNING, logger="splink_linkage"):
                cnt = splink_linkage._run_splink_duckdb_backend(con, match_threshold=0.90)
            assert cnt == 1
            assert any(
                "Splink EM parameter estimation skipped" in rec.message
                and type(expected_exc).__name__ in rec.message
                for rec in caplog.records
            )
        finally:
            con.close()

    # Unexpected operational/programming failures must NOT be swallowed.
    con = duckdb.connect(":memory:")
    try:
        con.execute(
            "CREATE TEMP TABLE prob_candidate_pairs "
            "(t0_uid BIGINT, t1_uid BIGINT, match_prob DOUBLE)"
        )
        _install_fake_splink(con, RuntimeError("unexpected DuckDB engine crash"))
        with pytest.raises(RuntimeError, match="unexpected DuckDB engine crash"):
            splink_linkage._run_splink_duckdb_backend(con, match_threshold=0.90)
    finally:
        con.close()


def test_splink_cleanup_failure_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Failures dropping __splink__* PII temp objects must raise instead of hiding silently."""
    import logging

    import duckdb

    class _FailingDropCon:
        def __init__(self, inner: duckdb.DuckDBPyConnection) -> None:
            self._inner = inner

        def execute(self, sql: str, *args: object, **kwargs: object) -> object:
            if 'DROP TABLE IF EXISTS "__splink__pii_stage"' in sql:
                raise duckdb.InvalidInputException("simulated locked PII temp table")
            return self._inner.execute(sql, *args, **kwargs)

        def executemany(self, sql: str, params: object) -> object:
            return self._inner.executemany(sql, params)

    for raise_primary in (False, True):
        inner = duckdb.connect(":memory:")
        try:
            inner.execute(
                """
                CREATE TEMP TABLE norm_t0 AS
                SELECT 1::BIGINT AS row_uid, 'A1' AS voter_key, '39049' AS county_fips_2022,
                       'MARIA' AS first_name_norm, 'GARCIA' AS last_name_norm,
                       1980 AS birth_year_int, '43215' AS zip5_norm
                """
            )
            inner.execute(
                """
                CREATE TEMP TABLE norm_t1 AS
                SELECT 1::BIGINT AS row_uid, 'B1' AS voter_key, '39049' AS county_fips_2022,
                       'MARIA' AS first_name_norm, 'GARCIA' AS last_name_norm,
                       1980 AS birth_year_int, '43215' AS zip5_norm
                """
            )

            def _fake_backend(conn: _FailingDropCon, *, match_threshold: float) -> int:
                _ = match_threshold
                conn.execute("CREATE TEMP TABLE __splink__pii_stage AS SELECT 'SECRET' AS name")
                conn.execute("CREATE TEMP VIEW __splink__pii_view AS SELECT 1 AS x")
                conn.execute("INSERT INTO prob_candidate_pairs VALUES (1, 1, 0.99)")
                if raise_primary:
                    raise ValueError("primary linkage failure")
                return 1

            monkeypatch.setattr(splink_linkage, "is_splink_available", lambda: True)
            monkeypatch.setattr(splink_linkage, "_run_splink_duckdb_backend", _fake_backend)

            wrapped = _FailingDropCon(inner)
            caplog.clear()
            with caplog.at_level(logging.ERROR, logger="splink_linkage"):
                with pytest.raises(
                    RuntimeError, match="Failed to drop __splink__\\* PII temp object"
                ) as exc_info:
                    splink_linkage.build_probabilistic_link_table(
                        wrapped,  # type: ignore[arg-type]
                        linkage_engine="splink",
                        match_threshold=0.90,
                    )
            if raise_primary:
                assert isinstance(exc_info.value.__cause__, ValueError)
                assert "primary linkage failure" in str(exc_info.value.__cause__)

            assert any("__splink__pii_stage" in rec.message for rec in caplog.records)
            # Sibling staging tables and __splink__ views MUST still have been cleaned up.
            remaining_tbls = {
                r[0] for r in inner.execute("SELECT table_name FROM duckdb_tables()").fetchall()
            }
            remaining_views = {
                r[0] for r in inner.execute("SELECT view_name FROM duckdb_views()").fetchall()
            }
            assert "link_unmatched_t0" not in remaining_tbls
            assert "link_unmatched_t1" not in remaining_tbls
            assert "prob_candidate_pairs" not in remaining_tbls
            assert "__splink__pii_view" not in remaining_views
        finally:
            inner.close()


def test_all_unknown_self_reported_race_omits_race_table_and_preserves_suppression_role(
    tmp_path: Path,
) -> None:
    """All-UNKNOWN race columns must not emit county_race_transitions; mixed keeps conservation."""
    fields = [
        "Voter_ID",
        "County_Code",
        "Voter_Status",
        "Birth_Date",
        "Party_Affiliation",
        "Race",
        "Public_Records_Exemption_Flag",
    ]
    unknown_codes = ["9", "", "U", "UNKNOWN", "N/A"]
    unk_rows = [
        {
            "Voter_ID": f"FL{i:06d}",
            "County_Code": "DAD",
            "Voter_Status": "ACT",
            "Birth_Date": "1975-03-12",
            "Party_Affiliation": "DEM",
            "Race": unknown_codes[i % len(unknown_codes)],
            "Public_Records_Exemption_Flag": "N",
        }
        for i in range(40)
    ]
    p0_unk = _write_csv(tmp_path / "fl_unk_t0.csv", fields, unk_rows)
    p1_unk = _write_csv(tmp_path / "fl_unk_t1.csv", fields, unk_rows)

    out_unk = tmp_path / "out_fl_unk"
    res_unk = kit.export_partner_churn(
        p0_unk,
        p1_unk,
        out_unk,
        state_abbr="FL",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="reggie_fl",
        allow_self_reported_race=True,
    )
    assert res_unk.race_table_emitted is False
    assert "county_race_transitions" not in res_unk.parquets
    assert not (out_unk / "county_race_transitions.parquet").exists()

    # When at least one known race exists, emit table WITH UNKNOWN retained for conservation,
    # and verify suppression_role stays strictly {"none", "suppressed"} matching is_suppressed.
    mixed_rows = [
        {
            **r,
            "Race": "4" if i < 20 else ("5" if i < 36 else "9"),
        }
        for i, r in enumerate(unk_rows)
    ]
    p0_mix = _write_csv(tmp_path / "fl_mix_t0.csv", fields, mixed_rows)
    p1_mix = _write_csv(tmp_path / "fl_mix_t1.csv", fields, mixed_rows)
    res_mix = kit.export_partner_churn(
        p0_mix,
        p1_mix,
        tmp_path / "out_fl_mix",
        state_abbr="FL",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="reggie_fl",
        allow_self_reported_race=True,
    )
    assert res_mix.race_table_emitted is True
    race_rows = pq.read_table(res_mix.parquets["county_race_transitions"]).to_pylist()
    assert {r["self_reported_race"] for r in race_rows} == {"HISPANIC", "WHITE", "UNKNOWN"}
    for name, pq_path in res_mix.parquets.items():
        for row in pq.read_table(pq_path).to_pylist():
            expected_role = "suppressed" if row["is_suppressed"] else "none"
            assert row["suppression_role"] == expected_role, name
