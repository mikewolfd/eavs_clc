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
            "COUNTY_NUMBER": "049",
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
            "COUNTY_NUMBER": "049",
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
            "County_Code": "086",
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
    counts = {
        r["self_reported_race"]: r["voter_count"]
        for r in race_rows
        if r["status_transition"] == "active_to_active"
    }
    assert counts == {"HISPANIC": 20, "WHITE": 20}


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
                "COUNTY_NUMBER": "049",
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
                "COUNTY_NUMBER": "049",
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
                "COUNTY_NUMBER": "049",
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
