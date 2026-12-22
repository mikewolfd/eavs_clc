"""Isolated DuckDB test suite for Standalone Zero-PII Partner Kit.

Run strictly inside ``kits/voter_panel_partner_kit`` via ``uv run pytest -v``.
"""

from __future__ import annotations

import ast
import csv
import hashlib
import json
from pathlib import Path
import random
import sys

import export_partner_churn as kit
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

KIT_DIR = Path(__file__).resolve().parents[1]
SCRIPT_PATH = KIT_DIR / "export_partner_churn.py"
# Vendored canonical RefSpec identifier definitions bundle (Formspec Labs LLC, CC BY 4.0).
REFSPEC_BUNDLE_PATH = KIT_DIR.parents[1] / "tests" / "fixtures" / "definitions-bundle.v1.json"
REFSPEC_BUNDLE_SHA256 = "cce56c00320e86a4ba9325e2aa143a3315c3ed9547aaadaf880ff1d6e0c67e39"


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> Path:
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _audit_no_marginal_recovery(
    out_dir: Path,
    *,
    exact_t1: dict[tuple[str, str, str], int],
    exact_2d: dict[str, dict[tuple[str, str, str, str], int]],
    min_k: int = 11,
) -> None:
    """Independent adversarial differencing auditor across all emitted Parquets."""
    t1_tbl = pq.read_table(out_dir / "county_status_transitions.parquet")
    t1_rows = t1_tbl.to_pylist()

    t1_by_key: dict[tuple[str, str, str], dict[str, object]] = {}
    t1_t0_total_pub: dict[str, int | None] = {}
    t1_by_county_cohort: dict[tuple[str, str], list[dict[str, object]]] = {}
    for row in t1_rows:
        key = (row["county_fips_2022"], row["cohort_group"], row["status_transition"])
        t1_by_key[key] = row
        t1_by_county_cohort.setdefault((row["county_fips_2022"], row["cohort_group"]), []).append(
            row
        )
        t1_t0_total_pub[row["county_fips_2022"]] = row["county_t0_total"]

        if row["is_suppressed"]:
            assert row["voter_count"] is None, f"Suppressed cell leaked voter_count: {row}"
            assert row["voter_churn_rate"] is None, f"Suppressed cell leaked rate: {row}"
        else:
            cnt = row["voter_count"]
            assert cnt is not None
            assert cnt == 0 or cnt >= min_k, f"Unsuppressed < {min_k} cell leaked: {row}"
        if row["county_t0_total"] is not None:
            assert row["county_t0_total"] >= min_k

    # Check Attack A: Table 1 marginal subtraction within (county, cohort_group).
    for (county, cohort), grp_rows in t1_by_county_cohort.items():
        supp_keys = [
            (r["county_fips_2022"], r["cohort_group"], r["status_transition"])
            for r in grp_rows
            if r["is_suppressed"]
        ]
        if not supp_keys:
            continue
        exact_supp = [exact_t1[k] for k in supp_keys]
        if cohort == "t0_panel" and t1_t0_total_pub.get(county) is not None:
            pub_sum = sum(r["voter_count"] for r in grp_rows if not r["is_suppressed"])
            residual = t1_t0_total_pub[county] - pub_sum
            assert residual == sum(exact_supp)
            assert len(supp_keys) >= 2, (
                f"Single-cell subtraction leak in Table 1 ({county}, {cohort}): residual={residual}"
            )
            max_possible = residual - (len(supp_keys) - 1)
            assert max_possible >= min_k, (
                f"Tight algebraic upper bound < {min_k} in Table 1 ({county}, {cohort}): "
                f"R={residual}, |S|={len(supp_keys)}, U={max_possible}"
            )
        elif cohort == "t1_entrants":
            # Also confirm entrants never leave a single isolated suppressed cell when >1 exist.
            nonzero_n = sum(
                1 for r in grp_rows if exact_t1[(county, cohort, r["status_transition"])] > 0
            )
            if nonzero_n >= 2:
                assert len(supp_keys) >= 2

    # Check Attack C & D across every 2D table.
    dim_files = [
        ("age", "county_age_transitions.parquet", "age_band_5yr"),
        ("party", "county_party_transitions.parquet", "party_bucket"),
        ("race", "county_race_transitions.parquet", "self_reported_race"),
    ]
    for dim_key, fname, dim_col in dim_files:
        fpath = out_dir / fname
        if not fpath.is_file():
            continue
        rows = pq.read_table(fpath).to_pylist()
        by_slice: dict[tuple[str, str, str], list[dict[str, object]]] = {}
        by_county_t0: dict[str, list[dict[str, object]]] = {}
        for r in rows:
            if r["is_suppressed"]:
                assert r["voter_count"] is None
                assert r["voter_churn_rate"] is None
            else:
                assert r["voter_count"] is not None
                assert r["voter_count"] == 0 or r["voter_count"] >= min_k
            assert r["county_t0_total"] == t1_t0_total_pub.get(r["county_fips_2022"])
            if r["county_t0_total"] is None:
                assert r["voter_churn_rate"] is None
            t1_key = (r["county_fips_2022"], r["cohort_group"], r["status_transition"])
            by_slice.setdefault(t1_key, []).append(r)
            if r["cohort_group"] == "t0_panel":
                by_county_t0.setdefault(r["county_fips_2022"], []).append(r)

        # Slice-level attack against Table 1 (county, status_transition).
        for t1_key, srows in by_slice.items():
            t1_row = t1_by_key[t1_key]
            supp_rows = [r for r in srows if r["is_suppressed"]]
            nonzero_rows = [
                r
                for r in srows
                if exact_2d[dim_key][
                    (r["county_fips_2022"], r["cohort_group"], r[dim_col], r["status_transition"])
                ]
                > 0
            ]
            if t1_row["is_suppressed"]:
                # Cross-table consistency: NO 2D table may publish an exact unsuppressed sum
                # for a transition that is hidden in Table 1!
                if nonzero_rows:
                    assert len(supp_rows) == len(nonzero_rows), (
                        f"Cross-table leak in {fname} for hidden Table 1 key {t1_key}"
                    )
            else:
                # Table 1 total M is published: residual in this 2D slice MUST NOT recover or
                # upper-bound any suppressed cell < min_k!
                if supp_rows:
                    pub_sum = sum(r["voter_count"] for r in srows if not r["is_suppressed"])
                    residual = t1_row["voter_count"] - pub_sum
                    assert len(supp_rows) >= 2, (
                        f"2D single-cell subtraction leak in {fname} slice {t1_key}: R={residual}"
                    )
                    max_possible = residual - (len(supp_rows) - 1)
                    assert max_possible >= min_k, (
                        f"2D tight bound < {min_k} in {fname} slice {t1_key}: "
                        f"R={residual}, |S|={len(supp_rows)}, U={max_possible}"
                    )

        # County-wide t0_panel attack against county_t0_total on each 2D table.
        for county, crows in by_county_t0.items():
            pub_tot = t1_t0_total_pub.get(county)
            if pub_tot is None:
                continue
            supp_rows = [r for r in crows if r["is_suppressed"]]
            if supp_rows:
                pub_sum = sum(r["voter_count"] for r in crows if not r["is_suppressed"])
                residual = pub_tot - pub_sum
                assert len(supp_rows) >= 2
                max_possible = residual - (len(supp_rows) - 1)
                assert max_possible >= min_k, (
                    f"County-wide 2D differencing bound < {min_k} in {fname} county {county}: "
                    f"R={residual}, |S|={len(supp_rows)}, U={max_possible}"
                )

    # Check Attack B (joint multi-dimension hidden-transition slack invariant):
    # Combining the tightest dimension's suppressed row count LB(tk) per hidden t0_panel
    # transition tk in H MUST satisfy |H| >= 2 AND R_H - sum(LB(tk)) >= min_k - 1!
    dim_supp_counts: dict[tuple[str, str, str], int] = {}
    for _dim_key, fname, _dim_col in dim_files:
        fpath = out_dir / fname
        if not fpath.is_file():
            continue
        per_slice: dict[tuple[str, str, str], int] = {}
        for r in pq.read_table(fpath).to_pylist():
            if r["is_suppressed"]:
                tk = (r["county_fips_2022"], r["cohort_group"], r["status_transition"])
                per_slice[tk] = per_slice.get(tk, 0) + 1
        for tk, cnt in per_slice.items():
            dim_supp_counts[tk] = max(dim_supp_counts.get(tk, 1), cnt)

    for (county, cohort), grp_rows in t1_by_county_cohort.items():
        if cohort != "t0_panel":
            continue
        pub_tot = t1_t0_total_pub.get(county)
        if pub_tot is None:
            continue
        hidden_keys = [
            (r["county_fips_2022"], r["cohort_group"], r["status_transition"])
            for r in grp_rows
            if r["is_suppressed"]
        ]
        if not hidden_keys:
            continue
        pub_sum = sum(r["voter_count"] for r in grp_rows if not r["is_suppressed"])
        r_h = pub_tot - pub_sum
        sum_lb = sum(max(1, dim_supp_counts.get(tk, 1)) for tk in hidden_keys)
        assert len(hidden_keys) >= 2, f"Joint audit: |H| < 2 in {county}"
        assert (r_h - sum_lb) >= (min_k - 1), (
            f"Joint cross-table bound leak in county {county}: "
            f"R_H={r_h}, sum_LB={sum_lb}, slack={r_h - sum_lb} < {min_k - 1}"
        )


def test_standalone_ast_imports_and_zero_network() -> None:
    """export_partner_churn.py imports ONLY stdlib + duckdb + pyarrow, ZERO eavs or network libs."""
    tree = ast.parse(SCRIPT_PATH.read_text(encoding="utf-8"), filename=str(SCRIPT_PATH))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                found.add(node.module.split(".", 1)[0])

    allowed = set(sys.stdlib_module_names) | {"duckdb", "pyarrow"}
    forbidden = {
        "eavs",
        "companions",
        "medsl",
        "pandas",
        "yaml",
        "httpx",
        "requests",
        "urllib",
        "http",
        "socket",
        "ssl",
        "ftplib",
    }
    assert not (found - allowed), f"Unexpected imports: {sorted(found - allowed)}"
    assert not (found & forbidden), f"Forbidden eavs/network imports: {sorted(found & forbidden)}"


def test_remote_uris_blocked_offline(tmp_path: Path) -> None:
    """Passing remote URLs as snapshot inputs must fail closed before DuckDB touches them."""
    dummy = tmp_path / "local.csv"
    dummy.write_text("voter_id,county_fips_2022,registration_status\n1,37051,A\n", encoding="utf-8")
    with pytest.raises(ValueError, match="forbids remote/network URIs"):
        kit.export_partner_churn(
            Path("https://example.com/voters.csv"),
            dummy,
            tmp_path / "out",
            state_abbr="NC",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
        )


@pytest.mark.parametrize(
    "bad_col",
    [
        "voter_id",
        "LALVOTERID",
        "DWID",
        "voterbase_id",
        "voterBaseId",
        "tSmartExactTrack",
        "voterRegistrationNumber",
        "socialSecurityNumber",
        "mailingAddress1",
        "ncid",
        "voter_hmac",
        "firstName",
        "lastName",
        "voter.full.name",
        "resStreetAddress",
        "mail.addr1",
        "birthDate",
        "dateOfBirth",
        "DOB",
        "birth_year",
        "SSNCode",
        "driverLicenseNumber",
        "contactName",
        "contact.email",
        "pocEmail",
        "pocPhone",
        "Editor",
        "Creator",
        "lastEditedUser",
        "staff.name",
        "email",
        "phone",
    ],
)
def test_vendored_pii_guard_blocks_camel_dotted_and_ids(bad_col: str) -> None:
    """Hardened inline PII guard catches camelCase, dotted, vendor IDs, and staff audit fields."""
    with pytest.raises(ValueError, match="Zero-PII guard blocked"):
        kit.assert_voter_aggregate_pii_clean(["State_Abbr", "county_fips_2022", bad_col])


def test_end_to_end_partner_export_csv_yaml_mn2_and_odcs(tmp_path: Path) -> None:
    """Offline export with PII inputs, custom YAML mapping, UT MN2 exclusion, and ODCS parity."""
    fieldnames = [
        "LALVOTERID",
        "County_FIPS",
        "Voters_Active",
        "RemovalReason",
        "Voters_Age",
        "Parties_Description",
        "FirstName",
        "LastName",
        "ResStreetAddress",
        "Email",
        "Phone",
        "SSN",
        "ProtectedFlag",
    ]
    t0_rows: list[dict[str, object]] = []
    t1_rows: list[dict[str, object]] = []

    # County 40109 (Oklahoma County): 40 active->active, 15 active->inactive, 4 active->removed
    # (primary on 4 + secondary on 15), 20 inactive->active, 0 inactive->removed (explicit 0),
    # plus 15 new_active entrants, plus 3 Utah MN2 `voters_removed_at_risk` protected voters.
    vid = 1
    for i in range(40):
        party = "DEM" if i < 20 else "REP"
        age = 25 if i < 20 else 52
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40109",
            "Voters_Active": "A",
            "RemovalReason": "",
            "Voters_Age": age,
            "Parties_Description": party,
            "FirstName": f"Jane{vid}",
            "LastName": f"Doe{vid}",
            "ResStreetAddress": f"{vid} Main St",
            "Email": f"v{vid}@example.com",
            "Phone": "405-555-0100",
            "SSN": "1234",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append(dict(row))
        vid += 1

    for i in range(15):
        party = "DEM" if i < 12 else "REP"
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40109",
            "Voters_Active": "A",
            "RemovalReason": "",
            "Voters_Age": 35,
            "Parties_Description": party,
            "FirstName": "Alice",
            "LastName": "Smith",
            "ResStreetAddress": "10 Oak Ave",
            "Email": "a@example.com",
            "Phone": "405-555-0101",
            "SSN": "5678",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "I"})
        vid += 1

    for i in range(4):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40109",
            "Voters_Active": "A",
            "RemovalReason": "MOVED",
            "Voters_Age": 42,
            "Parties_Description": "UNA",
            "FirstName": "Bob",
            "LastName": "Jones",
            "ResStreetAddress": "20 Pine St",
            "Email": "b@example.com",
            "Phone": "405-555-0102",
            "SSN": "9012",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "R"})
        vid += 1

    for i in range(20):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40109",
            "Voters_Active": "I",
            "RemovalReason": "",
            "Voters_Age": 61,
            "Parties_Description": "REP",
            "FirstName": "Carol",
            "LastName": "White",
            "ResStreetAddress": "30 Elm St",
            "Email": "c@example.com",
            "Phone": "405-555-0103",
            "SSN": "3456",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "A"})
        vid += 1

    # 5 protected voters in 40109 (1 <= 5 < 11) testing:
    # - voters_removed_at_risk, voters_removed_private, voters_removed_withheld,
    # - confidential_ind=Y, AND duplicate voter_key where one copy is protected (BOOL_OR)!
    # Because 1 <= 5 < 11, county_t0_total for 40109 MUST be suppressed (NULL)!
    prot_specs = [
        ("voters_removed_at_risk", "N", False),
        ("voters_removed_private", "N", False),
        ("voters_removed_withheld", "N", False),
        ("NORMAL", "Y", False),
        ("voters_removed_at_risk", "N", True),  # duplicate voter_key with non-protected twin!
    ]
    for reason, pflag, add_unprotected_dup in prot_specs:
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40109",
            "Voters_Active": "A",
            "RemovalReason": "",
            "Voters_Age": 31,
            "Parties_Description": "DEM",
            "FirstName": "Protected",
            "LastName": "Survivor",
            "ResStreetAddress": "REDACTED",
            "Email": "priv@example.com",
            "Phone": "405-555-0199",
            "SSN": "9999",
            "ProtectedFlag": pflag,
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "R", "RemovalReason": reason})
        if add_unprotected_dup:
            # Earlier-sorting ACTIVE unprotected duplicate row must NOT override BOOL_OR!
            t1_rows.append({**row, "Voters_Active": "A", "RemovalReason": "", "ProtectedFlag": "N"})
        vid += 1

    # Second county 40143 (Tulsa County) with ZERO protected voters: county_t0_total=79 published!
    for i in range(40):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40143",
            "Voters_Active": "A",
            "RemovalReason": "",
            "Voters_Age": 25 if i < 20 else 52,
            "Parties_Description": "DEM" if i < 20 else "REP",
            "FirstName": f"Tulsa{vid}",
            "LastName": "Voter",
            "ResStreetAddress": "1 River Rd",
            "Email": "t@example.com",
            "Phone": "918-555-0100",
            "SSN": "1111",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append(dict(row))
        vid += 1
    for i in range(15):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40143",
            "Voters_Active": "A",
            "RemovalReason": "",
            "Voters_Age": 35,
            "Parties_Description": "DEM" if i < 12 else "REP",
            "FirstName": "TulsaInact",
            "LastName": "Voter",
            "ResStreetAddress": "2 River Rd",
            "Email": "t2@example.com",
            "Phone": "918-555-0101",
            "SSN": "2222",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "I"})
        vid += 1
    for _ in range(4):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40143",
            "Voters_Active": "A",
            "RemovalReason": "MOVED",
            "Voters_Age": 42,
            "Parties_Description": "UNA",
            "FirstName": "TulsaRem",
            "LastName": "Voter",
            "ResStreetAddress": "3 River Rd",
            "Email": "t3@example.com",
            "Phone": "918-555-0102",
            "SSN": "3333",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "R"})
        vid += 1
    for _ in range(20):
        row = {
            "LALVOTERID": f"OK{vid:06d}",
            "County_FIPS": "40143",
            "Voters_Active": "I",
            "RemovalReason": "",
            "Voters_Age": 61,
            "Parties_Description": "REP",
            "FirstName": "TulsaRet",
            "LastName": "Voter",
            "ResStreetAddress": "4 River Rd",
            "Email": "t4@example.com",
            "Phone": "918-555-0103",
            "SSN": "4444",
            "ProtectedFlag": "N",
        }
        t0_rows.append(row)
        t1_rows.append({**row, "Voters_Active": "A"})
        vid += 1

    # 15 new_active entrants
    for i in range(15):
        t1_rows.append(
            {
                "LALVOTERID": f"OK{vid:06d}",
                "County_FIPS": "40109",
                "Voters_Active": "A",
                "RemovalReason": "",
                "Voters_Age": 19,
                "Parties_Description": "UNA",
                "FirstName": "New",
                "LastName": "Voter",
                "ResStreetAddress": "50 Cedar Ln",
                "Email": "n@example.com",
                "Phone": "405-555-0104",
                "SSN": "0000",
                "ProtectedFlag": "N",
            }
        )
        vid += 1

    t0_csv = _write_csv(tmp_path / "ok_t0.csv", fieldnames, t0_rows)
    t1_csv = _write_csv(tmp_path / "ok_t1.csv", fieldnames, t1_rows)

    mapping_yaml = tmp_path / "custom_l2.yaml"
    mapping_yaml.write_text(
        "\n".join(
            [
                "# Partner custom YAML mapping",
                "columns:",
                "  voter_id: LALVOTERID",
                "  county_fips: County_FIPS",
                "  status: Voters_Active",
                "  status_reason: RemovalReason",
                "  age: Voters_Age",
                "  party: Parties_Description",
                "  confidential_ind: ProtectedFlag",
                "self_reported_race_certified: false",
            ]
        ),
        encoding="utf-8",
    )

    out_dir = tmp_path / "out_ok"
    res = kit.export_partner_churn(
        t0_csv,
        t1_csv,
        out_dir,
        state_abbr="OK",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="l2",
        mapping_file=mapping_yaml,
        data_license="CC-BY-NC-4.0",
    )

    # Race table omitted because L2 does not have certified self-reported race.
    assert res.race_table_emitted is False
    assert set(res.parquets.keys()) == {
        "county_status_transitions",
        "county_age_transitions",
        "county_party_transitions",
    }
    assert not (out_dir / "county_race_transitions.parquet").exists()

    # Verify MN2 protected voters excluded AND county_t0_total suppressed when 1 <= n_prot < 11:
    t1_tbl = pq.read_table(res.parquets["county_status_transitions"])
    t1_list = t1_tbl.to_pylist()
    t1_map = {(r["county_fips_2022"], r["status_transition"]): r for r in t1_list}

    # County 40109 had 5 protected voters (1 <= 5 < 11) -> county_t0_total & churn_rate are NULL.
    assert t1_map[("40109", "active_to_active")]["county_t0_total"] is None
    assert t1_map[("40109", "active_to_active")]["voter_churn_rate"] is None
    assert t1_map[("40109", "active_to_active")]["voter_count"] == 40

    # County 40143 had 0 protected voters -> t0 total = 79 published cleanly!
    assert t1_map[("40143", "active_to_active")]["county_t0_total"] == 79
    assert t1_map[("40143", "active_to_active")]["voter_count"] == 40
    assert t1_map[("40143", "inactive_to_active")]["voter_count"] == 20
    # 0 is cleanly distinct from suppressed NULL!
    assert t1_map[("40143", "inactive_to_removed")]["voter_count"] == 0
    assert t1_map[("40143", "inactive_to_removed")]["is_suppressed"] is False
    # active_to_removed (4) and active_to_inactive (15) are both suppressed on disk with
    # coarsened role "suppressed" (never exposing primary vs secondary lower-bound oracle).
    assert t1_map[("40143", "active_to_removed")]["is_suppressed"] is True
    assert t1_map[("40143", "active_to_removed")]["voter_count"] is None
    assert t1_map[("40143", "active_to_removed")]["voter_churn_rate"] is None
    assert t1_map[("40143", "active_to_removed")]["suppression_role"] == "suppressed"
    assert t1_map[("40143", "active_to_inactive")]["is_suppressed"] is True
    assert t1_map[("40143", "active_to_inactive")]["voter_count"] is None
    assert t1_map[("40143", "active_to_inactive")]["suppression_role"] == "suppressed"

    # Verify zero PII strings or protected-voter counts appear in output files or receipts!
    for name, pq_path in res.parquets.items():
        tbl = pq.read_table(pq_path)
        kit.assert_voter_aggregate_pii_clean(tbl.schema.names, context=name)
        meta = tbl.schema.metadata or {}
        assert meta[b"ddk:mappingProfile"] == b"urn:ddk:odcs:arrow-declaration:3"
        assert meta[b"odcs:apiVersion"] == b"v3.2.0"
        assert meta[b"eavs:data_license"] == b"CC-BY-NC-4.0"

        footer_contract = json.loads(meta[b"odcs:contract"].decode("utf-8"))
        file_contract = json.loads(res.odcs_contracts[name].read_text(encoding="utf-8"))
        assert footer_contract == file_contract
        # Verify Arrow schema matches ODCS contract properties, PK, and dim_county_2022 FK.
        props = file_contract["schema"][0]["properties"]
        assert [p["name"] for p in props] == tbl.schema.names
        pk_names = [p["name"] for p in props if p.get("primaryKey") is True]
        assert "cohort_group" in pk_names
        rels = file_contract["schema"][0]["relationships"]
        assert len(rels) == 1
        assert rels[0]["type"] == "foreignKey"
        assert rels[0]["from"] == f"{name}.county_fips_2022"
        assert rels[0]["to"] == "dim_county_2022.county_fips_2022"
        assert "description" not in rels[0]
        rel_cprops = {
            (cp["vendor"], cp["property"]): cp["value"] for cp in rels[0]["customProperties"]
        }
        assert rel_cprops[("ddk", "match")] == "equal"
        assert rel_cprops[("ddk", "cardinality")] == "many_to_one"
        assert set(tbl.column("suppression_role").to_pylist()).issubset({"none", "suppressed"})
        for fld, prop in zip(tbl.schema, props, strict=True):
            assert (not fld.nullable) == bool(prop["required"])
            assert prop["physicalType"] == kit.arrow_type_to_odcs_minimal(fld.type)["physicalType"]

        rec = json.loads(res.receipts[name].read_text(encoding="utf-8"))
        actual_sha = hashlib.sha256(pq_path.read_bytes()).hexdigest()
        assert rec["parquet_sha256"] == actual_sha
        assert rec["row_count"] == tbl.num_rows
        assert rec["extra_meta"]["data_license"] == "CC-BY-NC-4.0"
        assert rec["extra_meta"]["protected_voter_filter_applied"] is True
        assert "excluded_protected_rows" not in rec["extra_meta"]
        rec_text = res.receipts[name].read_text(encoding="utf-8")
        assert "Protected" not in rec_text and "Survivor" not in rec_text


def test_adversarial_differencing_attack_suite_and_fuzz(tmp_path: Path) -> None:
    """Prove no marginal subtraction, tiny-pair bound, or cross-table leak can recover < 11."""
    # Construct 4 adversarial counties in one synthetic NC self-reported race panel:
    # 37001: pair of 1s [100, 20, 1, 1] -> MUST NOT stop at |S|=2 (R=2 would reveal 1 & 1 exactly!).
    # 37003: cross-table trap: active_to_removed=12 splits [3,3,3,3] in age while 100% DEM in party!
    # 37005: tiny county with total=8 < 11 -> county_t0_total MUST be NULL across all tables!
    # 37007: large county with single small age cell [50, 2] inside active_to_active=52!
    t0_rows: list[dict[str, object]] = []
    t1_rows: list[dict[str, object]] = []
    vid = 1

    def _add(
        county: str,
        st0: str | None,
        st1: str | None,
        age: int,
        party: str,
        race: str,
        n: int,
    ) -> None:
        nonlocal vid
        for _ in range(n):
            base = {
                "ncid": f"NC{vid:07d}",
                "county_fips_2022": county,
                "age_at_year_end": age,
                "party_cd": party,
                "race_code": race,
                "ethnic_code": "NL",
                "confidential_ind": "N",
            }
            if st0 is not None:
                t0_rows.append({**base, "status_cd": st0})
            if st1 is not None:
                t1_rows.append({**base, "status_cd": st1})
            vid += 1

    # County 37001: [100, 20, 1, 1] in t0_panel
    _add("37001", "A", "A", 30, "DEM", "W", 60)
    _add("37001", "A", "A", 50, "REP", "B", 40)
    _add("37001", "A", "I", 30, "DEM", "W", 20)
    _add("37001", "A", "R", 30, "DEM", "W", 1)
    _add("37001", "A", None, 30, "DEM", "W", 1)

    # County 37003: active_to_removed=12 split [3,3,3,3] across 4 age bands, all DEM & White!
    _add("37003", "A", "A", 40, "DEM", "W", 80)
    _add("37003", "A", "I", 40, "REP", "B", 25)
    for age_val in (22, 32, 42, 52):
        _add("37003", "A", "R", age_val, "DEM", "W", 3)

    # County 37005: tiny county total = 8 < 11
    _add("37005", "A", "A", 30, "DEM", "W", 5)
    _add("37005", "A", "I", 40, "REP", "B", 3)

    # County 37007: single small age cell (2) inside active_to_active=52
    _add("37007", "A", "A", 30, "DEM", "W", 35)
    _add("37007", "A", "A", 50, "REP", "B", 15)
    _add("37007", "A", "A", 86, "UNA", "A", 2)

    p0 = tmp_path / "nc_t0.parquet"
    p1 = tmp_path / "nc_t1.parquet"
    pq.write_table(pa.Table.from_pylist(t0_rows), p0)
    pq.write_table(pa.Table.from_pylist(t1_rows), p1)

    out_dir = tmp_path / "out_adv"
    res = kit.export_partner_churn(
        p0,
        p1,
        out_dir,
        state_abbr="NC",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="nc_sbe",
        data_license="CC0-1.0",
        allow_self_reported_race=True,
    )
    assert res.race_table_emitted is True

    # Build exact ground-truth counts for independent adversarial verification.
    t1_map = {
        (r["county_fips_2022"], r["cohort_group"], r["status_transition"]): r
        for r in pq.read_table(res.parquets["county_status_transitions"]).to_pylist()
    }
    # 37001: active_to_inactive (20) MUST be secondary-suppressed alongside the two 1s!
    assert t1_map[("37001", "t0_panel", "active_to_removed")]["is_suppressed"] is True
    assert t1_map[("37001", "t0_panel", "active_to_dropped_from_file")]["is_suppressed"] is True
    assert t1_map[("37001", "t0_panel", "active_to_inactive")]["is_suppressed"] is True
    assert t1_map[("37001", "t0_panel", "active_to_active")]["voter_count"] == 100

    # 37003: active_to_removed (12) MUST be back-suppressed in Table 1 AND in party/race!
    assert t1_map[("37003", "t0_panel", "active_to_removed")]["is_suppressed"] is True
    party_37003_rem = [
        r
        for r in pq.read_table(res.parquets["county_party_transitions"]).to_pylist()
        if r["county_fips_2022"] == "37003" and r["status_transition"] == "active_to_removed"
    ]
    assert party_37003_rem and all(r["is_suppressed"] for r in party_37003_rem)

    # 37005: tiny county total MUST be NULL across all tables!
    assert t1_map[("37005", "t0_panel", "active_to_active")]["county_t0_total"] is None
    assert t1_map[("37005", "t0_panel", "active_to_active")]["voter_churn_rate"] is None

    # Fuzz test: 25 randomized multi-county panels verified by independent differencing auditor.
    rng = random.Random(20261219)
    transitions = [
        ("t0_panel", "active_to_active"),
        ("t0_panel", "active_to_inactive"),
        ("t0_panel", "active_to_removed"),
        ("t0_panel", "inactive_to_active"),
        ("t1_entrants", "new_active"),
        ("t1_entrants", "new_inactive"),
    ]
    for trial in range(25):
        ft0: list[dict[str, object]] = []
        ft1: list[dict[str, object]] = []
        exact_t1: dict[tuple[str, str, str], int] = {}
        exact_2d: dict[str, dict[tuple[str, str, str, str], int]] = {
            "age": {},
            "party": {},
            "race": {},
        }
        fvid = 1
        for c_idx in range(3):
            county = f"37{c_idx * 2 + 1:03d}"
            for coh, tr in kit.CANONICAL_CORE_TRANSITIONS:
                exact_t1[(county, coh, tr)] = 0
            for coh, tr in transitions:
                # Mix zeros, tiny <11 cells, medium cells, and large cells.
                bucket = rng.choice([0, 1, 2, 3, 5, 10, 12, 18, 45])
                if bucket == 0:
                    continue
                exact_t1[(county, coh, tr)] = bucket
                st0_map = {
                    "active_to_active": ("A", "A"),
                    "active_to_inactive": ("A", "I"),
                    "active_to_removed": ("A", "R"),
                    "inactive_to_active": ("I", "A"),
                    "new_active": (None, "A"),
                    "new_inactive": (None, "I"),
                }
                s0, s1 = st0_map[tr]
                for _ in range(bucket):
                    age_v = rng.choice([19, 27, 44, 67])
                    band = (
                        "18-19"
                        if age_v == 19
                        else ("25-29" if age_v == 27 else ("40-44" if age_v == 44 else "65-69"))
                    )
                    pty = rng.choice(["DEM", "REP", "UNA"])
                    rc_code = rng.choice(["W", "B", "A"])
                    rc_norm = {"W": "WHITE", "B": "BLACK", "A": "ASIAN_PI"}[rc_code]
                    rec = {
                        "ncid": f"F{trial}_{fvid}",
                        "county_fips_2022": county,
                        "age_at_year_end": age_v,
                        "party_cd": pty,
                        "race_code": rc_code,
                        "ethnic_code": "NL",
                        "confidential_ind": "N",
                    }
                    if s0 is not None:
                        ft0.append({**rec, "status_cd": s0})
                    if s1 is not None:
                        ft1.append({**rec, "status_cd": s1})
                    exact_2d["age"][(county, coh, band, tr)] = (
                        exact_2d["age"].get((county, coh, band, tr), 0) + 1
                    )
                    exact_2d["party"][(county, coh, pty, tr)] = (
                        exact_2d["party"].get((county, coh, pty, tr), 0) + 1
                    )
                    exact_2d["race"][(county, coh, rc_norm, tr)] = (
                        exact_2d["race"].get((county, coh, rc_norm, tr), 0) + 1
                    )
                    fvid += 1
        if not ft0 or not ft1:
            continue
        tp0 = tmp_path / f"fuzz_{trial}_t0.parquet"
        tp1 = tmp_path / f"fuzz_{trial}_t1.parquet"
        pq.write_table(pa.Table.from_pylist(ft0), tp0)
        pq.write_table(pa.Table.from_pylist(ft1), tp1)
        fout = tmp_path / f"fuzz_out_{trial}"
        kit.export_partner_churn(
            tp0,
            tp1,
            fout,
            state_abbr="NC",
            t0_date="2024-11-05",
            t1_date="2026-11-03",
            preset="nc_sbe",
            allow_self_reported_race=True,
        )
        _audit_no_marginal_recovery(fout, exact_t1=exact_t1, exact_2d=exact_2d, min_k=11)


def test_constructive_attacks_a_and_b_blocked(tmp_path: Path) -> None:
    """Mandatory regression for BLOCKER-1 constructive cross-table attacks A and B."""
    t0_rows: list[dict[str, object]] = []
    t1_rows: list[dict[str, object]] = []
    exact_t1: dict[tuple[str, str, str], int] = {}
    exact_2d: dict[str, dict[tuple[str, str, str, str], int]] = {
        "age": {},
        "party": {},
        "race": {},
    }
    for county in ("37001", "37002"):
        for coh, tr in kit.CANONICAL_CORE_TRANSITIONS:
            exact_t1[(county, coh, tr)] = 0

    vid = 1

    def _age_band(age_v: int) -> str:
        if age_v < 20:
            return "18-19"
        if age_v >= 85:
            return "85+"
        lo = (age_v // 5) * 5
        return f"{lo}-{lo + 4}"

    def _add(
        county: str,
        st0: str,
        st1: str,
        tr_name: str,
        age_v: int,
        party: str,
        race_code: str,
        race_norm: str,
        n: int,
    ) -> None:
        nonlocal vid
        band = _age_band(age_v)
        eth = "HL" if race_norm == "HISPANIC" else "NL"
        for _ in range(n):
            rec = {
                "ncid": f"ATK{vid:06d}",
                "county_fips_2022": county,
                "age_at_year_end": age_v,
                "party_cd": party,
                "race_code": race_code,
                "ethnic_code": eth,
                "confidential_ind": "N",
            }
            t0_rows.append({**rec, "status_cd": st0})
            t1_rows.append({**rec, "status_cd": st1})
            vid += 1
        exact_t1[(county, "t0_panel", tr_name)] += n
        exact_2d["age"][(county, "t0_panel", band, tr_name)] = (
            exact_2d["age"].get((county, "t0_panel", band, tr_name), 0) + n
        )
        exact_2d["party"][(county, "t0_panel", party, tr_name)] = (
            exact_2d["party"].get((county, "t0_panel", party, tr_name), 0) + n
        )
        exact_2d["race"][(county, "t0_panel", race_norm, tr_name)] = (
            exact_2d["race"].get((county, "t0_panel", race_norm, tr_name), 0) + n
        )

    # Attack A (County 37001, tot = 86):
    # active_to_active = 70 (single age/party/race bucket),
    # active_to_inactive = 15 spread 1 voter across each of 15 distinct 5-year age bands,
    # active_to_removed = 1 (single voter).
    # Without joint slack check, R_H = 16 with 15 + 1 = 16 suppressed age rows -> exact 1s!
    _add("37001", "A", "A", "active_to_active", 32, "DEM", "W", "WHITE", 70)
    fifteen_ages = [19, 22, 27, 32, 37, 42, 47, 52, 57, 62, 67, 72, 77, 82, 86]
    for age_v in fifteen_ages:
        _add("37001", "A", "I", "active_to_inactive", age_v, "DEM", "W", "WHITE", 1)
    _add("37001", "A", "R", "active_to_removed", 32, "DEM", "W", "WHITE", 1)

    # Attack B (County 37002, tot = 122):
    # active_to_active = 100,
    # hidden transitions:
    #   active_to_inactive = 11 across 5 party buckets (DEM, REP, UNA, OTH, UNK) -> LB=5,
    #   active_to_removed  =  7 across 7 distinct age bands -> LB=7,
    #   inactive_to_active =  4 across 4 distinct race buckets -> LB=4.
    # Joint lower bound sum(LB) = 5 + 7 + 4 = 16 vs R_H = 22 -> slack = 6 < 10!
    _add("37002", "A", "A", "active_to_active", 32, "DEM", "W", "WHITE", 100)
    party_5 = [("DEM", 3), ("REP", 2), ("UNA", 2), ("OTH", 2), ("UNK", 2)]
    for pty, cnt in party_5:
        _add("37002", "A", "I", "active_to_inactive", 32, pty, "W", "WHITE", cnt)
    for age_v in (19, 22, 27, 32, 37, 42, 47):
        _add("37002", "A", "R", "active_to_removed", age_v, "DEM", "W", "WHITE", 1)
    for rcode, rnorm in (("W", "WHITE"), ("B", "BLACK"), ("W", "HISPANIC"), ("A", "ASIAN_PI")):
        _add("37002", "I", "A", "inactive_to_active", 32, "DEM", rcode, rnorm, 1)

    p0 = tmp_path / "atk_t0.parquet"
    p1 = tmp_path / "atk_t1.parquet"
    pq.write_table(pa.Table.from_pylist(t0_rows), p0)
    pq.write_table(pa.Table.from_pylist(t1_rows), p1)

    out_dir = tmp_path / "atk_out"
    kit.export_partner_churn(
        p0,
        p1,
        out_dir,
        state_abbr="NC",
        t0_date="2024-11-05",
        t1_date="2026-11-03",
        preset="nc_sbe",
        allow_self_reported_race=True,
    )

    # Independent adversarial auditor MUST pass both single-dim and joint multi-dim slack checks!
    _audit_no_marginal_recovery(out_dir, exact_t1=exact_t1, exact_2d=exact_2d, min_k=11)

    # Confirm the fix actually engaged (either active_to_active suppressed or county_t0_total NULL).
    t1_rows_out = pq.read_table(out_dir / "county_status_transitions.parquet").to_pylist()
    for county in ("37001", "37002"):
        aa = next(
            r
            for r in t1_rows_out
            if r["county_fips_2022"] == county and r["status_transition"] == "active_to_active"
        )
        assert aa["is_suppressed"] or aa["county_t0_total"] is None


def _load_pinned_refspec_definitions(
    bundle_path: Path,
    expected_sha256: str,
) -> dict[str, dict[str, object]]:
    """Load and SHA-256 verify RefSpec definitions-bundle.v1.json using only stdlib."""
    data = bundle_path.read_bytes()
    if hashlib.sha256(data).hexdigest() != expected_sha256.lower():
        raise ValueError(f"{bundle_path} differs from the pinned SHA-256")
    doc = json.loads(data)
    if not isinstance(doc, dict) or "schemaVersion" not in doc:
        raise ValueError("Definitions bundle is missing schemaVersion")
    if type(doc["schemaVersion"]) is not int or doc["schemaVersion"] != 1:
        raise ValueError("Unsupported definitions bundle version")
    definitions = doc.get("definitions")
    if not isinstance(definitions, dict):
        raise ValueError("Definitions bundle is missing definitions object")
    return definitions


def _verify_partner_kit_concepts_against_bundle(
    bundle_path: Path,
    expected_sha256: str,
    concept_defs: dict[str, dict[str, object]],
    mapping: dict[str, str],
) -> None:
    """Verify Partner Kit geography concept dicts against the pinned RefSpec bundle."""
    definitions = _load_pinned_refspec_definitions(bundle_path, expected_sha256)
    for col_name, ref_id in mapping.items():
        if ref_id not in definitions:
            raise ValueError(f"Definition {ref_id!r} is missing from the pinned RefSpec bundle")
        if col_name not in concept_defs:
            raise ValueError(f"Partner Kit concept {col_name!r} is missing")
        ref = definitions[ref_id]
        cprops = {
            (str(cp["vendor"]), str(cp["property"])): cp["value"]
            for cp in ref.get("customProperties", ())
            if isinstance(cp, dict)
        }
        local = concept_defs[col_name]
        expected_opts = ref.get("logicalTypeOptions")
        if not isinstance(expected_opts, dict) or not isinstance(expected_opts.get("pattern"), str):
            raise ValueError(f"Definition {ref_id!r} is missing logicalTypeOptions.pattern")
        expected_pattern = expected_opts["pattern"]
        for bad_tok in (r"\d", r"\w", r"\s", "(?=", "(?!", "(?<="):
            if bad_tok in expected_pattern:
                raise ValueError(f"Non-RE2 token {bad_tok!r} in {ref_id}")
        if local["urn"] != cprops[("ddk", "concept")]:
            raise ValueError(f"{col_name} URN drifted from {ref_id}")
        if local["kind"] != cprops[("ddk", "conceptKind")]:
            raise ValueError(f"{col_name} kind drifted from {ref_id}")
        if local["pattern"] != expected_pattern:
            raise ValueError(f"{col_name} pattern drifted from {ref_id}")
        if local["description"] != ref["description"]:
            raise ValueError(f"{col_name} description drifted from {ref_id}")


def test_partner_kit_concept_defs_match_refspec_geo_iris() -> None:
    """Partner kit ODCS concepts match pinned RefSpec definitions-bundle.v1.json via stdlib."""
    if not REFSPEC_BUNDLE_PATH.is_file():
        pytest.skip("Standalone partner-kit checkout outside eavs_clc monorepo")
    _verify_partner_kit_concepts_against_bundle(
        REFSPEC_BUNDLE_PATH,
        REFSPEC_BUNDLE_SHA256,
        kit._CONCEPT_DEFS,
        {
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
    )


def test_partner_kit_refspec_bundle_rejects_drift_and_tampering(tmp_path: Path) -> None:
    """Partner Kit RefSpec parity check fails closed on drift, tampering, and missing IDs."""
    if not REFSPEC_BUNDLE_PATH.is_file():
        pytest.skip("Standalone partner-kit checkout outside eavs_clc monorepo")
    drifted = {
        **kit._CONCEPT_DEFS,
        "county_fips_2022": {
            **kit._CONCEPT_DEFS["county_fips_2022"],
            "pattern": r"^[0-9]{4}$",
        },
    }
    with pytest.raises(ValueError, match="county_fips_2022 pattern drifted"):
        _verify_partner_kit_concepts_against_bundle(
            REFSPEC_BUNDLE_PATH,
            REFSPEC_BUNDLE_SHA256,
            drifted,
            {"county_fips_2022": "county-fips-2022"},
        )
    with pytest.raises(ValueError, match="SHA-256"):
        _verify_partner_kit_concepts_against_bundle(
            REFSPEC_BUNDLE_PATH,
            "0" * 64,
            kit._CONCEPT_DEFS,
            {"State_Abbr": "state-abbr"},
        )
    with pytest.raises(ValueError, match="missing from the pinned RefSpec bundle"):
        _verify_partner_kit_concepts_against_bundle(
            REFSPEC_BUNDLE_PATH,
            REFSPEC_BUNDLE_SHA256,
            kit._CONCEPT_DEFS,
            {"State_Abbr": "nonexistent-refspec-id"},
        )
    for bad_payload, expected_msg in (
        ({"definitions": {}}, "schemaVersion"),
        ({"schemaVersion": True, "definitions": {}}, "Unsupported definitions bundle version"),
        ({"schemaVersion": 1.0, "definitions": {}}, "Unsupported definitions bundle version"),
    ):
        bad_bundle = tmp_path / "bad-bundle.json"
        raw = json.dumps(bad_payload).encode()
        bad_bundle.write_bytes(raw)
        with pytest.raises(ValueError, match=expected_msg):
            _load_pinned_refspec_definitions(bad_bundle, hashlib.sha256(raw).hexdigest())
