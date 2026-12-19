"""Unit, receipt-integrity, hygiene, and real-data tests for Wave 7-A (Law-in-Force & Purcell)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pytest

from companions.common import assert_entity_grain_pii_clean, receipt_path_for
from companions.litigation.purcell_shadow_docket import (
    DATASET_SPECS as LIT_SPECS,
)
from companions.litigation.purcell_shadow_docket import (
    TABLE_SCHEMAS as LIT_SCHEMAS,
)
from companions.litigation.purcell_shadow_docket import (
    ingest_purcell_litigation_bundle,
    load_all_purcell_litigation_tables,
    summarize_litigation_by_state_cycle,
    verify_purcell_litigation_bundle,
    write_purcell_litigation_table,
)
from companions.policy.law_in_force import (
    COVI_RAW_CORE_SCHEMA,
    EVENTS_SCHEMA,
    ingest_law_in_force_bundle,
    load_all_law_in_force_tables,
    query_law_in_force,
    reconcile_tpm_vs_covi,
    verify_law_in_force_bundle,
    write_law_in_force_table,
)
from companions.policy.law_in_force import (
    DATASET_SPECS as POLICY_SPECS,
)
from companions.policy.law_in_force import (
    TABLE_SCHEMAS as POLICY_SCHEMAS,
)
from eavs.io import apply_arrow_schema

PROJ_ROOT = Path(__file__).resolve().parents[1]


def _make_sample_events_df() -> pd.DataFrame:
    rows = [
        # Baseline statute effective 2016-01-01
        {
            "event_id": "nc-mail-base",
            "State_Abbr": "NC",
            "policy": "mail_eligibility",
            "value": "no_excuse",
            "days": None,
            "effective_date": "2016-01-01",
            "effective_precision": "on_or_before",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "N.C. Gen. Stat. § 163-226",
            "citation_normalized": "N.C. Gen. Stat. § 163-226",
            "citation_all_parsed": "N.C. Gen. Stat. § 163-226",
            "citation_parser": "eyecite+citeurl",
            "citation_parsed_flag": True,
            "citation_url": "https://www.ncleg.gov/",
            "source_url": "https://timesplacesandmanner.org/",
            "enacted_date": None,
            "first_election": "2016-general",
            "supersedes_event_id": None,
            "direction": None,
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        # Temporary judicial consent decree for 2020 election ending 2020-11-13
        {
            "event_id": "nc-cure-base",
            "State_Abbr": "NC",
            "policy": "mail_cure",
            "value": "none",
            "days": None,
            "effective_date": "2016-01-01",
            "effective_precision": "on_or_before",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "N.C. Gen. Stat. § 163-231",
            "citation_normalized": "N.C. Gen. Stat. § 163-231",
            "citation_all_parsed": "N.C. Gen. Stat. § 163-231",
            "citation_parser": "eyecite+citeurl",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": None,
            "first_election": "2016-general",
            "supersedes_event_id": None,
            "direction": None,
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        {
            "event_id": "nc-cure-2020-consent",
            "State_Abbr": "NC",
            "policy": "mail_cure",
            "value": "notice_and_cure",
            "days": 9,
            "effective_date": "2020-10-02",
            "effective_precision": "exact",
            "end_date": "2020-11-04",
            "ends_kind": "expired",
            "is_temporary": True,
            "is_judicial_override": True,
            "source_type": "consent_decree",
            "citation_raw": "N.C. Alliance v. NCSBE, No. 20-CVS-8881",
            "citation_normalized": "N.C. Alliance v. NCSBE, No. 20-CVS-8881",
            "citation_all_parsed": "N.C. Alliance v. NCSBE, No. 20-CVS-8881",
            "citation_parser": "structured_statute_regex",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2020-10-02",
            "first_election": "2020-general",
            "supersedes_event_id": None,
            "direction": "expand",
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        # Judicial stay overriding voter_id temporarily in AR
        {
            "event_id": "ar-vid-base",
            "State_Abbr": "AR",
            "policy": "voter_id",
            "value": "strict_photo",
            "days": None,
            "effective_date": "2017-08-01",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "Ark. Code Ann. § 7-5-201",
            "citation_normalized": "Ark. Code Ann. § 7-5-201",
            "citation_all_parsed": "Ark. Code Ann. § 7-5-201",
            "citation_parser": "eyecite+citeurl",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2017-03-27",
            "first_election": "2018-general",
            "supersedes_event_id": None,
            "direction": "restrict",
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        {
            "event_id": "ar-vid-2018-inj",
            "State_Abbr": "AR",
            "policy": "voter_id",
            "value": "non_strict_non_photo",
            "days": None,
            "effective_date": "2018-04-26",
            "effective_precision": "exact",
            "end_date": "2018-05-02",
            "ends_kind": "stayed",
            "is_temporary": True,
            "is_judicial_override": True,
            "source_type": "court_order",
            "citation_raw": "Haas v. Martin, No. 60CV-18-752",
            "citation_normalized": "Haas v. Martin, No. 60CV-18-752",
            "citation_all_parsed": "Haas v. Martin, No. 60CV-18-752",
            "citation_parser": "structured_statute_regex",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2018-04-26",
            "first_election": None,
            "supersedes_event_id": None,
            "direction": "expand",
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        # Supersession without explicit end_date on baseline
        {
            "event_id": "nc-mail-2023",
            "State_Abbr": "NC",
            "policy": "mail_eligibility",
            "value": "no_excuse_witness",
            "days": None,
            "effective_date": "2023-10-10",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "S.L. 2023-140",
            "citation_normalized": "S.L. 2023-140",
            "citation_all_parsed": "S.L. 2023-140",
            "citation_parser": "structured_statute_regex",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2023-10-10",
            "first_election": "2024-general",
            "supersedes_event_id": "nc-mail-base",
            "direction": "restrict",
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        # Multi-ID semicolon supersession (mirrors KS Fish v. Kobach chain)
        {
            "event_id": "ks-dpoc-a",
            "State_Abbr": "KS",
            "policy": "no_dpoc",
            "value": "dpoc_required",
            "days": None,
            "effective_date": "2016-01-01",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "Kan. Stat. Ann. § 25-2309",
            "citation_normalized": "Kan. Stat. Ann. § 25-2309",
            "citation_all_parsed": "Kan. Stat. Ann. § 25-2309",
            "citation_parser": "eyecite",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": None,
            "first_election": "2016-general",
            "supersedes_event_id": None,
            "direction": None,
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        {
            "event_id": "ks-dpoc-b",
            "State_Abbr": "KS",
            "policy": "no_dpoc",
            "value": "enjoined_temp",
            "days": None,
            "effective_date": "2020-04-29",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": True,
            "is_judicial_override": True,
            "source_type": "court_order",
            "citation_raw": "Fish v. Kobach",
            "citation_normalized": "Fish v. Kobach",
            "citation_all_parsed": "Fish v. Kobach",
            "citation_parser": "structured_statute_regex",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": None,
            "first_election": None,
            "supersedes_event_id": None,
            "direction": None,
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
        {
            "event_id": "ks-dpoc-affirmed",
            "State_Abbr": "KS",
            "policy": "no_dpoc",
            "value": "no_dpoc_required",
            "days": None,
            "effective_date": "2020-04-29",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": True,
            "source_type": "court_order",
            "citation_raw": "Fish v. Schwab, 957 F.3d 1105 (10th Cir. 2020)",
            "citation_normalized": "957 F.3d 1105",
            "citation_all_parsed": "957 F.3d 1105",
            "citation_parser": "eyecite+citeurl",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2020-04-29",
            "first_election": "2020-general",
            "supersedes_event_id": "ks-dpoc-a;ks-dpoc-b",
            "direction": "expand",
            "locations": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        },
    ]
    return apply_arrow_schema(pd.DataFrame(rows), EVENTS_SCHEMA)


def _make_sample_context_df() -> pd.DataFrame:
    rows = [
        {
            "event_id": "va-vra-2021",
            "State_Abbr": "VA",
            "layer": "state_vra",
            "value": "comprehensive",
            "effective_date": "2021-07-01",
            "effective_precision": "exact",
            "end_date": None,
            "ends_kind": None,
            "is_temporary": False,
            "is_judicial_override": False,
            "source_type": "statute",
            "citation_raw": "Va. Code Ann. § 24.2-125",
            "citation_normalized": "Va. Code Ann. § 24.2-125",
            "citation_all_parsed": "Va. Code Ann. § 24.2-125",
            "citation_parser": "eyecite+citeurl",
            "citation_parsed_flag": True,
            "citation_url": None,
            "source_url": None,
            "enacted_date": "2021-03-31",
            "supersedes_event_id": None,
            "notes": None,
            "source_name": "TPM",
            "data_license": "CC-BY-4.0",
        }
    ]
    return apply_arrow_schema(pd.DataFrame(rows), POLICY_SCHEMAS["law_in_force_context"])


def test_dataset_specs_contracts_and_pii_clean() -> None:
    """All 10 Wave 7-A DatasetSpecs have unique IDs, dim_state FKs, and PII-clean schemas."""
    all_specs = {**POLICY_SPECS, **LIT_SPECS}
    assert len(all_specs) == 10
    assert len({s.dataset_id for s in all_specs.values()}) == 10
    assert len({s.physical_name for s in all_specs.values()}) == 10

    for name, spec in all_specs.items():
        assert spec.tier == "C"
        assert spec.entity_grain == "voter_aggregate"
        assert spec.primary_key
        assert spec.physical_name and spec.physical_name.endswith(".parquet")
        assert "\u2014" not in spec.description and "\u2013" not in spec.description

    for name, schema in {**POLICY_SCHEMAS, **LIT_SCHEMAS}.items():
        empty_df = apply_arrow_schema(pd.DataFrame(), schema)
        assert_entity_grain_pii_clean(empty_df, entity_grain="voter_aggregate", context=name)
        assert "voter_id" not in empty_df.columns

    covi_empty = apply_arrow_schema(
        pd.DataFrame(), list(COVI_RAW_CORE_SCHEMA) + [("absenteeexcusereq", pa.float64())]
    )
    assert_entity_grain_pii_clean(covi_empty, entity_grain="voter_aggregate", context="covi")


def test_query_law_in_force_temporal_intervals_and_judicial_stay() -> None:
    """query_law_in_force honors half-open [eff, end), stays, supersession, and domain aliases."""
    events_df = _make_sample_events_df()
    context_df = _make_sample_context_df()

    # Consent decree active on 2020-11-03 Election Day
    q_el = query_law_in_force(
        "NC", "2020-11-03", "mail_cure", events_df=events_df, context_df=context_df
    )
    assert len(q_el) == 1
    assert q_el.iloc[0]["value"] == "notice_and_cure"
    assert bool(q_el.iloc[0]["is_judicial_override"]) is True
    assert int(q_el.iloc[0]["days"]) == 9

    # Half-open boundary: on end_date=2020-11-04 the decree has expired -> reverts to statute
    q_after = query_law_in_force(
        "NC", "2020-11-04", "mail_cure", events_df=events_df, context_df=context_df
    )
    assert len(q_after) == 1
    assert q_after.iloc[0]["value"] == "none"
    assert bool(q_after.iloc[0]["is_judicial_override"]) is False

    # Judicial stay on voter_id via PII-safe alias "voter_identification"
    q_inj = query_law_in_force(
        "AR", "2018-04-28", "voter_identification", events_df=events_df, include_context=False
    )
    assert len(q_inj) == 1
    assert q_inj.iloc[0]["value"] == "non_strict_non_photo"
    assert bool(q_inj.iloc[0]["is_judicial_override"]) is True

    # Stayed on 2018-05-02 -> strict_photo statute restored
    q_stayed = query_law_in_force(
        "AR", "2018-05-02", "voter_id", events_df=events_df, include_context=False
    )
    assert len(q_stayed) == 1
    assert q_stayed.iloc[0]["value"] == "strict_photo"

    # Supersession without end_date on baseline
    q_sup = query_law_in_force(
        "NC", "2024-11-05", "mail_eligibility", events_df=events_df, include_context=False
    )
    assert len(q_sup) == 1
    assert q_sup.iloc[0]["event_id"] == "nc-mail-2023"
    assert q_sup.iloc[0]["value"] == "no_excuse_witness"

    # Semicolon-delimited multi-ID supersession (MINOR-1): permanent ruling supersedes
    # same-day temporary event listed after ';' in supersedes_event_id
    q_multi = query_law_in_force(
        "KS", "2020-11-03", "no_dpoc", events_df=events_df, include_context=False
    )
    assert len(q_multi) == 1
    assert q_multi.iloc[0]["event_id"] == "ks-dpoc-affirmed"
    assert q_multi.iloc[0]["value"] == "no_dpoc_required"

    # Context layer resolution
    q_ctx = query_law_in_force(
        "VA", "2024-11-05", "state_vra", events_df=events_df, context_df=context_df
    )
    assert len(q_ctx) == 1
    assert q_ctx.iloc[0]["record_kind"] == "context"
    assert q_ctx.iloc[0]["value"] == "comprehensive"

    # Invalid inputs fail closed
    with pytest.raises(ValueError, match="State_Abbr"):
        query_law_in_force("North Carolina", "2024-11-05", events_df=events_df)
    with pytest.raises(ValueError):
        query_law_in_force("NC", "2020-02-30", events_df=events_df)


def test_reconcile_tpm_vs_covi_surfaces_disagreements_and_covid_snapshot() -> None:
    """TPM-vs-COVI reconciliation reports genuine disagreements and separates 2020 vs 2020CCOVI."""
    tpm_df = pd.DataFrame(
        [
            {
                "State_Abbr": "AL",
                "Year": 2020,
                "mail_eligibility": "excuse_covid_accepted",
                "mail_automatic": "none",
                "same_day_registration": "no",
                "online_registration": "yes",
                "automatic_registration": "no",
                "early_voting": "none",
                "permanent_mail_list": "none",
                "voter_identification": "non_strict_photo",
            }
        ]
    )
    covi_df = pd.DataFrame(
        [
            {
                "State_Abbr": "AL",
                "Year": 2020,
                "sheet_name": "2020",
                "is_covid_emergency_snapshot": False,
                "absenteeexcusereq": 1.0,  # disagrees with TPM COVID-accepted rule
                "noallmailvoting": 1.0,
                "nosamedayreg": 1.0,
                "noonlineregistration": 0.0,
                "noautomaticregdmv": 1.0,
                "noearlyvote": 1.0,
                "nopermanentabsentee": 1.0,
                "nonstrictphoto": 1.0,
            },
            {
                "State_Abbr": "AL",
                "Year": 2020,
                "sheet_name": "2020CCOVI",
                "is_covid_emergency_snapshot": True,
                "absenteeexcusereq": 0.0,  # agrees with TPM COVID-accepted rule
                "noallmailvoting": 1.0,
                "nosamedayreg": 1.0,
                "noonlineregistration": 0.0,
                "noautomaticreg": 1.0,
                "noearlyvote": 1.0,
                "nopermanentabsentee": 1.0,
                "nonstrictphoto": 1.0,
            },
        ]
    )

    base_df, base_sum = reconcile_tpm_vs_covi(tpm_df, covi_df, use_covid_sheet_for_2020=False)
    assert int(base_df.iloc[0]["disagreement_count"]) == 1
    assert base_df.iloc[0]["disagreement_rules"] == "mail_excuse_required"
    assert base_sum["total_rule_agreements"] == 7
    assert base_sum["total_rule_disagreements"] == 1

    cov_df, cov_sum = reconcile_tpm_vs_covi(tpm_df, covi_df, use_covid_sheet_for_2020=True)
    assert int(cov_df.iloc[0]["disagreement_count"]) == 0
    assert cov_sum["overall_agreement_rate"] == 1.0


def test_policy_and_litigation_receipt_roundtrip_and_fail_closed(tmp_path: Path) -> None:
    """Write, verify, load, ingest, and test fail-closed tampering across all 10 tables."""
    src_dir = tmp_path / "bundle"
    data_dir = tmp_path / "data_root"
    src_dir.mkdir()

    # Write all 6 policy Parquets
    write_law_in_force_table(
        _make_sample_events_df(),
        "law_in_force_events",
        src_dir,
        source_urls=["https://timesplacesandmanner.org/api/v1/events.csv"],
    )
    write_law_in_force_table(
        apply_arrow_schema(
            pd.DataFrame([{"State_Abbr": "NC", "Year": 2024, "election_date": "2024-11-05"}]),
            POLICY_SCHEMAS["law_in_force_elections"],
        ),
        "law_in_force_elections",
        src_dir,
        source_urls=["https://timesplacesandmanner.org/api/v1/elections.csv"],
    )
    write_law_in_force_table(
        _make_sample_context_df(),
        "law_in_force_context",
        src_dir,
        source_urls=["https://timesplacesandmanner.org/api/v1/context/state_vra.csv"],
    )
    covi_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "Year": 2020,
                    "State_Abbr": "NC",
                    "sheet_name": "2020",
                    "is_covid_emergency_snapshot": False,
                    "effective_date": "2020-11-03",
                    "source_type": "statute",
                    "data_license": "CC0-1.0",
                    "absenteeexcusereq": 0.0,
                }
            ]
        ),
        list(COVI_RAW_CORE_SCHEMA) + [("absenteeexcusereq", pa.float64())],
    )
    write_law_in_force_table(
        covi_df,
        "covi_raw_statutory_1996_2024",
        src_dir,
        source_urls=["https://doi.org/10.7910/DVN/ELZ5RT"],
    )
    write_law_in_force_table(
        apply_arrow_schema(
            pd.DataFrame([{"State_Abbr": "NC", "has_audit_law_record": True}]),
            POLICY_SCHEMAS["verified_voting_audit_recount_laws"],
        ),
        "verified_voting_audit_recount_laws",
        src_dir,
        source_urls=["https://verifiedvoting.org/wp-json/wp/v2/auditlaw"],
    )
    write_law_in_force_table(
        apply_arrow_schema(
            pd.DataFrame([{"State_Abbr": "NC", "Year": 2024, "election_date": "2024-11-05"}]),
            POLICY_SCHEMAS["law_in_force_master_panel"],
        ),
        "law_in_force_master_panel",
        src_dir,
        source_urls=["https://timesplacesandmanner.org/api/v1/elections.csv"],
    )

    # Write all 4 litigation Parquets
    for tbl_name, sample_row in (
        (
            "purcell_litigation_cases",
            {
                "case_uid": "dd:1",
                "source_feed": "democracy_docket",
                "State_Abbr": "NC",
                "Year": 2024,
                "date_filed": "2024-10-15",
                "effective_date": "2024-10-15",
                "case_name": "NC Mail Ballot Challenge",
                "purcell_mentioned_flag": True,
                "emergency_relief_flag": True,
                "is_voting_rights_case": True,
            },
        ),
        (
            "scotus_shadow_docket_elections",
            {
                "shadow_record_uid": "sd:1",
                "docket_number": "24A164",
                "term": 2023,
                "date": "2024-08-22",
                "effective_date": "2024-08-22",
                "Year": 2024,
                "State_Abbr": "AZ",
                "emergency_application": True,
                "relief_granted": True,
                "is_election_case": True,
                "is_purcell_related": True,
            },
        ),
        (
            "scotus_shadow_docket_annual_summary",
            {
                "term": 2023,
                "total_orders": 100,
                "emergency_application_count": 10,
                "election_case_count": 3,
            },
        ),
        (
            "courtlistener_purcell_citations",
            {
                "edge_uid": "cl:145774:999",
                "cited_landmark_name": "Purcell v. Gonzalez",
                "cited_landmark_citation": "549 U.S. 1",
                "is_purcell_citation": True,
                "State_Abbr": "NC",
                "date_filed": "2024-09-01",
                "effective_date": "2024-09-01",
                "Year": 2024,
            },
        ),
    ):
        write_purcell_litigation_table(
            apply_arrow_schema(pd.DataFrame([sample_row]), LIT_SCHEMAS[tbl_name]),
            tbl_name,
            src_dir,
            source_urls=["https://example.org/test"],
        )

    assert len(verify_law_in_force_bundle(src_dir)) == 6
    assert len(verify_purcell_litigation_bundle(src_dir)) == 4
    loaded_pol = load_all_law_in_force_tables(source_dir=src_dir)
    loaded_lit = load_all_purcell_litigation_tables(source_dir=src_dir)
    assert len(loaded_pol) == 6
    assert len(loaded_lit) == 4

    # Ingest copies cleanly into Tier C data_dir and re-verifies
    ingest_law_in_force_bundle(src_dir, data_dir=data_dir)
    ingest_purcell_litigation_bundle(src_dir, data_dir=data_dir)
    assert len(load_all_law_in_force_tables(data_dir=data_dir)) == 6
    assert len(load_all_purcell_litigation_tables(data_dir=data_dir)) == 4

    # Cycle summary helper (pre-election window (2022-11-08, 2024-11-05])
    cyc = summarize_litigation_by_state_cycle(
        loaded_lit["purcell_litigation_cases"],
        shadow_df=loaded_lit["scotus_shadow_docket_elections"],
        cl_cites_df=loaded_lit["courtlistener_purcell_citations"],
        cycle_years=(2024,),
    )
    nc_row = cyc.loc[cyc["State_Abbr"] == "NC"].iloc[0]
    assert int(nc_row["pre_election_dd_cases_count"]) == 1
    assert int(nc_row["pre_election_purcell_cases_count"]) == 1
    assert int(nc_row["pre_election_courtlistener_purcell_cites_count"]) == 1
    assert int(nc_row["post_election_90d_dd_cases_count"]) == 0

    # Fail closed on SHA-256 tamper
    target_pq = src_dir / "law_in_force_events.parquet"
    target_pq.write_bytes(target_pq.read_bytes() + b"\x00")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        verify_law_in_force_bundle(src_dir, tables=("law_in_force_events",))

    # Fail closed on missing receipt
    lit_pq = src_dir / "purcell_litigation_cases.parquet"
    receipt_path_for(lit_pq).unlink()
    with pytest.raises(FileNotFoundError, match="Missing sibling provenance receipt"):
        verify_purcell_litigation_bundle(src_dir, tables=("purcell_litigation_cases",))


def test_summarize_litigation_look_ahead_free_and_per_feed() -> None:
    """Pre-election counts exclude post-Election-Day filings and separate feeds (BLOCKER-3)."""
    cases_df = apply_arrow_schema(
        pd.DataFrame(
            [
                # Pre-election GA case in BOTH Democracy Docket and Healthy Elections 2020
                {
                    "case_uid": "dd:ga1",
                    "source_feed": "democracy_docket",
                    "State_Abbr": "GA",
                    "Year": 2020,
                    "date_filed": "2020-09-15",
                    "effective_date": "2020-09-15",
                    "case_name": "Fair Fight v. Raffensperger",
                    "purcell_mentioned_flag": True,
                    "emergency_relief_flag": True,
                },
                {
                    "case_uid": "he:ga1",
                    "source_feed": "healthy_elections_2020",
                    "State_Abbr": "GA",
                    "Year": 2020,
                    "date_filed": "2020-09-15",
                    "effective_date": "2020-09-15",
                    "case_name": "Fair Fight v. Raffensperger",
                    "purcell_mentioned_flag": True,
                    "emergency_relief_flag": True,
                },
                # Post-election GA contest filed 2020-11-12 (after Election Day 2020-11-03)
                {
                    "case_uid": "he:ga_post",
                    "source_feed": "healthy_elections_2020",
                    "State_Abbr": "GA",
                    "Year": 2020,
                    "date_filed": "2020-11-12",
                    "effective_date": "2020-11-12",
                    "case_name": "Wood v. Raffensperger",
                    "purcell_mentioned_flag": False,
                    "emergency_relief_flag": True,
                },
            ]
        ),
        LIT_SCHEMAS["purcell_litigation_cases"],
    )
    res = summarize_litigation_by_state_cycle(cases_df, cycle_years=(2020,))
    assert len(res) == 1
    row = res.iloc[0]
    assert int(row["pre_election_dd_cases_count"]) == 1
    assert int(row["pre_election_he2020_cases_count"]) == 1
    # Cross-feed duplicate Purcell case is deduplicated to 1, NOT summed to 2
    assert int(row["pre_election_purcell_cases_count"]) == 1
    # Post-election 2020-11-12 filing lands strictly in post_election_90d, NOT pre_election
    assert int(row["post_election_90d_he2020_cases_count"]) == 1
    assert int(row["post_election_90d_dd_cases_count"]) == 0


def test_w7a_owned_files_hygiene() -> None:
    """Enforce zero em/en-dashes and zero personal host paths across all W7-A owned files."""
    owned_files = [
        PROJ_ROOT / "companions/policy/law_in_force.py",
        PROJ_ROOT / "companions/litigation/purcell_shadow_docket.py",
        PROJ_ROOT / "tests/test_law_in_force.py",
        *sorted((PROJ_ROOT / "scripts/dreams/law_in_force").glob("*.py")),
        PROJ_ROOT / "scripts/dreams/law_in_force/pyproject.toml",
    ]
    forbidden_host_tokens = ("/" + "Users/", "/" + "home/")
    for fpath in owned_files:
        text = fpath.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {fpath.name}"
        assert "\u2013" not in text, f"En-dash found in {fpath.name}"
        for tok in forbidden_host_tokens:
            assert tok not in text, f"Personal host path token {tok!r} found in {fpath.name}"


@pytest.mark.real_data
def test_live_w7a_harvest_invariants() -> None:
    """Verify empirical invariants against live Wave 7-A Parquets when env path is supplied."""
    raw_dir = os.environ.get("EAVS_W7A_REAL_DATA_DIR", "").strip()
    if not raw_dir or not Path(raw_dir).is_dir():
        pytest.skip("Set EAVS_W7A_REAL_DATA_DIR to run live Wave 7-A harvest checks.")
    live_dir = Path(raw_dir)

    pol_receipts = verify_law_in_force_bundle(live_dir)
    lit_receipts = verify_purcell_litigation_bundle(live_dir)
    assert len(pol_receipts) == 6
    assert len(lit_receipts) == 4

    pol = load_all_law_in_force_tables(source_dir=live_dir)
    lit = load_all_purcell_litigation_tables(source_dir=live_dir)

    assert len(pol["law_in_force_events"]) >= 1400
    assert int(pol["law_in_force_events"]["State_Abbr"].nunique()) == 51
    assert len(pol["law_in_force_elections"]) == 306
    assert int(pol["law_in_force_context"]["layer"].nunique()) == 6

    covi = pol["covi_raw_statutory_1996_2024"]
    assert len(covi) == 500
    assert int(covi["sheet_name"].nunique()) == 10
    assert int(covi["is_covid_emergency_snapshot"].astype(bool).sum()) == 50
    assert covi.shape[1] >= 65

    vv = pol["verified_voting_audit_recount_laws"]
    assert len(vv) >= 51
    for txt in vv["audit_summary_text"].dropna().tolist():
        assert "[vc_" not in str(txt).lower()

    # BLOCKER-1 spot checks on Verified Voting audit/recount flags
    # Note: Verified Voting explicitly states GA audit statute does not specify binding status.
    vv_by_st = vv.set_index("State_Abbr")
    for st in ("MS", "FL", "WI", "IA", "UT", "VT", "GA"):
        assert bool(vv_by_st.loc[st, "audit_binding_flag"]) is False, f"{st} should not be binding"
    for st in ("CA", "CO", "MA", "NH", "RI", "VA"):
        assert bool(vv_by_st.loc[st, "audit_binding_flag"]) is True, f"{st} should be binding"
    for st in ("DE", "MA", "MN", "SC", "TN"):
        assert bool(vv_by_st.loc[st, "audit_statute_required_flag"]) is True, f"{st} requires audit"
    for st in ("NE", "MS"):
        assert bool(vv_by_st.loc[st, "audit_statute_required_flag"]) is False, f"{st} optional"
    assert bool(vv_by_st.loc["AZ", "recount_candidate_initiated_flag"]) is False
    assert bool(vv_by_st.loc["AZ", "recount_voter_initiated_flag"]) is False
    assert bool(vv_by_st.loc["HI", "recount_automatic_close_margin_flag"]) is True
    assert bool(vv_by_st.loc["HI", "recount_candidate_initiated_flag"]) is False
    assert bool(vv_by_st.loc["HI", "recount_voter_initiated_flag"]) is False
    assert bool(vv_by_st.loc["MS", "recount_automatic_close_margin_flag"]) is False
    assert bool(vv_by_st.loc["MS", "recount_candidate_initiated_flag"]) is False
    assert bool(vv_by_st.loc["MS", "recount_voter_initiated_flag"]) is False
    assert bool(vv_by_st.loc["LA", "recount_automatic_close_margin_flag"]) is False

    # BLOCKER-2 checks on SCOTUS Shadow Docket precision & deduplication
    shadow = lit["scotus_shadow_docket_elections"]
    assert not shadow.duplicated(
        subset=["docket_number", "date", "action_class", "petitioner", "respondent"]
    ).any()
    parties_blob = (
        shadow["petitioner"].fillna("") + " " + shadow["respondent"].fillna("")
    ).str.lower()
    for bad_tok in (
        "warren christopher",
        "albright",
        "zivotofsky",
        "muthana",
        "blinken",
        "osha",
        "coventry health care",
        "carman deck",
        "center for auto safety",
    ):
        assert not parties_blob.str.contains(bad_tok, regex=False).any(), f"Leaked {bad_tok}"

    cases = lit["purcell_litigation_cases"]
    feeds = set(cases["source_feed"].dropna().unique().tolist())
    assert feeds == {
        "democracy_docket",
        "healthy_elections_2020",
        "scdb_2026_01",
        "fjc_idb_nos_441",
    }
    # MAJOR-1: zero FJC 1900-01-01 sentinels or end_date < effective_date
    dated = cases.loc[cases["end_date"].notna() & cases["effective_date"].notna()]
    assert not (dated["end_date"] < dated["effective_date"]).any()
    assert not (cases["date_decided"].fillna("") == "1900-01-01").any()

    # MAJOR-2: Healthy Elections HTML stripped, no 's.' dockets, clean SCOTUS classification
    he = cases.loc[cases["source_feed"] == "healthy_elections_2020"]
    assert not he["topics"].fillna("").str.contains("<", regex=False).any()
    assert not (he["docket_number"].fillna("") == "s.").any()
    he_scotus = he.loc[he["court_level"] == "scotus", "court_name"].dropna().tolist()
    for cname in he_scotus:
        assert not any(
            st_tok in cname.lower()
            for st_tok in ("tex.", "penn.", "iowa", "mass.", "n.y.", "n.j.", "ariz.", "nev.")
        ), f"State court misclassified as scotus: {cname}"

    # MINOR-3: zero § ch/art/tit corruptions and zero REED v. PURCELL false positives
    for tbl_name in ("law_in_force_events", "law_in_force_context"):
        c_norm = pol[tbl_name]["citation_normalized"].fillna("")
        assert not c_norm.str.contains(r"§\s*(?:ch|art|tit)\b", case=False, regex=True).any()
    reed_rows = cases.loc[cases["case_name"].fillna("").str.contains("REED v. PURCELL", case=False)]
    assert not reed_rows["purcell_mentioned_flag"].fillna(False).any()

    # MINOR-1: semicolon supersession on KS Fish v. Schwab chain
    ks_dpoc = query_law_in_force(
        "KS", "2020-11-03", "no_dpoc", events_df=pol["law_in_force_events"], include_context=False
    )
    assert len(ks_dpoc) == 1
    assert ks_dpoc.iloc[0]["event_id"] == "ks-dpoc-2020-fish-affirmed"

    cl = lit["courtlistener_purcell_citations"]
    assert int(cl["is_purcell_citation"].astype(bool).sum()) >= 500

    master = pol["law_in_force_master_panel"]
    assert len(master) >= 500
    assert not master.duplicated(subset=["State_Abbr", "election_date"]).any()
    # BLOCKER-1: zero pre-2024 Verified Voting time-travel
    pre_2024 = master.loc[master["Year"] < 2024]
    assert pre_2024["vv_audit_statute_required_flag"].isna().all()
    assert pre_2024["vv_rla_authorized_or_required_flag"].isna().all()
    assert not pre_2024["has_verified_voting_row"].astype(bool).any()
    # BLOCKER-3: post-election 2020 filings cleanly separated from pre-election counts
    m2020 = master.loc[master["Year"] == 2020]
    assert int(m2020["post_election_90d_he2020_cases_count"].sum()) > 0
    # MINOR-2: COVI 2000-2008 all-mail indicator populated via cross-year coalescing
    m00_08 = master.loc[master["Year"].isin([2000, 2004, 2008])]
    assert m00_08["covi_no_all_mail_voting"].notna().all()

    receipt_path = live_dir / "w7a_law_in_force_receipt.json"
    receipt_text = receipt_path.read_text(encoding="utf-8")
    assert "\u2014" not in receipt_text and "\u2013" not in receipt_text
    assert ("/" + "Users/") not in receipt_text and ("/" + "home/") not in receipt_text
    receipt = json.loads(receipt_text)
    assert receipt["citation_parse_gate"]["passed"] is True
    assert receipt["citation_parse_gate"]["tpm_events"]["statutory_parse_rate"] >= 0.95
    assert receipt["tpm_interval_reconstruction_check"]["parity_rate"] == 1.0
    assert receipt["hygiene_checks"]["disk_floor_passed"] is True
