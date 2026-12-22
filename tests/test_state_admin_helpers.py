"""Unit tests for Wave 3 shared state-admin helpers."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
    scrub_free_text_pii,
    strip_staff_pii_columns,
)


def test_detect_text_encoding_handles_utf16_bom_chunk_boundary_and_latin1(tmp_path: Path) -> None:
    p_u16 = tmp_path / "u16.csv"
    p_u16.write_bytes("COUNTY\tCOUNT\nWAKE\t10\n".encode("utf-16"))
    assert detect_text_encoding(p_u16) == "utf-16"

    p_bom = tmp_path / "bom.csv"
    # Multi-byte UTF-8 char straddling chunk boundary (chunk_size=16)
    p_bom.write_bytes(b"\xef\xbb\xbf" + b"a" * 12 + "ñ".encode() + b",1\n")
    assert detect_text_encoding(p_bom, chunk_size=16) == "utf-8-sig"

    p_lat = tmp_path / "lat.csv"
    p_lat.write_bytes("Doña Ana,100\n".encode("latin-1"))
    assert detect_text_encoding(p_lat) == "latin-1"


def test_calamine_ssrs_redaction_and_pii_helpers(tmp_path: Path) -> None:
    wb_path = tmp_path / "sample.xlsx"
    pd.DataFrame(
        {"County": ["WAKE", None, "DURHAM"], "Votes": ["1,200", "REDACTED", "<5"]}
    ).to_excel(wb_path, index=False, sheet_name="Results")
    assert list_excel_sheets_calamine(wb_path) == ["Results"]
    raw_df = read_excel_calamine(wb_path, sheet_name="Results")
    filled = forward_fill_ssrs_headers(raw_df, ["County"])
    assert filled["County"].tolist() == ["WAKE", "WAKE", "DURHAM"]

    vals, flags = parse_int_or_redacted(filled["Votes"])
    assert vals.iloc[0] == 1200 and pd.isna(vals.iloc[1]) and pd.isna(vals.iloc[2])
    assert flags.tolist() == [False, True, True]

    with pytest.raises(ValueError, match="Unparseable numeric cell"):
        parse_int_or_redacted(pd.Series(["NOT_A_NUMBER"]))

    df_pii = pd.DataFrame(
        {
            "State_Abbr": ["RI"],
            "email": ["clerk@example.gov"],
            "date_of_birth": ["1980-01-01"],
            "notes": ["Call 555-234-5678 or mailto:a@b.org"],
        }
    )
    stripped = strip_staff_pii_columns(df_pii)
    assert list(stripped.columns) == ["State_Abbr", "notes"]
    assert "[REDACTED_PHONE]" in scrub_free_text_pii(stripped["notes"]).iloc[0]
    assert "[REDACTED_EMAIL]" in scrub_free_text_pii(stripped["notes"]).iloc[0]


def test_county_normalization_bridge_and_spec() -> None:
    assert normalize_county_name("St. Louis County", state_abbr="MO") == "ST LOUIS"
    assert normalize_county_name("St. Louis City", state_abbr="MO") == "ST LOUIS CITY"
    assert normalize_county_name("East Baton Rouge Parish", state_abbr="LA") == "EAST BATON ROUGE"

    bridge = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["VA", "VA"],
            "Jurisdiction_Name": ["FAIRFAX COUNTY", "FAIRFAX CITY"],
            "county_fips_2022": ["51059", "51600"],
        }
    )
    lkp = load_eavs_county_lookup(bridge_df=bridge)
    assert lkp[("VA", "FAIRFAX")] == "51059"
    assert lkp[("VA", "FAIRFAX CITY")] == "51600"

    spec = build_state_admin_spec(
        dataset_id="st_sample",
        table_name="st_sample",
        tier="A",
        primary_key=("State_Abbr",),
    )
    assert spec.dataset_id == "st_sample" and spec.tier == "A"
