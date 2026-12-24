"""Offline unit tests for Wave 1A upstream errata entries and VCU admin grain helpers."""

from __future__ import annotations

import pandas as pd
import pyarrow as pa

from eavs.geo_bridge import (
    VCU_ADMIN_GRAINS,
    build_geo_bridge,
    classify_vcu_admin_grain,
    classify_vcu_admin_grain_series,
)


def test_classify_vcu_admin_grain_covers_all_8_classes_and_preserves_geo_bridge_schema() -> None:
    """classify_vcu_admin_grain maps all 8 VCU grains cleanly with zero geo_bridge schema drift."""
    cases = [
        ("CT", "ANDOVER TOWN", "municipality_single_county", "town"),
        ("MA", "BOSTON CITY", "municipality_single_county", "city"),
        ("MA", "ABINGTON TOWN", "municipality_single_county", "town"),
        ("MA", "AQUINNAH", "municipality_single_county", "town"),
        ("ME", "AUBURN", "municipality_single_county", "town"),
        ("ME", "ALBANY TWP", "municipality_single_county", "township"),
        ("ME", "BARING PLT", "municipality_single_county", "town"),
        ("NH", "ACWORTH 00", "municipality_single_county", "town"),
        ("NH", "CONCORD 01", "municipality_single_county", "ward"),
        ("NH", "MANCHESTER 12", "municipality_single_county", "ward"),
        ("RI", "CRANSTON CITY", "municipality_single_county", "city"),
        ("RI", "BRISTOL TOWN", "municipality_single_county", "town"),
        ("VT", "BURLINGTON", "municipality_single_county", "town"),
        ("VT", "MONTPELIER CITY", "municipality_single_county", "city"),
        ("WI", "CITY OF GREEN BAY - BROWN COUNTY", "municipality_single_county", "city"),
        ("WI", "TOWN OF HARRISON - CALUMET COUNTY", "municipality_single_county", "town"),
        ("WI", "VILLAGE OF PEWAUKEE - WAUKESHA COUNTY", "municipality_single_county", "village"),
        ("WI", "CITY OF ABBOTSFORD - MULTIPLE COUNTIES", "multi_county", "city"),
        ("MI", "CANTON CHARTER TOWNSHIP", "municipality_single_county", "township"),
        ("IL", "CHICAGO CITY", "municipal_board", "municipal_board"),
        ("MO", "KANSAS CITY CITY", "municipal_board", "municipal_board"),
        ("AL", "AUTAUGA COUNTY", "county", "county"),
        ("AK", "ALASKA", "statewide", "statewide"),
        ("PR", "PUERTO RICO", "territory_statewide", "statewide"),
    ]
    seen_grains: set[str] = set()
    for st, nm, res, expected in cases:
        got = classify_vcu_admin_grain(st, nm, res)
        assert got == expected, f"Expected {expected!r} for {(st, nm, res)}, got {got!r}"
        seen_grains.add(got)
    assert seen_grains == VCU_ADMIN_GRAINS

    df = pd.DataFrame(
        [
            {"State_Abbr": st, "Jurisdiction_Name": nm, "geo_resolution": res}
            for st, nm, res, _ in cases
        ]
    )
    series = classify_vcu_admin_grain_series(df)
    assert series.dtype == pd.ArrowDtype(pa.string())
    assert series.tolist() == [exp for _, _, _, exp in cases]

    # Verify build_geo_bridge output schema remains 100% backwards-compatible (exact 10 columns).
    ts = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["MA", "NH"],
            "FIPSCode": ["2502507000", "3301314200"],
            "Jurisdiction_Name": ["BOSTON CITY", "CONCORD 01"],
            "regist_tot": [400_000, 3_000],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None)
    assert list(bridge.columns) == [
        "eavs_row_id",
        "canonical_geo_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "county_fips_2020",
        "county_fips_2022",
        "geo_resolution",
        "regist_tot_jump_flag",
    ]
