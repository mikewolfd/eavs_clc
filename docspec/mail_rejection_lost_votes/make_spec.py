"""Write the DocSpec job for mart 2, mail rejection and lost votes.

    python make_spec.py DATA_FOLDER OUTPUT.parquet WORK_FOLDER > job.json

DATA_FOLDER is the project's `data` folder. WORK_FOLDER holds temporary files.
"""

import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.csv as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ASSETS = HERE.parents[1] / "eavs/assets"
LOCAL = "external/companions_local"
INPUTS = {
    "timeseries": "cleaned/timeseries.parquet",
    "eavs_geo_bridge": "cleaned/eavs_geo_bridge.parquet",
    "usps_spm_county_rollup": f"{LOCAL}/usps_spm_county_rollup.parquet",
    "mail_lifecycle_funnel": (
        f"{LOCAL}/state_admin/mail_lifecycle/mail_lifecycle_funnel_7state.parquet"
    ),
    "mail_lifecycle_late_risk": (
        f"{LOCAL}/state_admin/mail_lifecycle/mail_lifecycle_late_risk.parquet"
    ),
    "law_in_force": f"{LOCAL}/policy/law_in_force/law_in_force_master_panel.parquet",
    "usps_rto": f"{LOCAL}/state_admin/usps_rto_routing/usps_rto_county_exposure_2026.parquet",
}
REFERENCES = {
    "upstream_errata": "upstream_errata.csv",
    "ct_planning_regions": "ct_town_planning_region_fips.csv",
}


def text_parquet(source: Path, target: Path) -> Path:
    """Copy a CSV to Parquet with every column as text, because DocSpec reads Parquet."""
    parse = pc.ParseOptions(newlines_in_values=True)
    names = pc.open_csv(source, parse_options=parse).schema.names
    convert = pc.ConvertOptions(column_types={name: pa.string() for name in names})
    pq.write_table(pc.read_csv(source, parse_options=parse, convert_options=convert), target)
    return target


def covered_rates(name: str, rows: str) -> dict:
    """A step that applies the shared covered_rates function to an earlier step."""
    query = f'SELECT "Year", state, metric, reg, turnout, den, num, true_zero FROM {rows}'
    call = {
        "name": "covered_rates",
        "inputs": {"rows": query},
        "parameters": {"minimum_coverage": 0.8},
    }
    return {"name": name, "function": call}


def job(data: Path, output: Path, work: Path) -> dict:
    work.mkdir(parents=True, exist_ok=True)
    paths = {name: data / path for name, path in INPUTS.items()}
    for name, file in REFERENCES.items():
        paths[name] = text_parquet(ASSETS / file, work / f"{name}.parquet")
    steps = {
        int(path.stem[:2]): {"name": path.stem[3:], "sql": path.read_text()}
        for path in (HERE / "sql").glob("*.sql")
    }
    steps[12] = covered_rates("state_cure_alone", "state_cure_rows")
    steps[14] = covered_rates("state_cure_final", "state_cure_joint_rows")
    return {
        "id": "mart_2_mail_rejection_lost_votes",
        "scratch": str(work.resolve()),
        "functions": [{"path": str(HERE.parent / "functions")}],
        "inputs": [
            {"kind": "parquet", "name": name, "path": str(path.resolve())}
            for name, path in paths.items()
        ],
        "steps": [steps[number] for number in sorted(steps)],
        "outputs": [
            {
                "name": "mart_2",
                "path": str(output.resolve()),
                # DocSpec lowercases the names it sorts by, so sort by lowercase copies.
                "sql": 'SELECT *, "Year" AS sort_year, "State_Abbr" AS sort_state FROM mart_2',
                "settings": {
                    "profile": "whole",
                    "row_group_rows": 65536,
                    "order_by": ["sort_year", "sort_state", "county_fips_2022"],
                    "columns": json.loads((HERE / "columns.json").read_text()),
                    "dictionary_columns": [],
                    "delta_columns": [],
                    "key_column": None,
                    "created_by": "docspec trial",
                    "footer_limit": 1 << 20,
                },
            }
        ],
    }


if __name__ == "__main__":
    print(json.dumps(job(*map(Path, sys.argv[1:4])), indent=1))
