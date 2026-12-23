"""Write the DocSpec job that builds the project's tables.

    python docspec/build.py DATA_FOLDER OUTPUT_FOLDER WORK_FOLDER [TABLE ...] > job.json

DATA_FOLDER is the project's `data` folder and WORK_FOLDER holds temporary files. Without a
TABLE, the job builds every table in `outputs.json`. The job holds only the steps those tables need.

`sources.json` lists the source files and the type of each column the SQL reads. Every source
becomes one cleaned step. Rows without a year, state or county are dropped where the source has
those columns. A missing file stops the build, unless the source says why it is `optional` or
--allow-missing is given. Its columns are then empty.

`tables/` holds one SQL file per table, or one JSON file for a table that calls a program. A table
reads sources and other tables by name.
"""

import argparse
from collections import Counter
from email.utils import parsedate_to_datetime
import fnmatch
from functools import cache
import json
from pathlib import Path
import re
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

SOURCES = json.loads((HERE / "sources.json").read_text())
TABLES = {path.stem: path for path in (HERE / "tables").rglob("*.*")}
OUTPUTS = json.loads((HERE / "outputs.json").read_text())
SQL_TYPES = {
    "year": "BIGINT",
    "number": "DOUBLE",
    "flag": "BOOLEAN",
    "yes_no": "BOOLEAN",
    "date": "DATE",
}
READ = re.compile(r"(?<!DISTINCT )\b(?:FROM|JOIN)\s+([a-z]\w*)")


def yes_no(column: str, kind: pa.DataType) -> str:
    if pa.types.is_boolean(kind):
        return column
    if pa.types.is_integer(kind) or pa.types.is_floating(kind):
        return f"({column} <> 0)"
    return (
        f"CASE WHEN code({column}) IN ('true', 't', 'yes', 'y', '1') THEN true "
        f"WHEN code({column}) IN ('false', 'f', 'no', 'n', '0') THEN false END"
    )


def clean(column: str, rule: str, kind: pa.DataType) -> str:
    """The SQL that turns a source column into a standard one."""
    if rule in ("flag", "yes_no"):
        value = yes_no(column, kind)
        return f"coalesce({value}, false)" if rule == "flag" else value
    if rule in ("year", "number"):
        return f"TRY_CAST({column} AS {SQL_TYPES[rule]})"
    text = f"CAST({column} AS VARCHAR)"
    if rule == "state":
        code = f"upper(trim({text}))"
        return f"CASE WHEN regexp_like({code}, '^[A-Z]{{2}}$') THEN {code} END"
    if rule == "county":
        digits = f"regexp_replace(regexp_replace(trim({text}), '\\.0$', ''), '\\D', '', 'g')"
        return (
            f"CASE WHEN length({digits}) BETWEEN 1 AND 5 THEN lpad({digits}, 5, '0') "
            f"WHEN length({digits}) = 10 THEN left({digits}, 5) END"
        )
    if rule == "text":
        return f"nullif(trim({text}), '')"
    if rule == "label":
        blank = "('', 'nan', 'none', '<na>')"
        return f"CASE WHEN lower(trim({text})) NOT IN {blank} THEN trim({text}) END"
    if rule == "date":
        return f"TRY_CAST(left(trim({text}), 10) AS DATE)"
    raise ValueError(f"unknown column rule {rule!r}")


def published_year(path: Path | None) -> str:
    """The year a file was published, from the download record kept beside it."""
    record = Path(f"{path}.sha256.json")
    if not record.is_file():
        return "NULL"
    date = json.loads(record.read_text()).get("extra_meta", {}).get("raw_last_modified")
    return str(parsedate_to_datetime(date).year) if date else "NULL"


def source_sql(name: str, files: list[tuple[str, pa.Schema, Path]]) -> str:
    """One SELECT per file. A missing column, or a missing file, gives empty values."""
    columns = SOURCES[name]["columns"]
    selects = []
    for table, schema, path in files or [(None, pa.schema([]), None)]:
        parts = []
        for column, spec in columns.items():
            spec = {"rule": spec} if isinstance(spec, str) else spec
            if spec["rule"] == "words":
                words = [clean(f'"{c}"', "text", None) for c in spec["from"] if c in schema.names]
                parts.append(f"concat_ws(' ', {', '.join(words) or 'NULL'}) AS \"{column}\"")
                continue
            found = next((c for c in spec.get("from", [column]) if c in schema.names), None)
            empty = spec.get("missing", "false" if spec["rule"] == "flag" else "NULL")
            if empty == "year published":
                empty = published_year(path)
            value = (
                clean(f'"{found}"', spec["rule"], schema.field(found).type)
                if found
                else f"CAST({empty} AS {SQL_TYPES.get(spec['rule'], 'VARCHAR')})"
            )
            parts.append(f'{value} AS "{column}"')
        select = "SELECT " + ",\n  ".join(parts)
        selects.append(f"{select}\nFROM {table}" if table else f"{select}\nWHERE false")
    keys = [c for c in ("Year", "State_Abbr", "county_fips_2022") if c in columns]
    keep = " AND ".join(f'"{key}" IS NOT NULL' for key in SOURCES[name].get("keys", keys))
    body = "\nUNION ALL\n".join(selects)
    return f"SELECT * FROM (\n{body}\n) s WHERE {keep}" if keep else body


def matches(path: Path, pattern: str) -> bool:
    return fnmatch.fnmatch(f"/{path.as_posix().lower()}", f"*/{pattern}")


def newest(source: dict, paths: list[Path]) -> list[Path]:
    """The last file, by name, for the first pattern that matches, or all of them."""
    skip = source.get("except", [])
    for pattern in source["files"]:
        found = [
            path
            for path in paths
            if matches(path, pattern) and not any(matches(path, bad) for bad in skip)
        ]
        if found:
            found.sort(key=lambda path: (path.name.lower(), path.as_posix()))
            return found if source.get("all") else found[-1:]
    return []


def source_files(name: str, data: Path) -> list[Path]:
    source = SOURCES[name]
    if "path" in source:
        path = data / source["path"]
        return [path] if path.is_file() else []
    return newest(source, data_files(data))


def asset_file(name: str, work: Path) -> Path:
    """A reference list kept in the repository as CSV, copied to Parquet for DocSpec."""
    path = work / f"{name}.parquet"
    asset = HERE.parent / "eavs" / "assets" / SOURCES[name]["asset"]
    pq.write_table(pa.Table.from_pandas(pd.read_csv(asset, dtype=str)), path)
    return path


@cache
def data_files(data: Path) -> list[Path]:
    return [
        path
        for folder in ("external", "enriched")
        for path in sorted((data / folder).rglob("*.parquet"))
        if not path.name.startswith("mart_")
        and not any(part.startswith(".") for part in path.relative_to(data).parts)
    ]


def expand(sql: str) -> str:
    """`{each RULE in SOURCE: text}` repeats the text for each column with that rule."""

    def repeat(match: re.Match) -> str:
        rule, source, text = match.groups()
        names = [c for c, r in SOURCES[source]["columns"].items() if r == rule]
        return ", ".join(text.replace("$c", name) for name in names)

    return re.sub(r"\{each (\w+) in (\w+): (.*?)\}", repeat, sql, flags=re.DOTALL)


def table_step(name: str) -> tuple[dict, list[str]]:
    """A table's job step, and each name it reads, once per use."""
    path = TABLES[name]
    if path.suffix == ".sql":
        sql = expand(path.read_text())
        # Skip names the query defines itself.
        own = set(re.findall(r"\b([a-z]\w*)\s+AS\s*\(", sql))
        return {"name": name, "sql": sql}, [read for read in READ.findall(sql) if read not in own]
    call = json.loads(path.read_text())
    call["inputs"] = {key: expand(sql) for key, sql in call["inputs"].items()}
    reads = [found for sql in call["inputs"].values() for found in READ.findall(sql)]
    return {"name": name, "function": call}, reads


ARROW_TO_SQL = {
    "int32": "INT",
    "int64": "BIGINT",
    "double": "DOUBLE",
    "bool": "BOOLEAN",
    "string": "VARCHAR",
}


def output(name: str, folder: Path) -> dict:
    declared = OUTPUTS[name]["schema"]
    columns = [
        f'CAST("{column}" AS {ARROW_TO_SQL[kind]}) AS "{column}"'
        for column, kind in declared.items()
    ]
    # DocSpec lowercases the names it sorts by, so sort by lowercase copies.
    order = [f'"{column}" AS sort_{i}' for i, column in enumerate(OUTPUTS[name]["order"])]
    return {
        "name": name,
        "path": str((folder / f"{name}.parquet").resolve()),
        "sql": f"SELECT {', '.join(columns + order)} FROM {name}",
        "settings": {
            "profile": "whole",
            "row_group_rows": 65536,
            "order_by": [f"sort_{i}" for i in range(len(order))],
            "columns": list(declared),
            "dictionary_columns": [],
            "delta_columns": [],
            "key_column": None,
            "created_by": "eavs_clc docspec",
            "footer_limit": 1 << 20,
        },
    }


def job(
    data: Path,
    folder: Path,
    work: Path,
    names: list[str],
    files=source_files,
    allow_missing: bool = False,
) -> dict:
    """`files` finds a source's files, so a check can supply its own."""
    if both := SOURCES.keys() & TABLES.keys():
        raise ValueError(f"both a source and a table: {', '.join(sorted(both))}")
    folder.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    inputs, steps, done, uses, missing = [], [], set(), Counter(), []

    def add(name: str, above: tuple[str, ...] = ()) -> None:
        if name in done:
            return
        if name in above:
            raise ValueError(f"tables read each other in a loop: {' > '.join((*above, name))}")
        if name in SOURCES:
            found = []
            if "asset" in SOURCES[name]:
                paths = [asset_file(name, work)]
            else:
                paths = files(name, data)
            for i, path in enumerate(paths):
                inputs.append(
                    {"kind": "parquet", "name": f"{name}_file_{i}", "path": str(path.resolve())}
                )
                found.append((f"{name}_file_{i}", pq.read_schema(path), path))
            if not found:
                missing.append(name)
            step = {"name": name, "sql": source_sql(name, found)}
        elif name in TABLES:
            step, reads = table_step(name)
            uses.update(reads)
            for read in sorted(set(reads)):
                add(read, (*above, name))
        else:
            raise ValueError(
                f"{above[-1] if above else 'the request'} reads unknown table {name!r}"
            )
        steps.append(step)
        done.add(name)

    for name in names:
        add(name)
    needed = [name for name in missing if "optional" not in SOURCES[name]]
    if needed and not allow_missing:
        wanted = [
            f"{name} ({SOURCES[name].get('files') or SOURCES[name]['path']})" for name in needed
        ]
        raise FileNotFoundError("no file for " + ", ".join(sorted(wanted)))
    if missing:
        print("empty, since the file is missing:", *sorted(missing), file=sys.stderr)
    # A step is worked out again each time it is read, so keep the result of those read twice.
    for step in steps:
        reads = uses[step["name"]] + (step["name"] in names)
        if step["name"] in TABLES and "sql" in step and reads > 1:
            step["materialize"] = True
    return {
        "id": "eavs_tables",
        "scratch": str(work.resolve()),
        "functions": [{"path": str(HERE / "functions")}],
        "inputs": inputs,
        "steps": steps,
        "outputs": [output(name, folder) for name in names],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    for folder in ("data", "output", "work"):
        parser.add_argument(folder, type=Path)
    parser.add_argument("tables", nargs="*", help="every table, if left out")
    parser.add_argument("--allow-missing", action="store_true", help="leave out missing files")
    args = parser.parse_args()
    names = args.tables or list(OUTPUTS)
    built = job(args.data, args.output, args.work, names, allow_missing=args.allow_missing)
    print(json.dumps(built, indent=1))
