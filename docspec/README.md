# Tables built in DocSpec

This folder builds every published answer table, and the tables between them and the source files,
as one [DocSpec](https://github.com/Formspec-Labs/docspec-rs) job. DocSpec runs the SQL and records
exactly what each step read, ran and wrote. The Python pipeline still downloads and cleans the
source files, and still publishes the tables until every one here is checked against it.

| Path | What it holds |
| --- | --- |
| `sources.json` | Each source file: where to find it, and the type of every column the SQL reads |
| `tables/` | One SQL file per table. Its first lines say what the table is for |
| `functions/` | Calculations that several tables share, each with its own tests |
| `outputs.json` | The tables to write, with their columns and sort order |
| `build.py` | Writes the job from the files above |
| `compare.py`, `compare_all.py` | List every difference between Python's tables and these |
| `limits.json` | Memory and size limits for a run |

A name is either a source or a table, never both. No source may read a file that a table here
writes, so one job always builds everything from the same source files.

## Build the tables

Build DocSpec with `cargo build --release` in its repository, and put `target/release` on your
`PATH`. A debug build gives the same tables but takes many times longer. Then:

```sh
uv run python docspec/build.py data out work > job.json
uv run docspec --limits docspec/limits.json job --spec job.json
```

Name tables after `work` to build only those. A missing source file stops the build. If a file
often can't be had, give its source an `optional` reason. Pass `--allow-missing` to build from
whatever files you have, with the rest left empty.

## Known wrong survey numbers

`eavs/assets/corrections.csv` lists survey numbers that can't be right. To leave one out, add a line
there. No SQL changes. `jurisdictions` keeps the listed numbers as filed and marks them, so read
the table that fits what you are adding up:

- `town_offices` for one office
- `county_rows` for a county
- `state_rows` for a state

They differ because two towns' swapped numbers are wrong for each town but still add up for the county.

One rule covers what no list could: zero ballots from a place with 30 or more registered voters is
an unanswered question, so `jurisdictions` leaves it empty.

## Where Maine's townships are

Maine reports absentee ballots for hundreds of townships that no survey row names.
`eavs/assets/maine_places.csv` gives the county of each one. It comes from the state's own map of
[towns and townships](https://services1.arcgis.com/RbMX0mRVOFNTdLzd/arcgis/rest/services/Maine_Town_and_Townships_Boundary_Polygons/FeatureServer/0)
(`METWP24P`), read on 2026-12-23, plus two names from the U.S. Geological Survey's place names (`GNIS`).

## Add or change a table

1. Put new source files in `sources.json`. A column is a type (`year`, `state`, `county`, `number`,
   `text`, `label`, `flag`, `yes_no`, `date`), or a type with the names it goes by in the file.
2. Write `tables/NAME.sql`. Read sources and other tables by name.
3. Look in `functions/` before writing a calculation that another table may already have.
4. For a table to publish, add its columns and sort order to `outputs.json`.

Keep the short list on the left of a join, since DocSpec holds that side in memory. When a join
compares some columns with `IS NOT DISTINCT FROM`, use it for all of them, or the join is slow.

## Check your work

```sh
uv run pytest tests/test_docspec_build.py tests/test_docspec_compare.py
uv run docspec test-functions --catalog docspec/functions
uv run python docspec/compare_all.py COPY_OF_DATA WORK $(which docspec)
```

The last one builds every table twice, in Python and in DocSpec, and lists every difference. Python
doesn't leave out the known wrong numbers, so each of them is listed as empty only in DocSpec.
