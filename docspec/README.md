# Data steps that run in DocSpec

[DocSpec](https://github.com/Formspec-Labs/docspec-rs) runs SQL jobs and records exactly what each
one read, ran and wrote. The Python pipeline is still the one that builds the published tables.
This folder is a trial of moving that work over one table at a time.

## The function catalog

`functions/` holds one folder per reusable calculation. Each has a `function.json` with its
description, columns and tests, and is either SQL or a program.

| Function | Kind | What it does |
| --- | --- | --- |
| `share` | SQL | Part of a whole, empty when the whole is zero or missing |
| `reported` | SQL | A reported count, empty when the source gave a negative code |
| `weight` | SQL | A count to weight by, zero when it is missing |
| `unless` | SQL | A value, empty when a condition rules it out |
| `partly_reported` | SQL | Whether some but not all rows reported |
| `code` | SQL | A text code without outer spaces or capital letters |
| `four_week_mean` | SQL | The mean of up to four weekly values |
| `covered_rates` | SQL | One rate per state, year and measure, only where enough voters are covered |
| `registration_jumps` | Python | Calls `flag_regist_tot_jumps` from `eavs/geo_bridge.py` |
| `vcu_admin_grain` | Python | Calls `classify_vcu_admin_grain` from `eavs/geo_bridge.py` |

Build DocSpec (`cargo build --release` in its repository) and put `target/release` on your `PATH`.
Then test every function, without any election data:

```sh
uv run docspec test-functions --catalog docspec/functions
```

Before adding SQL that repeats, look here first. The two Python functions call the project's own
code, so each rule still has one copy.

## Trial: mail rejection and lost votes (mart 2)

`mail_rejection_lost_votes/` rebuilds that table from 19 SQL files and two calls to
`covered_rates`:

```sh
uv run python docspec/mail_rejection_lost_votes/make_spec.py data /tmp/mart_2.parquet /tmp/work > /tmp/job.json
uv run docspec --limits docspec/limits.json job --spec /tmp/job.json
```

Checked on 2026-12-23 against the Python version on the same public inputs: 34,172 rows and 80
columns, with 75 columns identical. The other five are averages of USPS figures and differ only
after the 13th decimal place. 16 columns are empty here because their sources are not public, so
the trial does not test them. The published table still comes from the Python version.
