"""Executable DDK ODCS SQL quality counter and relationship join-metrics gate.

Compiles ODCS v3.2.0 contracts strictly through ``ddk.odcs_sql_counters`` (zero duplicated SQL
compiler logic) and executes the emitted counter queries against local Parquet files via:

1. ``duckdb`` Python API (if importable),
2. ``duckdb`` CLI (if found on ``PATH``; stdin-fed argv invocation with zero shell), or
3. ``docspec`` binary via ``ddk.adapters.docspec.DocSpecAdapter`` when explicitly requested or
   configured via ``DDK_DOCSPEC_BINARY`` / ``DDK_DOCSPEC_BIN`` and DuckDB is unavailable.

Both ``ddk`` and ``duckdb`` remain optional runtime integrations so ``eavs_clc`` stays free of
hard ``ddk`` / ``duckdb`` package dependencies.
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
from contextlib import ExitStack
import importlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
from typing import Any

from loguru import logger

from eavs.config import resolve_data_dir
from eavs.io import write_text_atomic

_DEFAULT_CLI_TIMEOUT_SECONDS: float = 120.0
_DEFAULT_MEMORY_LIMIT: str = "512MB"
_DEFAULT_THREADS: int = 2
_DEFAULT_MAX_TEMP_DIRECTORY_SIZE: str = "1GB"
_DUCKDB_COMPAT_MACROS: tuple[str, ...] = (
    "CREATE OR REPLACE TEMP MACRO regexp_like(s, p) AS regexp_matches(s, p);",
    "CREATE OR REPLACE TEMP MACRO array_distinct(a) AS list_distinct(a);",
)
_SUPPORTED_ENGINES: frozenset[str] = frozenset(
    {"auto", "duckdb", "duckdb-python", "duckdb-cli", "docspec"}
)


def _duckdb_session_pragmas(
    temp_dir: Path,
    *,
    memory_limit: str = _DEFAULT_MEMORY_LIMIT,
    threads: int = _DEFAULT_THREADS,
    max_temp_directory_size: str = _DEFAULT_MAX_TEMP_DIRECTORY_SIZE,
) -> tuple[str, ...]:
    """Return bounded DuckDB session pragmas (memory, spill, threads, no extension autoload)."""
    if not isinstance(memory_limit, str) or not memory_limit.strip():
        raise ValueError(f"memory_limit must be a non-empty string, got {memory_limit!r}.")
    if isinstance(threads, bool) or not isinstance(threads, int) or threads < 1:
        raise ValueError(f"threads must be a positive integer, got {threads!r}.")
    if not isinstance(max_temp_directory_size, str) or not max_temp_directory_size.strip():
        raise ValueError(
            f"max_temp_directory_size must be a non-empty string, got {max_temp_directory_size!r}."
        )
    return (
        f"SET memory_limit = {_quote_sql_string(memory_limit.strip())};",
        f"SET threads = {threads};",
        "SET preserve_insertion_order = false;",
        f"SET temp_directory = {_quote_sql_string(str(temp_dir.resolve()))};",
        f"SET max_temp_directory_size = {_quote_sql_string(max_temp_directory_size.strip())};",
        "SET autoload_known_extensions = false;",
        "SET autoinstall_known_extensions = false;",
    )


def _quote_sql_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _quote_sql_string(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _extract_schema_object(
    contract: Mapping[str, Any],
    table_name: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Return ``(schema_object, resolved_table_name)`` from an ODCS contract or schema object."""
    if not isinstance(contract, Mapping):
        raise ValueError("Expected an ODCS DataContract or schema object mapping.")

    if isinstance(contract.get("schema"), Sequence) and not isinstance(
        contract.get("schema"), (str, bytes)
    ):
        schema_list = list(contract["schema"])
        if not schema_list:
            raise ValueError("ODCS contract contains an empty 'schema' array.")
        if table_name is None:
            if len(schema_list) != 1:
                raise ValueError(
                    f"ODCS contract has {len(schema_list)} schema objects; pass table_name."
                )
            schema_obj = schema_list[0]
        else:
            schema_obj = next(
                (
                    obj
                    for obj in schema_list
                    if isinstance(obj, Mapping) and table_name in {obj.get("name"), obj.get("id")}
                ),
                None,
            )
            if schema_obj is None:
                raise ValueError(f"ODCS contract does not define schema object {table_name!r}.")
        if not isinstance(schema_obj, Mapping):
            raise ValueError("ODCS schema object must be a mapping.")
        resolved = table_name or str(schema_obj.get("name") or schema_obj.get("id") or "")
        if not resolved.strip():
            raise ValueError("ODCS schema object missing non-empty 'name'.")
        return dict(schema_obj), resolved

    resolved = table_name or str(contract.get("name") or contract.get("id") or "")
    if not resolved.strip():
        raise ValueError("ODCS schema object missing non-empty 'name'.")
    return dict(contract), resolved


def _require_odcs_sql_counters() -> Any:
    """Import ``ddk.odcs_sql_counters`` fail-closed with an actionable error message."""
    try:
        return importlib.import_module("ddk.odcs_sql_counters")
    except ImportError as exc:
        raise ImportError(
            "DDK SQL counter compiler requires data-design-kit (ddk.odcs_sql_counters) "
            "on PYTHONPATH or installed in the active environment."
        ) from exc


def compile_contract_quality_counters(
    contract: Mapping[str, Any],
    table_name: str | None = None,
    *,
    table_schema: str | None = None,
    query_name: str | None = None,
) -> dict[str, Any]:
    """Compile ODCS quality rules using ``ddk.odcs_sql_counters.compile_odcs_quality_counters``."""
    mod = _require_odcs_sql_counters()
    schema_obj, resolved_table = _extract_schema_object(contract, table_name=table_name)
    return mod.compile_odcs_quality_counters(
        schema_obj,
        resolved_table,
        query_name=query_name,
        table_schema=table_schema,
    )


def _normalize_catalog_for_join_metrics(
    catalog: Mapping[str, Any],
    dataset_tables: Mapping[str, str] | None = None,
) -> tuple[dict[str, Any], dict[str, str]]:
    """Normalize either an assembled DDK catalog or ``project.ddk.json`` for join compilation."""
    if "datasets" in catalog:
        norm = dict(catalog)
        tmap = dict(dataset_tables or {})
        return norm, tmap

    artifacts = catalog.get("artifacts")
    cat_block = catalog.get("catalog")
    if isinstance(artifacts, Mapping) and isinstance(cat_block, Mapping):
        datasets: list[dict[str, Any]] = []
        tmap = dict(dataset_tables or {})
        for alias, entry in sorted(artifacts.items()):
            if isinstance(entry, Mapping) and entry.get("kind") == "dataset":
                datasets.append({"alias": alias, **dict(entry)})
                if alias not in tmap and isinstance(entry.get("object"), str) and entry["object"]:
                    tmap[alias] = str(entry["object"])
        return (
            {
                "datasets": datasets,
                "relationships": list(cat_block.get("relationships") or ()),
            },
            tmap,
        )

    raise ValueError(
        "Expected an assembled DDK catalog dict ('datasets') or project.ddk.json ('artifacts')."
    )


def compile_catalog_join_metrics(
    catalog: Mapping[str, Any],
    *,
    table_schema: str | None = None,
    dataset_tables: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Compile relationship join metrics via ``ddk.odcs_sql_counters``."""
    mod = _require_odcs_sql_counters()
    norm_catalog, table_map = _normalize_catalog_for_join_metrics(catalog, dataset_tables)
    return mod.compile_relationship_join_metrics_queries(
        norm_catalog,
        table_schema=table_schema,
        dataset_tables=table_map or None,
    )


def _find_matching_paren(sql: str, open_idx: int) -> int:
    """Return index of matching ``)`` respecting single- and double-quoted SQL literals."""
    depth = 0
    i = open_idx
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch in {"'", '"'}:
            quote = ch
            i += 1
            while i < n:
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError("Unbalanced parenthesis in compiled join-metrics SQL.")


def _rewrite_right_anti_join_for_duckdb(sql: str) -> str:
    """Rewrite DataFusion ``_tgt RIGHT ANTI JOIN _src`` to DuckDB ``_src ANTI JOIN _tgt``."""
    marker = "CROSS JOIN (SELECT COUNT(*) AS unmatched_rows FROM ("
    pos = sql.find(marker)
    if pos == -1:
        return sql
    tgt_open = pos + len(marker) - 1
    tgt_close = _find_matching_paren(sql, tgt_open)
    tgt_sub = sql[tgt_open + 1 : tgt_close]

    mid = " AS _tgt RIGHT ANTI JOIN ("
    after_tgt = sql[tgt_close + 1 :]
    if not after_tgt.startswith(mid):
        return sql
    src_open = tgt_close + 1 + len(mid) - 1
    src_close = _find_matching_paren(sql, src_open)
    src_sub = sql[src_open + 1 : src_close]

    tail_prefix = " AS _src ON "
    tail = sql[src_close + 1 :]
    if not tail.startswith(tail_prefix):
        return sql
    return (
        sql[: pos + len(marker) - 1]
        + f"({src_sub}) AS _src ANTI JOIN ({tgt_sub}) AS _tgt ON "
        + tail[len(tail_prefix) :]
    )


def _normalize_parquet_paths(parquet_path: Path | str | Sequence[Path | str]) -> list[Path]:
    if isinstance(parquet_path, (Path, str)):
        raw_paths = [Path(parquet_path)]
    elif isinstance(parquet_path, Sequence):
        raw_paths = [Path(p) for p in parquet_path]
    else:
        raise ValueError("parquet_path must be a Path, string, or sequence of paths.")
    if not raw_paths:
        raise ValueError("parquet_path sequence must not be empty.")
    resolved = [p.resolve() for p in raw_paths]
    missing = [p.name for p in resolved if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"Parquet file(s) not found: {missing}")
    return resolved


def _read_parquet_sql_expr(paths: Sequence[Path]) -> str:
    if len(paths) == 1:
        return f"read_parquet({_quote_sql_string(str(paths[0]))}, hive_partitioning=false)"
    items = ", ".join(_quote_sql_string(str(p)) for p in paths)
    return f"read_parquet([{items}], union_by_name=false, hive_partitioning=false)"


def _resolve_docspec_binary() -> str | None:
    """Return configured executable docspec binary path, or None if absent/non-executable."""
    binary = os.environ.get("DDK_DOCSPEC_BINARY") or os.environ.get("DDK_DOCSPEC_BIN")
    if not binary:
        return None
    bin_path = Path(binary)
    if bin_path.is_file() and os.access(bin_path, os.X_OK):
        return str(bin_path)
    return None


def _resolve_engine(engine: str) -> str:
    if engine not in _SUPPORTED_ENGINES:
        raise ValueError(f"Unsupported engine {engine!r} (valid: {sorted(_SUPPORTED_ENGINES)}).")
    if engine == "duckdb-python":
        try:
            importlib.import_module("duckdb")
        except ImportError as exc:
            raise RuntimeError(
                "Requested engine='duckdb-python', but duckdb is not installed."
            ) from exc
        return "duckdb-python"
    if engine == "duckdb-cli":
        if not shutil.which("duckdb"):
            raise RuntimeError("Requested engine='duckdb-cli', but 'duckdb' is not on PATH.")
        return "duckdb-cli"
    if engine == "duckdb":
        try:
            importlib.import_module("duckdb")

            return "duckdb-python"
        except ImportError:
            if shutil.which("duckdb"):
                return "duckdb-cli"
            raise RuntimeError(
                "Requested engine='duckdb', but neither duckdb Python package nor CLI is available."
            )
    if engine == "docspec":
        if _resolve_docspec_binary() is None:
            raise RuntimeError(
                "Requested engine='docspec', but DDK_DOCSPEC_BINARY / DDK_DOCSPEC_BIN is not set "
                "to an existing executable binary."
            )
        return "docspec"

    # auto: duckdb Python -> duckdb CLI -> docspec binary
    try:
        importlib.import_module("duckdb")

        return "duckdb-python"
    except ImportError:
        pass
    if shutil.which("duckdb"):
        return "duckdb-cli"
    if _resolve_docspec_binary() is not None:
        return "docspec"
    raise RuntimeError(
        "No SQL quality engine available. Install Python 'duckdb', add 'duckdb' CLI to PATH, "
        "or set DDK_DOCSPEC_BINARY."
    )


def _duckdb_cli_run_raw(
    script: str,
    duckdb_bin: str,
    *,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
) -> str:
    """Run SQL script via DuckDB CLI stdin with init disabled, timeout, and JSON output."""
    flag_sets = (
        ["-no-init", "-dark-mode", "-json"],
        ["-no-init", "-json"],
        ["-json"],
    )
    proc: subprocess.CompletedProcess[str] | None = None
    for flags in flag_sets:
        proc = subprocess.run(
            [duckdb_bin, *flags],
            input=script,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode == 0 or "unrecognized option" not in (proc.stderr or "").lower():
            break
    assert proc is not None
    if proc.returncode != 0:
        raise RuntimeError(
            f"DuckDB CLI query failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
    return proc.stdout.strip()


def _duckdb_cli_run_script(
    script: str,
    duckdb_bin: str,
    *,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Run a single-result SQL script via DuckDB CLI and return parsed JSON rows."""
    raw = _duckdb_cli_run_raw(script, duckdb_bin, timeout=timeout)
    if not raw:
        return []
    parsed = json.loads(raw)
    if not isinstance(parsed, list):
        raise RuntimeError(f"Unexpected DuckDB CLI JSON output type: {type(parsed).__name__}")
    return parsed


def _parse_duckdb_cli_json_stream(raw: str) -> list[Any]:
    """Parse sequential top-level JSON arrays emitted by DuckDB CLI ``-json`` mode."""
    decoder = json.JSONDecoder()
    items: list[Any] = []
    idx = 0
    length = len(raw)
    while idx < length:
        while idx < length and raw[idx].isspace():
            idx += 1
        if idx >= length:
            break
        obj, end_idx = decoder.raw_decode(raw, idx)
        if not isinstance(obj, list):
            raise RuntimeError(f"Unexpected DuckDB CLI JSON block type: {type(obj).__name__}")
        items.append(obj)
        idx = end_idx
    return items


def _duckdb_cli_run_tagged_batch(
    preamble_lines: Sequence[str],
    query_blocks: Sequence[tuple[str, Sequence[str], str, Sequence[str]]],
    duckdb_bin: str,
    *,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
) -> dict[str, list[dict[str, Any]]]:
    """Execute multiple SQL queries in one DuckDB CLI process using tagged JSON blocks.

    Each entry in ``query_blocks`` is ``(query_name, setup_lines, query_sql, teardown_lines)``.
    """
    if not query_blocks:
        return {}
    nonce = secrets.token_hex(6)
    script_lines = list(preamble_lines)
    expected_tags: list[tuple[str, str]] = []
    for idx, (q_name, setup_lines, q_sql, teardown_lines) in enumerate(query_blocks):
        tag = f"__eavs_q_{nonce}_{idx}__"
        expected_tags.append((q_name, tag))
        script_lines.extend(setup_lines)
        script_lines.append(f"SELECT {_quote_sql_string(tag)} AS __eavs_tag;")
        script_lines.append(f"{q_sql.rstrip().rstrip(';')}\n;")
        script_lines.extend(teardown_lines)
    raw = _duckdb_cli_run_raw("\n".join(script_lines) + "\n", duckdb_bin, timeout=timeout)
    blocks = _parse_duckdb_cli_json_stream(raw)
    if len(blocks) != 2 * len(expected_tags):
        raise RuntimeError(
            f"DuckDB CLI batch returned {len(blocks)} JSON block(s); "
            f"expected {2 * len(expected_tags)} for {len(expected_tags)} query block(s)."
        )
    results: dict[str, list[dict[str, Any]]] = {}
    for idx, (q_name, tag) in enumerate(expected_tags):
        tag_block = blocks[2 * idx]
        data_block = blocks[2 * idx + 1]
        if tag_block != [{"__eavs_tag": tag}]:
            raise RuntimeError(
                f"DuckDB CLI batch tag mismatch for {q_name!r}: "
                f"expected {tag!r}, got {tag_block!r}."
            )
        results[q_name] = data_block
    return results


def _execute_queries_on_views(
    views: Mapping[str, Sequence[Path]],
    queries: Sequence[Mapping[str, Any]],
    *,
    engine_name: str,
    duckdb_conn: Any = None,
    duckdb_temp_dir: Path | None = None,
    is_join_metrics: bool = False,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
    memory_limit: str = _DEFAULT_MEMORY_LIMIT,
    threads: int = _DEFAULT_THREADS,
    max_temp_directory_size: str = _DEFAULT_MAX_TEMP_DIRECTORY_SIZE,
) -> dict[str, list[dict[str, Any]]]:
    """Execute compiled SQL queries against named temp views on the selected engine."""
    if not queries:
        return {}

    if engine_name == "duckdb-python":
        duckdb = importlib.import_module("duckdb")

        owns_conn = duckdb_conn is None
        with ExitStack() as stack:
            temp_dir = (
                duckdb_temp_dir
                if duckdb_temp_dir is not None
                else Path(
                    stack.enter_context(tempfile.TemporaryDirectory(prefix="eavs_ddk_duckdb_"))
                )
            )
            conn = duckdb_conn if duckdb_conn is not None else duckdb.connect(":memory:")
            if owns_conn:
                stack.callback(conn.close)
                for pragma in _duckdb_session_pragmas(
                    temp_dir,
                    memory_limit=memory_limit,
                    threads=threads,
                    max_temp_directory_size=max_temp_directory_size,
                ):
                    conn.execute(pragma)
                for macro_sql in _DUCKDB_COMPAT_MACROS:
                    conn.execute(macro_sql)
            elif not is_join_metrics:
                for macro_sql in _DUCKDB_COMPAT_MACROS:
                    conn.execute(macro_sql)
            for vname, paths in views.items():
                conn.execute(
                    f"CREATE OR REPLACE TEMP VIEW {_quote_sql_ident(vname)} "
                    f"AS SELECT * FROM {_read_parquet_sql_expr(paths)};"
                )
            try:
                results: dict[str, list[dict[str, Any]]] = {}
                for q in queries:
                    q_sql = (
                        _rewrite_right_anti_join_for_duckdb(q["sql"])
                        if is_join_metrics
                        else q["sql"]
                    )
                    cur = conn.execute(q_sql)
                    cols = [desc[0] for desc in (cur.description or ())]
                    results[q["name"]] = [dict(zip(cols, row)) for row in cur.fetchall()]
                return results
            finally:
                for vname in views:
                    conn.execute(f"DROP VIEW IF EXISTS {_quote_sql_ident(vname)};")

    if engine_name == "duckdb-cli":
        duckdb_bin = shutil.which("duckdb")
        if not duckdb_bin:
            raise RuntimeError("'duckdb' CLI not found on PATH.")
        with ExitStack() as stack:
            temp_dir = (
                duckdb_temp_dir
                if duckdb_temp_dir is not None
                else Path(
                    stack.enter_context(tempfile.TemporaryDirectory(prefix="eavs_ddk_duckdb_"))
                )
            )
            preamble_lines = [
                *_duckdb_session_pragmas(
                    temp_dir,
                    memory_limit=memory_limit,
                    threads=threads,
                    max_temp_directory_size=max_temp_directory_size,
                ),
                *_DUCKDB_COMPAT_MACROS,
            ]
            for vname, paths in views.items():
                preamble_lines.append(
                    f"CREATE OR REPLACE TEMP VIEW {_quote_sql_ident(vname)} "
                    f"AS SELECT * FROM {_read_parquet_sql_expr(paths)};"
                )
            query_blocks = [
                (
                    str(q["name"]),
                    (),
                    _rewrite_right_anti_join_for_duckdb(q["sql"]) if is_join_metrics else q["sql"],
                    (),
                )
                for q in queries
            ]
            return _duckdb_cli_run_tagged_batch(
                preamble_lines,
                query_blocks,
                duckdb_bin,
                timeout=timeout,
            )

    if engine_name == "docspec":
        docspec_mod = importlib.import_module("ddk.adapters.docspec")
        gate_mod = importlib.import_module("ddk.docspec_recipe_gate")
        docspec_adapter_cls = docspec_mod.DocSpecAdapter
        default_limits = gate_mod.DEFAULT_DOCSPEC_GATE_LIMITS

        binary = _resolve_docspec_binary()
        if binary is None:
            raise RuntimeError(
                "DDK_DOCSPEC_BINARY / DDK_DOCSPEC_BIN is not set to an executable binary."
            )
        inputs = []
        for vname, paths in views.items():
            if len(paths) != 1:
                raise RuntimeError(
                    f"DocSpec engine requires a single Parquet file per input view ({vname!r} "
                    f"has {len(paths)} files)."
                )
            inputs.append({"kind": "parquet", "name": vname, "path": str(paths[0])})
        with tempfile.TemporaryDirectory(prefix="eavs-ddk-quality-") as tmp:
            tmp_path = Path(tmp).resolve()
            adapter = docspec_adapter_cls(
                binary,
                dict(default_limits),
                evidence_dir=tmp_path / "evidence",
            )
            response = adapter.execute(
                {
                    "scratch": str(tmp_path / "scratch"),
                    "inputs": inputs,
                    "steps": [],
                    "outputs": [],
                    "queries": [{"name": q["name"], "sql": q["sql"]} for q in queries],
                },
                input_digests={},
            )
            if response.get("status") != "succeeded":
                raise RuntimeError(f"DocSpec quality execution failed: {response}")
            return {
                item["name"]: list(item.get("data") or ())
                for item in response.get("result", {}).get("queries", ())
            }

    raise ValueError(f"Unsupported engine {engine_name!r}.")


def _evaluate_compiled_dataset(
    *,
    table_name: str,
    paths: list[Path],
    display_files: list[str],
    compiled: Mapping[str, Any],
    engine_name: str,
    alias: str | None = None,
    duckdb_conn: Any = None,
    duckdb_temp_dir: Path | None = None,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
    memory_limit: str = _DEFAULT_MEMORY_LIMIT,
    threads: int = _DEFAULT_THREADS,
    max_temp_directory_size: str = _DEFAULT_MAX_TEMP_DIRECTORY_SIZE,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Execute one dataset's compiled counters and classify every rule fail-closed."""
    unmapped = [
        {"id": str(item.get("id") or ""), "reason": str(item.get("reason") or "Unmapped rule.")}
        for item in (compiled.get("unmapped") or ())
    ]
    queries = list(compiled.get("queries") or ())
    query_rows = _execute_queries_on_views(
        {table_name: paths},
        queries,
        engine_name=engine_name,
        duckdb_conn=duckdb_conn,
        duckdb_temp_dir=duckdb_temp_dir,
        timeout=timeout,
        memory_limit=memory_limit,
        threads=threads,
        max_temp_directory_size=max_temp_directory_size,
    )

    results: list[dict[str, Any]] = []
    violations: list[dict[str, Any]] = []
    rules_passed = 0
    rules_failed = 0

    for item in unmapped:
        viol = {
            "kind": "unmapped",
            "table_name": table_name,
            **({"alias": alias} if alias else {}),
            "rule_id": item["id"],
            "reason": item["reason"],
        }
        violations.append(viol)

    for rule in compiled.get("rules") or ():
        rid = str(rule["id"])
        q_name = str(rule["query"])
        col_name = rule.get("column")
        must_be = rule.get("mustBe", 0)
        rows = query_rows.get(q_name)

        status: str
        observed: Any = None
        reason: str
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], Mapping):
            status = "failed"
            reason = f"Query {q_name!r} did not return a single counter row."
        else:
            row = rows[0]
            if col_name is not None:
                if col_name not in row:
                    status = "failed"
                    reason = f"Query {q_name!r} omitted counter column {col_name!r}."
                else:
                    observed = row[col_name]
                    if type(observed) is not int:
                        status = "failed"
                        reason = f"Counter {rid!r} returned non-integer value {observed!r}."
                    elif observed == must_be:
                        status = "passed"
                        reason = f"Observed {observed} (expected {must_be})."
                    else:
                        status = "failed"
                        reason = f"Observed {observed} violation(s) (expected {must_be})."
            else:
                if rid in row:
                    observed = row[rid]
                elif len(row) == 1:
                    observed = next(iter(row.values()))
                else:
                    observed = None
                if type(observed) is not int:
                    status = "failed"
                    reason = f"Standalone counter {rid!r} returned non-integer value {observed!r}."
                elif observed == must_be:
                    status = "passed"
                    reason = f"Observed {observed} (expected {must_be})."
                else:
                    status = "failed"
                    reason = f"Observed {observed} violation(s) (expected {must_be})."

        if status == "passed":
            rules_passed += 1
        else:
            rules_failed += 1
            violations.append(
                {
                    "kind": str(rule.get("kind") or "rule"),
                    "table_name": table_name,
                    **({"alias": alias} if alias else {}),
                    "rule_id": rid,
                    "observed": observed,
                    "must_be": must_be,
                    "reason": reason,
                }
            )
        results.append(
            {
                "id": rid,
                "kind": str(rule.get("kind") or "rule"),
                "status": status,
                "observed": observed,
                "must_be": must_be,
                "reason": reason,
            }
        )

    dataset_report: dict[str, Any] = {
        "table_name": table_name,
        **({"alias": alias} if alias else {}),
        "parquet_files": display_files,
        "rules_checked": len(results),
        "rules_passed": rules_passed,
        "rules_failed": rules_failed,
        "unmapped": unmapped,
        "results": results,
    }
    return dataset_report, violations


def evaluate_parquet_quality(
    parquet_path: Path | str | Sequence[Path | str],
    contract: Mapping[str, Any],
    *,
    engine: str = "auto",
    table_name: str | None = None,
    table_schema: str | None = None,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
    memory_limit: str = _DEFAULT_MEMORY_LIMIT,
    threads: int = _DEFAULT_THREADS,
    max_temp_directory_size: str = _DEFAULT_MAX_TEMP_DIRECTORY_SIZE,
) -> dict[str, Any]:
    """Compile and execute ODCS quality counters against one Parquet file or partition set."""
    paths = _normalize_parquet_paths(parquet_path)
    compiled = compile_contract_quality_counters(
        contract,
        table_name=table_name,
        table_schema=table_schema,
    )
    resolved_table = str(compiled["table"])
    engine_name = _resolve_engine(engine)
    ds_report, violations = _evaluate_compiled_dataset(
        table_name=resolved_table,
        paths=paths,
        display_files=[p.name for p in paths],
        compiled=compiled,
        engine_name=engine_name,
        timeout=timeout,
        memory_limit=memory_limit,
        threads=threads,
        max_temp_directory_size=max_temp_directory_size,
    )
    unmapped_count = len(ds_report["unmapped"])
    decision = "passed" if ds_report["rules_failed"] == 0 and unmapped_count == 0 else "failed"
    return {
        "decision": decision,
        "engine": engine_name,
        "tables_checked": 1,
        "rules_checked": ds_report["rules_checked"],
        "rules_passed": ds_report["rules_passed"],
        "rules_failed": ds_report["rules_failed"],
        "unmapped_count": unmapped_count,
        "datasets": [ds_report],
        "join_metrics": [],
        "violations": violations,
    }


def evaluate_catalog_quality(
    stage_dir: Path | str,
    *,
    data_dir: Path | str | None = None,
    engine: str = "auto",
    include_join_metrics: bool = True,
    selected_aliases: Collection[str] | None = None,
    timeout: float = _DEFAULT_CLI_TIMEOUT_SECONDS,
    memory_limit: str = _DEFAULT_MEMORY_LIMIT,
    threads: int = _DEFAULT_THREADS,
    max_temp_directory_size: str = _DEFAULT_MAX_TEMP_DIRECTORY_SIZE,
) -> dict[str, Any]:
    """Evaluate compiled DDK ODCS quality counters across an emitted catalog directory."""
    odcs_root = Path(stage_dir).resolve()
    data_root = Path(data_dir).resolve() if data_dir is not None else resolve_data_dir().resolve()
    manifest = json.loads((odcs_root / "manifest.json").read_text(encoding="utf-8"))
    project = json.loads((odcs_root / "project.ddk.json").read_text(encoding="utf-8"))

    entries_by_contract = {
        str(entry["contract_rel_path"]): entry for entry in manifest["contracts"]
    }
    project_datasets = {
        alias: ds
        for alias, ds in sorted(project["artifacts"].items())
        if isinstance(ds, Mapping) and ds.get("kind") == "dataset"
    }
    if selected_aliases is not None:
        selected_set = set(selected_aliases)
        unknown = sorted(selected_set - set(project_datasets))
        if unknown:
            raise ValueError(f"Unknown selected_aliases in catalog quality check: {unknown}")
        active_aliases = sorted(selected_set)
    else:
        active_aliases = sorted(project_datasets)

    engine_name = _resolve_engine(engine)
    dataset_reports: list[dict[str, Any]] = []
    violations: list[dict[str, Any]] = []
    views_for_joins: dict[str, list[Path]] = {}
    dataset_tables: dict[str, str] = {}
    total_checked = 0
    total_passed = 0
    total_failed = 0
    total_unmapped = 0

    with ExitStack() as stack:
        duckdb_temp_dir: Path | None = None
        duckdb_conn: Any = None
        if engine_name in {"duckdb-python", "duckdb-cli"}:
            duckdb_temp_dir = Path(
                stack.enter_context(tempfile.TemporaryDirectory(prefix="eavs_ddk_duckdb_"))
            )
        if engine_name == "duckdb-python":
            duckdb = importlib.import_module("duckdb")
            duckdb_conn = duckdb.connect(":memory:")
            stack.callback(duckdb_conn.close)
            assert duckdb_temp_dir is not None
            for pragma in _duckdb_session_pragmas(
                duckdb_temp_dir,
                memory_limit=memory_limit,
                threads=threads,
                max_temp_directory_size=max_temp_directory_size,
            ):
                duckdb_conn.execute(pragma)
            for macro_sql in _DUCKDB_COMPAT_MACROS:
                duckdb_conn.execute(macro_sql)

        for alias in active_aliases:
            ds_art = project_datasets[alias]
            contract_rel = str(ds_art["path"])
            entry = entries_by_contract[contract_rel]
            contract_doc = json.loads((odcs_root / contract_rel).read_text(encoding="utf-8"))
            table_name = str(ds_art.get("object") or entry["table_name"])

            raw_members = entry["partitions"] if "partitions" in entry else (entry,)
            rel_files = [str(m["parquet_rel_path"]) for m in raw_members]
            abs_files = _normalize_parquet_paths([data_root / rf for rf in rel_files])
            if table_name in views_for_joins:
                raise ValueError(
                    f"Duplicate table_name {table_name!r} across catalog aliases "
                    f"(collides on alias {alias!r}); cannot register unambiguous SQL views."
                )
            views_for_joins[table_name] = abs_files
            dataset_tables[alias] = table_name

            compiled = compile_contract_quality_counters(
                contract_doc,
                table_name=table_name,
                table_schema=None,
            )
            ds_report, ds_violations = _evaluate_compiled_dataset(
                table_name=table_name,
                paths=abs_files,
                display_files=rel_files,
                compiled=compiled,
                engine_name=engine_name,
                alias=alias,
                duckdb_conn=duckdb_conn,
                duckdb_temp_dir=duckdb_temp_dir,
                timeout=timeout,
                memory_limit=memory_limit,
                threads=threads,
                max_temp_directory_size=max_temp_directory_size,
            )
            dataset_reports.append(ds_report)
            violations.extend(ds_violations)
            total_checked += ds_report["rules_checked"]
            total_passed += ds_report["rules_passed"]
            total_failed += ds_report["rules_failed"]
            total_unmapped += len(ds_report["unmapped"])

        join_metrics_report: list[dict[str, Any]] = []
        if include_join_metrics:
            active_set = set(active_aliases)
            filtered_project = {
                "artifacts": {a: project_datasets[a] for a in active_aliases},
                "catalog": {
                    "relationships": [
                        rel
                        for rel in (project.get("catalog", {}).get("relationships") or ())
                        if isinstance(rel, Mapping)
                        and rel.get("source", {}).get("dataset") in active_set
                        and rel.get("target", {}).get("dataset") in active_set
                    ]
                },
            }
            compiled_joins = compile_catalog_join_metrics(
                filtered_project,
                table_schema=None,
                dataset_tables=dataset_tables,
            )
            for skipped in compiled_joins.get("skipped") or ():
                join_metrics_report.append(
                    {
                        "relationship_id": skipped["relationshipId"],
                        "status": "skipped",
                        "reason": skipped["reason"],
                    }
                )
            join_rows: dict[str, list[dict[str, Any]]] = {}
            join_queries_by_name = {
                str(q["name"]): q for q in (compiled_joins.get("queries") or ())
            }
            compiled_rels = list(compiled_joins.get("relationships") or ())
            if engine_name == "duckdb-cli" and compiled_rels:
                duckdb_bin = shutil.which("duckdb")
                if not duckdb_bin:
                    raise RuntimeError("'duckdb' CLI not found on PATH.")
                assert duckdb_temp_dir is not None
                preamble_lines = [
                    *_duckdb_session_pragmas(
                        duckdb_temp_dir,
                        memory_limit=memory_limit,
                        threads=threads,
                        max_temp_directory_size=max_temp_directory_size,
                    ),
                    *_DUCKDB_COMPAT_MACROS,
                ]
                query_blocks: list[tuple[str, Sequence[str], str, Sequence[str]]] = []
                for rel in compiled_rels:
                    src_tbl = dataset_tables[rel["source"]]
                    tgt_tbl = dataset_tables[rel["target"]]
                    rel_views = {src_tbl: views_for_joins[src_tbl]}
                    if tgt_tbl != src_tbl:
                        rel_views[tgt_tbl] = views_for_joins[tgt_tbl]
                    setup_lines = [
                        f"CREATE OR REPLACE TEMP VIEW {_quote_sql_ident(vname)} "
                        f"AS SELECT * FROM {_read_parquet_sql_expr(vpaths)};"
                        for vname, vpaths in rel_views.items()
                    ]
                    teardown_lines = [
                        f"DROP VIEW IF EXISTS {_quote_sql_ident(vname)};" for vname in rel_views
                    ]
                    q_entry = join_queries_by_name[str(rel["query"])]
                    query_blocks.append(
                        (
                            str(q_entry["name"]),
                            setup_lines,
                            _rewrite_right_anti_join_for_duckdb(q_entry["sql"]),
                            teardown_lines,
                        )
                    )
                join_rows = _duckdb_cli_run_tagged_batch(
                    preamble_lines,
                    query_blocks,
                    duckdb_bin,
                    timeout=timeout,
                )
            else:
                for rel in compiled_rels:
                    src_tbl = dataset_tables[rel["source"]]
                    tgt_tbl = dataset_tables[rel["target"]]
                    rel_views = {src_tbl: views_for_joins[src_tbl]}
                    if tgt_tbl != src_tbl:
                        rel_views[tgt_tbl] = views_for_joins[tgt_tbl]
                    q_entry = join_queries_by_name[str(rel["query"])]
                    join_rows.update(
                        _execute_queries_on_views(
                            rel_views,
                            [q_entry],
                            engine_name=engine_name,
                            duckdb_conn=duckdb_conn,
                            duckdb_temp_dir=duckdb_temp_dir,
                            is_join_metrics=True,
                            timeout=timeout,
                            memory_limit=memory_limit,
                            threads=threads,
                            max_temp_directory_size=max_temp_directory_size,
                        )
                    )
            for rel in compiled_rels:
                rel_id = rel["relationshipId"]
                rows = join_rows.get(rel["query"])
                if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], Mapping):
                    join_metrics_report.append(
                        {
                            "relationship_id": rel_id,
                            "source": rel["source"],
                            "target": rel["target"],
                            "status": "failed",
                            "reason": "Join metrics query did not return a single row.",
                        }
                    )
                    violations.append(
                        {
                            "kind": "join_orphan",
                            "relationship_id": rel_id,
                            "source": rel["source"],
                            "target": rel["target"],
                            "reason": "Join metrics query did not return a single row.",
                        }
                    )
                    continue
                row = rows[0]
                unmatched = row.get("unmatched_rows")
                if type(unmatched) is not int:
                    status = "failed"
                    reason = f"Join metric unmatched_rows returned non-integer {unmatched!r}."
                elif unmatched == 0:
                    status = "passed"
                    reason = "All eligible source rows matched target keys."
                else:
                    status = "failed"
                    reason = f"Observed {unmatched} unmatched orphan source row(s)."
                join_metrics_report.append(
                    {
                        "relationship_id": rel_id,
                        "source": rel["source"],
                        "target": rel["target"],
                        "status": status,
                        "source_row_count": row.get("source_row_count"),
                        "eligible_source_rows": row.get("eligible_source_rows"),
                        "matched_rows": row.get("matched_rows"),
                        "unmatched_rows": unmatched,
                        "reason": reason,
                    }
                )
                if status == "failed":
                    violations.append(
                        {
                            "kind": "join_orphan",
                            "relationship_id": rel_id,
                            "source": rel["source"],
                            "target": rel["target"],
                            "observed": unmatched,
                            "must_be": 0,
                            "reason": reason,
                        }
                    )

    decision = "passed" if not violations and total_unmapped == 0 else "failed"
    return {
        "decision": decision,
        "engine": engine_name,
        "tables_checked": len(dataset_reports),
        "rules_checked": total_checked,
        "rules_passed": total_passed,
        "rules_failed": total_failed,
        "unmapped_count": total_unmapped,
        "datasets": dataset_reports,
        "join_metrics": join_metrics_report,
        "violations": violations,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--odcs-dir", type=Path, help="Staged DDK catalog directory.")
    mode.add_argument("--parquet", type=Path, help="Single Parquet file to validate.")
    parser.add_argument(
        "--contract",
        type=Path,
        help="ODCS v3.2.0 contract JSON (required with --parquet).",
    )
    parser.add_argument("--table-name", help="Optional schema object name override.")
    parser.add_argument(
        "--data-dir",
        type=Path,
        help="Data root containing Parquet files for --odcs-dir (default: resolve_data_dir()).",
    )
    parser.add_argument(
        "--include-join-metrics",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Execute compiled relationship join-metrics orphan checks for --odcs-dir "
            "(default: True)."
        ),
    )
    parser.add_argument(
        "--public-only",
        action="store_true",
        help="Restrict --odcs-dir evaluation to visibility=='public' tables.",
    )
    parser.add_argument(
        "--engine",
        default="auto",
        choices=sorted(_SUPPORTED_ENGINES),
        help="SQL execution engine (default: auto).",
    )
    parser.add_argument("--out", type=Path, help="Optional path to write full JSON report.")
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.parquet is not None:
        if args.contract is None:
            parser.error("--contract is required when --parquet is specified.")
        contract = json.loads(args.contract.read_text(encoding="utf-8"))
        report = evaluate_parquet_quality(
            args.parquet,
            contract,
            engine=args.engine,
            table_name=args.table_name,
        )
    else:
        odcs_dir = args.odcs_dir.resolve()
        data_dir = (args.data_dir or resolve_data_dir()).resolve()
        selected_aliases: list[str] | None = None
        if args.public_only:
            manifest = json.loads((odcs_dir / "manifest.json").read_text(encoding="utf-8"))
            project = json.loads((odcs_dir / "project.ddk.json").read_text(encoding="utf-8"))
            entries = {str(e["contract_rel_path"]): e for e in manifest["contracts"]}
            selected_aliases = sorted(
                alias
                for alias, ds in project["artifacts"].items()
                if ds.get("kind") == "dataset"
                and entries[ds["path"]].get("visibility", "public") == "public"
            )
        report = evaluate_catalog_quality(
            odcs_dir,
            data_dir=data_dir,
            engine=args.engine,
            include_join_metrics=args.include_join_metrics,
            selected_aliases=selected_aliases,
        )

    rendered = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.out is not None:
        write_text_atomic(rendered, args.out, encoding="utf-8")
    else:
        print(rendered, end="")

    if report["decision"] == "passed":
        logger.success(
            f"DDK quality passed ({report['engine']}): {report['tables_checked']} tables, "
            f"{report['rules_passed']}/{report['rules_checked']} rules passed."
        )
        return

    logger.error(
        f"DDK quality FAILED ({report['engine']}): {report['rules_failed']} rule failure(s), "
        f"{report['unmapped_count']} unmapped, {len(report['violations'])} total violation(s)."
    )
    raise SystemExit(1)


if __name__ == "__main__":
    main()
