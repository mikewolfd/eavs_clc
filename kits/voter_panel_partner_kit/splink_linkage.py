"""Optional DuckDB Fellegi-Sunter / Splink probabilistic linkage engine for Partner Kit.

Runs 100% offline inside a partner organization's firewall over in-memory DuckDB tables.
Loaded lazily via ``importlib`` ONLY when ``linkage_engine`` is ``"splink"`` or
``"fellegi_sunter_duckdb"`` so the core Partner Kit retains zero mandatory dependencies
beyond Python stdlib, ``duckdb``, and ``pyarrow``.

Privacy & disclosure invariants:
- Accepts raw name/DOB/ZIP columns ONLY in ephemeral in-memory DuckDB tables during matching.
- Produces strictly ``(t0_row_id, t1_row_id)`` 1-to-1 deduplicated match pairs in a temporary
  table ``probabilistic_links``; immediately drops all PII match staging tables before
  transition aggregation and leak-proof ``k >= 11`` complementary suppression.
- Supports BOTH:
  1. Native ``splink`` (>= 4.0 ``DuckDBAPI`` + ``Linker`` + ``SettingsCreator``) when
     ``splink`` is installed in the partner's VPC environment.
  2. Zero-dependency pure-DuckDB SQL Fellegi-Sunter log-odds probabilistic matching
     (``jaro_winkler_similarity`` + birth-year + ZIP5 Bayes factors + 1-to-1 greedy
     assignment) when ``linkage_engine="fellegi_sunter_duckdb"`` or
     ``allow_duckdb_fallback=True``.
"""

from __future__ import annotations

from dataclasses import dataclass
import importlib
import logging
from typing import Any

import duckdb

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProbabilisticLinkageSummary:
    """Non-PII telemetry describing one offline probabilistic linkage execution."""

    requested_engine: str
    effective_backend: str
    match_threshold: float
    exact_id_matches: int
    probabilistic_matches: int
    total_matched_pairs: int


def is_splink_available() -> bool:
    """Return True if optional `splink` (>= 4.0) is importable in the current environment."""
    try:
        importlib.import_module("splink")
        return True
    except ImportError:
        return False


def _run_splink_duckdb_backend(
    con: duckdb.DuckDBPyConnection,
    *,
    match_threshold: float,
) -> int:
    """Execute real Splink v4 DuckDBAPI Fellegi-Sunter linkage over unmatched staging tables."""
    splink_mod = importlib.import_module("splink")
    cl = importlib.import_module("splink.comparison_library")

    duckdb_api_cls = getattr(splink_mod, "DuckDBAPI")
    linker_cls = getattr(splink_mod, "Linker")
    settings_cls = getattr(splink_mod, "SettingsCreator")
    block_on = getattr(splink_mod, "block_on")

    comparisons: list[Any] = [
        cl.JaroWinklerAtThresholds("first_name_norm", [0.92, 0.84]),
        cl.JaroWinklerAtThresholds("last_name_norm", [0.92, 0.84]),
        cl.ExactMatch("birth_year_int"),
        cl.ExactMatch("zip5_norm"),
    ]
    blocking_rules = [
        block_on("county_fips_2022", "birth_year_int"),
        block_on("county_fips_2022", "last_prefix3"),
    ]
    settings = settings_cls(
        link_type="link_only",
        unique_id_column_name="row_uid",
        blocking_rules_to_generate_predictions=blocking_rules,
        comparisons=comparisons,
        retain_intermediate_calculation_columns=False,
        retain_matching_columns=False,
    )

    db_api = duckdb_api_cls(connection=con)
    linker = linker_cls(
        ["link_unmatched_t0", "link_unmatched_t1"],
        settings,
        db_api=db_api,
        input_table_aliases=["t0", "t1"],
    )
    linker.training.estimate_probability_two_random_records_match(
        [block_on("county_fips_2022", "first_name_norm", "last_name_norm", "birth_year_int")],
        recall=0.7,
    )
    linker.training.estimate_u_using_random_sampling(max_pairs=50_000)
    em_exc_types: list[type[BaseException]] = [ValueError, ZeroDivisionError]
    try:
        splink_exc_mod = importlib.import_module("splink.exceptions")
        splink_exc = getattr(splink_exc_mod, "SplinkException", None)
        if isinstance(splink_exc, type) and issubclass(splink_exc, Exception):
            em_exc_types.append(splink_exc)
    except ImportError:
        pass

    try:
        linker.training.estimate_parameters_using_expectation_maximisation(
            block_on("county_fips_2022", "birth_year_int")
        )
    except tuple(em_exc_types) as exc:
        # Small/synthetic snapshots may lack enough EM degrees of freedom; log and keep init m/u.
        logger.warning(
            "Splink EM parameter estimation skipped; continuing with initialized m/u "
            "parameters (%s: %s).",
            type(exc).__name__,
            exc,
        )

    preds = linker.inference.predict(threshold_match_probability=match_threshold)
    pred_name = preds.physical_name
    con.execute(
        f"""
        INSERT INTO prob_candidate_pairs (t0_uid, t1_uid, match_prob)
        SELECT
            CAST(row_uid_l AS BIGINT) AS t0_uid,
            CAST(row_uid_r AS BIGINT) AS t1_uid,
            CAST(match_probability AS DOUBLE) AS match_prob
        FROM {pred_name}
        WHERE match_probability >= ?
        """,
        [float(match_threshold)],
    )
    cnt = int(con.execute("SELECT COUNT(*) FROM prob_candidate_pairs").fetchone()[0])
    return cnt


def _run_pure_duckdb_fellegi_sunter_backend(
    con: duckdb.DuckDBPyConnection,
    *,
    match_threshold: float,
) -> int:
    """Pure-DuckDB SQL Fellegi-Sunter log-odds probabilistic matcher (zero external deps).

    Uses calibrated Fellegi-Sunter match/non-match log-likelihood ratios over DuckDB native
    ``jaro_winkler_similarity`` on normalized first & last names, birth year agreement
    (exact vs +/- 1 yr vs mismatch), and 5-digit ZIP agreement within county blocking blocks.
    """
    # Calibrated prior odds log(p / (1 - p)) with conservative base prior lambda = 1e-4
    # (log-odds = -9.2103), combined with standard Fellegi-Sunter Bayes log-odds weights:
    #   last_name:  exact +6.2, JW>=0.92 +4.5, JW>=0.85 +2.2, else -3.8
    #   first_name: exact +5.2, JW>=0.92 +3.6, JW>=0.85 +1.8, else -3.2
    #   birth_year: exact +4.2, abs_diff==1 +0.8, NULL 0.0, else -5.5
    #   zip5:       exact +2.2, same zip3 +0.7, NULL 0.0, else -0.6
    # Exact match on all 4 -> logit = -9.21 + 6.2 + 5.2 + 4.2 + 2.2 = +8.59 -> prob = 0.9998
    # Minor typo in last or first name + exact DOB + ZIP -> logit ~ +6.5 -> prob = 0.9985
    # Different DOB + different first name -> logit < -8 -> prob < 0.0003
    con.execute(
        """
        INSERT INTO prob_candidate_pairs (t0_uid, t1_uid, match_prob)
        WITH blocked AS (
            SELECT
                a.row_uid AS t0_uid,
                b.row_uid AS t1_uid,
                jaro_winkler_similarity(a.first_name_norm, b.first_name_norm) AS jw_first,
                jaro_winkler_similarity(a.last_name_norm, b.last_name_norm) AS jw_last,
                a.birth_year_int AS by_a,
                b.birth_year_int AS by_b,
                a.zip5_norm AS z_a,
                b.zip5_norm AS z_b
            FROM link_unmatched_t0 a
            JOIN link_unmatched_t1 b
              ON a.county_fips_2022 = b.county_fips_2022
             AND (
                 (a.birth_year_int IS NOT NULL AND a.birth_year_int = b.birth_year_int)
                 OR (a.last_prefix3 <> '' AND a.last_prefix3 = b.last_prefix3)
             )
        ),
        scored AS (
            SELECT
                t0_uid,
                t1_uid,
                (
                    -9.2103
                    + CASE
                        WHEN jw_last >= 0.9999 THEN 6.2
                        WHEN jw_last >= 0.92 THEN 4.5
                        WHEN jw_last >= 0.85 THEN 2.2
                        ELSE -3.8
                      END
                    + CASE
                        WHEN jw_first >= 0.9999 THEN 5.2
                        WHEN jw_first >= 0.92 THEN 3.6
                        WHEN jw_first >= 0.85 THEN 1.8
                        ELSE -3.2
                      END
                    + CASE
                        WHEN by_a IS NULL OR by_b IS NULL THEN 0.0
                        WHEN by_a = by_b THEN 4.2
                        WHEN ABS(by_a - by_b) = 1 THEN 0.8
                        ELSE -5.5
                      END
                    + CASE
                        WHEN z_a IS NULL OR z_b IS NULL OR z_a = '' OR z_b = '' THEN 0.0
                        WHEN z_a = z_b THEN 2.2
                        WHEN SUBSTR(z_a, 1, 3) = SUBSTR(z_b, 1, 3) THEN 0.7
                        ELSE -0.6
                      END
                ) AS log_odds
            FROM blocked
            WHERE jw_last >= 0.80 AND jw_first >= 0.75
        )
        SELECT
            t0_uid,
            t1_uid,
            1.0 / (1.0 + EXP(-log_odds)) AS match_prob
        FROM scored
        WHERE (1.0 / (1.0 + EXP(-log_odds))) >= ?
        """,
        [float(match_threshold)],
    )
    return int(con.execute("SELECT COUNT(*) FROM prob_candidate_pairs").fetchone()[0])


def build_probabilistic_link_table(
    con: duckdb.DuckDBPyConnection,
    *,
    linkage_engine: str,
    match_threshold: float = 0.90,
    allow_duckdb_fallback: bool = False,
) -> ProbabilisticLinkageSummary:
    """Link ``norm_t0`` and ``norm_t1`` into temp table ``resolved_links(t0_uid, t1_uid)``.

    Assumes caller created temp tables ``norm_t0`` and ``norm_t1`` with columns:
    ``row_uid, voter_key, county_fips_2022, first_name_norm, last_name_norm, birth_year_int,
    zip5_norm``.

    Pass 1 performs exact deterministic ``voter_key`` matching (100% precision when voter IDs
    persist). Pass 2 runs Fellegi-Sunter probabilistic matching strictly on the remaining
    unmatched records (e.g., voters whose state/county ID changed across snapshots) with
    greedy 1-to-1 highest-probability deduplication, then immediately drops all name/DOB/ZIP
    staging tables.
    """
    if not (0.50 <= match_threshold <= 0.9999):
        raise ValueError(f"match_threshold must be in [0.50, 0.9999], got {match_threshold}.")
    if linkage_engine not in {"splink", "fellegi_sunter_duckdb"}:
        raise ValueError(f"Unsupported probabilistic linkage_engine: {linkage_engine!r}")

    # Pass 1: exact deterministic voter_key links
    con.execute("DROP TABLE IF EXISTS resolved_links")
    con.execute(
        """
        CREATE TEMP TABLE resolved_links AS
        SELECT
            t0.row_uid AS t0_uid,
            t1.row_uid AS t1_uid
        FROM norm_t0 t0
        JOIN norm_t1 t1 ON t0.voter_key = t1.voter_key
        """
    )
    exact_n = int(con.execute("SELECT COUNT(*) FROM resolved_links").fetchone()[0])

    # Prepare unmatched pools for Pass 2 probabilistic matching
    con.execute("DROP TABLE IF EXISTS link_unmatched_t0")
    con.execute("DROP TABLE IF EXISTS link_unmatched_t1")
    con.execute("DROP TABLE IF EXISTS prob_candidate_pairs")
    con.execute(
        """
        CREATE TEMP TABLE link_unmatched_t0 AS
        SELECT
            row_uid,
            county_fips_2022,
            first_name_norm,
            last_name_norm,
            SUBSTR(last_name_norm, 1, 3) AS last_prefix3,
            birth_year_int,
            zip5_norm
        FROM norm_t0
        WHERE row_uid NOT IN (SELECT t0_uid FROM resolved_links)
          AND first_name_norm <> ''
          AND last_name_norm <> ''
        """
    )
    con.execute(
        """
        CREATE TEMP TABLE link_unmatched_t1 AS
        SELECT
            row_uid,
            county_fips_2022,
            first_name_norm,
            last_name_norm,
            SUBSTR(last_name_norm, 1, 3) AS last_prefix3,
            birth_year_int,
            zip5_norm
        FROM norm_t1
        WHERE row_uid NOT IN (SELECT t1_uid FROM resolved_links)
          AND first_name_norm <> ''
          AND last_name_norm <> ''
        """
    )
    con.execute(
        """
        CREATE TEMP TABLE prob_candidate_pairs (
            t0_uid BIGINT,
            t1_uid BIGINT,
            match_prob DOUBLE
        )
        """
    )

    n_u0 = int(con.execute("SELECT COUNT(*) FROM link_unmatched_t0").fetchone()[0])
    n_u1 = int(con.execute("SELECT COUNT(*) FROM link_unmatched_t1").fetchone()[0])
    effective_backend = linkage_engine
    primary_error: BaseException | None = None

    try:
        if n_u0 > 0 and n_u1 > 0:
            if linkage_engine == "splink":
                if is_splink_available():
                    _run_splink_duckdb_backend(con, match_threshold=match_threshold)
                    effective_backend = "splink_duckdb_api"
                elif allow_duckdb_fallback:
                    _run_pure_duckdb_fellegi_sunter_backend(con, match_threshold=match_threshold)
                    effective_backend = "fellegi_sunter_duckdb_fallback"
                else:
                    raise ImportError(
                        "Optional dependency 'splink' is not installed in this environment. "
                        "Install it inside your VPC (`pip install splink>=4.0`) or pass "
                        "`--linkage-engine fellegi_sunter_duckdb` or "
                        "`--splink-allow-duckdb-fallback` for zero-dependency DuckDB SQL "
                        "Fellegi-Sunter probabilistic matching."
                    )
            else:
                _run_pure_duckdb_fellegi_sunter_backend(con, match_threshold=match_threshold)
                effective_backend = "fellegi_sunter_duckdb"

        # Deterministic 1-to-1 greedy match selection by highest match_prob
        cand_rows = con.execute(
            """
            SELECT t0_uid, t1_uid, match_prob
            FROM prob_candidate_pairs
            ORDER BY match_prob DESC, t0_uid ASC, t1_uid ASC
            """
        ).fetchall()
        used_t0: set[int] = set()
        used_t1: set[int] = set()
        accepted: list[tuple[int, int]] = []
        for u0, u1, _prob in cand_rows:
            i0, i1 = int(u0), int(u1)
            if i0 in used_t0 or i1 in used_t1:
                continue
            used_t0.add(i0)
            used_t1.add(i1)
            accepted.append((i0, i1))

        if accepted:
            con.executemany(
                "INSERT INTO resolved_links (t0_uid, t1_uid) VALUES (?, ?)",
                accepted,
            )
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        # Immediately destroy all name/DOB/ZIP staging tables AND any __splink__* temp objects
        # so direct callers keeping `con` open never retain intermediate PII or Splink internals.
        con.execute("DROP TABLE IF EXISTS prob_candidate_pairs")
        con.execute("DROP TABLE IF EXISTS link_unmatched_t0")
        con.execute("DROP TABLE IF EXISTS link_unmatched_t1")
        cleanup_errors: list[str] = []
        try:
            splink_tbls = con.execute(
                "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE '__splink__%'"
            ).fetchall()
        except Exception as exc:
            cleanup_errors.append(f"list __splink__* tables: {type(exc).__name__}: {exc}")
            splink_tbls = []
        for (tname,) in splink_tbls:
            safe_id = '"' + str(tname).replace('"', '""') + '"'
            try:
                con.execute(f"DROP TABLE IF EXISTS {safe_id}")
            except Exception as exc:
                cleanup_errors.append(f"DROP TABLE {safe_id}: {type(exc).__name__}: {exc}")
        try:
            splink_views = con.execute(
                "SELECT view_name FROM duckdb_views() WHERE view_name LIKE '__splink__%'"
            ).fetchall()
        except Exception as exc:
            cleanup_errors.append(f"list __splink__* views: {type(exc).__name__}: {exc}")
            splink_views = []
        for (vname,) in splink_views:
            safe_id = '"' + str(vname).replace('"', '""') + '"'
            try:
                con.execute(f"DROP VIEW IF EXISTS {safe_id}")
            except Exception as exc:
                cleanup_errors.append(f"DROP VIEW {safe_id}: {type(exc).__name__}: {exc}")
        if cleanup_errors:
            detail = "; ".join(cleanup_errors)
            logger.error("Failed to drop __splink__* PII temp object(s): %s", detail)
            msg = f"Failed to drop __splink__* PII temp object(s): {detail}"
            if primary_error is not None:
                raise RuntimeError(msg) from primary_error
            raise RuntimeError(msg)

    prob_n = len(accepted) if (n_u0 > 0 and n_u1 > 0) else 0
    return ProbabilisticLinkageSummary(
        requested_engine=linkage_engine,
        effective_backend=effective_backend,
        match_threshold=float(match_threshold),
        exact_id_matches=exact_n,
        probabilistic_matches=prob_n,
        total_matched_pairs=exact_n + prob_n,
    )
