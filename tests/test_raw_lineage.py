"""Offline unit tests for R2 raw archive reconciliation and parquet-to-raw lineage indexing."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from companions.odcs import DatasetSpec, DDKLayerEntry
from scripts.provenance import (
    CONTROL_PLANE_KEYS,
    R2ObjectInfo,
    StreamVerificationResult,
    assert_no_private_leaks,
    derive_category_and_source_group,
    is_control_plane_key,
    verify_etag_and_size,
)
from scripts.provenance.build_parquet_to_raw_lineage import build_parquet_to_raw_lineage
from scripts.provenance.reconcile_raw_archive import (
    EXCLUDED_SCRATCH_JSONS,
    load_fetch_report_items,
    reconcile_raw_archive,
    verify_reconciliation,
)


def _hashes(payload: bytes) -> tuple[str, str, int]:
    return (
        hashlib.sha256(payload).hexdigest(),
        hashlib.md5(payload).hexdigest(),
        len(payload),
    )


def _make_stream_fetcher(blobs: dict[str, bytes]):
    def _fetch(
        key: str,
        expected_size: int | None,
        expected_etag: str | None,
        capture_max_bytes: int,
    ) -> StreamVerificationResult:
        raw = blobs[key]
        sha_hex, md5_hex, size = _hashes(raw)
        verify_etag_and_size(
            key=key,
            expected_size=expected_size,
            actual_size=size,
            expected_etag=expected_etag,
            actual_md5=md5_hex,
        )
        return StreamVerificationResult(
            key=key,
            size=size,
            sha256=sha_hex,
            md5=md5_hex,
            etag=md5_hex,
            body=raw if capture_max_bytes > 0 and size <= capture_max_bytes else None,
        )

    return _fetch


def test_reconcile_raw_archive_prunes_refreshes_expands_parts_and_rekeys(tmp_path: Path) -> None:
    ppmf_prefix = "raw/fetched-tier-bc/p2/w7b_precinct_rdh/das_ppmf_replicate_canary"
    part0 = b"chunk-zero-bytes"
    part1 = b"chunk-one-bytes"
    full_blob = part0 + part1
    p0_sha, p0_md5, p0_len = _hashes(part0)
    p1_sha, p1_md5, p1_len = _hashes(part1)
    full_sha, _, full_len = _hashes(full_blob)

    parts_payload = json.dumps(
        {
            "chunk_bytes": p0_len,
            "original_bytes": full_len,
            "original_r2_key": f"{ppmf_prefix}/PPMF20_1_PER.csv.gz",
            "original_sha256": full_sha,
            "part_count": 2,
            "parts": [
                {
                    "bytes": p0_len,
                    "part_index": 0,
                    "r2_key": f"{ppmf_prefix}/PPMF20_1_PER.csv.gz.part000",
                    "sha256": p0_sha,
                },
                {
                    "bytes": p1_len,
                    "part_index": 1,
                    "r2_key": f"{ppmf_prefix}/PPMF20_1_PER.csv.gz.part001",
                    "sha256": p1_sha,
                },
            ],
        },
        sort_keys=True,
    ).encode("utf-8")
    parts_sha, parts_md5, parts_len = _hashes(parts_payload)

    usps_new = b'{"records":[{"district":"001"}]}'
    usps_sha, usps_md5, usps_len = _hashes(usps_new)

    adhoc_csv = b"state,rule\nAL,none\n"
    _, adhoc_md5, adhoc_len = _hashes(adhoc_csv)

    portal_a = b"portal-file-a"
    portal_b = b"portal-file-b"
    pa_sha, pa_md5, pa_len = _hashes(portal_a)
    pb_sha, pb_md5, pb_len = _hashes(portal_b)

    readme = b"# Raw Archive\n"
    _, readme_md5, readme_len = _hashes(readme)

    usps_key = (
        "raw/fetched-tier-bc/polling_registry/usps_spm_election_mail/"
        "usps_spm_2026_pre_election.json"
    )
    adhoc_key = "raw/fetched-tier-bc/p2/w7a_law_in_force/law_in_force_context/eric_member.csv"
    parts_key = f"{ppmf_prefix}/PPMF20_1_PER.csv.gz.parts.json"
    p0_key = f"{ppmf_prefix}/PPMF20_1_PER.csv.gz.part000"
    p1_key = f"{ppmf_prefix}/PPMF20_1_PER.csv.gz.part001"
    absent_key = "raw/fetched-tier-bc/bea_regional/bea_cainc30_total_employment_county.json.gz"

    t7_key = "raw/fetched-tier-bc/tier7_hcr_gov_cvr/tx/travis_2020g_G20CVR_h.zip"
    t7_p0_key = f"{t7_key}.part000"
    t7_p0_blob = b"travis-cvr-chunk-0"
    t7_p0_sha, t7_p0_md5, t7_p0_len = _hashes(t7_p0_blob)
    t7_manifest_blob = json.dumps(
        {
            "chunked_manifest": True,
            "logical_bytes": t7_p0_len,
            "sha256": t7_p0_sha,
            "part_count": 1,
            "parts": [
                {
                    "part_index": 0,
                    "r2_key": t7_p0_key,
                    "bytes": t7_p0_len,
                    "sha256": t7_p0_sha,
                }
            ],
            "license_class": "public_domain_county",
        },
        sort_keys=True,
    ).encode("utf-8")
    t7_sha, t7_md5, t7_len = _hashes(t7_manifest_blob)

    blobs = {
        "README.md": readme,
        usps_key: usps_new,
        adhoc_key: adhoc_csv,
        "raw/fetched-tier-bc/tier4_serp_co/portal_a.csv": portal_a,
        "raw/fetched-tier-bc/tier4_serp_co/portal_b.csv": portal_b,
        parts_key: parts_payload,
        p0_key: part0,
        p1_key: part1,
        t7_key: t7_manifest_blob,
        t7_p0_key: t7_p0_blob,
    }

    live_objects = [
        R2ObjectInfo(key="README.md", size=readme_len, etag=readme_md5),
        R2ObjectInfo(key="manifests/raw_archive_manifest.v1.json", size=100, etag="a" * 32),
        R2ObjectInfo(key=usps_key, size=usps_len, etag=usps_md5),
        R2ObjectInfo(key=adhoc_key, size=adhoc_len, etag=adhoc_md5),
        R2ObjectInfo(
            key="raw/fetched-tier-bc/tier4_serp_co/portal_a.csv",
            size=pa_len,
            etag=pa_md5,
        ),
        R2ObjectInfo(
            key="raw/fetched-tier-bc/tier4_serp_co/portal_b.csv",
            size=pb_len,
            etag=pb_md5,
        ),
        R2ObjectInfo(key=parts_key, size=parts_len, etag=parts_md5),
        R2ObjectInfo(key=p0_key, size=p0_len, etag=p0_md5),
        R2ObjectInfo(key=p1_key, size=p1_len, etag=p1_md5),
        R2ObjectInfo(key=t7_key, size=t7_len, etag=t7_md5),
        R2ObjectInfo(key=t7_p0_key, size=t7_p0_len, etag=t7_p0_md5),
    ]

    old_manifest = {
        "objects": [
            {
                "r2_key": absent_key,
                "category": "raw_tier_bc_fetched",
                "source_group": "bea_regional",
                "license_class": "public_domain_federal",
                "bytes": 331,
                "sha256": "0" * 64,
            },
            {
                "r2_key": usps_key,
                "category": "raw_tier_bc_fetched",
                "source_group": "polling_registry/usps_spm_election_mail",
                "license_class": "public_domain_federal",
                "bytes": 12,
                "sha256": "1" * 64,
            },
        ]
    }
    old_report = {
        "academic_catalog_targets": [{"target": "synthetic_catalog"}],
        "items": {
            "https://apps.bea.gov/missing": {
                "url": "https://apps.bea.gov/missing",
                "r2_key": absent_key,
                "bytes": 331,
                "sha256": "0" * 64,
                "status": "uploaded",
            },
            "https://portal.co.gov/shared": {
                "url": "https://portal.co.gov/shared",
                "r2_key": "raw/fetched-tier-bc/tier4_serp_co/portal_b.csv",
                "bytes": pb_len,
                "sha256": pb_sha,
                "license_class": "public_domain_state",
                "status": "uploaded",
            },
        },
    }

    scratch_dir = tmp_path / "scratch"
    scratch_dir.mkdir()
    (scratch_dir / "tier4_co.json").write_text(
        json.dumps(
            [
                {
                    "url": "https://portal.co.gov/shared",
                    "r2_key": "raw/fetched-tier-bc/tier4_serp_co/portal_a.csv",
                    "bytes": pa_len,
                    "sha256": pa_sha,
                    "license_class": "public_domain_state",
                    "status": "uploaded",
                },
                {
                    "url": "https://portal.co.gov/shared",
                    "r2_key": "raw/fetched-tier-bc/tier4_serp_co/portal_b.csv",
                    "bytes": pb_len,
                    "sha256": pb_sha,
                    "license_class": "public_domain_state",
                    "status": "uploaded",
                },
            ]
        ),
        encoding="utf-8",
    )
    (scratch_dir / "tier7.json").write_text(
        json.dumps(
            [
                {
                    "url": "https://travis.example/G20CVR_h.zip",
                    "r2_key": t7_key,
                    "bytes": t7_p0_len,
                    "sha256": t7_p0_sha,
                    "license_class": "public_domain_county",
                    "status": "uploaded_chunked",
                    "parts": [
                        {
                            "part_index": 0,
                            "r2_key": t7_p0_key,
                            "bytes": t7_p0_len,
                            "sha256": t7_p0_sha,
                        }
                    ],
                }
            ]
        ),
        encoding="utf-8",
    )
    ppmf_lkey = (
        "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/das_ppmf_replicate_canary.parquet"
    )
    (scratch_dir / "p2_fetch_results.json").write_text(
        json.dumps(
            {
                "https://uscb.example/PPMF20_1_PER.csv.gz": {
                    "url": "https://uscb.example/PPMF20_1_PER.csv.gz",
                    "r2_key": parts_key,
                    "status": "already_in_r2_skip_redownload",
                    "license_class": "private_browser_or_terms_restricted",
                    "lineage_keys": [ppmf_lkey],
                }
            }
        ),
        encoding="utf-8",
    )

    old_man_path = tmp_path / "old_manifest.json"
    old_rep_path = tmp_path / "old_report.json"
    old_man_path.write_text(json.dumps(old_manifest), encoding="utf-8")
    old_rep_path.write_text(json.dumps(old_report), encoding="utf-8")

    manifest, report, stats = reconcile_raw_archive(
        live_objects=live_objects,
        stream_fetcher=_make_stream_fetcher(blobs),
        existing_manifest_path=old_man_path,
        existing_report_path=old_rep_path,
        scratch_dir=scratch_dir,
    )

    by_key = {o["r2_key"]: o for o in manifest["objects"]}
    assert absent_key not in by_key
    assert report["items"][absent_key]["status"] == "pruned_absent_from_r2"
    # Multi-file uploads sharing a URL both survive under r2_key keys.
    assert "raw/fetched-tier-bc/tier4_serp_co/portal_a.csv" in report["items"]
    assert "raw/fetched-tier-bc/tier4_serp_co/portal_b.csv" in report["items"]
    assert by_key[usps_key]["sha256"] == usps_sha
    assert by_key[usps_key]["bytes"] == usps_len

    # .parts.json carries physical size in `bytes` + reconstructed size in `logical_bytes`.
    parts_entry = by_key[parts_key]
    assert parts_entry["sha256"] == parts_sha
    assert parts_entry["bytes"] == parts_len
    assert parts_entry["logical_bytes"] == full_len
    assert parts_entry["part_count"] == 2
    assert parts_entry["original_sha256"] == full_sha

    # Chunked manifests without .parts.json extension also preserve physical vs logical_bytes.
    t7_entry = by_key[t7_key]
    assert t7_entry["sha256"] == t7_sha
    assert t7_entry["bytes"] == t7_len
    assert t7_entry["logical_bytes"] == t7_p0_len
    assert t7_entry["original_sha256"] == t7_p0_sha
    assert t7_entry["chunked_manifest"] is True
    assert by_key[t7_p0_key]["bytes"] == t7_p0_len
    assert by_key[t7_p0_key]["license_class"] == "public_domain_county"
    assert report["items"][t7_p0_key]["url"] == "https://travis.example/G20CVR_h.zip"

    assert manifest["summary"]["total_files"] == 9
    assert stats["live_total_objects"] == 11
    expected_total = stats["manifest_data_bytes"] + stats["excluded_control_plane_bytes"]
    assert expected_total == stats["live_total_bytes"]


def test_verify_reconciliation_fails_closed_on_etag_or_missing_mismatch() -> None:
    payload = b"hello"
    sha, md5, sz = _hashes(payload)
    manifest = {
        "summary": {
            "excluded_control_plane_keys": ["README.md"],
            "excluded_control_plane_objects": {"README.md": {"bytes": 5, "etag": md5}},
        },
        "objects": [
            {
                "r2_key": "raw/core-and-tier-a/raw/a.csv",
                "bytes": sz,
                "sha256": sha,
                "etag": md5,
                "md5": "bad" + md5[3:],
            }
        ],
    }
    live = [
        R2ObjectInfo(key="README.md", size=5, etag=md5),
        R2ObjectInfo(key="raw/core-and-tier-a/raw/a.csv", size=sz, etag=md5),
    ]
    with pytest.raises(ValueError, match="ETag/MD5 mismatch"):
        verify_reconciliation(manifest=manifest, live_objects=live)

    live.append(R2ObjectInfo(key="raw/core-and-tier-a/raw/orphan.csv", size=4, etag="b" * 32))
    manifest["objects"][0]["md5"] = md5
    with pytest.raises(ValueError, match="missing=1"):
        verify_reconciliation(manifest=manifest, live_objects=live)


def test_build_lineage_covers_partitions_mart9_chunked_and_uniform_list(tmp_path: Path) -> None:
    repo_root = tmp_path / "repo"
    (repo_root / "eavs" / "assets").mkdir(parents=True)
    ct_csv = repo_root / "eavs" / "assets" / "ct_town_planning_region_fips.csv"
    ct_csv.write_text("town,region\nHartford,Capitol\n", encoding="utf-8")

    # Include an internal DDKLayerEntry missing from discover_registered_dataset_specs().
    layer_registry = {
        "live_10_feeds_canary_snapshot": DDKLayerEntry(
            role="evidence",
            origin="rule",
            layer="linked",
            product_alias="eavs-polling-access",
            topics=("polling-access-waits",),
            visibility="internal",
            derived_from=({"kind": "local_dataset", "dataset_id": "eavs_dim_county_2022"},),
            dataset_id_override="shocks_polls_live_10_feeds_canary_snapshot",
        )
    }

    def _spec(
        dataset_id: str,
        table_name: str,
        origin: str,
        derived_from: tuple[dict[str, object], ...],
    ) -> DatasetSpec:
        return DatasetSpec(
            dataset_id=dataset_id,
            table_name=table_name,
            tier="A",
            origin=origin,
            entity_grain="voter_aggregate",
            derived_from=derived_from,
        )

    specs_map = {
        "dim_state": _spec(
            dataset_id="eavs_dim_state",
            table_name="dim_state",
            origin="rule",
            derived_from=(
                {
                    "kind": "external_upstream",
                    "source": "U.S. Census Bureau Gazetteer & FIPS Reference Files",
                },
            ),
        ),
        "dim_county_2022": _spec(
            dataset_id="eavs_dim_county_2022",
            table_name="dim_county_2022",
            origin="rule",
            derived_from=({"kind": "local_dataset", "dataset_id": "eavs_dim_state"},),
        ),
        "eavs_geo_bridge": _spec(
            dataset_id="eavs_cleaned_geo_bridge",
            table_name="eavs_geo_bridge",
            origin="rule",
            derived_from=({"kind": "local_dataset", "dataset_id": "eavs_dim_county_2022"},),
        ),
        "dim_vcu_jurisdiction": _spec(
            dataset_id="eavs_dim_vcu_jurisdiction",
            table_name="dim_vcu_jurisdiction",
            origin="rule",
            derived_from=(
                {"kind": "local_dataset", "dataset_id": "eavs_cleaned_geo_bridge"},
                {
                    "kind": "external_upstream",
                    "source": "Census CT (eavs/assets/ct_town_planning_region_fips.csv)",
                },
            ),
        ),
        "census_rdo_2027_bef_cd120_sld26": _spec(
            dataset_id="crosswalks_census_rdo_2027_bef_cd120_sld26",
            table_name="census_rdo_2027_bef_cd120_sld26",
            origin="companion",
            derived_from=(),
        ),
        "dim_cd_120": _spec(
            dataset_id="eavs_dim_cd_120",
            table_name="dim_cd_120",
            origin="rule",
            derived_from=(
                {"kind": "local_dataset", "dataset_id": "eavs_dim_state"},
                {
                    "kind": "local_dataset",
                    "dataset_id": "crosswalks_census_rdo_2027_bef_cd120_sld26",
                },
            ),
        ),
        "precinct_crosswalk_2024": _spec(
            dataset_id="crosswalks_precinct_crosswalk_2024",
            table_name="precinct_crosswalk_2024",
            origin="rule",
            derived_from=({"kind": "local_dataset", "dataset_id": "eavs_dim_county_2022"},),
        ),
        "precinct_block_weights_2024": _spec(
            dataset_id="crosswalks_precinct_block_weights_2024",
            table_name="precinct_block_weights_2024",
            origin="rule",
            derived_from=(
                {
                    "kind": "local_dataset",
                    "dataset_id": "crosswalks_precinct_crosswalk_2024",
                },
            ),
        ),
        "mart_9_vcu_jurisdictions": _spec(
            dataset_id="mart_9_vcu_jurisdictions",
            table_name="mart_9_vcu_jurisdictions",
            origin="rule",
            derived_from=(
                {"kind": "local_dataset", "dataset_id": "eavs_dim_vcu_jurisdiction"},
                {
                    "kind": "local_dataset",
                    "dataset_id": "crosswalks_precinct_block_weights_2024",
                },
                {
                    "kind": "local_dataset",
                    "dataset_id": "shocks_polls_live_10_feeds_canary_snapshot",
                    "optional": True,
                },
            ),
        ),
    }

    ca_cw_key = (
        "companions-cache/eavs_big_harvests/w6_dreams/d3_precinct_spine/"
        "precinct_canonical_crosswalk/state=CA.parquet"
    )
    ca_bw_key = (
        "companions-cache/eavs_big_harvests/w6_dreams/d3_precinct_spine/"
        "precinct_block_weights_2020/state=CA.parquet"
    )
    ak_cw_key = (
        "companions-cache/eavs_big_harvests/w7_zero_reinvention/w7b_precinct_rdh/"
        "precinct_2024_expansion/state=AK.parquet"
    )
    ak_bw_key = (
        "companions-cache/eavs_big_harvests/w7_zero_reinvention/w7b_precinct_rdh/"
        "precinct_2024_block_weights/state=AK.parquet"
    )
    bef_cache_key = (
        "companions-cache/eavs_big_harvests/w7_zero_reinvention/w7b_precinct_rdh/"
        "census_rdo_2027_bef_cd120_sld26.parquet"
    )
    ca_parts_key = (
        "raw/fetched-tier-bc/p2/precinct_block_weights_2020/state=CA/"
        "srprec_state_g24_v01_shp.zip.parts.json"
    )
    ca_part0_key = (
        "raw/fetched-tier-bc/p2/precinct_block_weights_2020/state=CA/"
        "srprec_state_g24_v01_shp.zip.part000"
    )
    bef_zip_key = (
        "raw/fetched-tier-bc/p2/w7b_precinct_rdh/census_rdo_2027_bef_cd120_sld26/cd120.zip"
    )

    raw_manifest = {
        "objects": [
            {
                "r2_key": "raw/core-and-tier-a/raw/timeseries/2.0/EAVS_Time_Series_2004_2024.xlsx",
                "sha256": "1" * 64,
                "license_class": "public_domain_federal",
            },
            {
                "r2_key": ca_cw_key,
                "sha256": "2" * 64,
                "license_class": "private_browser_or_terms_restricted",
            },
            {
                "r2_key": ca_bw_key,
                "sha256": "3" * 64,
                "license_class": "private_browser_or_terms_restricted",
            },
            {
                "r2_key": ak_cw_key,
                "sha256": "4" * 64,
                "license_class": "private_browser_or_terms_restricted",
            },
            {
                "r2_key": ak_bw_key,
                "sha256": "5" * 64,
                "license_class": "private_browser_or_terms_restricted",
            },
            {
                "r2_key": bef_cache_key,
                "sha256": "6" * 64,
                "license_class": "public_domain_federal",
            },
            {
                "r2_key": ca_parts_key,
                "sha256": "7" * 64,
                "original_sha256": "8" * 64,
                "chunked_manifest": True,
                "logical_bytes": 500000,
                "part_count": 4,
                "license_class": "private_browser_or_terms_restricted",
                "receipt_sha256_match": False,
            },
            {
                "r2_key": ca_part0_key,
                "sha256": "9" * 64,
                "license_class": "private_browser_or_terms_restricted",
                "receipt_sha256_match": False,
            },
            {
                "r2_key": "raw/fetched-tier-bc/rdh/ak_2024_gen_prec.zip",
                "sha256": "a" * 64,
                "license_class": "private_browser_or_terms_restricted",
                "receipt_sha256_match": True,
            },
            {
                "r2_key": bef_zip_key,
                "sha256": "b" * 64,
                "license_class": "public_domain_federal",
                "receipt_sha256_match": False,
            },
        ]
    }

    ca_url = "https://statewidedatabase.org/pub/data/G24/state/srprec_state_g24_v01_shp.zip"
    fetch_report = {
        "items": {
            ca_parts_key: {
                "r2_key": ca_parts_key,
                "url": ca_url,
                "lineage_keys": [
                    (
                        "eavs_big_harvests:w6_dreams/d3_precinct_spine/"
                        "precinct_canonical_crosswalk/state=CA.parquet"
                    ),
                    (
                        "eavs_big_harvests:w6_dreams/d3_precinct_spine/"
                        "precinct_block_weights_2020/state=CA.parquet"
                    ),
                ],
                "status": "uploaded_chunked",
            },
            ca_part0_key: {
                "r2_key": ca_part0_key,
                "url": ca_url,
                "lineage_keys": [
                    (
                        "eavs_big_harvests:w6_dreams/d3_precinct_spine/"
                        "precinct_canonical_crosswalk/state=CA.parquet"
                    ),
                ],
                "status": "uploaded",
            },
            "raw/fetched-tier-bc/rdh/ak_2024_gen_prec.zip": {
                "r2_key": "raw/fetched-tier-bc/rdh/ak_2024_gen_prec.zip",
                "url": "https://redistrictingdatahub.org/ak_2024.zip",
                "parquet_artifact": "state=AK.parquet",
                "lineage_keys": [
                    (
                        "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/"
                        "precinct_2024_expansion/state=AK.parquet"
                    ),
                    (
                        "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/"
                        "precinct_2024_block_weights/state=AK.parquet"
                    ),
                ],
                "receipt_sha256_match": True,
                "status": "uploaded",
            },
            bef_zip_key: {
                "r2_key": bef_zip_key,
                "url": "https://www2.census.gov/cd120.zip",
                "parquet_artifact": "census_rdo_2027_bef_cd120_sld26.parquet",
                "source_slug": "w7b_precinct_rdh/census_rdo_2027_bef_cd120_sld26",
                "status": "uploaded",
            },
        }
    }

    release_manifest = {
        "release_id": "c7664e7c-test",
        "logical_tables": [
            {
                "table_name": "dim-state",
                "members": [
                    {
                        "remote_key": "data/objects/dim_state.parquet",
                        "sha256": "c" * 64,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "dim-county-2022",
                "members": [
                    {
                        "remote_key": "data/objects/dim_county_2022.parquet",
                        "sha256": "d" * 64,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "eavs-geo-bridge",
                "members": [
                    {
                        "remote_key": "data/cleaned/eavs_geo_bridge.parquet",
                        "sha256": "e" * 64,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "dim-vcu-jurisdiction",
                "members": [
                    {
                        "remote_key": "data/objects/dim_vcu_jurisdiction.parquet",
                        "sha256": "f" * 64,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "census-rdo-2027-bef-cd120-sld26",
                "members": [
                    {
                        "remote_key": "data/external/census_rdo_2027_bef_cd120_sld26.parquet",
                        "sha256": "6" * 64,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "dim-cd-120",
                "members": [
                    {
                        "remote_key": "data/objects/dim_cd_120.parquet",
                        "sha256": "01" * 32,
                        "partition_values": {},
                    }
                ],
            },
            {
                "table_name": "precinct-crosswalk-2024",
                "members": [
                    {
                        "remote_key": "data/external/precinct_crosswalk_2024/state=CA.parquet",
                        "sha256": "02" * 32,
                        "partition_values": {"State_Abbr": "CA"},
                    },
                    {
                        "remote_key": "data/external/precinct_crosswalk_2024/state=AK.parquet",
                        "sha256": "03" * 32,
                        "partition_values": {"State_Abbr": "AK"},
                    },
                ],
            },
            {
                "table_name": "precinct-block-weights-2024",
                "members": [
                    {
                        "remote_key": "data/external/precinct_block_weights_2024/state=CA.parquet",
                        "sha256": "04" * 32,
                        "partition_values": {"State_Abbr": "CA"},
                    },
                    {
                        "remote_key": "data/external/precinct_block_weights_2024/state=AK.parquet",
                        "sha256": "05" * 32,
                        "partition_values": {"State_Abbr": "AK"},
                    },
                ],
            },
            {
                "table_name": "mart-9-vcu-jurisdictions",
                "members": [
                    {
                        "remote_key": "data/objects/mart_9_vcu_jurisdictions.parquet",
                        "sha256": "06" * 32,
                        "partition_values": {},
                    }
                ],
            },
        ],
    }

    lineage = build_parquet_to_raw_lineage(
        raw_manifest=raw_manifest,
        fetch_report=fetch_report,
        release_manifest=release_manifest,
        repo_root=repo_root,
        specs_map=specs_map,
        layer_registry=layer_registry,
        truncate_threshold=3,
        sample_size=2,
    )

    assert lineage["summary"]["untraced_count"] == 0
    assert lineage["summary"]["release_untraced_count"] == 0
    assert lineage["summary"]["raw_sources_uniform_list"] is True

    # Uniform list invariant across 100% of datasets (even truncated ones).
    for ds_key, entry in lineage["datasets"].items():
        assert isinstance(entry["raw_sources"], list), f"raw_sources not a list on {ds_key}"
        if entry["raw_source_count"] > 3:
            assert entry["is_truncated"] is True
            assert entry["raw_sources"] == []
            assert len(entry["raw_sources_sample"]) == 2
        else:
            assert entry["is_truncated"] is False
            assert len(entry["raw_sources"]) == entry["raw_source_count"]

    # CA resolves to W6 chunked .parts.json without .part000 shard bloat; AK resolves to W7B.
    ca_cw = lineage["datasets"]["tier_c_catalog:external/precinct_crosswalk_2024/state=CA.parquet"]
    ak_cw = lineage["datasets"]["tier_c_catalog:external/precinct_crosswalk_2024/state=AK.parquet"]
    assert (
        "eavs_big_harvests:w6_dreams/d3_precinct_spine/"
        "precinct_canonical_crosswalk/state=CA.parquet" in ca_cw["direct_inputs"]
    )
    assert (
        "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/"
        "precinct_2024_expansion/state=AK.parquet" in ak_cw["direct_inputs"]
    )
    ca_src_names = {s["name"] for s in ca_cw["raw_sources_sample"]}
    assert not any(n.endswith(".part000") for n in ca_src_names)

    ca_comp = lineage["datasets"][
        "eavs_big_harvests:w6_dreams/d3_precinct_spine/precinct_canonical_crosswalk/state=CA.parquet"
    ]
    parts_leaf = next(
        s
        for s in ca_comp["raw_sources"]
        if s["name"].endswith("srprec_state_g24_v01_shp.zip.parts.json")
    )
    assert parts_leaf["originalDatasetVersion"] == f"sha256:{'8' * 64}"
    assert parts_leaf["logicalBytes"] == 500000
    assert parts_leaf["partCount"] == 4

    # dim_vcu_jurisdiction carries repo static CSV + ct checksum, mart_9 traces cleanly.
    vcu = lineage["datasets"]["tier_c_catalog:objects/dim_vcu_jurisdiction.parquet"]
    assert any(
        s["name"] == "eavs/assets/ct_town_planning_region_fips.csv" for s in vcu["raw_sources"]
    )
    mart9 = lineage["datasets"]["tier_c_catalog:objects/mart_9_vcu_jurisdictions.parquet"]
    assert mart9["raw_source_count"] > 3
    assert mart9["is_truncated"] is True


def test_assert_no_private_leaks_rejects_synthetic_host_paths() -> None:
    leaked_home = "/" + "Users" + "/example/secret.json"
    leaked_tmp = "/" + "private/" + "t" + "mp/staging"
    with pytest.raises(ValueError, match="Private path"):
        assert_no_private_leaks({"path": leaked_home}, label="test")
    with pytest.raises(ValueError, match="Private path"):
        assert_no_private_leaks({"scratch": leaked_tmp}, label="test")


def test_mirror_audit_control_plane_and_tier8_source_group(tmp_path: Path) -> None:
    assert "manifests/votedatabase_mirror_audit.json" in CONTROL_PLANE_KEYS
    assert is_control_plane_key("manifests/votedatabase_mirror_audit.json") is True
    assert "votedatabase_mirror_audit.json" in EXCLUDED_SCRATCH_JSONS

    scratch = tmp_path / "scratch"
    scratch.mkdir()
    (scratch / "votedatabase_mirror_audit.json").write_text(
        json.dumps(
            {
                "all_files": [
                    {
                        "r2_key": "raw/fetched-tier-bc/votedatabase_cvr_mirror/dc/xyz.csv.gz",
                        "status": "uploaded",
                        "url": "https://votedatabase.com/cvr/dc/xyz.csv",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    _, items = load_fetch_report_items(None, scratch)
    assert items == {}

    assert derive_category_and_source_group("raw/fetched-tier-bc/tier8_w3_ks/subdir/file.xlsx") == (
        "raw_tier_bc_fetched",
        "tier8_w3_ks",
    )
    assert derive_category_and_source_group(
        "raw/fetched-tier-bc/tier7_hcr_gov_cvr/tx/file.zip"
    ) == ("raw_tier_bc_fetched", "tier7_hcr_gov_cvr")
    assert derive_category_and_source_group(
        "raw/fetched-tier-bc/tier18_greedy_2026_terr/ar_tally_enr/file.json.gz"
    ) == ("raw_tier_bc_fetched", "tier18_greedy_2026_terr")
    assert derive_category_and_source_group(
        "raw/fetched-tier-bc/tier19_audits_counties/dc_dcboe/audit.pdf"
    ) == ("raw_tier_bc_fetched", "tier19_audits_counties")
    assert derive_category_and_source_group(
        "raw/fetched-tier-bc/tier20_audits/nh_audits/report.pdf"
    ) == ("raw_tier_bc_fetched", "tier20_audits")
