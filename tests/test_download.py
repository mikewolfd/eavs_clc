"""Offline mocked tests (+ opt-in network test) for EAVS & USDA ERS downloaders."""

from __future__ import annotations

from hashlib import sha256
import io
import json
import os
from pathlib import Path
import zipfile

import httpx
import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.clean_timeseries import main as clean_timeseries_main
from eavs.config import DataLayout, resolve_data_dir
from eavs.download import (
    DEFAULT_USER_AGENT,
    blocked_network_transport,
    build_http_client,
    download_verified_file,
    stream_to_file_atomic,
    url_filename,
)
from eavs.download import (
    download_data as download_eavs_data,
)
from eavs.download import (
    main as eavs_download_main,
)
from eavs.io import file_sha256, find_zip_member, write_parquet_atomic, write_text_atomic
from usda_ers.download import (
    MANIFEST_PATH as ERS_MANIFEST_PATH,
)
from usda_ers.download import (
    download_data as download_ers_data,
)
from usda_ers.download import (
    load_manifest as load_ers_manifest,
)


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _write_eavs_manifest(path: Path, payloads: dict[str, bytes]) -> Path:
    entries = [
        {
            "year": "timeseries",
            "version": "2.0",
            "format": "excel",
            "url": "https://example.test/eavs/ts_v2.xlsx",
            "sha256sum": _sha256(payloads["/eavs/ts_v2.xlsx"]),
        },
    ]
    if "/eavs/ts_v3.xlsx" in payloads:
        entries.append(
            {
                "year": "timeseries",
                "version": "3.0",
                "format": "excel",
                "url": "https://example.test/eavs/ts_v3.xlsx",
                "sha256sum": _sha256(payloads["/eavs/ts_v3.xlsx"]),
            }
        )
    path.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")
    return path


def test_eavs_download_defaults_to_latest_timeseries_v2_and_sends_user_agent(
    tmp_path: Path,
) -> None:
    payloads = {
        "/eavs/ts_v2.xlsx": b"timeseries-v2-latest",
        "/eavs/ts_v3.xlsx": b"timeseries-v3-future",
    }
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", payloads)
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, content=payloads[request.url.path])

    downloaded = download_eavs_data(
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=httpx.MockTransport(handler),
    )

    assert len(seen_requests) == 1
    assert seen_requests[0].url.path == "/eavs/ts_v2.xlsx"
    assert seen_requests[0].headers["user-agent"] == DEFAULT_USER_AGENT
    assert downloaded == [tmp_path / "raw" / "timeseries" / "2.0" / "ts_v2.xlsx"]
    assert downloaded[0].read_bytes() == b"timeseries-v2-latest"
    assert not list((tmp_path / "raw").rglob("*.tmp"))


def test_eavs_download_selects_version_skips_cached_and_rejects_unknown(tmp_path: Path) -> None:
    payloads = {
        "/eavs/ts_v2.xlsx": b"timeseries-v2-latest",
        "/eavs/ts_v3.xlsx": b"timeseries-v3-future",
    }
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", payloads)
    requested_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_paths.append(request.url.path)
        return httpx.Response(200, content=payloads[request.url.path])

    transport = httpx.MockTransport(handler)
    paths = download_eavs_data(
        dataset="timeseries",
        version="3.0",
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert paths == [tmp_path / "raw" / "timeseries" / "3.0" / "ts_v3.xlsx"]
    assert requested_paths == ["/eavs/ts_v3.xlsx"]

    # Second run skips network completely when verified file already exists on disk.
    requested_paths.clear()
    paths_cached = download_eavs_data(
        dataset="timeseries",
        version="3.0",
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert paths_cached == paths
    assert requested_paths == []

    # Legacy single-year or unknown version fails closed cleanly.
    with pytest.raises(ValueError, match="No manifest entries matched"):
        download_eavs_data(
            dataset="2024",
            raw_data_dir=tmp_path / "raw",
            manifest_path=manifest,
            transport=transport,
        )


def test_download_follows_redirects_and_preserves_user_agent(tmp_path: Path) -> None:
    body = b"redirected-eavs-v2-bytes"
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", {"/eavs/ts_v2.xlsx": body})
    seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((str(request.url), request.headers["user-agent"]))
        if request.url.path == "/eavs/ts_v2.xlsx":
            return httpx.Response(302, headers={"Location": "https://cdn.example.test/v2.xlsx"})
        return httpx.Response(200, content=body)

    downloaded = download_eavs_data(
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=httpx.MockTransport(handler),
    )
    assert len(seen) == 2
    assert seen[1][0] == "https://cdn.example.test/v2.xlsx"
    assert all(ua == DEFAULT_USER_AGENT for _, ua in seen)
    assert downloaded[0].read_bytes() == body


def test_download_http_404_fails_closed_without_writing_files(tmp_path: Path) -> None:
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", {"/eavs/ts_v2.xlsx": b"good"})

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="Not Found")

    with pytest.raises(httpx.HTTPStatusError):
        download_eavs_data(
            raw_data_dir=tmp_path / "raw",
            manifest_path=manifest,
            transport=httpx.MockTransport(handler),
        )

    assert not (tmp_path / "raw" / "timeseries" / "2.0" / "ts_v2.xlsx").exists()
    assert not list((tmp_path / "raw").rglob("*.tmp"))


def test_download_sha256_mismatch_raises_and_cleans_up_tmp(tmp_path: Path) -> None:
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", {"/eavs/ts_v2.xlsx": b"expected"})

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"tampered-or-html-error-page")

    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_eavs_data(
            raw_data_dir=tmp_path / "raw",
            manifest_path=manifest,
            transport=httpx.MockTransport(handler),
        )

    assert not (tmp_path / "raw" / "timeseries" / "2.0" / "ts_v2.xlsx").exists()
    assert not list((tmp_path / "raw").rglob("*.tmp"))


def test_download_existing_corrupted_file_fails_closed(tmp_path: Path) -> None:
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", {"/eavs/ts_v2.xlsx": b"expected"})
    dest = tmp_path / "raw" / "timeseries" / "2.0" / "ts_v2.xlsx"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"corrupted-on-disk")

    with pytest.raises(
        ValueError,
        match=r"Existing file checksum mismatch.*delete the file and re-run to re-download",
    ):
        download_eavs_data(
            raw_data_dir=tmp_path / "raw",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )


def test_download_verified_file_requires_sha256_and_cleans_tmp_on_interrupt(
    tmp_path: Path,
) -> None:
    with build_http_client(transport=httpx.MockTransport(lambda _: httpx.Response(200))) as client:
        with pytest.raises(ValueError, match="Missing expected_sha256"):
            download_verified_file(
                "https://example.test/file.xlsx",
                tmp_path / "file.xlsx",
                "   ",
                client=client,
            )

    class _InterruptStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b"partial-bytes"
            raise KeyboardInterrupt

    def interrupt_handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=_InterruptStream())

    dest = tmp_path / "interrupted.xlsx"
    # Pre-existing stale fixed-name .tmp file must NOT collide or be touched by NamedTemporaryFile.
    fixed_tmp = dest.with_suffix(".xlsx.tmp")
    fixed_tmp.write_bytes(b"unrelated-sibling")
    with build_http_client(transport=httpx.MockTransport(interrupt_handler)) as client:
        with pytest.raises(KeyboardInterrupt):
            download_verified_file(
                "https://example.test/interrupted.xlsx",
                dest,
                _sha256(b"complete-bytes"),
                client=client,
            )
    assert not dest.exists()
    assert fixed_tmp.read_bytes() == b"unrelated-sibling"
    assert not list(tmp_path.glob(".interrupted.xlsx.*.tmp"))


def test_usda_ers_download_strips_query_string_and_fails_closed(tmp_path: Path) -> None:
    payload = b"ersct-xlsx-bytes"
    manifest = tmp_path / "ers_manifest.json"
    manifest.write_text(
        json.dumps(
            [
                {
                    "measure": "ERSCT",
                    "year": 2025,
                    "version": "2025-04-11",
                    "format": "excel",
                    "source": "https://www.ers.usda.gov/data-products/county-typology-codes",
                    "url": "https://www.ers.usda.gov/media/6173/ers-county-typology-codes-2025-edition.xlsx?v=84766",
                    "sha256sum": _sha256(payload),
                }
            ]
        ),
        encoding="utf-8",
    )

    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["user-agent"] == DEFAULT_USER_AGENT
        assert request.url.query == b"v=84766"
        return httpx.Response(200, content=payload)

    downloaded = download_ers_data(
        raw_data_dir=tmp_path / "ers_raw",
        manifest_path=manifest,
        transport=httpx.MockTransport(ok_handler),
    )
    expected_path = (
        tmp_path
        / "ers_raw"
        / "ERSCT"
        / "2025"
        / "2025-04-11"
        / "ers-county-typology-codes-2025-edition.xlsx"
    )
    assert downloaded == [expected_path]
    assert expected_path.read_bytes() == payload

    # Verify HTTP 404 fails closed on USDA ERS downloader as well.
    with pytest.raises(httpx.HTTPStatusError):
        download_ers_data(
            raw_data_dir=tmp_path / "ers_raw_404",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(404)),
        )


def test_eavs_download_cli_flags_delegate_correctly(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: list[tuple[str, str | None, Path | None, bool]] = []

    def fake_download(
        dataset: str = "timeseries",
        *,
        version: str | None = "2.0",
        raw_data_dir: Path | None = None,
        offline: bool = False,
    ) -> list[Path]:
        calls.append((dataset, version, raw_data_dir, offline))
        return []

    monkeypatch.setattr("eavs.download.download_data", fake_download)
    custom_raw = tmp_path / "custom_raw"
    eavs_download_main([])
    eavs_download_main(["--dataset", "timeseries"])
    eavs_download_main(["--dataset", "timeseries", "--version", "3.0"])
    eavs_download_main(["--skip-downloads", "--raw-dir", str(custom_raw)])

    assert calls == [
        ("timeseries", "2.0", None, False),
        ("timeseries", "2.0", None, False),
        ("timeseries", "3.0", None, False),
        ("timeseries", "2.0", custom_raw, True),
    ]
    with pytest.raises(SystemExit):
        eavs_download_main(["--all"])

    # clean_timeseries CLI forwards --raw-dir cleanly and rejects --raw-dir + --raw-path together.
    clean_calls: list[tuple[Path | None, Path | None, Path | None]] = []

    def fake_clean_ts(
        raw_path: Path | None = None,
        out_path: Path | None = None,
        *,
        raw_dir: Path | None = None,
    ) -> pd.DataFrame:
        clean_calls.append((raw_path, out_path, raw_dir))
        return pd.DataFrame()

    monkeypatch.setattr("eavs.clean_timeseries.clean_timeseries", fake_clean_ts)
    out_pq = tmp_path / "ts.parquet"
    clean_timeseries_main(["--raw-dir", str(custom_raw), "--out-path", str(out_pq)])
    assert clean_calls == [(None, out_pq, custom_raw)]
    with pytest.raises(SystemExit):
        clean_timeseries_main(
            ["--raw-dir", str(custom_raw), "--raw-path", str(tmp_path / "a.xlsx")]
        )


def test_url_filename_blocked_transport_stream_atomic_and_offline_mode(tmp_path: Path) -> None:
    assert url_filename("https://example.test/eavs/ts_v2.xlsx?v=123") == "ts_v2.xlsx"
    assert url_filename("  https://example.test/path/file.csv  ") == "file.csv"
    for bad_url in (
        "https://example.test/eac/",
        "https://example.test/",
        "https://example.test",
        "https://example.test/a/.",
        "https://example.test/a/..",
        "https://example.test/   ",
        "",
    ):
        with pytest.raises(ValueError, match="Unable to derive filename"):
            url_filename(bad_url)

    # blocked_network_transport fails closed on any HTTP attempt.
    with build_http_client(transport=blocked_network_transport()) as blocked_client:
        with pytest.raises(
            RuntimeError,
            match=r"Offline mode \(--skip-downloads\) blocked unexpected HTTP request",
        ):
            blocked_client.get("https://example.test/blocked.xlsx")

    # stream_to_file_atomic runs validator BEFORE os.replace and cleans up tmp on validator error.
    body = b"atomic-stream-payload"
    seen_validator: list[tuple[Path, str, bool]] = []

    def ok_validator(tmp_file: Path, actual_sha: str) -> None:
        seen_validator.append((tmp_file, actual_sha, dest_ok.exists()))
        assert tmp_file.is_file()
        assert tmp_file.name.endswith(".tmp")

    dest_ok = tmp_path / "stream" / "ok.bin"
    with build_http_client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body))
    ) as client:
        out_path, digest = stream_to_file_atomic(
            "https://example.test/ok.bin",
            dest_ok,
            client=client,
            label="unit-ok",
            validator=ok_validator,
        )
    assert out_path == dest_ok
    assert digest == _sha256(body)
    assert dest_ok.read_bytes() == body
    assert len(seen_validator) == 1 and seen_validator[0][2] is False
    assert not list(dest_ok.parent.glob("*.tmp"))
    if os.name == "posix":
        assert (dest_ok.stat().st_mode & 0o777) == 0o644

    dest_fail = tmp_path / "stream" / "fail.bin"

    def bad_validator(_tmp_file: Path, _actual_sha: str) -> None:
        raise ValueError("rejected before replace")

    with build_http_client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body))
    ) as client:
        with pytest.raises(ValueError, match="rejected before replace"):
            stream_to_file_atomic(
                "https://example.test/fail.bin",
                dest_fail,
                client=client,
                label="unit-fail",
                validator=bad_validator,
            )
    assert not dest_fail.exists()
    assert not list(dest_fail.parent.glob("*.tmp"))

    # Offline mode verifies cached SHA-256 with zero HTTP and fails closed on missing/corrupt.
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", {"/eavs/ts_v2.xlsx": body})
    offline_raw = tmp_path / "offline_raw"
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        download_eavs_data(raw_data_dir=offline_raw, manifest_path=manifest, offline=True)
    assert not offline_raw.exists()

    cached = offline_raw / "timeseries" / "2.0" / "ts_v2.xlsx"
    cached.parent.mkdir(parents=True)
    cached.write_bytes(body)
    verified = download_eavs_data(raw_data_dir=offline_raw, manifest_path=manifest, offline=True)
    assert verified == [cached]

    cached.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_eavs_data(raw_data_dir=offline_raw, manifest_path=manifest, offline=True)


def test_config_resolve_data_dir_and_write_text_atomic(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # 1. Explicit EAVS_DATA_DIR environment override takes top priority.
    override_dir = tmp_path / "custom_data"
    monkeypatch.setenv("EAVS_DATA_DIR", str(override_dir))
    assert resolve_data_dir(proj_root=tmp_path / "wheel_pkg", cwd=tmp_path / "wd") == (
        override_dir.resolve()
    )

    # 2. Blank EAVS_DATA_DIR falls through to repo checkout when pyproject.toml exists.
    monkeypatch.setenv("EAVS_DATA_DIR", "   ")
    repo_root = tmp_path / "repo"
    repo_root.mkdir()
    (repo_root / "pyproject.toml").write_text("[project]\nname = 'eavs'\n", encoding="utf-8")
    assert resolve_data_dir(proj_root=repo_root, cwd=tmp_path / "wd") == repo_root / "data"

    # 3. Wheel install without pyproject.toml falls back to cwd / "data" (never site-packages/data).
    monkeypatch.delenv("EAVS_DATA_DIR", raising=False)
    site_pkg = tmp_path / "site-packages"
    site_pkg.mkdir()
    workdir = tmp_path / "user_cwd"
    workdir.mkdir()
    assert resolve_data_dir(proj_root=site_pkg, cwd=workdir) == workdir / "data"

    # 4. DataLayout.from_root derives canonical core directories and artifact paths from one root.
    layout = DataLayout.from_root(override_dir)
    resolved_root = override_dir.resolve()
    assert layout.data_dir == resolved_root
    assert layout.raw_dir == resolved_root / "raw"
    assert layout.cleaned_dir == resolved_root / "cleaned"
    assert layout.enriched_dir == resolved_root / "enriched"
    assert layout.processed_dir == resolved_root / "processed"
    assert layout.external_dir == resolved_root / "external"
    assert layout.timeseries_parquet == resolved_root / "cleaned" / "timeseries.parquet"
    assert layout.geo_bridge_parquet == resolved_root / "cleaned" / "eavs_geo_bridge.parquet"
    assert layout.policy_survey_parquet == resolved_root / "cleaned" / "policy_survey.parquet"
    assert layout.state_cvap_raw_dir == resolved_root / "raw" / "census_cvap"
    assert layout.state_cvap_parquet == resolved_root / "external" / "state_cvap_1yr.parquet"
    assert layout.state_rates_parquet == resolved_root / "processed" / "state_rates.parquet"
    assert layout.tableau_dir == resolved_root / "processed" / "tableau"
    assert layout.modules_dir == resolved_root / "processed" / "modules"
    assert layout.build_manifest_json == resolved_root / "processed" / "build_manifest.json"

    # Atomic text writer creates parent dirs, replaces atomically, sets 0o644, cleans tmp on error.
    text_out = tmp_path / "nested_txt" / "out.json"
    written = write_text_atomic('{"ok": true}\n', text_out)
    assert written == text_out
    assert text_out.read_text(encoding="utf-8") == '{"ok": true}\n'
    assert not list(text_out.parent.glob("*.tmp"))
    if os.name == "posix":
        assert (text_out.stat().st_mode & 0o777) == 0o644

    # Encoding error leaves prior target untouched and removes temporary file.
    with pytest.raises(UnicodeEncodeError):
        write_text_atomic("caf\u00e9", text_out, encoding="ascii")
    assert text_out.read_text(encoding="utf-8") == '{"ok": true}\n'
    assert not list(text_out.parent.glob("*.tmp"))


def test_io_file_sha256_find_zip_member_and_write_parquet_atomic(tmp_path: Path) -> None:
    sample = tmp_path / "payload.bin"
    payload = b"hello-eavs-sha256" * 5000
    sample.write_bytes(payload)
    assert file_sha256(sample) == _sha256(payload)

    # Atomic Parquet write creates parent dirs, single row group, ZSTD, stats, no .tmp left.
    df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    out_pq = tmp_path / "nested" / "out.parquet"
    written = write_parquet_atomic(df, out_pq, single_row_group=True)
    assert written == out_pq
    assert not list(out_pq.parent.glob("*.tmp"))
    if os.name == "posix":
        assert (out_pq.stat().st_mode & 0o777) == 0o644
    pf = pq.ParquetFile(out_pq)
    assert pf.metadata.num_row_groups == 1
    rg = pf.metadata.row_group(0)
    assert {rg.column(i).compression for i in range(rg.num_columns)} == {"ZSTD"}
    assert all(rg.column(i).is_stats_set for i in range(rg.num_columns))

    # find_zip_member matches deterministically by basename, suffix, or predicate; fails on 0 or >1.
    zbuf = io.BytesIO()
    with zipfile.ZipFile(zbuf, "w") as zf:
        zf.writestr("sub/", "")
        zf.writestr("sub/Data_File.CSV", "a,b\n1,2\n")
        zf.writestr("sub/notes.txt", "readme")
    with zipfile.ZipFile(io.BytesIO(zbuf.getvalue()), "r") as zf:
        assert find_zip_member(zf, basename="data_file.csv") == "sub/Data_File.CSV"
        assert find_zip_member(zf, suffix=".txt") == "sub/notes.txt"
        assert find_zip_member(zf, predicate=lambda n: "Data_File" in n) == "sub/Data_File.CSV"
        with pytest.raises(ValueError, match="Expected exactly 1 ZIP member"):
            find_zip_member(zf, suffix=".json")
        with pytest.raises(ValueError, match="Expected exactly 1 ZIP member"):
            find_zip_member(zf, predicate=lambda n: n.startswith("sub/"))
        with pytest.raises(ValueError, match="requires at least one"):
            find_zip_member(zf)


@pytest.mark.network
def test_live_usda_ers_manifest_urls_match_sha256() -> None:
    """Opt-in network check: live USDA ERS /media/ URLs return 200 and match manifest SHA-256s."""
    df = load_ers_manifest(ERS_MANIFEST_PATH)
    assert len(df) == 3
    with build_http_client() as client:
        for row in df.itertuples():
            head = client.head(str(row.url))
            assert head.status_code in (200, 405), f"Unexpected HEAD status for {row.url}: {head}"
            resp = client.get(str(row.url))
            resp.raise_for_status()
            actual_sha = sha256(resp.content).hexdigest()
            assert actual_sha == str(row.sha256sum), (
                f"Live SHA-256 mismatch for {row.measure} {row.year}: "
                f"expected {row.sha256sum}, got {actual_sha}"
            )
