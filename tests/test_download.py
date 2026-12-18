"""Offline mocked tests (+ opt-in network test) for EAVS & USDA ERS downloaders."""

from __future__ import annotations

from hashlib import sha256
import io
import json
from pathlib import Path
import zipfile

import httpx
import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.download import (
    DEFAULT_USER_AGENT,
    build_http_client,
    download_verified_file,
)
from eavs.download import (
    download_data as download_eavs_data,
)
from eavs.download import (
    main as eavs_download_main,
)
from eavs.io import file_sha256, find_zip_member, write_parquet_atomic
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
            "year": 2024,
            "version": "1.0",
            "format": "excel",
            "url": "https://example.test/eavs/2024.xlsx",
            "sha256sum": _sha256(payloads["/eavs/2024.xlsx"]),
        },
        {
            "year": "timeseries",
            "version": "1.0",
            "format": "excel",
            "url": "https://example.test/eavs/ts_v1.xlsx",
            "sha256sum": _sha256(payloads["/eavs/ts_v1.xlsx"]),
        },
        {
            "year": "timeseries",
            "version": "2.0",
            "format": "excel",
            "url": "https://example.test/eavs/ts_v2.xlsx",
            "sha256sum": _sha256(payloads["/eavs/ts_v2.xlsx"]),
        },
    ]
    path.write_text("\n".join(json.dumps(e) for e in entries) + "\n", encoding="utf-8")
    return path


def test_eavs_download_defaults_to_latest_timeseries_v2_and_sends_user_agent(
    tmp_path: Path,
) -> None:
    payloads = {
        "/eavs/2024.xlsx": b"legacy-2024",
        "/eavs/ts_v1.xlsx": b"timeseries-v1",
        "/eavs/ts_v2.xlsx": b"timeseries-v2-latest",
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


def test_eavs_download_all_fetches_every_manifest_entry_and_skips_cached(tmp_path: Path) -> None:
    payloads = {
        "/eavs/2024.xlsx": b"legacy-2024",
        "/eavs/ts_v1.xlsx": b"timeseries-v1",
        "/eavs/ts_v2.xlsx": b"timeseries-v2-latest",
    }
    manifest = _write_eavs_manifest(tmp_path / "manifest.jsonl", payloads)
    requested_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_paths.append(request.url.path)
        return httpx.Response(200, content=payloads[request.url.path])

    transport = httpx.MockTransport(handler)
    paths = download_eavs_data(
        download_all=True,
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert len(paths) == 3
    assert set(requested_paths) == set(payloads.keys())

    # Second run skips network completely when verified files already exist on disk.
    requested_paths.clear()
    paths_cached = download_eavs_data(
        dataset="all",
        raw_data_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert paths_cached == paths
    assert requested_paths == []


def test_download_follows_redirects_and_preserves_user_agent(tmp_path: Path) -> None:
    body = b"redirected-eavs-v2-bytes"
    manifest = _write_eavs_manifest(
        tmp_path / "manifest.jsonl",
        {"/eavs/2024.xlsx": b"x", "/eavs/ts_v1.xlsx": b"y", "/eavs/ts_v2.xlsx": body},
    )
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
    manifest = _write_eavs_manifest(
        tmp_path / "manifest.jsonl",
        {"/eavs/2024.xlsx": b"x", "/eavs/ts_v1.xlsx": b"y", "/eavs/ts_v2.xlsx": b"good"},
    )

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
    manifest = _write_eavs_manifest(
        tmp_path / "manifest.jsonl",
        {"/eavs/2024.xlsx": b"x", "/eavs/ts_v1.xlsx": b"y", "/eavs/ts_v2.xlsx": b"expected"},
    )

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
    manifest = _write_eavs_manifest(
        tmp_path / "manifest.jsonl",
        {"/eavs/2024.xlsx": b"x", "/eavs/ts_v1.xlsx": b"y", "/eavs/ts_v2.xlsx": b"expected"},
    )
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
    with build_http_client(transport=httpx.MockTransport(interrupt_handler)) as client:
        with pytest.raises(KeyboardInterrupt):
            download_verified_file(
                "https://example.test/interrupted.xlsx",
                dest,
                _sha256(b"complete-bytes"),
                client=client,
            )
    assert not dest.exists()
    assert not list(tmp_path.glob("*.tmp"))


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


def test_eavs_download_cli_flags_delegate_correctly(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, bool]] = []

    def fake_download(dataset: str = "timeseries", *, download_all: bool = False) -> list[Path]:
        calls.append((dataset, download_all))
        return []

    monkeypatch.setattr("eavs.download.download_data", fake_download)
    eavs_download_main([])
    eavs_download_main(["--dataset", "timeseries"])
    eavs_download_main(["--dataset", "all"])
    eavs_download_main(["--all"])

    assert calls == [
        ("timeseries", False),
        ("timeseries", False),
        ("all", False),
        ("timeseries", True),
    ]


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
