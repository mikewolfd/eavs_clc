"""Offline tests for downloads and file writes."""

from hashlib import sha256

import httpx
import pandas as pd
import pytest
from usda_ers import download as ers_download

from eavs import download as eavs_download
from eavs.download import USER_AGENT, build_http_client, download_verified_file, url_filename
from eavs.io import write_parquet_atomic

URL = "https://example.test/data.xlsx?v=1"
BODY = b"the right file"
SHA = sha256(BODY).hexdigest()


def client_for(handler) -> httpx.Client:
    return build_http_client(httpx.MockTransport(handler))


def refuse(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"unexpected request to {request.url}")


def test_saves_a_verified_file_after_a_redirect(tmp_path):
    def handler(request):
        assert request.headers["user-agent"] == USER_AGENT
        if request.url.host == "example.test":
            return httpx.Response(302, headers={"Location": "https://cdn.test/data.xlsx"})
        return httpx.Response(200, content=BODY)

    dest = tmp_path / "2024" / "data.xlsx"
    with client_for(handler) as client:
        assert download_verified_file(URL, dest, SHA.upper(), client=client) == dest
    assert dest.read_bytes() == BODY
    assert [p.name for p in dest.parent.iterdir()] == ["data.xlsx"]


@pytest.mark.parametrize(
    ("response", "error", "message"),
    [
        (httpx.Response(404, text="Not Found"), httpx.HTTPStatusError, "404"),
        (httpx.Response(200, content=b"an error page"), ValueError, "Checksum mismatch"),
    ],
)
def test_a_bad_download_stops_and_leaves_nothing_behind(tmp_path, response, error, message):
    with client_for(lambda _: response) as client, pytest.raises(error, match=message):
        download_verified_file(URL, tmp_path / "data.xlsx", SHA, client=client)
    assert list(tmp_path.iterdir()) == []


def test_an_interrupted_download_leaves_nothing_behind(tmp_path):
    class Interrupted(httpx.SyncByteStream):
        def __iter__(self):
            yield b"the ri"
            raise KeyboardInterrupt

    with (
        client_for(lambda _: httpx.Response(200, stream=Interrupted())) as client,
        pytest.raises(KeyboardInterrupt),
    ):
        download_verified_file(URL, tmp_path / "data.xlsx", SHA, client=client)
    assert list(tmp_path.iterdir()) == []


def test_an_existing_file_is_checked_and_never_deleted(tmp_path):
    dest = tmp_path / "data.xlsx"
    dest.write_bytes(BODY)
    with client_for(refuse) as client:
        assert download_verified_file(URL, dest, SHA, client=client) == dest
        dest.write_bytes(b"something else")
        with pytest.raises(ValueError, match="Delete the file and run again"):
            download_verified_file(URL, dest, SHA, client=client)
    assert dest.read_bytes() == b"something else"


@pytest.mark.parametrize("checksum", [None, float("nan"), " "])
def test_a_checksum_is_required(tmp_path, checksum):
    with client_for(refuse) as client, pytest.raises(ValueError, match="No sha256sum"):
        download_verified_file(URL, tmp_path / "data.xlsx", checksum, client=client)


def test_url_filename():
    assert url_filename(URL) == "data.xlsx"
    with pytest.raises(ValueError, match="No file name"):
        url_filename("https://example.test/")


@pytest.mark.parametrize("module", [eavs_download, ers_download])
def test_every_manifest_entry_can_be_checked(module):
    manifest = module.load_manifest()
    assert manifest["sha256sum"].str.fullmatch(r"[0-9a-f]{64}").all()
    assert all(url_filename(url).endswith(".xlsx") for url in manifest["url"])


def test_a_failed_write_keeps_the_old_file(tmp_path, monkeypatch):
    path = write_parquet_atomic(pd.DataFrame({"a": [1]}), tmp_path / "out" / "t.parquet")

    def fail(self, target, **kwargs):
        target.write_bytes(b"half")
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    with pytest.raises(OSError, match="disk full"):
        write_parquet_atomic(pd.DataFrame({"a": [2]}), path)
    assert pd.read_parquet(path)["a"].tolist() == [1]
    assert [p.name for p in path.parent.iterdir()] == ["t.parquet"]
