"""Shared file helpers: checksums and all-or-nothing Parquet writes."""

from __future__ import annotations

from hashlib import sha256
import os
from pathlib import Path
import tempfile
from typing import Any

import pandas as pd

PARQUET_KWARGS: dict[str, Any] = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}


def file_sha256(path: Path) -> str:
    """Return the SHA-256 of a file, reading it in chunks."""
    hasher = sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def make_temp_sibling(target: Path) -> Path:
    """Create an empty temporary file next to `target`, so it can be renamed into place."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        dir=target.parent, prefix=f".{target.name}.", suffix=".tmp", delete=False
    ) as tmp:
        return Path(tmp.name)


def replace_file(tmp_path: Path, target: Path) -> None:
    """Move a finished temporary file over `target` in one step."""
    if os.name == "posix":
        os.chmod(tmp_path, 0o644)  # Temporary files start out readable only by their owner.
    os.replace(tmp_path, target)


def write_parquet_atomic(df: pd.DataFrame, path: Path, **kwargs: Any) -> Path:
    """Write a Parquet file that is either complete or absent, never half written."""
    target = Path(path)
    tmp_path = make_temp_sibling(target)
    try:
        df.to_parquet(tmp_path, **{**PARQUET_KWARGS, **kwargs})
        replace_file(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return target
