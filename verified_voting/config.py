"""Configuration constants and paths for the Verified Voting Verifier connector."""

from __future__ import annotations

from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR as CLEANED_DATA_DIR,
)
from eavs.config import (
    DATA_DIR as DATA_DIR,
)
from eavs.config import (
    ENRICHED_DATA_DIR as ENRICHED_DATA_DIR,
)
from eavs.config import (
    PROJ_ROOT as PROJ_ROOT,
)
from eavs.config import (
    RAW_DATA_DIR as RAW_DATA_DIR,
)
from eavs.io import PARQUET_KWARGS as PARQUET_KWARGS

VV_RAW_DIR: Path = RAW_DATA_DIR / "verified_voting"
VV_CLEANED_DIR: Path = CLEANED_DATA_DIR
