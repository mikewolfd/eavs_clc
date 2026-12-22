"""Backwards-compatible root wrapper delegating to packaged `eavs.pipeline`."""

from __future__ import annotations

from eavs.pipeline import build_parser, main, run_pipeline

__all__ = ["build_parser", "main", "run_pipeline"]

if __name__ == "__main__":
    main()
