"""Thin CLI entrypoint delegating `python -m eavs` to `eavs.pipeline`."""

from __future__ import annotations

from eavs.pipeline import main

if __name__ == "__main__":
    main()
