"""Opt-in Verified Voting Verifier equipment and paperless DRE cross-audit connector."""

from __future__ import annotations

import importlib
from typing import Any

from verified_voting import config  # noqa: F401

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DRE_AGREEMENT_STATUSES": ("verified_voting.audit", "DRE_AGREEMENT_STATUSES"),
    "audit_paperless_dre": ("verified_voting.audit", "audit_paperless_dre"),
    "clean_verifier_zip": ("verified_voting.clean", "clean_verifier_zip"),
    "join_verifier_to_eavs": ("verified_voting.clean", "join_verifier_to_eavs"),
    "download_verifier_snapshot": ("verified_voting.download", "download_verifier_snapshot"),
    "verify_verifier_zip_structure": ("verified_voting.download", "verify_verifier_zip_structure"),
}

__all__ = ["config", *sorted(_LAZY_EXPORTS)]


def __getattr__(name: str) -> Any:
    if name not in _LAZY_EXPORTS:
        raise AttributeError(f"module 'verified_voting' has no attribute {name!r}")
    mod_name, attr_name = _LAZY_EXPORTS[name]
    return getattr(importlib.import_module(mod_name), attr_name)
