"""Opt-in Verified Voting Verifier equipment, vendor, and DRE cross-audit connector."""

from __future__ import annotations

import importlib
from typing import Any

_EXPORTS: dict[str, tuple[str, str | None]] = {
    "config": ("verified_voting.config", None),
    "DRE_AGREEMENT_STATUSES": ("verified_voting.clean", "DRE_AGREEMENT_STATUSES"),
    "audit_paperless_dre": ("verified_voting.clean", "audit_paperless_dre"),
    "audit_vendor_missingness": ("verified_voting.clean", "audit_vendor_missingness"),
    "clean_verifier_zip": ("verified_voting.clean", "clean_verifier_zip"),
    "join_verifier_to_eavs": ("verified_voting.clean", "join_verifier_to_eavs"),
    "normalize_verifier_fips10": ("verified_voting.clean", "normalize_verifier_fips10"),
    "MANIFEST_PATH": ("verified_voting.download", "MANIFEST_PATH"),
    "build_verifier_url": ("verified_voting.download", "build_verifier_url"),
    "download_verifier_snapshot": ("verified_voting.download", "download_verifier_snapshot"),
    "load_manifest": ("verified_voting.download", "load_manifest"),
    "validate_verifier_url": ("verified_voting.download", "validate_verifier_url"),
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module 'verified_voting' has no attribute {name!r}")
    mod_name, attr_name = _EXPORTS[name]
    mod = importlib.import_module(mod_name)
    return mod if attr_name is None else getattr(mod, attr_name)
