"""Shared R2 client, leak-guard, hashing, and classification helpers for EAVS provenance."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_ACCOUNT_ID = "174055408ff1560e60601c4d12c561c4"
DEFAULT_RAW_BUCKET = "dad-spicygov-raw"
DEFAULT_PUBLIC_BASE_URL = "https://dad.spicygov.ai"
DEFAULT_CATALOG_DATASET = "eavs-clc"
DEFAULT_USER_AGENT = "spicygov-raw-archiver/1.0 (+https://spicygov.ai)"

CONTROL_PLANE_KEYS = frozenset(
    {
        "README.md",
        "manifests/parquet_to_raw_lineage.v1.json",
        "manifests/raw_archive_manifest.v1.json",
        "manifests/raw_fetch_report.json",
        "manifests/votedatabase_mirror_audit.json",
    }
)

PRIVATE_LICENSE_MARKERS = (
    "5g_browser",
    "media_nyt_",
    "precinct_rdh",
    "rdh",
    "voter_roll",
    "5f_voter_roll",
    "st_ca_swdb",
    "st_fl_precinct",
    "st_nc_",
    "loc_nv_",
    "loc_az_",
    "5e_precinct_gis",
    "5a_precinct_ca_fl",
    "w3_cvr",
    "cvr",
)

ACADEMIC_LICENSE_MARKERS = (
    "medsl",
    "verified_voting",
    "acad_",
    "nonprof_",
    "dataverse",
    "ctcl",
    "jansa",
    "chen",
    "hall_",
    "evic",
    "alarm",
    "mit_",
    "uf_vep",
    "map_",
    "covi",
    "sdi",
    "sentencing",
    "openelections",
    "w0_promoted_surveys",
    "5b_policy_surveys",
    "w7a_law_in_force",
    "w7d_wait_tenex",
)

STATE_PUBLIC_PREFIXES = (
    "raw/fetched-tier-bc/la_sos_results/",
    "raw/fetched-tier-bc/tier1_",
    "raw/fetched-tier-bc/tier2_pr_deep/",
    "raw/fetched-tier-bc/tier2_tn/",
    "raw/fetched-tier-bc/tier2_ky/",
    "raw/fetched-tier-bc/tier4_serp_ca/",
    "raw/fetched-tier-bc/tier4_serp_co/",
    "raw/fetched-tier-bc/tier4_serp_de/",
    "raw/fetched-tier-bc/tier4_serp_hi/",
    "raw/fetched-tier-bc/tier4_serp_ny/",
    "raw/fetched-tier-bc/tier4_serp_ok/",
    "raw/fetched-tier-bc/tier4_serp_sc/",
    "raw/fetched-tier-bc/tier4_serp_ut/",
)

TERRITORY_PUBLIC_PREFIXES = (
    "raw/fetched-tier-bc/tier2_as/",
    "raw/fetched-tier-bc/tier2_gu/",
    "raw/fetched-tier-bc/tier2_mp/",
)

COUNTY_PUBLIC_PREFIXES = (
    "raw/fetched-tier-bc/tier4_serp_fl/",
    "raw/fetched-tier-bc/tier4_serp_mo/",
    "raw/fetched-tier-bc/tier4_serp_ri/",
    "raw/fetched-tier-bc/tier4_serp_tx/",
    "raw/fetched-tier-bc/tier5_county_ca/",
    "raw/fetched-tier-bc/tier5_county_ky/",
    "raw/fetched-tier-bc/tier5_county_ms/",
    "raw/fetched-tier-bc/tier5_county_ny/",
    "raw/fetched-tier-bc/tier5_county_oh/",
    "raw/fetched-tier-bc/tier5_county_tx/",
    "raw/fetched-tier-bc/tier5_county_wi/",
)

# Construct forbidden pattern dynamically so guard definitions never trip literal host-path scans.
_FORBIDDEN_HOME = "/" + "(?:Users|home)" + r"/[^\s\"'<>]+"
_FORBIDDEN_TMP = "/" + "(?:private/)?" + "tmp" + r"(?:/|[\"'\s]|$)"
_FORBIDDEN_DOT = r"\." + "(?:gemini|anti" + "gravity)" + r"(?:\b|/)"
_FORBIDDEN_APP = "(?:anti" + "gravity)"
_FORBIDDEN_TILDE = "~" + "/"
_FORBIDDEN_SECRET = r"(?:R2_ADMIN_TOKEN|API_GOV)\s*="
FORBIDDEN_TEXT_RE = re.compile(
    "|".join(
        [
            _FORBIDDEN_HOME,
            _FORBIDDEN_TMP,
            _FORBIDDEN_DOT,
            _FORBIDDEN_APP,
            _FORBIDDEN_TILDE,
            _FORBIDDEN_SECRET,
        ]
    )
)

HEX_MD5_RE = re.compile(r"^[0-9a-f]{32}$")
HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


@dataclass(frozen=True)
class R2ObjectInfo:
    """Single object metadata entry returned by R2 ListObjects."""

    key: str
    size: int
    etag: str
    last_modified: str = ""


@dataclass(frozen=True)
class StreamVerificationResult:
    """Verified byte count and cryptographic hashes for a streamed R2 object."""

    key: str
    size: int
    sha256: str
    md5: str
    etag: str
    body: bytes | None = None


def is_control_plane_key(key: str) -> bool:
    """Return True when an R2 key belongs to archive manifests or top-level docs."""
    return key in CONTROL_PLANE_KEYS or key.startswith("manifests/")


def find_forbidden_tokens(value: Any, path: str = "$") -> list[str]:
    """Return JSON paths containing forbidden private host paths or inline secret assignments."""
    hits: list[str] = []
    stack: list[tuple[str, Any]] = [(path, value)]
    while stack:
        cur_path, cur = stack.pop()
        if isinstance(cur, str):
            match = FORBIDDEN_TEXT_RE.search(cur)
            if match:
                hits.append(f"{cur_path} matched {match.group(0)!r}")
        elif isinstance(cur, dict):
            for k, v in cur.items():
                key_str = str(k)
                key_match = FORBIDDEN_TEXT_RE.search(key_str)
                if key_match:
                    hits.append(f"{cur_path}.{key_str} key matched {key_match.group(0)!r}")
                stack.append((f"{cur_path}.{key_str}", v))
        elif isinstance(cur, (list, tuple)):
            for idx, item in enumerate(cur):
                stack.append((f"{cur_path}[{idx}]", item))
    return hits


def assert_no_private_leaks(value: Any, label: str = "payload") -> None:
    """Fail closed if any private local filesystem path or secret token is present."""
    hits = find_forbidden_tokens(value)
    if hits:
        sample = "; ".join(hits[:5])
        raise ValueError(f"Private path or secret leak detected in {label}: {sample}")


def load_r2_token(env_var: str = "R2_ADMIN_TOKEN", env_file: Path | None = None) -> str:
    """Load an R2 token from process env or a specified .env file without echoing it."""
    token = os.environ.get(env_var, "").strip()
    if token:
        return token
    candidates: list[Path] = []
    if env_file is not None:
        candidates.append(env_file)
    else:
        for base in [Path.cwd(), *Path.cwd().parents]:
            candidate = base / ".env"
            if candidate.is_file():
                candidates.append(candidate)
    for path in candidates:
        if not path.is_file():
            continue
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == env_var:
                cleaned = v.strip().strip('"').strip("'")
                if cleaned:
                    return cleaned
    raise RuntimeError(f"Missing {env_var} in environment or env_file={env_file}")


def sha256_and_md5_file(path: Path, chunk_bytes: int = 1 << 20) -> tuple[str, str, int]:
    """Compute (sha256_hex, md5_hex, size_bytes) for a local file in a single pass."""
    h_sha = hashlib.sha256()
    h_md5 = hashlib.md5()
    total = 0
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_bytes), b""):
            total += len(chunk)
            h_sha.update(chunk)
            h_md5.update(chunk)
    return h_sha.hexdigest(), h_md5.hexdigest(), total


def classify_license(rel_key: str) -> str:
    """Infer archive license_class consistently from an R2 key prefix or marker."""
    low = rel_key.lower()
    if any(rel_key.startswith(pref) for pref in STATE_PUBLIC_PREFIXES):
        return "public_domain_state"
    if any(rel_key.startswith(pref) for pref in TERRITORY_PUBLIC_PREFIXES):
        return "public_domain_territory"
    if any(rel_key.startswith(pref) for pref in COUNTY_PUBLIC_PREFIXES):
        return "public_domain_county"
    if any(marker in low for marker in PRIVATE_LICENSE_MARKERS):
        return "private_browser_or_terms_restricted"
    if any(marker in low for marker in ACADEMIC_LICENSE_MARKERS):
        return "open_academic_civic"
    return "public_domain_federal"


def derive_category_and_source_group(
    r2_key: str,
    existing_entry: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Derive (category, source_group) for an archive key matching existing manifest conventions."""
    if r2_key.startswith("raw/core-and-tier-a/external/usda_ers/"):
        return "raw_core_tier_a", "eavs_usda_ers"
    if r2_key.startswith("raw/core-and-tier-a/"):
        return "raw_core_tier_a", "eavs_core_tier_a"
    if r2_key.startswith("companions-cache/eavs_big_harvests/"):
        cat = (
            "companions_cache_receipt"
            if r2_key.endswith(".sha256.json")
            else "companions_cache_parquet"
        )
        rest = r2_key.removeprefix("companions-cache/eavs_big_harvests/")
        wave = rest.split("/", 1)[0] if "/" in rest else "unknown"
        return cat, wave
    if r2_key.startswith("companions-cache/hud-usps-crosswalks-2026q3/"):
        cat = (
            "companions_cache_receipt"
            if r2_key.endswith(".sha256.json")
            else "companions_cache_parquet"
        )
        return cat, "hud_usps_crosswalks_2026q3"
    if r2_key.startswith("raw/tier-bc-harvests/"):
        cat = "raw_tier_bc_receipt" if r2_key.endswith(".sha256.json") else "raw_tier_bc"
        rest = r2_key.removeprefix("raw/tier-bc-harvests/")
        wave = rest.split("/", 1)[0] if "/" in rest else "unknown"
        return cat, wave
    if r2_key.startswith("raw/fetched-tier-bc/"):
        if existing_entry and existing_entry.get("source_group"):
            return "raw_tier_bc_fetched", str(existing_entry["source_group"])
        rest = r2_key.removeprefix("raw/fetched-tier-bc/")
        parts = rest.split("/")
        if parts[0] == "p2" and len(parts) >= 3:
            return "raw_tier_bc_fetched", f"{parts[1]}/{parts[2]}"
        if parts[0].startswith(
            ("tier1_", "tier2_", "tier3_", "tier4_", "tier5_", "tier6_", "tier7_", "tier8_")
        ):
            return "raw_tier_bc_fetched", parts[0]
        if len(parts) >= 3 and parts[0] != "votedatabase_cvr_mirror":
            return "raw_tier_bc_fetched", f"{parts[0]}/{parts[1]}"
        return "raw_tier_bc_fetched", parts[0]
    raise ValueError(f"Unrecognized R2 archive key prefix: {r2_key}")


def fetch_json_url(
    url: str,
    user_agent: str = DEFAULT_USER_AGENT,
    timeout: int = 60,
    retries: int = 4,
) -> Any:
    """Fetch JSON over HTTPS with an explicit User-Agent and exponential retry backoff."""
    last_exc: Exception | None = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url,
            headers={"User-Agent": user_agent, "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (
            urllib.error.HTTPError,
            urllib.error.URLError,
            TimeoutError,
            json.JSONDecodeError,
        ) as exc:
            last_exc = exc
            if isinstance(exc, urllib.error.HTTPError) and exc.code not in {
                429,
                500,
                502,
                503,
                504,
            }:
                raise
            if attempt + 1 < retries:
                time.sleep(min(2**attempt, 8))
    assert last_exc is not None
    raise last_exc


def verify_etag_and_size(
    *,
    key: str,
    expected_size: int | None,
    actual_size: int,
    expected_etag: str | None,
    actual_md5: str,
) -> None:
    """Assert byte-size and single-part MD5 ETag equality when provided."""
    if expected_size is not None and actual_size != expected_size:
        raise ValueError(f"Size mismatch for {key}: expected {expected_size}, got {actual_size}")
    if expected_etag:
        clean_etag = expected_etag.strip('"').lower()
        if HEX_MD5_RE.match(clean_etag) and actual_md5.lower() != clean_etag:
            raise ValueError(
                f"ETag/MD5 mismatch for {key}: expected {clean_etag}, got {actual_md5}"
            )


class R2Client:
    """Read/write client for Cloudflare R2 REST v4 API with explicit User-Agent and verification."""

    def __init__(
        self,
        *,
        account_id: str = DEFAULT_ACCOUNT_ID,
        bucket: str = DEFAULT_RAW_BUCKET,
        token: str,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout: int = 120,
    ) -> None:
        self.account_id = account_id
        self.bucket = bucket
        self._token = token
        self.user_agent = user_agent
        self.timeout = timeout
        self.base_url = (
            f"https://api.cloudflare.com/client/v4/accounts/{account_id}/r2/buckets/{bucket}"
        )

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self._token}",
            "User-Agent": self.user_agent,
        }
        if extra:
            headers.update(extra)
        return headers

    def _request_with_retry(
        self,
        url: str,
        *,
        method: str = "GET",
        data: bytes | None = None,
        extra_headers: dict[str, str] | None = None,
        retries: int = 4,
    ) -> bytes:
        last_exc: Exception | None = None
        for attempt in range(retries):
            req = urllib.request.Request(
                url,
                data=data,
                method=method,
                headers=self._headers(extra_headers),
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.read()
            except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
                last_exc = exc
                if isinstance(exc, urllib.error.HTTPError) and exc.code not in {
                    429,
                    500,
                    502,
                    503,
                    504,
                }:
                    raise
                if attempt + 1 < retries:
                    time.sleep(min(2**attempt, 10))
        assert last_exc is not None
        raise last_exc

    def list_objects(self, prefix: str | None = None) -> list[R2ObjectInfo]:
        """Enumerate all live objects in the R2 bucket via paginated ListObjects."""
        objects: list[R2ObjectInfo] = []
        cursor = ""
        while True:
            params: dict[str, Any] = {"per_page": 1000}
            if cursor:
                params["cursor"] = cursor
            if prefix:
                params["prefix"] = prefix
            url = f"{self.base_url}/objects?{urllib.parse.urlencode(params)}"
            payload = json.loads(self._request_with_retry(url).decode("utf-8"))
            if not payload.get("success"):
                raise RuntimeError(f"R2 ListObjects failed for bucket {self.bucket}: {payload}")
            result = payload.get("result") or []
            for item in result:
                objects.append(
                    R2ObjectInfo(
                        key=str(item["key"]),
                        size=int(item["size"]),
                        etag=str(item.get("etag") or "").strip('"').lower(),
                        last_modified=str(item.get("last_modified") or ""),
                    )
                )
            info = payload.get("result_info") or {}
            if not info.get("is_truncated"):
                break
            next_cursor = str(info.get("cursor") or "")
            if not next_cursor or next_cursor == cursor:
                break
            cursor = next_cursor
        return objects

    def _object_url(self, key: str) -> str:
        quoted = urllib.parse.quote(key, safe="/")
        return f"{self.base_url}/objects/{quoted}"

    def stream_verify_object(
        self,
        key: str,
        *,
        expected_size: int | None = None,
        expected_etag: str | None = None,
        capture_max_bytes: int = 0,
        chunk_bytes: int = 1 << 20,
        retries: int = 4,
    ) -> StreamVerificationResult:
        """Stream an R2 object in chunks, computing SHA-256 + MD5 and verifying size/ETag."""
        url = self._object_url(key)
        last_exc: Exception | None = None
        for attempt in range(retries):
            req = urllib.request.Request(url, method="GET", headers=self._headers())
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    h_sha = hashlib.sha256()
                    h_md5 = hashlib.md5()
                    total = 0
                    chunks: list[bytes] = []
                    capturing = capture_max_bytes > 0
                    while True:
                        block = resp.read(chunk_bytes)
                        if not block:
                            break
                        total += len(block)
                        h_sha.update(block)
                        h_md5.update(block)
                        if capturing:
                            if total <= capture_max_bytes:
                                chunks.append(block)
                            else:
                                capturing = False
                                chunks.clear()
                    actual_sha = h_sha.hexdigest()
                    actual_md5 = h_md5.hexdigest()
                    verify_etag_and_size(
                        key=key,
                        expected_size=expected_size,
                        actual_size=total,
                        expected_etag=expected_etag,
                        actual_md5=actual_md5,
                    )
                    return StreamVerificationResult(
                        key=key,
                        size=total,
                        sha256=actual_sha,
                        md5=actual_md5,
                        etag=(expected_etag or actual_md5).strip('"').lower(),
                        body=b"".join(chunks) if capturing else None,
                    )
            except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, ValueError) as exc:
                last_exc = exc
                if isinstance(exc, urllib.error.HTTPError) and exc.code not in {
                    429,
                    500,
                    502,
                    503,
                    504,
                }:
                    raise
                if attempt + 1 < retries:
                    time.sleep(min(2**attempt, 10))
        assert last_exc is not None
        raise last_exc

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json") -> None:
        """Upload raw bytes to R2 and verify upload response."""
        url = self._object_url(key)
        resp = self._request_with_retry(
            url,
            method="PUT",
            data=data,
            extra_headers={"Content-Type": content_type},
        )
        try:
            parsed = json.loads(resp.decode("utf-8"))
        except json.JSONDecodeError:
            parsed = {}
        if isinstance(parsed, dict) and parsed.get("success") is False:
            raise RuntimeError(f"R2 PUT failed for {key}: {parsed}")

    def put_json(self, key: str, payload: Any) -> bytes:
        """Validate zero leaks, serialize JSON deterministically, upload to R2, and return bytes."""
        assert_no_private_leaks(payload, label=key)
        raw_bytes = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
        self.put_bytes(key, raw_bytes, content_type="application/json")
        return raw_bytes


def extract_receipt_shas(receipt: dict[str, Any]) -> dict[str, str]:
    """Extract {filename_or_key: sha256_hex} from heterogeneous .parquet.sha256.json receipts."""
    found: dict[str, str] = {}
    for field in ("raw_sha256", "raw_pdf_sha256"):
        val = receipt.get(field)
        if isinstance(val, str):
            low = val.strip().lower()
            if HEX_SHA256_RE.match(low):
                found[str(receipt.get("artifact") or field)] = low
        elif isinstance(val, dict):
            for k, v in val.items():
                if isinstance(v, str):
                    low = v.strip().lower()
                    if HEX_SHA256_RE.match(low):
                        found[str(k)] = low
        elif isinstance(val, list):
            for idx, item in enumerate(val):
                if isinstance(item, str):
                    low = item.strip().lower()
                    if HEX_SHA256_RE.match(low):
                        found[f"{field}_{idx}"] = low
                elif isinstance(item, dict):
                    sha = str(item.get("sha256") or item.get("original_sha256") or "").lower()
                    if HEX_SHA256_RE.match(sha):
                        found[str(item.get("name") or item.get("r2_key") or f"{field}_{idx}")] = sha

    for field in ("raw_inputs", "raw_sources"):
        for entry in receipt.get(field) or []:
            if isinstance(entry, dict):
                for cand in (entry.get("sha256"), entry.get("original_sha256")):
                    if isinstance(cand, str):
                        low = cand.strip().lower()
                        if HEX_SHA256_RE.match(low):
                            found[str(entry.get("name") or entry.get("r2_key") or low)] = low
    return found


def iter_unique_preserve_order(items: Iterable[str]) -> list[str]:
    """Deduplicate strings while preserving first-seen order."""
    seen: set[str] = set()
    out: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out
