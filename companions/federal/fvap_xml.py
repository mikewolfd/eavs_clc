"""Tier A FVAP eVAG XML connector (election offices and ballot rules across 56 US jurisdictions).

Fetches public XML feeds from the Federal Voting Assistance Program (FVAP) Voting Assistance Guide:
- ``https://www.fvap.gov/xml-api/{state_url_encoded}/election-offices.xml``
- ``https://www.fvap.gov/xml-api/{state_url_encoded}/ballot-rules.xml``

Note: ``deadline-dates.xml`` is intentionally omitted (verified empty 137 B shell post-election).

Key guardrails:
- **Namespace-aware XML parsing:** All FVAP XML documents declare default namespace
  ``xmlns="https://www.fvap.gov/xml-api/v2/evag-schema.xsd"``. The root namespace is extracted
  dynamically from ``root.tag`` so unqualified XPaths never silently return 0 rows.
- **Exact lowercase ``%20``-encoded full state names:** 2-letter abbreviations and hyphenated slugs
  return HTTP 404 on FVAP (e.g., ``district%20of%20columbia``, ``new%20york``, ``puerto%20rico``,
  ``virgin%20islands``). U.S. Virgin Islands uses primary ``virgin%20islands`` (with optional
  ``u.s.%20virgin%20islands`` fallback). Northern Mariana Islands (``MP``) is included in the
  56-jurisdiction registry and gracefully skipped on HTTP 404 when ``allow_optional_404=True``
  (UOCAVA 52 U.S.C. § 20310(6) covers 50 states + DC + AS/GU/PR/VI).
- **Duplicate county preservation & PII guard:** ``election-offices.xml`` carries no FIPS codes and
  contains duplicate county names (e.g., Virginia has 2 York County entries: mailing PO Box vs
  physical street office). Every row is preserved with a strictly unique composite key
  ``(State_Abbr, jurisdiction_name, office_name, office_type)`` and ``election_office``-prefixed
  contact columns (``office_name``, ``office_address``, ``office_street_address``, ``office_phone``,
  ``office_email``, ``office_fax``, ``office_website``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import os
from pathlib import Path
import re
from typing import Any, Literal
from urllib import parse
import xml.etree.ElementTree as ET

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar

CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "election_office"
COMPANION_SUBDIR: str = "federal/fvap_evag"

FVAP_XML_BASE_URL: str = "https://www.fvap.gov/xml-api"
FVAP_XML_NAMESPACE: str = "https://www.fvap.gov/xml-api/v2/evag-schema.xsd"
FVAPEndpoint = Literal["election-offices.xml", "ballot-rules.xml"]
REQUIRED_ENDPOINTS: tuple[FVAPEndpoint, ...] = ("election-offices.xml", "ballot-rules.xml")
DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete 56-jurisdiction EAVS mapping to FVAP lowercase full state/territory names.
STATE_ABBR_TO_FVAP_NAME: dict[str, str] = {
    "AL": "alabama",
    "AK": "alaska",
    "AZ": "arizona",
    "AR": "arkansas",
    "CA": "california",
    "CO": "colorado",
    "CT": "connecticut",
    "DE": "delaware",
    "DC": "district of columbia",
    "FL": "florida",
    "GA": "georgia",
    "HI": "hawaii",
    "ID": "idaho",
    "IL": "illinois",
    "IN": "indiana",
    "IA": "iowa",
    "KS": "kansas",
    "KY": "kentucky",
    "LA": "louisiana",
    "ME": "maine",
    "MD": "maryland",
    "MA": "massachusetts",
    "MI": "michigan",
    "MN": "minnesota",
    "MS": "mississippi",
    "MO": "missouri",
    "MT": "montana",
    "NE": "nebraska",
    "NV": "nevada",
    "NH": "new hampshire",
    "NJ": "new jersey",
    "NM": "new mexico",
    "NY": "new york",
    "NC": "north carolina",
    "ND": "north dakota",
    "OH": "ohio",
    "OK": "oklahoma",
    "OR": "oregon",
    "PA": "pennsylvania",
    "RI": "rhode island",
    "SC": "south carolina",
    "SD": "south dakota",
    "TN": "tennessee",
    "TX": "texas",
    "UT": "utah",
    "VT": "vermont",
    "VA": "virginia",
    "WA": "washington",
    "WV": "west virginia",
    "WI": "wisconsin",
    "WY": "wyoming",
    "AS": "american samoa",
    "GU": "guam",
    "MP": "northern mariana islands",
    "PR": "puerto rico",
    "VI": "virgin islands",
}

ALL_56_STATE_ABBRS: tuple[str, ...] = tuple(sorted(STATE_ABBR_TO_FVAP_NAME.keys()))
# Live FVAP serves "virgin%20islands" (HTTP 200) while "u.s.%20virgin%20islands" returns 404.
FVAP_FALLBACK_NAMES: dict[str, tuple[str, ...]] = {
    "VI": ("u.s. virgin islands",),
}
# UOCAVA (52 U.S.C. § 20310(6)) covers 55 jurisdictions (MP returns HTTP 404 on live FVAP).
OPTIONAL_TERRITORY_ABBRS: frozenset[str] = frozenset({"MP"})

_WS_RE: re.Pattern[str] = re.compile(r"\s+")

_ELECTION_OFFICES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("office_name", pa.string()),
    ("office_type", pa.string()),
    ("office_address", pa.string()),
    ("office_street_address", pa.string()),
    ("office_city", pa.string()),
    ("office_state", pa.string()),
    ("office_zip", pa.string()),
    ("office_phone", pa.string()),
    ("office_fax", pa.string()),
    ("office_email", pa.string()),
    ("office_website", pa.string()),
    ("source_url", pa.string()),
)

_BALLOT_RULES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("rule_index", pa.int64()),
    ("ballot_type", pa.string()),
    ("rule_label", pa.string()),
    ("instructions", pa.string()),
    ("source_url", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "fvap_election_offices": DatasetSpec(
        dataset_id="federal_fvap_election_offices",
        table_name="fvap_election_offices",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "jurisdiction_name", "office_name", "office_type"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "UOCAVA covers 55 jurisdictions (MP returns HTTP 404 on live FVAP XML and is "
            "gracefully skipped).",
            "FVAP XML does not publish FIPS codes; duplicate county entries (e.g. mailing vs "
            "physical office) are preserved and disambiguated in office_name.",
            "Contact columns describe official public election offices, not voter PII.",
        ),
        description=(
            "Federal Voting Assistance Program (FVAP) eVAG directory of local and state UOCAVA "
            "election offices across U.S. jurisdictions."
        ),
        physical_name="fvap_election_offices.parquet",
        tags=("federal", "fvap", "uocava", "election-offices"),
    ),
    "fvap_ballot_rules": DatasetSpec(
        dataset_id="federal_fvap_ballot_rules",
        table_name="fvap_ballot_rules",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "rule_index"),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "UOCAVA ballot return and transmission rules per jurisdiction from FVAP eVAG XML "
            "(MP is omitted when upstream returns HTTP 404).",
        ),
        description=(
            "FVAP eVAG UOCAVA military and overseas ballot rules and submission instructions by "
            "state and territory."
        ),
        physical_name="fvap_ballot_rules.parquet",
        tags=("federal", "fvap", "uocava", "ballot-rules"),
    ),
}


def fvap_state_slug(state_abbr: str) -> str:
    """Return the lowercase ``%20``-encoded FVAP URL slug for canonical ``state_abbr``."""
    abbr = str(state_abbr).strip().upper()
    if abbr not in STATE_ABBR_TO_FVAP_NAME:
        raise ValueError(f"Unsupported state/territory abbreviation for FVAP XML: {state_abbr!r}.")
    return parse.quote(STATE_ABBR_TO_FVAP_NAME[abbr], safe="")


def build_fvap_url(
    state_abbr: str,
    endpoint: FVAPEndpoint,
    *,
    base_url: str = FVAP_XML_BASE_URL,
    name_override: str | None = None,
) -> str:
    """Construct the exact lowercase ``%20``-encoded FVAP XML URL for ``state_abbr``."""
    if endpoint not in REQUIRED_ENDPOINTS:
        raise ValueError(
            f"Unsupported FVAP endpoint {endpoint!r}; expected one of {list(REQUIRED_ENDPOINTS)}."
        )
    slug = (
        parse.quote(name_override.strip().lower(), safe="")
        if name_override is not None
        else fvap_state_slug(state_abbr)
    )
    return f"{base_url.rstrip('/')}/{slug}/{endpoint}"


def extract_xml_namespace(root: ET.Element) -> str:
    """Extract the default XML namespace URI from ``root.tag`` (or ``""`` if un-namespaced)."""
    if root.tag.startswith("{") and "}" in root.tag:
        return root.tag[1:].split("}", 1)[0]
    return ""


def _ns_tag(ns: str, local: str) -> str:
    return f"{{{ns}}}{local}" if ns else local


def _child_text(elem: ET.Element, ns: str, *local_names: str) -> str | None:
    for local in local_names:
        child = elem.find(_ns_tag(ns, local))
        if child is not None and child.text is not None:
            cleaned = clean_opt_str_scalar(child.text)
            if cleaned is not None:
                return cleaned
    return None


def _format_composite_address(
    street: str | None,
    city: str | None,
    state: str | None,
    zip_code: str | None,
) -> str | None:
    city_state_zip_parts = [p for p in (city, state) if p]
    tail = ", ".join(city_state_zip_parts)
    if zip_code:
        tail = f"{tail} {zip_code}".strip() if tail else zip_code
    parts = [p for p in (street, tail) if p]
    return ", ".join(parts) if parts else None


def _dedupe_preserve_order(values: Sequence[str]) -> list[str]:
    out: list[str] = []
    for v in values:
        if v not in out:
            out.append(v)
    return out


def parse_election_offices_xml(
    xml_bytes: bytes,
    *,
    state_abbr: str,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse one FVAP ``election-offices.xml`` document using dynamic namespace XPaths.

    Preserves all rows (including duplicate counties like VA's 2 York entries) and enforces a
    strictly unique composite key ``(State_Abbr, jurisdiction_name, office_name, office_type)``
    alongside ``election_office``-prefixed contact columns.
    """
    abbr = str(state_abbr).strip().upper()
    if abbr not in STATE_ABBR_TO_FVAP_NAME:
        raise ValueError(f"Unsupported state_abbr={state_abbr!r} for FVAP election offices.")

    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed FVAP election-offices XML for {abbr}: {exc}") from exc

    ns = extract_xml_namespace(root)
    offices = root.findall(f".//{_ns_tag(ns, 'ElectionOffice')}")
    if not offices:
        return apply_arrow_schema(pd.DataFrame(), _ELECTION_OFFICES_SCHEMA)

    raw_rows: list[dict[str, Any]] = []
    for office in offices:
        office_type = clean_opt_str_scalar(office.attrib.get("locationType")) or "Unspecified"
        jurisdiction = _child_text(office, ns, "Jurisdiction", "County", "Name") or "Statewide"
        explicit_office_name = _child_text(office, ns, "OfficeName", "Title")
        base_office_name = explicit_office_name or f"{jurisdiction} Election Office"

        addr_el = office.find(_ns_tag(ns, "Address"))
        street = _child_text(addr_el, ns, "StreetAddress") if addr_el is not None else None
        city = _child_text(addr_el, ns, "City") if addr_el is not None else None
        state_txt = _child_text(addr_el, ns, "State") if addr_el is not None else None
        zip_code = _child_text(addr_el, ns, "ZipCode") if addr_el is not None else None
        composite_addr = _format_composite_address(street, city, state_txt, zip_code)

        primary_emails: list[str] = []
        other_emails: list[str] = []
        for email_el in office.findall(_ns_tag(ns, "Email")):
            addr_text = _child_text(email_el, ns, "EmailAddress") or clean_opt_str_scalar(
                email_el.text
            )
            if not addr_text:
                continue
            if str(email_el.attrib.get("isPrimaryAddress", "")).strip().lower() == "true":
                primary_emails.append(addr_text)
            else:
                other_emails.append(addr_text)
        emails = _dedupe_preserve_order([*primary_emails, *other_emails])

        phones: list[str] = []
        faxes: list[str] = []
        for phone_el in office.findall(_ns_tag(ns, "PhoneNumber")):
            num_text = _child_text(phone_el, ns, "Number") or clean_opt_str_scalar(phone_el.text)
            if not num_text:
                continue
            if str(phone_el.attrib.get("isFax", "")).strip().lower() == "true":
                faxes.append(num_text)
            else:
                phones.append(num_text)
        phones = _dedupe_preserve_order(phones)
        faxes = _dedupe_preserve_order(faxes)

        website = _child_text(office, ns, "Website", "WebAddress", "Url")

        raw_rows.append(
            {
                "State_Abbr": abbr,
                "jurisdiction_name": jurisdiction,
                "office_name": base_office_name,
                "office_type": office_type,
                "office_address": composite_addr,
                "office_street_address": street,
                "office_city": city,
                "office_state": state_txt,
                "office_zip": zip_code,
                "office_phone": "; ".join(phones) if phones else None,
                "office_fax": "; ".join(faxes) if faxes else None,
                "office_email": "; ".join(emails) if emails else None,
                "office_website": website,
                "source_url": clean_opt_str_scalar(source_url),
            }
        )

    # Disambiguate colliding composite keys (e.g., VA's 2 York entries: mailing vs street office)
    # without dropping any rows, guaranteeing strict uniqueness on
    # (State_Abbr, jurisdiction_name, office_name, office_type).
    key_groups: dict[tuple[str, str, str, str], list[int]] = {}
    for idx, row in enumerate(raw_rows):
        comp_key = (
            row["State_Abbr"],
            row["jurisdiction_name"],
            row["office_name"],
            row["office_type"],
        )
        key_groups.setdefault(comp_key, []).append(idx)

    for indices in key_groups.values():
        if len(indices) <= 1:
            continue
        streets = [raw_rows[i]["office_street_address"] for i in indices]
        streets_distinct = all(s is not None for s in streets) and len(set(streets)) == len(streets)
        for occ, row_idx in enumerate(indices, start=1):
            base_name = raw_rows[row_idx]["office_name"]
            if streets_distinct:
                raw_rows[row_idx]["office_name"] = (
                    f"{base_name} ({raw_rows[row_idx]['office_street_address']})"
                )
            else:
                raw_rows[row_idx]["office_name"] = f"{base_name} #{occ}"

    df = apply_arrow_schema(pd.DataFrame(raw_rows), _ELECTION_OFFICES_SCHEMA)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    key_cols = ["State_Abbr", "jurisdiction_name", "office_name", "office_type"]
    if df.duplicated(subset=key_cols).any():
        raise RuntimeError(f"FVAP election_offices has duplicate composite key(s) in {abbr}.")
    return df.sort_values(key_cols, kind="mergesort").reset_index(drop=True)


def parse_ballot_rules_xml(
    xml_bytes: bytes,
    *,
    state_abbr: str,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse one FVAP ``ballot-rules.xml`` document using dynamic namespace XPaths."""
    abbr = str(state_abbr).strip().upper()
    if abbr not in STATE_ABBR_TO_FVAP_NAME:
        raise ValueError(f"Unsupported state_abbr={state_abbr!r} for FVAP ballot rules.")

    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed FVAP ballot-rules XML for {abbr}: {exc}") from exc

    ns = extract_xml_namespace(root)
    ballots = root.findall(f".//{_ns_tag(ns, 'Ballot')}")
    if not ballots:
        return apply_arrow_schema(pd.DataFrame(), _BALLOT_RULES_SCHEMA)

    rows: list[dict[str, Any]] = []
    for idx, ballot in enumerate(ballots, start=1):
        ballot_type = clean_opt_str_scalar(ballot.attrib.get("type"))
        label = _child_text(ballot, ns, "Label")
        raw_inst = ballot.find(_ns_tag(ns, "Instructions"))
        inst_text: str | None = None
        if raw_inst is not None and raw_inst.text is not None:
            normalized = raw_inst.text.replace("\r\n", "\n").replace("\r", "\n").strip()
            inst_text = normalized or None
        rows.append(
            {
                "State_Abbr": abbr,
                "rule_index": idx,
                "ballot_type": ballot_type,
                "rule_label": label,
                "instructions": inst_text,
                "source_url": clean_opt_str_scalar(source_url),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), _BALLOT_RULES_SCHEMA)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    return df.sort_values(["State_Abbr", "rule_index"], kind="mergesort").reset_index(drop=True)


def _fetch_state_xml(
    state_abbr: str,
    endpoint: FVAPEndpoint,
    dest: Path,
    *,
    client: httpx.Client,
    base_url: str = FVAP_XML_BASE_URL,
    refresh: bool = False,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[Path, str, str]:
    """Fetch one state's FVAP XML atomically, supporting VI fallback slugs & safe refresh."""
    candidates = [STATE_ABBR_TO_FVAP_NAME[state_abbr], *FVAP_FALLBACK_NAMES.get(state_abbr, ())]
    if not refresh and dest.is_file() and dest.stat().st_size > 0:
        url = build_fvap_url(state_abbr, endpoint, base_url=base_url)
        path, sha = fetch_with_content_guard(
            url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="xml",
            client=client,
            timeout=timeout,
            offline=offline,
            label=f"FVAP {state_abbr} {endpoint}",
        )
        return path, sha, url

    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached FVAP XML {dest} "
            f"({state_abbr} {endpoint})."
        )

    last_404: httpx.HTTPStatusError | None = None
    for idx, name_cand in enumerate(candidates):
        url = build_fvap_url(state_abbr, endpoint, base_url=base_url, name_override=name_cand)
        stage_path = dest.with_name(f".{dest.name}.refresh.tmp") if refresh else dest
        if refresh and stage_path.exists():
            stage_path.unlink()
        try:
            fetched_path, sha = fetch_with_content_guard(
                url,
                stage_path,
                tier=CONNECTOR_TIER,
                expected_kind="xml",
                client=client,
                timeout=timeout,
                offline=False,
                label=f"FVAP {state_abbr} {endpoint}",
            )
            if refresh:
                os.replace(fetched_path, dest)
            return dest, sha, url
        except httpx.HTTPStatusError as exc:
            if refresh:
                stage_path.unlink(missing_ok=True)
            if exc.response.status_code == 404 and idx + 1 < len(candidates):
                last_404 = exc
                continue
            raise
        except BaseException:
            if refresh:
                stage_path.unlink(missing_ok=True)
            raise

    assert last_404 is not None
    raise last_404


def fetch_and_clean_fvap_evag(
    *,
    states: Sequence[str] | None = None,
    data_dir: Path | None = None,
    base_url: str = FVAP_XML_BASE_URL,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    allow_optional_404: bool = True,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, tuple[pd.DataFrame, Path, Path]]:
    """Fetch, parse, and save FVAP eVAG election offices & ballot rules with receipts."""
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=COMPANION_SUBDIR)
    selected_states = (
        ALL_56_STATE_ABBRS
        if states is None
        else tuple(dict.fromkeys(str(s).strip().upper() for s in states))
    )
    if not selected_states:
        raise ValueError("states must contain at least one valid state/territory abbreviation.")
    for st in selected_states:
        if st not in STATE_ABBR_TO_FVAP_NAME:
            raise ValueError(f"Unsupported FVAP state/territory abbreviation: {st!r}.")

    office_frames: list[pd.DataFrame] = []
    rule_frames: list[pd.DataFrame] = []
    office_hashes: dict[str, str] = {}
    rule_hashes: dict[str, str] = {}
    office_urls: list[str] = []
    rule_urls: list[str] = []
    skipped_states: list[str] = []

    with build_http_client(transport=transport) as client:
        for abbr in selected_states:
            off_dest = paths.raw_dir / f"{abbr.lower()}_election_offices.xml"
            rule_dest = paths.raw_dir / f"{abbr.lower()}_ballot_rules.xml"

            try:
                off_path, off_sha, off_url = _fetch_state_xml(
                    abbr,
                    "election-offices.xml",
                    off_dest,
                    client=client,
                    base_url=base_url,
                    refresh=refresh,
                    offline=offline,
                    timeout=timeout,
                )
            except httpx.HTTPStatusError as exc:
                if (
                    exc.response.status_code == 404
                    and allow_optional_404
                    and abbr in OPTIONAL_TERRITORY_ABBRS
                ):
                    logger.warning(
                        f"FVAP election-offices.xml returned HTTP 404 for optional territory "
                        f"{abbr}; skipping (not covered under UOCAVA 55-state feed)."
                    )
                    skipped_states.append(abbr)
                    continue
                raise
            except FileNotFoundError:
                if offline and allow_optional_404 and abbr in OPTIONAL_TERRITORY_ABBRS:
                    skipped_states.append(abbr)
                    continue
                raise

            try:
                rule_path, rule_sha, rule_url = _fetch_state_xml(
                    abbr,
                    "ballot-rules.xml",
                    rule_dest,
                    client=client,
                    base_url=base_url,
                    refresh=refresh,
                    offline=offline,
                    timeout=timeout,
                )
            except httpx.HTTPStatusError as exc:
                if (
                    exc.response.status_code == 404
                    and allow_optional_404
                    and abbr in OPTIONAL_TERRITORY_ABBRS
                ):
                    logger.warning(
                        f"FVAP ballot-rules.xml returned HTTP 404 for optional territory {abbr}."
                    )
                    skipped_states.append(abbr)
                    continue
                raise

            office_hashes[off_path.name] = off_sha
            office_urls.append(off_url)
            office_frames.append(
                parse_election_offices_xml(
                    off_path.read_bytes(), state_abbr=abbr, source_url=off_url
                )
            )

            rule_hashes[rule_path.name] = rule_sha
            rule_urls.append(rule_url)
            rule_frames.append(
                parse_ballot_rules_xml(rule_path.read_bytes(), state_abbr=abbr, source_url=rule_url)
            )

    offices_df = (
        apply_arrow_schema(
            pd.concat(office_frames, ignore_index=True) if office_frames else pd.DataFrame(),
            _ELECTION_OFFICES_SCHEMA,
        )
        .sort_values(
            ["State_Abbr", "jurisdiction_name", "office_name", "office_type"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    if offices_df.duplicated(
        subset=["State_Abbr", "jurisdiction_name", "office_name", "office_type"]
    ).any():
        raise RuntimeError("Combined FVAP election_offices has duplicate composite keys.")

    rules_df = (
        apply_arrow_schema(
            pd.concat(rule_frames, ignore_index=True) if rule_frames else pd.DataFrame(),
            _BALLOT_RULES_SCHEMA,
        )
        .sort_values(["State_Abbr", "rule_index"], kind="mergesort")
        .reset_index(drop=True)
    )

    extra_meta = {
        "requested_states": list(selected_states),
        "skipped_states": sorted(set(skipped_states)),
        "covered_states": sorted(set(selected_states) - set(skipped_states)),
    }

    off_pq, off_rec = write_parquet_with_receipt(
        offices_df,
        paths.external_dir / "fvap_election_offices.parquet",
        source_urls=office_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=office_hashes,
        extra_meta=extra_meta,
    )
    rule_pq, rule_rec = write_parquet_with_receipt(
        rules_df,
        paths.external_dir / "fvap_ballot_rules.parquet",
        source_urls=rule_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=rule_hashes,
        extra_meta=extra_meta,
    )
    logger.success(
        f"Saved FVAP eVAG: {len(offices_df):,} election offices -> {off_pq}; "
        f"{len(rules_df):,} ballot rules -> {rule_pq}."
    )
    return {
        "election_offices": (offices_df, off_pq, off_rec),
        "ballot_rules": (rules_df, rule_pq, rule_rec),
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and clean FVAP eVAG XML (election offices & ballot rules)."
    )
    parser.add_argument(
        "--states",
        nargs="+",
        default=None,
        help="Optional subset of 2-letter state/territory abbreviations (defaults to all 56).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional root data directory override.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-fetch raw XML files even if cached on disk.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Rebuild Parquets offline from cached XML with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    fetch_and_clean_fvap_evag(
        states=args.states,
        data_dir=args.data_dir,
        refresh=args.refresh,
        offline=args.skip_downloads,
    )


__all__ = [
    "ALL_56_STATE_ABBRS",
    "COMPANION_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "FVAP_FALLBACK_NAMES",
    "FVAP_XML_BASE_URL",
    "FVAP_XML_NAMESPACE",
    "OPTIONAL_TERRITORY_ABBRS",
    "REQUIRED_ENDPOINTS",
    "STATE_ABBR_TO_FVAP_NAME",
    "build_fvap_url",
    "extract_xml_namespace",
    "fetch_and_clean_fvap_evag",
    "fvap_state_slug",
    "main",
    "parse_ballot_rules_xml",
    "parse_election_offices_xml",
]


if __name__ == "__main__":
    main()
