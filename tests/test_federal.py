"""Offline MockTransport unit tests for Federal Admin connectors (EAC, FVAP, FedReg)."""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys

import httpx
import pandas as pd
import pyarrow as pa
import pytest

from companions.common import assert_entity_grain_pii_clean, paths_for, verify_parquet_receipt
from companions.federal import eac_jsonapi, fedreg, fvap_xml
from eavs.fips import EAVS_STATE_ABBRS

# ---------------------------------------------------------------------------
# 1. EAC Drupal JSON:API tests
# ---------------------------------------------------------------------------


def _eac_mock_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    params = request.url.params

    if path == "/jsonapi":
        return httpx.Response(
            200,
            json={
                "links": {
                    "self": {"href": "https://www.eac.gov/jsonapi"},
                    "node--voting_system": {
                        "href": "https://www.eac.gov/jsonapi/node/voting_system"
                    },
                    "node--voting_system_test_lab": {
                        "href": "https://www.eac.gov/jsonapi/node/voting_system_test_lab"
                    },
                    "node--state_funds": {"href": "https://www.eac.gov/jsonapi/node/state_funds"},
                    "node--es_funds": {"href": "https://www.eac.gov/jsonapi/node/es_funds"},
                    "paragraph--eavs_data": {
                        "href": "https://www.eac.gov/jsonapi/paragraph/eavs_data"
                    },
                    "node--jurisdiction_data": {
                        "href": "https://www.eac.gov/jsonapi/node/jurisdiction_data"
                    },
                }
            },
        )

    if path == "/jsonapi/node/voting_system":
        include = params.get("include", "")
        assert "field_manufacturer" in include
        assert "field_testing_lab" in include
        assert "field_certification_status" in include
        assert "field_testing_standard" in include
        page_offset = params.get("page[offset]", "0")
        if page_offset == "0":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "type": "node--voting_system",
                            "id": "vs-1",
                            "attributes": {
                                "drupal_internal__nid": 1001,
                                "title": "EVS 6.1.1.0",
                                "field_version": "6.1.1.0",
                                "field_certification_date": "2020-07-20T00:00:00-04:00",
                                "field_application_accepted_date": "2019-06-01T00:00:00-04:00",
                                "status": True,
                                "created": "2019-06-01T12:00:00+00:00",
                                "changed": "2025-01-10T12:00:00+00:00",
                                "path": {"alias": "/voting-equipment/evs-6110"},
                            },
                            "relationships": {
                                "field_manufacturer": {
                                    "data": {"type": "node--manufacturer", "id": "mfr-ess"}
                                },
                                "field_testing_lab": {
                                    "data": {
                                        "type": "node--voting_system_test_lab",
                                        "id": "lab-provv",
                                    }
                                },
                                "field_certification_status": {
                                    "data": {
                                        "type": "taxonomy_term--certification_statuses",
                                        "id": "st-cert",
                                    }
                                },
                                "field_testing_standard": {
                                    "data": {"type": "node--testing_standard", "id": "std-vvsg10"}
                                },
                            },
                        }
                    ],
                    "included": [
                        {
                            "type": "node--manufacturer",
                            "id": "mfr-ess",
                            "attributes": {"title": "ES&S"},
                        },
                        {
                            "type": "node--voting_system_test_lab",
                            "id": "lab-provv",
                            "attributes": {"title": "Pro V&V"},
                        },
                        {
                            "type": "taxonomy_term--certification_statuses",
                            "id": "st-cert",
                            "attributes": {"name": "Certified"},
                        },
                        {
                            "type": "node--testing_standard",
                            "id": "std-vvsg10",
                            "attributes": {"title": "VVSG 1.0"},
                        },
                    ],
                    "links": {
                        "next": {
                            "href": (
                                "https://www.eac.gov/jsonapi/node/voting_system?"
                                "include=field_manufacturer,field_testing_lab,"
                                "field_certification_status,field_testing_standard&page[offset]=1"
                            )
                        }
                    },
                },
            )
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "type": "node--voting_system",
                        "id": "vs-2",
                        "attributes": {
                            "drupal_internal__nid": 1002,
                            "title": "Verity Voting 2.7",
                            "field_version": "2.7",
                            "field_certification_date": "2023-02-14T00:00:00-05:00",
                            "status": True,
                            "created": "2022-05-01T12:00:00+00:00",
                            "changed": "2024-03-01T12:00:00+00:00",
                            "path": {"alias": "/voting-equipment/verity-27"},
                        },
                        "relationships": {
                            "field_manufacturer": {
                                "data": {"type": "node--manufacturer", "id": "mfr-hart"}
                            },
                            "field_testing_lab": {
                                "data": {"type": "node--voting_system_test_lab", "id": "lab-sli"}
                            },
                            "field_certification_status": {
                                "data": {
                                    "type": "taxonomy_term--certification_statuses",
                                    "id": "st-cert",
                                }
                            },
                            "field_testing_standard": {
                                "data": {"type": "node--testing_standard", "id": "std-vvsg20"}
                            },
                        },
                    }
                ],
                "included": [
                    {
                        "type": "node--manufacturer",
                        "id": "mfr-hart",
                        "attributes": {"title": "Hart InterCivic"},
                    },
                    {
                        "type": "node--voting_system_test_lab",
                        "id": "lab-sli",
                        "attributes": {"title": "SLI Compliance"},
                    },
                    {
                        "type": "node--testing_standard",
                        "id": "std-vvsg20",
                        "attributes": {"title": "VVSG 2.0"},
                    },
                ],
                "links": {},
            },
        )

    if path == "/jsonapi/node/voting_system_test_lab":
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "type": "node--voting_system_test_lab",
                        "id": "lab-sli",
                        "attributes": {
                            "drupal_internal__nid": 2001,
                            "title": "SLI Compliance",
                            "field_address": {
                                "value": "<p>4720 Independence St.<br/>Suite &amp; Floor 2</p>\r\n",
                                "processed": "<p>4720 Independence St.<br/>Suite &amp; Floor 2</p>",
                            },
                            "field_city": {
                                "value": "<p>Wheat Ridge</p>",
                                "processed": "<p>Wheat Ridge</p>",
                            },
                            "field_zip_code_str": "80033",
                            "field_phone": "303-575-6881",
                            "field_company_url": {"uri": "https://slicompliance.com/"},
                            "field_test_lab_contact": "Jane Doe Personal Name Must Not Leak",
                            "field_job_title": "Director of Testing",
                            "status": True,
                            "created": "2019-09-23T14:57:24+00:00",
                            "changed": "2025-12-23T06:00:55+00:00",
                            "path": {"alias": "/vstl/sli"},
                        },
                        "relationships": {
                            "field_state": {
                                "data": {"type": "taxonomy_term--states", "id": "st-co"}
                            },
                            "field_status": {
                                "data": {
                                    "type": "taxonomy_term--test_lab_statuses",
                                    "id": "stat-acc",
                                }
                            },
                        },
                    }
                ],
                "included": [
                    {
                        "type": "taxonomy_term--states",
                        "id": "st-co",
                        "attributes": {"name": "Colorado"},
                    },
                    {
                        "type": "taxonomy_term--test_lab_statuses",
                        "id": "stat-acc",
                        "attributes": {"name": "Accredited"},
                    },
                ],
                "links": {},
            },
        )

    if path == "/jsonapi/node/state_funds":
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "type": "node--state_funds",
                        "id": "sf-va",
                        "attributes": {
                            "drupal_internal__nid": 3001,
                            "title": "Virginia",
                            "field__total_payment": "$10,500,000.50",
                            "field_federal_share": 8750000,
                            "field_state_share_20_percent": 1750000.50,
                            "field_total_award": 10500000.50,
                            "field__dec_financial_report": {
                                "uri": "https://www.eac.gov/files/va_dec.pdf"
                            },
                            "field_cares_funds_request_letter": {
                                "uri": "https://www.eac.gov/files/va_cares.pdf"
                            },
                            "status": True,
                            "created": "2020-07-27T00:00:00+00:00",
                            "changed": "2023-04-28T00:00:00+00:00",
                        },
                    },
                    {
                        "type": "node--state_funds",
                        "id": "sf-vi",
                        "attributes": {
                            "drupal_internal__nid": 3002,
                            "title": "Virgin Islands",
                            "field__total_payment": None,
                            "field_federal_share": None,
                            "field_state_share_20_percent": None,
                            "field_total_award": None,
                            "field__dec_financial_report": None,
                            "status": True,
                        },
                    },
                    {
                        "type": "node--state_funds",
                        "id": "sf-mp",
                        "attributes": {
                            "drupal_internal__nid": 3003,
                            "title": "Northern Marianas",
                            "field__total_payment": None,
                            "status": True,
                        },
                    },
                ],
                "links": {},
            },
        )

    if path == "/jsonapi/node/es_funds":
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "type": "node--es_funds",
                        "id": "es-al",
                        "attributes": {
                            "drupal_internal__nid": 4001,
                            "title": "Alabama",
                            "field_financial_report_fy24": {
                                "uri": "https://www.eac.gov/files/al_es_2024.pdf"
                            },
                            "field_request_letter_2023": {
                                "uri": "https://www.eac.gov/files/al_es_req_2023.pdf"
                            },
                            "status": True,
                        },
                    }
                ],
                "links": {},
            },
        )

    if path in {"/jsonapi/paragraph/eavs_data", "/jsonapi/node/jurisdiction_data"}:
        return httpx.Response(200, json={"data": [], "links": {}})

    return httpx.Response(404, json={"errors": [{"status": "404"}]})


def test_eac_jsonapi_pagination_html_strip_double_underscore_and_empty_guard(
    tmp_path: Path,
) -> None:
    assert eac_jsonapi.CONNECTOR_TIER == "A"
    assert eac_jsonapi.ENTITY_GRAIN == "election_office"
    assert eac_jsonapi.COMPANION_SUBDIR == "federal/eac_jsonapi"

    transport = httpx.MockTransport(_eac_mock_handler)
    discovered = eac_jsonapi.discover_jsonapi_collections(transport=transport)
    assert "node--voting_system" in discovered
    assert "node--voting_system_test_lab" in discovered

    results = eac_jsonapi.fetch_and_clean_eac_jsonapi(
        collections=(
            "voting_system",
            "node--testing_lab",  # alias resolves cleanly to voting_system_test_lab
            "state_funds",
            "es_funds",
            "paragraph/eavs_data",
            "node/jurisdiction_data",
        ),
        data_dir=tmp_path,
        transport=transport,
    )

    # 1. Voting systems: 2 pages paginated, national grain (no state field), relations resolved.
    vs_df, vs_pq, vs_rec = results["voting_system"]
    assert len(vs_df) == 2
    assert "State_Abbr" not in vs_df.columns
    assert vs_df["manufacturer_name"].tolist() == ["ES&S", "Hart InterCivic"]
    assert vs_df["testing_lab_name"].tolist() == ["Pro V&V", "SLI Compliance"]
    assert vs_df["certification_status"].tolist() == ["Certified", "Certified"]
    assert vs_df["testing_standard"].tolist() == ["VVSG 1.0", "VVSG 2.0"]
    assert verify_parquet_receipt(vs_pq)["row_count"] == 2
    assert vs_rec.is_file()

    # 2. VSTL testing labs: rich-text HTML stripped cleanly & personal contact omitted.
    lab_df, lab_pq, _ = results["voting_system_test_lab"]
    assert len(lab_df) == 1
    row = lab_df.iloc[0]
    assert row["office_name"] == "SLI Compliance"
    assert row["office_address"] == "4720 Independence St. Suite & Floor 2"
    assert row["office_city"] == "Wheat Ridge"
    assert row["State_Abbr"] == "CO"
    assert row["accreditation_status"] == "Accredited"
    assert row["office_phone"] == "303-575-6881"
    assert row["office_website"] == "https://slicompliance.com/"
    assert "field_test_lab_contact" not in lab_df.columns
    assert_entity_grain_pii_clean(lab_df, entity_grain="election_office")
    assert verify_parquet_receipt(lab_pq)["entity_grain"] == "election_office"

    # 3. state_funds & es_funds: double-underscore field__total_payment & territory abbrs.
    sf_df, _, _ = results["state_funds"]
    by_st = sf_df.set_index("State_Abbr")
    assert float(by_st.loc["VA", "total_payment"]) == pytest.approx(10_500_000.50)
    assert float(by_st.loc["VA", "federal_share"]) == pytest.approx(8_750_000.0)
    assert by_st.loc["VA", "dec_financial_report_url"] == "https://www.eac.gov/files/va_dec.pdf"
    assert int(by_st.loc["VA", "report_url_count"]) == 2
    assert pd.isna(by_st.loc["VI", "total_payment"])
    assert by_st.loc["VI", "state_name"] == "Virgin Islands"
    assert by_st.loc["MP", "state_name"] == "Northern Marianas"

    es_df, _, _ = results["es_funds"]
    assert len(es_df) == 1
    assert es_df.loc[0, "State_Abbr"] == "AL"
    assert int(es_df.loc[0, "report_url_count"]) == 2

    # 4. Empty 0-item collections guarded cleanly with 0-row Parquet + receipt.
    for empty_key in ("eavs_data", "jurisdiction_data"):
        edf, epq, _ = results[empty_key]
        assert edf.empty
        rec = verify_parquet_receipt(epq)
        assert rec["row_count"] == 0
        assert rec["extra_meta"]["empty_collection"] is True

    # 5. Offline cache rebuild succeeds with zero HTTP calls.
    offline_res = eac_jsonapi.fetch_and_clean_eac_jsonapi(
        collections=("voting_system", "testing_lab"),
        data_dir=tmp_path,
        transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        offline=True,
    )
    assert len(offline_res["voting_system"][0]) == 2
    assert len(offline_res["voting_system_test_lab"][0]) == 1

    # 6. Pagination cycle & soft-200 WAF HTML fail closed.
    with pytest.raises(RuntimeError, match="pagination cycle"):
        eac_jsonapi.fetch_jsonapi_collection(
            "https://www.eac.gov/jsonapi/node/voting_system",
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={"data": [{"id": "1"}], "links": {"next": {"href": str(req.url)}}},
                )
            ),
        )
    with pytest.raises(ValueError, match="HTML/WAF"):
        eac_jsonapi.fetch_jsonapi_collection(
            "https://www.eac.gov/jsonapi/node/voting_system",
            transport=httpx.MockTransport(
                lambda _: httpx.Response(200, text="<!DOCTYPE html><html>Access Denied</html>")
            ),
        )

    # 7. Fallback to node/testing_lab if node/voting_system_test_lab returns 404.
    def _fallback_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/jsonapi/node/voting_system_test_lab":
            return httpx.Response(404)
        if req.url.path == "/jsonapi/node/testing_lab":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "type": "node--testing_lab",
                            "id": "lab-fb",
                            "attributes": {
                                "title": "Fallback VSTL",
                                "address": {"value": "<p>123 Main St</p>"},
                                "city": {"value": "Austin"},
                            },
                        }
                    ]
                },
            )
        return httpx.Response(404)

    fb_res = eac_jsonapi.fetch_and_clean_eac_jsonapi(
        collections=("testing_lab",),
        data_dir=tmp_path / "fb",
        transport=httpx.MockTransport(_fallback_handler),
    )
    assert fb_res["voting_system_test_lab"][0].loc[0, "office_address"] == "123 Main St"
    assert fb_res["voting_system_test_lab"][0].loc[0, "office_city"] == "Austin"


# ---------------------------------------------------------------------------
# 2. FVAP eVAG namespaced XML tests
# ---------------------------------------------------------------------------


_VA_OFFICES_XML = b"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<VotingAssistanceGuide xmlns="https://www.fvap.gov/xml-api/v2/evag-schema.xsd">
    <ElectionOffices>
        <ElectionOffice locationType="County">
            <Address>
                <StreetAddress>P.O. Box 451</StreetAddress>
                <City>Yorktown</City>
                <State>Virginia</State>
                <ZipCode>23690-0451</ZipCode>
            </Address>
            <Email isPrimaryAddress="true">
                <EmailAddress>registrar@yorkcounty.gov</EmailAddress>
            </Email>
            <PhoneNumber isFax="false">
                <Number>(757) 890-3440</Number>
            </PhoneNumber>
            <PhoneNumber isFax="true">
                <Number>(757) 890-3449</Number>
            </PhoneNumber>
            <Jurisdiction>York</Jurisdiction>
        </ElectionOffice>
        <ElectionOffice locationType="County">
            <Address>
                <StreetAddress>5322 George Washington Mem Hwy</StreetAddress>
                <City>Yorktown</City>
                <State>Virginia</State>
                <ZipCode>23692-2761</ZipCode>
            </Address>
            <Email isPrimaryAddress="true">
                <EmailAddress>registrar@yorkcounty.gov</EmailAddress>
            </Email>
            <PhoneNumber isFax="false">
                <Number>(757) 890-3440</Number>
            </PhoneNumber>
            <PhoneNumber isFax="true">
                <Number>(757) 890-3449</Number>
            </PhoneNumber>
            <Jurisdiction>York</Jurisdiction>
        </ElectionOffice>
        <ElectionOffice locationType="County">
            <Address>
                <StreetAddress>P.O. Box 97</StreetAddress>
                <City>Accomac</City>
                <State>Virginia</State>
                <ZipCode>23301-0097</ZipCode>
            </Address>
            <Email isPrimaryAddress="true">
                <EmailAddress>govote@co.accomack.va.us</EmailAddress>
            </Email>
            <PhoneNumber isFax="false">
                <Number>(757) 787-2935</Number>
            </PhoneNumber>
            <Website>https://www.co.accomack.va.us/</Website>
            <Jurisdiction>Accomack</Jurisdiction>
        </ElectionOffice>
    </ElectionOffices>
</VotingAssistanceGuide>
"""

_VA_RULES_XML = b"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<VotingAssistanceGuide xmlns="https://www.fvap.gov/xml-api/v2/evag-schema.xsd">
    <BallotRules>
        <Ballot type="Federal Post Card Application">
            <Instructions>Submit by mail, email, or fax.&#13;
No witness signature required.</Instructions>
            <Label>Introduction</Label>
        </Ballot>
        <Ballot type="Federal Writein Absentee Ballot">
            <Instructions>The FWAB must be mailed.</Instructions>
            <Label>How to submit</Label>
        </Ballot>
    </BallotRules>
</VotingAssistanceGuide>
"""

_DC_OFFICES_XML = b"""<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<VotingAssistanceGuide xmlns="https://www.fvap.gov/xml-api/v2/evag-schema.xsd">
    <ElectionOffices>
        <ElectionOffice locationType="All">
            <Address>
                <StreetAddress>1015 Half Street SE, Suite 750</StreetAddress>
                <City>Washington</City>
                <State>District of Columbia</State>
                <ZipCode>20003</ZipCode>
            </Address>
            <Email isPrimaryAddress="true">
                <EmailAddress>uocava@dcboe.org</EmailAddress>
            </Email>
            <PhoneNumber isFax="false">
                <Number>202-727-2525</Number>
            </PhoneNumber>
            <Jurisdiction>All</Jurisdiction>
        </ElectionOffice>
    </ElectionOffices>
</VotingAssistanceGuide>
"""


def test_fvap_xml_slugs_namespace_york_duplicates_and_pii_guard(tmp_path: Path) -> None:
    assert fvap_xml.CONNECTOR_TIER == "A"
    assert fvap_xml.ENTITY_GRAIN == "election_office"
    assert fvap_xml.COMPANION_SUBDIR == "federal/fvap_evag"
    assert len(fvap_xml.STATE_ABBR_TO_FVAP_NAME) == 56
    assert set(fvap_xml.ALL_56_STATE_ABBRS) == EAVS_STATE_ABBRS

    # Exact lowercase %20-encoded state slugs (no 2-letter / hyphenated slugs).
    assert fvap_xml.fvap_state_slug("DC") == "district%20of%20columbia"
    assert fvap_xml.fvap_state_slug("NY") == "new%20york"
    assert fvap_xml.fvap_state_slug("PR") == "puerto%20rico"
    assert fvap_xml.fvap_state_slug("VI") == "virgin%20islands"
    assert fvap_xml.fvap_state_slug("MP") == "northern%20mariana%20islands"
    assert (
        fvap_xml.build_fvap_url("DC", "election-offices.xml")
        == "https://www.fvap.gov/xml-api/district%20of%20columbia/election-offices.xml"
    )
    with pytest.raises(ValueError, match="Unsupported FVAP endpoint"):
        fvap_xml.build_fvap_url("VA", "deadline-dates.xml")  # type: ignore[arg-type]

    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        seen_urls.append(url)
        assert "deadline-dates.xml" not in url
        if "/virginia/election-offices.xml" in url:
            return httpx.Response(200, content=_VA_OFFICES_XML)
        if "/virginia/ballot-rules.xml" in url:
            return httpx.Response(200, content=_VA_RULES_XML)
        if "/district%20of%20columbia/election-offices.xml" in url:
            return httpx.Response(200, content=_DC_OFFICES_XML)
        if "/district%20of%20columbia/ballot-rules.xml" in url:
            return httpx.Response(200, content=_VA_RULES_XML)
        # Simulate live U.S. Virgin Islands fallback if primary returns 404.
        if "/virgin%20islands/" in url:
            return httpx.Response(404)
        if "/u.s.%20virgin%20islands/election-offices.xml" in url:
            return httpx.Response(200, content=_DC_OFFICES_XML)
        if "/u.s.%20virgin%20islands/ballot-rules.xml" in url:
            return httpx.Response(200, content=_VA_RULES_XML)
        # Simulate live MP HTTP 404 (not in UOCAVA 55-state feed).
        if "/northern%20mariana%20islands/" in url:
            return httpx.Response(404)
        return httpx.Response(404)

    res = fvap_xml.fetch_and_clean_fvap_evag(
        states=("VA", "DC", "VI", "MP"),
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
    )
    off_df, off_pq, off_rec = res["election_offices"]
    rule_df, rule_pq, rule_rec = res["ballot_rules"]

    # Both VA York entries preserved with strictly unique composite key!
    va_rows = off_df[off_df["State_Abbr"] == "VA"]
    assert len(va_rows) == 3
    york_rows = va_rows[va_rows["jurisdiction_name"] == "York"]
    assert len(york_rows) == 2
    assert set(york_rows["office_street_address"].tolist()) == {
        "P.O. Box 451",
        "5322 George Washington Mem Hwy",
    }
    key_cols = ["State_Abbr", "jurisdiction_name", "office_name", "office_type"]
    assert not off_df.duplicated(subset=key_cols).any()

    # Contact columns strictly prefixed & pass election_office PII guard!
    for col in (
        "office_name",
        "office_address",
        "office_street_address",
        "office_phone",
        "office_email",
        "office_fax",
        "office_website",
    ):
        assert col in off_df.columns
    assert_entity_grain_pii_clean(off_df, entity_grain="election_office")
    assert_entity_grain_pii_clean(rule_df, entity_grain="election_office")

    accomack = va_rows[va_rows["jurisdiction_name"] == "Accomack"].iloc[0]
    assert accomack["office_email"] == "govote@co.accomack.va.us"
    assert accomack["office_phone"] == "(757) 787-2935"
    assert accomack["office_website"] == "https://www.co.accomack.va.us/"

    # MP gracefully skipped on 404, recorded in receipt extra_meta; DC & VI succeeded!
    off_receipt = verify_parquet_receipt(off_pq)
    assert off_receipt["row_count"] == 5  # 3 VA + 1 DC + 1 VI
    assert off_receipt["extra_meta"]["skipped_states"] == ["MP"]
    assert off_receipt["extra_meta"]["covered_states"] == ["DC", "VA", "VI"]
    assert off_rec.is_file() and rule_rec.is_file()

    # Ballot rules parsed cleanly with \r\n normalized.
    assert len(rule_df) == 6  # 2 rules x 3 covered states
    assert "\r" not in rule_df.loc[0, "instructions"]
    assert verify_parquet_receipt(rule_pq)["row_count"] == 6

    # Offline rebuild uses cached XML with zero HTTP requests.
    seen_urls.clear()
    off_res = fvap_xml.fetch_and_clean_fvap_evag(
        states=("VA", "DC", "VI", "MP"),
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        offline=True,
    )
    assert seen_urls == []
    assert len(off_res["election_offices"][0]) == 5

    # Non-optional state HTTP 404 fails closed!
    with pytest.raises(httpx.HTTPStatusError):
        fvap_xml.fetch_and_clean_fvap_evag(
            states=("NY",),
            data_dir=tmp_path / "fail404",
            transport=httpx.MockTransport(lambda _: httpx.Response(404)),
        )


# ---------------------------------------------------------------------------
# 3. Federal Register API tests
# ---------------------------------------------------------------------------


def test_fedreg_explicit_cfr_citation_fields_and_pagination(tmp_path: Path) -> None:
    assert fedreg.CONNECTOR_TIER == "A"
    assert fedreg.ENTITY_GRAIN == "voter_aggregate"
    assert fedreg.COMPANION_SUBDIR == "federal/fedreg"

    # Must fail closed if cfr_references or citation are omitted from fields[].
    with pytest.raises(ValueError, match="cfr_references"):
        fedreg.build_fedreg_query_url(
            fedreg.FEDREG_QUERIES["eac"],
            fields=("document_number", "title", "citation"),
        )
    with pytest.raises(ValueError, match="citation"):
        fedreg.build_fedreg_query_url(
            fedreg.FEDREG_QUERIES["eac"],
            fields=("document_number", "title", "cfr_references"),
        )

    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        fields = request.url.params.get_list("fields[]")
        assert "cfr_references" in fields
        assert "citation" in fields
        assert "document_number" in fields
        agencies = request.url.params.get_list("conditions[agencies][]")
        page = request.url.params.get("page", "1")

        if "election-assistance-commission" in agencies:
            if page == "1":
                next_url = (
                    "https://www.federalregister.gov/api/v1/documents.json?"
                    "conditions%5Bagencies%5D%5B%5D=election-assistance-commission&"
                    "fields%5B%5D=document_number&fields%5B%5D=title&fields%5B%5D=type&"
                    "fields%5B%5D=publication_date&fields%5B%5D=agencies&"
                    "fields%5B%5D=abstract&fields%5B%5D=html_url&fields%5B%5D=pdf_url&"
                    "fields%5B%5D=docket_ids&fields%5B%5D=cfr_references&"
                    "fields%5B%5D=citation&page=2&search_after_cursor=abc123"
                )
                return httpx.Response(
                    200,
                    json={
                        "count": 2,
                        "total_pages": 2,
                        "next_page_url": next_url,
                        "results": [
                            {
                                "document_number": "2024-29685",
                                "citation": "89 FR 101837",
                                "title": "Adoption of Uniform Administrative Requirements",
                                "type": "Rule",
                                "publication_date": "2024-12-17",
                                "agencies": [
                                    {
                                        "slug": "election-assistance-commission",
                                        "name": "Election Assistance Commission",
                                    }
                                ],
                                "abstract": "Final rule adopting OMB uniform guidance.",
                                "html_url": "https://www.federalregister.gov/d/2024-29685",
                                "pdf_url": "https://www.govinfo.gov/FR-2024-12-17.pdf",
                                "docket_ids": ["EAC-2024-0001"],
                                "cfr_references": [{"title": 2, "part": "5801", "chapter": None}],
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "count": 2,
                    "total_pages": 2,
                    "next_page_url": None,
                    "results": [
                        {
                            "document_number": "2026-24574",
                            "citation": "91 FR 55123",
                            "title": "Sunshine Act Meetings; Correction",
                            "type": "Notice",
                            "publication_date": "2026-12-03",
                            "agencies": [
                                {
                                    "slug": "election-assistance-commission",
                                    "name": "Election Assistance Commission",
                                }
                            ],
                            "abstract": "TGDC annual meeting notice.",
                            "html_url": "https://www.federalregister.gov/d/2026-24574",
                            "pdf_url": "https://www.govinfo.gov/FR-2026-12-03.pdf",
                            "docket_ids": [],
                            "cfr_references": [],
                        }
                    ],
                },
            )

        if "census-bureau" in agencies:
            assert request.url.params.get("conditions[term]") == '"Voting Rights Act" "Section 203"'
            return httpx.Response(
                200,
                json={
                    "count": 1,
                    "total_pages": 1,
                    "next_page_url": None,
                    "results": [
                        {
                            "document_number": "2021-26547",
                            "citation": "86 FR 69611",
                            "title": (
                                "Voting Rights Act Amendments of 2006, "
                                "Determinations Under Section 203"
                            ),
                            "type": "Notice",
                            "publication_date": "2021-12-08",
                            "agencies": [
                                {"slug": "commerce-department", "name": "Commerce Department"},
                                {"slug": "census-bureau", "name": "Census Bureau"},
                            ],
                            "abstract": "Section 203 language minority determinations.",
                            "html_url": "https://www.federalregister.gov/d/2021-26547",
                            "pdf_url": "https://www.govinfo.gov/FR-2021-12-08.pdf",
                            "docket_ids": [],
                            "cfr_references": [],
                        }
                    ],
                },
            )

        return httpx.Response(404)

    df, pq_path, rec_path = fedreg.fetch_and_clean_fedreg(
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
    )
    assert len(seen_requests) == 3  # 2 EAC pages + 1 Census Section 203 page
    assert len(df) == 3
    assert df["publication_year"].dtype == pd.ArrowDtype(pa.int64())

    by_doc = df.set_index("document_number")
    assert by_doc.loc["2024-29685", "citation"] == "89 FR 101837"
    assert by_doc.loc["2024-29685", "cfr_references"] == "2 CFR Part 5801"
    assert by_doc.loc["2024-29685", "docket_ids"] == "EAC-2024-0001"
    assert by_doc.loc["2024-29685", "publication_year"] == 2024
    assert by_doc.loc["2026-24574", "citation"] == "91 FR 55123"
    assert pd.isna(by_doc.loc["2026-24574", "cfr_references"])
    assert by_doc.loc["2021-26547", "query_tag"] == "census_vra_section_203"
    assert by_doc.loc["2021-26547", "citation"] == "86 FR 69611"
    assert by_doc.loc["2021-26547", "agency_slugs"] == "census-bureau; commerce-department"

    # Receipt, Tier A paths, voter_aggregate PII check, and offline rebuild.
    cpaths = paths_for(tmp_path, tier="A", subdir="federal/fedreg")
    assert pq_path == cpaths.external_dir / "fedreg_documents.parquet"
    assert rec_path.is_file()
    receipt = verify_parquet_receipt(pq_path)
    assert receipt["row_count"] == 3
    assert receipt["extra_meta"]["query_counts"] == {"eac": 2, "census_vra_section_203": 1}
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")

    seen_requests.clear()
    df_off, _, _ = fedreg.fetch_and_clean_fedreg(
        data_dir=tmp_path,
        transport=httpx.MockTransport(handler),
        offline=True,
    )
    assert seen_requests == []
    assert len(df_off) == 3

    # Cycle detection & soft-200 WAF HTML fail closed.
    with pytest.raises(RuntimeError, match="pagination cycle"):
        fedreg.fetch_fedreg_query(
            fedreg.FEDREG_QUERIES["eac"],
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={
                        "count": 10,
                        "results": [{"document_number": "1"}],
                        "next_page_url": str(req.url),
                    },
                )
            ),
        )
    with pytest.raises(ValueError, match="HTML/WAF"):
        fedreg.fetch_fedreg_query(
            fedreg.FEDREG_QUERIES["eac"],
            transport=httpx.MockTransport(
                lambda _: httpx.Response(200, text="<!DOCTYPE html><html>Just a moment...</html>")
            ),
        )


def test_federal_modules_cli_help_zero_warnings() -> None:
    for mod in (
        "companions.federal.eac_jsonapi",
        "companions.federal.fvap_xml",
        "companions.federal.fedreg",
    ):
        res = subprocess.run(
            [sys.executable, "-W", "error", "-m", mod, "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"{mod} --help failed: {res.stderr}"
        assert res.stderr == ""
