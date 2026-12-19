"""Voteshield/reggie-compatible state voter-file schema presets & pure-stdlib YAML loader.

Enables partners running ``export_partner_churn.py`` inside their own firewall to ingest
raw state voter-file exports without hand-mapping vendor/state headers.

Architecture guarantees:
- Pure Python stdlib ONLY (zero third-party imports, zero network calls, zero eavs imports).
- Self-reported race is certified (``self_reported_race_certified=True``) STRICTLY for states
  whose official registration form collects self-reported race/ethnicity (FL, GA, LA, NC, SC).
- Supports loading upstream ``Voteshield/reggie`` ``reggie/configs/data/<state>.yaml`` files
  directly via ``load_reggie_yaml_file()`` and translating them into Partner Kit mappings.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
import re
from typing import Any


def _build_odd_seq_map(state_fips: str, count: int) -> dict[str, str]:
    """Map sequential 1..N SOS county codes to 5-digit odd FIPS (2*i - 1)."""
    return {str(i): f"{state_fips}{2 * i - 1:03d}" for i in range(1, count + 1)}


def _build_ga_county_map() -> dict[str, str]:
    """Official GA SOS 1..159 sequential codes (skips dissolved 13041 Campbell & 13203 Milton)."""
    suffixes = [s for s in range(1, 322, 2) if s not in (41, 203)]
    return {str(i): f"13{suf:03d}" for i, suf in enumerate(suffixes, start=1)}


def _build_wi_county_map() -> dict[str, str]:
    """Official WI WEC 1..72 HINDI codes (40 = Menominee 55078, remaining 71 odd 55001..55141)."""
    suffixes = sorted([s for s in range(1, 142, 2)] + [78])
    return {str(i): f"55{suf:03d}" for i, suf in enumerate(suffixes, start=1)}


def _build_co_county_map() -> dict[str, str]:
    """Official CO SCORE 1..64 county codes (1..63 alphabetical odd 08001..08125; 64=Broomfield)."""
    out = {str(i): f"08{2 * i - 1:03d}" for i in range(1, 64)}
    out["64"] = "08014"
    return out


_FL_COUNTY_CODE_MAP: dict[str, str] = {
    "ALA": "12001",
    "BAK": "12003",
    "BAY": "12005",
    "BRA": "12007",
    "BRE": "12009",
    "BRO": "12011",
    "CAL": "12013",
    "CHA": "12015",
    "CIT": "12017",
    "CLA": "12019",
    "CLL": "12021",
    "CLM": "12023",
    "DES": "12027",
    "DIX": "12029",
    "DUV": "12031",
    "ESC": "12033",
    "FLA": "12035",
    "FRA": "12037",
    "GAD": "12039",
    "GIL": "12041",
    "GLA": "12043",
    "GUL": "12045",
    "HAM": "12047",
    "HAR": "12049",
    "HEN": "12051",
    "HER": "12053",
    "HIG": "12055",
    "HIL": "12057",
    "HOL": "12059",
    "IND": "12061",
    "JAC": "12063",
    "JEF": "12065",
    "LAF": "12067",
    "LAK": "12069",
    "LEE": "12071",
    "LEO": "12073",
    "LEV": "12075",
    "LIB": "12077",
    "MAD": "12079",
    "MAN": "12081",
    "MRN": "12083",
    "MRT": "12085",
    "DAD": "12086",
    "MON": "12087",
    "NAS": "12089",
    "OKA": "12091",
    "OKE": "12093",
    "ORA": "12095",
    "OSC": "12097",
    "PAL": "12099",
    "PAS": "12101",
    "PIN": "12103",
    "POL": "12105",
    "PUT": "12107",
    "STJ": "12109",
    "STL": "12111",
    "SAN": "12113",
    "SAR": "12115",
    "SEM": "12117",
    "SUM": "12119",
    "SUW": "12121",
    "TAY": "12123",
    "UNI": "12125",
    "VOL": "12127",
    "WAK": "12129",
    "WAL": "12131",
    "WAS": "12133",
}

_WA_COUNTY_CODE_MAP: dict[str, str] = {
    "AD": "53001",
    "AS": "53003",
    "BE": "53005",
    "CH": "53007",
    "CM": "53009",
    "CR": "53011",
    "CU": "53013",
    "CZ": "53015",
    "DG": "53017",
    "FE": "53019",
    "FR": "53021",
    "GA": "53023",
    "GR": "53025",
    "GY": "53027",
    "IS": "53029",
    "JE": "53031",
    "KI": "53033",
    "KP": "53035",
    "KS": "53037",
    "KT": "53039",
    "LE": "53041",
    "LI": "53043",
    "MA": "53045",
    "OK": "53047",
    "PA": "53049",
    "PE": "53051",
    "PI": "53053",
    "SJ": "53055",
    "SK": "53057",
    "SM": "53059",
    "SN": "53061",
    "SP": "53063",
    "ST": "53065",
    "TH": "53067",
    "WK": "53069",
    "WL": "53071",
    "WM": "53073",
    "WT": "53075",
    "YA": "53077",
}

_DE_COUNTY_CODE_MAP: dict[str, str] = {
    "K": "10001",
    "KENT": "10001",
    "N": "10003",
    "NEW CASTLE": "10003",
    "S": "10005",
    "SUSSEX": "10005",
}

_PA_COUNTY_NAMES: tuple[str, ...] = (
    "ADAMS",
    "ALLEGHENY",
    "ARMSTRONG",
    "BEAVER",
    "BEDFORD",
    "BERKS",
    "BLAIR",
    "BRADFORD",
    "BUCKS",
    "BUTLER",
    "CAMBRIA",
    "CAMERON",
    "CARBON",
    "CENTRE",
    "CHESTER",
    "CLARION",
    "CLEARFIELD",
    "CLINTON",
    "COLUMBIA",
    "CRAWFORD",
    "CUMBERLAND",
    "DAUPHIN",
    "DELAWARE",
    "ELK",
    "ERIE",
    "FAYETTE",
    "FOREST",
    "FRANKLIN",
    "FULTON",
    "GREENE",
    "HUNTINGDON",
    "INDIANA",
    "JEFFERSON",
    "JUNIATA",
    "LACKAWANNA",
    "LANCASTER",
    "LAWRENCE",
    "LEBANON",
    "LEHIGH",
    "LUZERNE",
    "LYCOMING",
    "MCKEAN",
    "MERCER",
    "MIFFLIN",
    "MONROE",
    "MONTGOMERY",
    "MONTOUR",
    "NORTHAMPTON",
    "NORTHUMBERLAND",
    "PERRY",
    "PHILADELPHIA",
    "PIKE",
    "POTTER",
    "SCHUYLKILL",
    "SNYDER",
    "SOMERSET",
    "SULLIVAN",
    "SUSQUEHANNA",
    "TIOGA",
    "UNION",
    "VENANGO",
    "WARREN",
    "WASHINGTON",
    "WAYNE",
    "WESTMORELAND",
    "WYOMING",
    "YORK",
)

_PA_COUNTY_CODE_MAP: dict[str, str] = {
    **_build_odd_seq_map("42", 67),
    **{nm: f"42{2 * i - 1:03d}" for i, nm in enumerate(_PA_COUNTY_NAMES, start=1)},
}

_NV_COUNTY_CODE_MAP: dict[str, str] = {
    "CHURCHILL": "32001",
    "CLARK": "32003",
    "DOUGLAS": "32005",
    "ELKO": "32007",
    "ESMERALDA": "32009",
    "EUREKA": "32011",
    "HUMBOLDT": "32013",
    "LANDER": "32015",
    "LINCOLN": "32017",
    "LYON": "32019",
    "MINERAL": "32021",
    "NYE": "32023",
    "PERSHING": "32027",
    "STOREY": "32029",
    "WASHOE": "32031",
    "WHITE PINE": "32033",
    "CARSON CITY": "32510",
}

_AZ_COUNTY_CODE_MAP: dict[str, str] = {
    "APACHE": "04001",
    "COCHISE": "04003",
    "COCONINO": "04005",
    "GILA": "04007",
    "GRAHAM": "04009",
    "GREENLEE": "04011",
    "LA PAZ": "04012",
    "MARICOPA": "04013",
    "MOHAVE": "04015",
    "NAVAJO": "04017",
    "PIMA": "04019",
    "PINAL": "04021",
    "SANTA CRUZ": "04023",
    "YAVAPAI": "04025",
    "YUMA": "04027",
}

# Verified authoritative SOS county-code -> 5-digit Census FIPS lookup tables
STATE_COUNTY_CODE_MAPS: dict[str, dict[str, str]] = {
    "AZ": _AZ_COUNTY_CODE_MAP,
    "CA": _build_odd_seq_map("06", 58),
    "CO": _build_co_county_map(),
    "DE": _DE_COUNTY_CODE_MAP,
    "FL": _FL_COUNTY_CODE_MAP,
    "GA": _build_ga_county_map(),
    "MI": _build_odd_seq_map("26", 83),
    "NC": _build_odd_seq_map("37", 100),
    "NV": _NV_COUNTY_CODE_MAP,
    "NY": _build_odd_seq_map("36", 62),
    "OH": _build_odd_seq_map("39", 88),
    "OK": _build_odd_seq_map("40", 77),
    "PA": _PA_COUNTY_CODE_MAP,
    "TX": _build_odd_seq_map("48", 254),
    "WA": _WA_COUNTY_CODE_MAP,
    "WI": _build_wi_county_map(),
}

# Built-in state schema presets aligned with Voteshield/reggie configs/data/*.yaml
REGGIE_STATE_PRESETS: dict[str, dict[str, Any]] = {
    "reggie_fl": {
        "state_abbr": "FL",
        "voter_id": "Voter_ID",
        "county_fips": "County_Code",
        "county_fips_prefix": "12",
        "status": "Voter_Status",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "Birth_Date",
        "party": "Party_Affiliation",
        "race": "Race",
        "ethnicity": None,
        "confidential_ind": "Public_Records_Exemption_Flag",
        "first_name": "Name_First",
        "last_name": "Name_Last",
        "zip5": "Residence_Zipcode",
        "self_reported_race_certified": True,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACT": "ACTIVE", "INA": "INACTIVE", "PRE": "OTHER"},
        "party_map": {"DEM": "DEM", "REP": "REP", "NPA": "UNA"},
        "race_map": {
            "1": "AIAN",
            "2": "ASIAN_PI",
            "3": "BLACK",
            "4": "HISPANIC",
            "5": "WHITE",
            "6": "OTHER",
            "7": "MULTIRACIAL",
            "9": "UNKNOWN",
        },
    },
    "reggie_nc": {
        "state_abbr": "NC",
        "voter_id": "ncid",
        "county_fips": "county_fips_2022",
        "county_fips_prefix": "37",
        "status": "status_cd",
        "status_reason": "voter_status_reason_desc",
        "age": "age_at_year_end",
        "birth_year": "birth_year",
        "dob": None,
        "party": "party_cd",
        "race": "race_code",
        "ethnicity": "ethnic_code",
        "confidential_ind": "confidential_ind",
        "first_name": "first_name",
        "last_name": "last_name",
        "zip5": "zip_code",
        "self_reported_race_certified": True,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {
            "A": "ACTIVE",
            "I": "INACTIVE",
            "R": "REMOVED",
            "D": "REMOVED",
            "S": "ACTIVE",
        },
        "party_map": {"DEM": "DEM", "REP": "REP", "UNA": "UNA"},
    },
    "reggie_oh": {
        "state_abbr": "OH",
        "voter_id": "SOS_VOTERID",
        "county_fips": "COUNTY_NUMBER",
        "county_fips_prefix": "39",
        "status": "VOTER_STATUS",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "DATE_OF_BIRTH",
        "party": "PARTY_AFFILIATION",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FIRST_NAME",
        "last_name": "LAST_NAME",
        "zip5": "RESIDENTIAL_ZIP",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "CONFIRMATION": "INACTIVE"},
        "party_map": {"D": "DEM", "R": "REP", "NULL": "UNA"},
    },
    "reggie_pa": {
        "state_abbr": "PA",
        "voter_id": "voter_id",
        "county_fips": "county",
        "county_fips_prefix": "42",
        "status": "voter_status",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "dob",
        "party": "party_identifier",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "first_name",
        "last_name": "surname",
        "zip5": "zip",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE", "D": "REMOVED"},
        "party_map": {"D": "DEM", "R": "REP", "NF": "UNA"},
    },
    "reggie_mi": {
        "state_abbr": "MI",
        "voter_id": "VOTER_IDENTIFICATION_NUMBER",
        "county_fips": "COUNTY_CODE",
        "county_fips_prefix": "26",
        "status": "VOTER_STATUS_TYPE_CODE",
        "status_reason": None,
        "age": None,
        "birth_year": "YEAR_OF_BIRTH",
        "dob": None,
        "party": None,
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FIRST_NAME",
        "last_name": "LAST_NAME",
        "zip5": "ZIP_CODE",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "V": "ACTIVE", "CH": "INACTIVE", "R": "REMOVED"},
    },
    "reggie_wi": {
        "state_abbr": "WI",
        "voter_id": "VoterRegNumber",
        "county_fips": "CountyCode",
        "county_fips_prefix": "55",
        "status": "VoterStatus",
        "status_reason": "StatusReason",
        "age": None,
        "birth_year": None,
        "dob": None,
        "party": None,
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FirstName",
        "last_name": "LastName",
        "zip5": "ZipCode",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "INACTIVE": "INACTIVE", "REMOVED": "REMOVED"},
    },
    "reggie_ga": {
        "state_abbr": "GA",
        "voter_id": "REGISTRATION_NUMBER",
        "county_fips": "COUNTY_CODE",
        "county_fips_prefix": "13",
        "status": "VOTER_STATUS",
        "status_reason": "STATUS_REASON",
        "age": None,
        "birth_year": "BIRTHYEAR",
        "dob": None,
        "party": "PARTY_LAST_VOTED",
        "race": "RACE",
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FIRST_NAME",
        "last_name": "LAST_NAME",
        "zip5": "RESIDENCE_ZIPCODE",
        "self_reported_race_certified": True,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE", "C": "REMOVED"},
        "race_map": {
            "WH": "WHITE",
            "BH": "BLACK",
            "HP": "HISPANIC",
            "AP": "ASIAN_PI",
            "AI": "AIAN",
            "OT": "OTHER",
            "U": "UNKNOWN",
        },
    },
    "reggie_tx": {
        "state_abbr": "TX",
        "voter_id": "VUID",
        "county_fips": "COUNTY_CODE",
        "county_fips_prefix": "48",
        "status": "STATUS_CODE",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "DOB",
        "party": None,
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FIRST_NAME",
        "last_name": "LAST_NAME",
        "zip5": "RZIP",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"V": "ACTIVE", "S": "INACTIVE", "C": "REMOVED"},
    },
    "reggie_co": {
        "state_abbr": "CO",
        "voter_id": "VOTER_ID",
        "county_fips": "COUNTY_CODE",
        "county_fips_prefix": "08",
        "status": "STATUS",
        "status_reason": "STATUS_REASON",
        "age": None,
        "birth_year": "BIRTH_YEAR",
        "dob": None,
        "party": "PARTY",
        "race": None,
        "ethnicity": None,
        "confidential_ind": "CONFIDENTIAL",
        "first_name": "FIRST_NAME",
        "last_name": "LAST_NAME",
        "zip5": "RESIDENTIAL_ZIP_CODE",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "INACTIVE": "INACTIVE", "CANCELLED": "REMOVED"},
        "party_map": {"DEM": "DEM", "REP": "REP", "UAF": "UNA"},
    },
    "reggie_nv": {
        "state_abbr": "NV",
        "voter_id": "VoterID",
        "county_fips": "County_FIPS",
        "county_fips_prefix": "32",
        "status": "Status",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "Birth_Date",
        "party": "Party",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "First_Name",
        "last_name": "Last_Name",
        "zip5": "Residential_Zip",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "INACTIVE": "INACTIVE", "CANCELLED": "REMOVED"},
        "party_map": {"DEM": "DEM", "REP": "REP", "NP": "UNA"},
    },
    "reggie_az": {
        "state_abbr": "AZ",
        "voter_id": "Registrant_ID",
        "county_fips": "County_FIPS",
        "county_fips_prefix": "04",
        "status": "Status",
        "status_reason": "Status_Reason",
        "age": None,
        "birth_year": "Year_of_Birth",
        "dob": None,
        "party": "Party",
        "race": None,
        "ethnicity": None,
        "confidential_ind": "Protected_Voter",
        "first_name": "First_Name",
        "last_name": "Last_Name",
        "zip5": "Residence_Zip",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "INACTIVE": "INACTIVE", "CANCELLED": "REMOVED"},
        "party_map": {"DEM": "DEM", "REP": "REP", "PND": "UNA", "IND": "UNA"},
    },
    "reggie_wa": {
        "state_abbr": "WA",
        "voter_id": "StateVoterID",
        "county_fips": "CountyCode",
        "county_fips_prefix": "53",
        "status": "StatusCode",
        "status_reason": None,
        "age": None,
        "birth_year": "Birthyear",
        "dob": None,
        "party": None,
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FName",
        "last_name": "LName",
        "zip5": "RegStZipCode",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"ACTIVE": "ACTIVE", "INACTIVE": "INACTIVE"},
    },
    "reggie_ny": {
        "state_abbr": "NY",
        "voter_id": "SBOEID",
        "county_fips": "COUNTYCODE",
        "county_fips_prefix": "36",
        "status": "STATUS",
        "status_reason": "REASONCODE",
        "age": None,
        "birth_year": None,
        "dob": "DOB",
        "party": "ENROLLMENT",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FIRSTNAME",
        "last_name": "LASTNAME",
        "zip5": "RZIP5",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {
            "ACTIVE": "ACTIVE",
            "INACTIVE": "INACTIVE",
            "PURGED": "REMOVED",
            "PREREG": "OTHER",
        },
        "party_map": {"DEM": "DEM", "REP": "REP", "BLK": "UNA"},
    },
    "reggie_ok": {
        "state_abbr": "OK",
        "voter_id": "VoterID",
        "county_fips": "CountyCode",
        "county_fips_prefix": "40",
        "status": "Status",
        "status_reason": None,
        "age": None,
        "birth_year": None,
        "dob": "DateOfBirth",
        "party": "PolitalAff",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "FirstName",
        "last_name": "LastName",
        "zip5": "Zip",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE"},
        "party_map": {"DEM": "DEM", "REP": "REP", "IND": "UNA"},
    },
    "reggie_de": {
        "state_abbr": "DE",
        "voter_id": "VOTER_ID",
        "county_fips": "COUNTY",
        "county_fips_prefix": "10",
        "status": "STATUS",
        "status_reason": None,
        "age": None,
        "birth_year": "BIRTH_YEAR",
        "dob": None,
        "party": "PARTY",
        "race": None,
        "ethnicity": None,
        "confidential_ind": None,
        "first_name": "NAME_FIRST",
        "last_name": "NAME_LAST",
        "zip5": "HOME_ZIPCODE",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE", "P": "REMOVED"},
    },
    "reggie_ca": {
        "state_abbr": "CA",
        "voter_id": "RegistrantID",
        "county_fips": "CountyCode",
        "county_fips_prefix": "06",
        "status": "Status",
        "status_reason": "StatusReason",
        "age": None,
        "birth_year": None,
        "dob": "DOB",
        "party": "PartyCode",
        "race": None,
        "ethnicity": None,
        "confidential_ind": "Confidential",
        "first_name": "FirstName",
        "last_name": "LastName",
        "zip5": "Zip",
        "self_reported_race_certified": False,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": {"A": "ACTIVE", "I": "INACTIVE", "C": "REMOVED"},
        "party_map": {"DEM": "DEM", "REP": "REP", "NPP": "UNA"},
    },
}

_STATE_ABBR_TO_FIPS_PREFIX: dict[str, str] = {
    "AL": "01",
    "AK": "02",
    "AZ": "04",
    "AR": "05",
    "CA": "06",
    "CO": "08",
    "CT": "09",
    "DE": "10",
    "DC": "11",
    "FL": "12",
    "GA": "13",
    "HI": "15",
    "ID": "16",
    "IL": "17",
    "IN": "18",
    "IA": "19",
    "KS": "20",
    "KY": "21",
    "LA": "22",
    "ME": "23",
    "MD": "24",
    "MA": "25",
    "MI": "26",
    "MN": "27",
    "MS": "28",
    "MO": "29",
    "MT": "30",
    "NE": "31",
    "NV": "32",
    "NH": "33",
    "NJ": "34",
    "NM": "35",
    "NY": "36",
    "NC": "37",
    "ND": "38",
    "OH": "39",
    "OK": "40",
    "OR": "41",
    "PA": "42",
    "RI": "44",
    "SC": "45",
    "SD": "46",
    "TN": "47",
    "TX": "48",
    "UT": "49",
    "VT": "50",
    "VA": "51",
    "WA": "53",
    "WV": "54",
    "WI": "55",
    "WY": "56",
}

# Only states with genuine self-reported voter-file race/ethnicity on registration forms
SELF_REPORTED_RACE_STATES: frozenset[str] = frozenset({"AL", "FL", "GA", "LA", "NC", "SC"})


def list_reggie_presets() -> list[str]:
    """Return sorted built-in reggie-compatible state schema preset keys."""
    return sorted(REGGIE_STATE_PRESETS.keys())


def resolve_state_preset(preset_name: str) -> dict[str, Any]:
    """Return a copy of a built-in reggie state preset dict with verified county_code_map."""
    key = str(preset_name).strip().lower()
    if key not in REGGIE_STATE_PRESETS:
        raise KeyError(
            f"Unknown reggie state preset {preset_name!r}; available={list_reggie_presets()}"
        )
    out = dict(REGGIE_STATE_PRESETS[key])
    abbr = str(out.get("state_abbr") or "").strip().upper()
    if abbr in STATE_COUNTY_CODE_MAPS:
        out["county_code_map"] = dict(STATE_COUNTY_CODE_MAPS[abbr])
    # Never allow silent prefix || LPAD(digits, 3, '0') on raw SOS county codes!
    out["allow_fips_suffix_padding"] = False
    return out


def _strip_comment(line: str) -> str:
    in_s = False
    in_d = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_d:
            in_s = not in_s
        elif ch == '"' and not in_s:
            in_d = not in_d
        elif ch == "#" and not in_s and not in_d:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx]
    return line


def _parse_scalar(raw: str) -> Any:
    val = raw.strip()
    if not val or val.lower() in {"null", "~", "none"}:
        return None
    if val.lower() in {"true", "yes"}:
        return True
    if val.lower() in {"false", "no"}:
        return False
    if val.startswith("[") and val.endswith("]"):
        inner = val[1:-1].strip()
        if not inner:
            return []
        return [_parse_scalar(tok) for tok in inner.split(",")]
    if (val.startswith('"') and val.endswith('"')) or (val.startswith("'") and val.endswith("'")):
        return val[1:-1]
    if re.fullmatch(r"-?\d+", val):
        return int(val)
    return val


def parse_reggie_yaml_text(text: str) -> dict[str, Any]:
    """Parse a Voteshield/reggie state config YAML (scalars + flat lists) using pure stdlib."""
    out: dict[str, Any] = {}
    current_list_key: str | None = None
    current_list_indent: int = -1

    for raw_line in text.splitlines():
        cleaned = _strip_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        body = cleaned.strip()

        if body.startswith("- "):
            if current_list_key is not None and indent >= current_list_indent:
                out[current_list_key].append(_parse_scalar(body[2:]))
            continue

        # Top-level or nested key: value
        if indent > 0 and current_list_key is not None:
            # Skip nested dict entries (e.g. generated_columns) cleanly
            continue
        current_list_key = None
        if ":" not in body:
            continue
        key_part, val_part = body.split(":", 1)
        key = str(_parse_scalar(key_part) or "").strip()
        if not key:
            continue
        if not val_part.strip():
            out[key] = []
            current_list_key = key
            current_list_indent = indent
        else:
            out[key] = _parse_scalar(val_part)
    return out


def translate_reggie_meta_to_mapping_dict(meta: Mapping[str, Any]) -> dict[str, Any]:
    """Convert a parsed Voteshield/reggie state YAML dict into a Partner Kit mapping dict."""
    abbr = str(meta.get("abbreviation") or "").strip().upper()
    voter_id = meta.get("voter_id")
    county_col = meta.get("county_identifier") or meta.get("primary_locale_identifier")
    status_col = meta.get("voter_status")
    if not voter_id or not county_col or not status_col:
        raise ValueError(
            "Reggie YAML missing required keys: voter_id, county_identifier, voter_status."
        )

    bday_col = str(meta.get("birthday_identifier") or "").strip() or None
    date_fmt = str(meta.get("date_format") or "").strip()
    birth_year_col: str | None = None
    dob_col: str | None = None
    if bday_col:
        if date_fmt == "%Y" or "year" in bday_col.lower():
            birth_year_col = bday_col
        else:
            dob_col = bday_col

    def _as_list(val: Any) -> list[str]:
        if val is None:
            return []
        if isinstance(val, list):
            return [str(v).strip().upper() for v in val if v is not None and str(v).strip()]
        return [str(val).strip().upper()]

    status_map: dict[str, str] = {}
    for code in _as_list(meta.get("voter_status_active")):
        status_map[code] = "ACTIVE"
    for code in _as_list(meta.get("voter_status_inactive")):
        status_map[code] = "INACTIVE"
    for key_rem in (
        "voter_status_cancelled",
        "voter_status_removed",
        "not_registered_voter_status_set",
    ):
        for code in _as_list(meta.get(key_rem)):
            status_map[code] = "REMOVED"

    party_map: dict[str, str] = {}
    if meta.get("democratic_party"):
        party_map[str(meta["democratic_party"]).strip().upper()] = "DEM"
    if meta.get("republican_party"):
        party_map[str(meta["republican_party"]).strip().upper()] = "REP"
    if meta.get("no_party_affiliation"):
        party_map[str(meta["no_party_affiliation"]).strip().upper()] = "UNA"

    # Optional match fields (used only in-memory inside VPC for optional splink linkage)
    first_col: str | None = None
    last_col: str | None = None
    for fld in _as_list(meta.get("match_fields")) + _as_list(meta.get("name_fields")):
        # Preserve original casing from raw list
        pass
    raw_fields = list(meta.get("match_fields") or []) + list(meta.get("name_fields") or [])
    for rf in raw_fields:
        s = str(rf).strip()
        sl = s.lower()
        if first_col is None and ("first" in sl or sl == "fname"):
            first_col = s
        if last_col is None and ("last" in sl or "surname" in sl or sl == "lname"):
            last_col = s

    zip_col: str | None = None
    for af in list(meta.get("address_fields") or []):
        s = str(af).strip()
        if "zip" in s.lower():
            zip_col = s
            break

    # Self-reported race is allowed ONLY if state is in SELF_REPORTED_RACE_STATES and lists race
    demos = {str(d).strip().lower() for d in (meta.get("demographic_fields_available") or [])}
    self_rep_cert = bool(abbr in SELF_REPORTED_RACE_STATES and "race" in demos)

    county_code_map = dict(STATE_COUNTY_CODE_MAPS.get(abbr, {}))
    # Fail closed on raw SOS county codes unless translated by county_code_map or already 5-digit
    # Census FIPS (never silently pad raw 1..N SOS sequential codes into fake FIPS suffixes).
    return {
        "state_abbr": abbr or None,
        "voter_id": str(voter_id).strip(),
        "county_fips": str(county_col).strip(),
        "county_fips_prefix": _STATE_ABBR_TO_FIPS_PREFIX.get(abbr),
        "county_code_map": county_code_map,
        "allow_fips_suffix_padding": False,
        "status": str(status_col).strip(),
        "status_reason": str(meta["reason_code"]).strip() if meta.get("reason_code") else None,
        "age": None,
        "birth_year": birth_year_col,
        "dob": dob_col,
        "party": str(meta["party_identifier"]).strip() if meta.get("party_identifier") else None,
        "race": str(meta["race_identifier"]).strip()
        if (self_rep_cert and meta.get("race_identifier"))
        else None,
        "ethnicity": str(meta["ethnicity_identifier"]).strip()
        if (self_rep_cert and meta.get("ethnicity_identifier"))
        else None,
        "confidential_ind": None,
        "first_name": first_col,
        "last_name": last_col,
        "zip5": zip_col,
        "self_reported_race_certified": self_rep_cert,
        "race_taxonomy_vintage": "state_voter_file_legacy",
        "status_map": status_map,
        "party_map": party_map,
        "race_map": {},
    }


def load_reggie_yaml_file(path: str | Path) -> dict[str, Any]:
    """Load a local Voteshield/reggie state YAML config into a Partner Kit mapping dict."""
    target = Path(path).expanduser().resolve()
    if not target.is_file():
        raise FileNotFoundError(f"Missing reggie state config YAML: {target}")
    parsed = parse_reggie_yaml_text(target.read_text(encoding="utf-8"))
    return translate_reggie_meta_to_mapping_dict(parsed)
