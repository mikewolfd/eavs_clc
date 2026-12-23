"""Tier-isolated election companion connectors, provenance guards, and analytical marts."""

from __future__ import annotations

from dataclasses import dataclass

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_arcgis_paginated,
    fetch_socrata_paginated,
    fetch_with_content_guard,
    load_env_key,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)


@dataclass(frozen=True)
class CompanionModuleEntry:
    """Declarative metadata for one companion connector or analytical mart module."""

    module: str
    pillar: str
    tier: ConnectorTier
    subdir: str
    env_vars: tuple[str, ...] = ()
    description: str = ""


# Declarative registry of all companion modules (string module paths keep `import companions`
# lightweight and strictly within the 8-dependency runtime allowlist).
COMPANION_REGISTRY: tuple[CompanionModuleEntry, ...] = (
    # --- Tier A: Zero-Key Public Reproducible Companions ---
    CompanionModuleEntry(
        module="companions.dimensions",
        pillar="dimensions",
        tier="A",
        subdir="dimensions",
        description=(
            "Single-column-PK dimension anchors (dim_state, dim_county_2020/2022, "
            "dim_cd_118/119/120, dim_vcu_jurisdiction) and bitemporal county bridge."
        ),
    ),
    CompanionModuleEntry(
        module="companions.benchmarks.turnout_fec",
        pillar="benchmarks",
        tier="A",
        subdir="benchmarks/fec",
        description="FEC Federal Elections official turnout and candidate vote totals.",
    ),
    CompanionModuleEntry(
        module="companions.benchmarks.turnout_medsl_state",
        pillar="benchmarks",
        tier="A",
        subdir="benchmarks/medsl_state",
        description="MIT MEDSL state-level Presidential/Senate returns and residual vote rates.",
    ),
    CompanionModuleEntry(
        module="companions.benchmarks.turnout_mit_epi",
        pillar="benchmarks",
        tier="A",
        subdir="benchmarks/mit_epi",
        description="MIT Elections Performance Index (EPI) state-year indicators.",
    ),
    CompanionModuleEntry(
        module="companions.benchmarks.turnout_uf_vep",
        pillar="benchmarks",
        tier="A",
        subdir="benchmarks/uf_vep",
        description="UF Election Lab Voting-Eligible Population (VEP) turnout benchmarks.",
    ),
    CompanionModuleEntry(
        module="companions.crosswalks.cd_sld_manski",
        pillar="crosswalks",
        tier="A",
        subdir="crosswalks/cd_sld_manski",
        description="Census rel2020 CD118/CD119 crosswalks, CT town bridge, and Manski bounds.",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.cdc_svi",
        pillar="equity_public",
        tier="A",
        subdir="equity_public/cdc_svi",
        description="CDC/ATSDR Social Vulnerability Index (SVI) county indicators.",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.expected_churn",
        pillar="equity_public",
        tier="A",
        subdir="equity_public/expected_churn",
        description="IRS SOI county migration + CDC WONDER mortality expected-churn ceilings.",
    ),
    CompanionModuleEntry(
        module="companions.federal.eac_jsonapi",
        pillar="federal",
        tier="A",
        subdir="federal/eac_jsonapi",
        description="EAC JSON:API voting systems (VVSG), accredited VSTLs, and HAVA funds.",
    ),
    CompanionModuleEntry(
        module="companions.federal.fedreg",
        pillar="federal",
        tier="A",
        subdir="federal/fedreg",
        description=(
            "Federal Register EAC notices, VVSG rules, and election administration filings."
        ),
    ),
    CompanionModuleEntry(
        module="companions.federal.fvap_xml",
        pillar="federal",
        tier="A",
        subdir="federal/fvap_xml",
        description="FVAP UOCAVA ballot rules and local election office directory.",
    ),
    CompanionModuleEntry(
        module="companions.finance.ca_sco",
        pillar="finance",
        tier="A",
        subdir="finance/ca_sco",
        description="California State Controller's Office (SCO) county election expenditures.",
    ),
    CompanionModuleEntry(
        module="companions.finance.ctcl",
        pillar="finance",
        tier="A",
        subdir="finance/ctcl",
        description="CTCL 2020 COVID-19 Response Grant county panel.",
    ),
    CompanionModuleEntry(
        module="companions.finance.hava_usaspending",
        pillar="finance",
        tier="A",
        subdir="finance/hava_usaspending",
        description="USAspending HAVA (90.401/90.404) & CARES Act federal election awards.",
    ),
    CompanionModuleEntry(
        module="companions.finance.irs_990_grants",
        pillar="finance",
        tier="A",
        subdir="finance/irs_990_grants",
        description=(
            "IRS 990 post-2020 private election grants (CEIR, CTCL, USACE) and Dataverse "
            "county finance panels."
        ),
    ),
    CompanionModuleEntry(
        module="companions.finance.mi_wa_va_coa",
        pillar="finance",
        tier="A",
        subdir="finance/mi_wa_va_coa",
        description=(
            "Uniform-COA election actuals for Michigan (F-65 county+muni/twp), Washington "
            "(SAO BARS), and Virginia (APA)."
        ),
    ),
    CompanionModuleEntry(
        module="companions.finance.mohr",
        pillar="finance",
        tier="A",
        subdir="finance/mohr",
        description="Mohr / MIT local election finance operating & capital expenditure panels.",
    ),
    CompanionModuleEntry(
        module="companions.finance.state_comptrollers",
        pillar="finance",
        tier="A",
        subdir="finance/state_comptrollers",
        description="State Comptroller uniform-COA election finance (NY OSC ST-3, WI DOR, CT OPM).",
    ),
    CompanionModuleEntry(
        module="companions.finance.vendor_checkbooks",
        pillar="finance",
        tier="A",
        subdir="finance/vendor_checkbooks",
        description=(
            "Socrata open checkbooks & contract awards for voting-system and e-pollbook vendors."
        ),
    ),
    CompanionModuleEntry(
        module="companions.finance.vendor_checkbooks_v2",
        pillar="finance",
        tier="A",
        subdir="finance/vendor_checkbooks_v2",
        description=(
            "Expanded 11-jurisdiction voting-vendor checkbooks & contracts separating cash "
            "disbursements from contract ceilings."
        ),
    ),
    CompanionModuleEntry(
        module="companions.governance.bpc",
        pillar="governance",
        tier="A",
        subdir="governance/bpc",
        description="Bipartisan Policy Center (BPC) election workforce & .gov adoption metrics.",
    ),
    CompanionModuleEntry(
        module="companions.governance.ferrer",
        pillar="governance",
        tier="A",
        subdir="governance/ferrer",
        description="Ferrer, Geyn, & Thompson (2024) Local Election Officials (LEO) panel.",
    ),
    CompanionModuleEntry(
        module="companions.governance.hall_vbm",
        pillar="governance",
        tier="A",
        subdir="governance/hall_vbm",
        description="Hall et al. peer-reviewed universal Vote-by-Mail (VBM) adoption panel.",
    ),
    CompanionModuleEntry(
        module="companions.governance.lde",
        pillar="governance",
        tier="A",
        subdir="governance/lde",
        description="Local Elections Database (LDE) competitiveness and incumbent turnover.",
    ),
    CompanionModuleEntry(
        module="companions.governance.voteview",
        pillar="governance",
        tier="A",
        subdir="governance/voteview",
        description="Voteview congressional DW-NOMINATE ideology and state delegation summaries.",
    ),
    CompanionModuleEntry(
        module="companions.litigation.umich_vra",
        pillar="litigation",
        tier="A",
        subdir="litigation/umich_vra",
        description="University of Michigan Voting Rights Act Section 2 litigation archive.",
    ),
    CompanionModuleEntry(
        module="companions.policy.covi",
        pillar="policy",
        tier="A",
        subdir="policy/covi",
        description="Cost of Voting Index (COVI) 1996-2024 state-year values and ranks.",
    ),
    CompanionModuleEntry(
        module="companions.policy.jloffredo",
        pillar="policy",
        tier="A",
        subdir="policy/jloffredo",
        description="jloffredo NCSL & Voting Rights Lab (VRL) state election legislation panel.",
    ),
    CompanionModuleEntry(
        module="companions.policy.sdi",
        pillar="policy",
        tier="A",
        subdir="policy/sdi",
        description="Grumbach State Democracy Index (SDI 2.0) MCMC and additive scores.",
    ),
    CompanionModuleEntry(
        module="companions.protocols.civera",
        pillar="protocols",
        tier="A",
        subdir="protocols/civera",
        description="Civera / Civic election results feed normalizer.",
    ),
    CompanionModuleEntry(
        module="companions.protocols.clarity",
        pillar="protocols",
        tier="A",
        subdir="protocols/clarity",
        description="Scytl / Clarity Election Night Reporting (ENR) summary & precinct normalizer.",
    ),
    CompanionModuleEntry(
        module="companions.protocols.enhanced_voting",
        pillar="protocols",
        tier="A",
        subdir="protocols/enhanced_voting",
        description="Enhanced Voting results, turnout stats, and Utah canvass/CVR normalizer.",
    ),
    CompanionModuleEntry(
        module="companions.protocols.tx_tlc_ckan",
        pillar="protocols",
        tier="A",
        subdir="protocols/tx_tlc_ckan",
        description="Texas Legislative Council CKAN Spanish Surname Voter Registration (SSVR).",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.polling_registry_30",
        pillar="shocks_polls",
        tier="A",
        subdir="shocks_polls/polling_registry",
        description="50-feed National Polling/Drop-Box Registry & USPS SPM Election Mail.",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.publici_polling",
        pillar="shocks_polls",
        tier="A",
        subdir="shocks_polls/publici_polling",
        description="Center for Public Integrity (PublicI) 2012-2020 polling place panel.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_co",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_co",
        description="Colorado VR status, AVR daily transactions, and Risk-Limiting Audit (RLA).",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_gu",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_gu",
        description="Guam Election Commission precinct turnout and results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_ky",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_ky",
        description="Kentucky State Board of Elections monthly NVRA removals & county VR.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_mn",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_mn",
        description="Minnesota Secretary of State precinct results and GIS boundaries.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_pr",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_pr",
        description="Puerto Rico CEE XML election results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_ri",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_ri",
        description="Rhode Island Board of Elections RLA batches, manifests, and precinct results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.admin_wi",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/admin_wi",
        description="Wisconsin Elections Commission municipal list maintenance, VR, & absentee.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_ct",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ct",
        description="Connecticut EMS turnout, candidates, and town planning region crosswalk.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_dc",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/dc",
        description="District of Columbia Board of Elections certified results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_de",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/de",
        description="Delaware Department of Elections results and monthly VR.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_il",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/il",
        description="Illinois / Chicago & Cook County precinct archive results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_in",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/in",
        description="IndianaMap precincts and SOS candidate filings.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_ma",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/direct_em_ma",
        description="Massachusetts PD43 elections, registration, and mail turnout.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_md",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/md",
        description="Maryland SBE precincts and county voter registration.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_me",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/direct_em_me",
        description="Maine SOS absentee ballot summary and municipal results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_mi",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mi",
        description="Michigan MVIC voter counts and voting precincts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_nh",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/direct_em_nh",
        description="New Hampshire SOS ballots, checklist, party registration, & GRANIT districts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_ny_oh",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/direct_em_ny_oh",
        description="New York NYSBOE enrollment/Flateau affidavits & Ohio absentee summaries.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_tn",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/tn",
        description="Tennessee SOS county and precinct election results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_em_vt_va",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/vt_va",
        description="Vermont town results/VR and Virginia locality/precinct VR.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ak",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ak",
        description="Alaska Division of Elections precinct results and GIS precincts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ar",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ar",
        description="Arkansas SOS archive catalog, precinct results, and GIS precincts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ga_local",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ga",
        description="Georgia absentee county summaries, RLA audit comparisons, & discrepancies.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_hi",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/hi",
        description="Hawaii Office of Elections precinct results and residual vote summaries.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ia",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ia",
        description="Iowa county/house VR and NVRA agency reports.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_id",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/id",
        description="Idaho SOS county voter registration totals.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ks",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ks",
        description="Kansas county inactive voter shares, voting districts, and precinct results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ms",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ms",
        description="Mississippi SOS recap results and MARIS precincts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_mt_nm",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mt_nm",
        description="Montana MSDI precincts/crosswalks and New Mexico RealFile/RGIS precincts.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_ne_wy",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/ne_wy",
        description="Nebraska media results/candidates and Wyoming precinct results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_ca",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mail_ca",
        description="California VoteCal VBM rejections, NVRA reports, ROR, SOV, and CEDA.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_nv",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mail_nv",
        description="Nevada VIVID mail curing, Washoe provisionals, and county VR splits.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_or",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mail_or",
        description="Oregon Socrata VR/ballot returns and Multnomah drop-box/RCV summaries.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_pa",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mail_pa",
        description="Pennsylvania SURE mail status/reasons, DOS provisionals, & weekly VR.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_ut",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/mail_ut",
        description="Utah master aggregated mail/cure canvass and monthly NVRA removals.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_al",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/race_al",
        description="Alabama self-reported race VR, turnout, and precinct results.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_fl",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/race_fl",
        description=(
            "Florida self-reported race bookclosing, over/undervote residuals, & daily VBM."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_la",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/race_la",
        description="Louisiana self-reported race/party and gender/age parish VR statistics.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_sc",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/race_sc",
        description="South Carolina self-reported race absentee, VR demographics, & early voting.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_wa",
        pillar="state_admin",
        tier="A",
        subdir="state_admin/race_wa",
        description=(
            "Washington SOS ballot reconciliation, UWED demographics, & precinct crosswalk."
        ),
    ),
    # --- Tier B: Authenticated Free API-Key Companions ---
    CompanionModuleEntry(
        module="companions.crosswalks.hud_zip",
        pillar="crosswalks",
        tier="B",
        subdir="crosswalks/hud_zip",
        env_vars=("HUD_API_TOKEN",),
        description="HUD USPS ZIP-to-County/CD119/ZCTA3 quarterly allocation crosswalks.",
    ),
    CompanionModuleEntry(
        module="companions.equity_api.census_mobility_bb",
        pillar="equity_api",
        tier="B",
        subdir="equity_api/census_mobility_bb",
        env_vars=("CENSUS_API_KEY",),
        description="Census ACS county residential mobility, broadband, and LEP shares.",
    ),
    CompanionModuleEntry(
        module="companions.equity_api.census_s1810",
        pillar="equity_api",
        tier="B",
        subdir="equity_api/census_s1810",
        env_vars=("CENSUS_API_KEY",),
        description="Census ACS S1810 county disability difficulty breakdown.",
    ),
    CompanionModuleEntry(
        module="companions.equity_api.cps_disability",
        pillar="equity_api",
        tier="B",
        subdir="equity_api/cps_disability",
        env_vars=("CENSUS_API_KEY",),
        description="CPS Voting Supplement disability turnout with Hur-Achen VEP raking.",
    ),
    CompanionModuleEntry(
        module="companions.litigation.courtlistener",
        pillar="litigation",
        tier="B",
        subdir="litigation/courtlistener",
        env_vars=("COURTLISTENER_API_TOKEN",),
        description="CourtListener v4 federal & state election-law opinions and clusters.",
    ),
    CompanionModuleEntry(
        module="companions.policy.legiscan",
        pillar="policy",
        tier="B",
        subdir="policy/legiscan",
        env_vars=("LEGISCAN_API_KEY",),
        description="LegiScan state election bills, roll calls, sponsors, and session summaries.",
    ),
    CompanionModuleEntry(
        module="companions.policy.openstates",
        pillar="policy",
        tier="B",
        subdir="policy/openstates",
        env_vars=("OPENSTATES_API_KEY",),
        description="OpenStates v3 state election legislation and sponsor actions.",
    ),
    CompanionModuleEntry(
        module="companions.protocols.rdh_api",
        pillar="protocols",
        tier="B",
        subdir="protocols/rdh_api",
        env_vars=("RDH_USERNAME", "RDH_PASSWORD"),
        description="Redistricting Data Hub (RDH) catalog, precinct returns, & county summaries.",
    ),
    CompanionModuleEntry(
        module="companions.finance.alfin_state_api",
        pillar="finance",
        tier="B",
        subdir="finance/alfin_state",
        env_vars=("CENSUS_API_KEY",),
        description=(
            "Census Bureau State & Local Government Finance (govslocalfin) national/state API."
        ),
    ),
    # --- Tier C: Local / Streaming / Manual / PDF-Extraction & Multi-Tier Mart Companions ---
    CompanionModuleEntry(
        module="companions.benchmarks.survey_ces_stream",
        pillar="benchmarks",
        tier="C",
        subdir="benchmarks/ces_stream",
        description="Cumulative CES 2006-2025 streaming state/county voter-validated turnout.",
    ),
    CompanionModuleEntry(
        module="companions.benchmarks.survey_spae_hud",
        pillar="benchmarks",
        tier="C",
        subdir="benchmarks/spae_hud",
        env_vars=("HUD_API_TOKEN",),
        description="MIT SPAE state & HUD-bridged county wait times, difficulty, and confidence.",
    ),
    CompanionModuleEntry(
        module="companions.crosswalks.das_bluedown_crosswalk",
        pillar="crosswalks",
        tier="C",
        subdir="crosswalks/das_bluedown",
        description=(
            "Census RDO 2027 CD120/SLD26 BEF, BlueDown block-to-precinct crosswalk, and "
            "2020 DAS PPMF noisy-measurement diagnostics."
        ),
    ),
    CompanionModuleEntry(
        module="companions.crosswalks.precinct_block_spine",
        pillar="crosswalks",
        tier="C",
        subdir="crosswalks/precinct_block_spine",
        description=(
            "Canonical precinct-to-2020-block crosswalk, NLCD/areal block VAP weights, "
            "and DAS small-area risk flags."
        ),
    ),
    CompanionModuleEntry(
        module="companions.crosswalks.rdh_precinct_expansion",
        pillar="crosswalks",
        tier="C",
        subdir="crosswalks/rdh_precinct_expansion",
        description=(
            "Wave 7-B certified 2024/2026 precinct returns, QA certification ledger, and "
            "multi-state precinct-to-block expansion."
        ),
    ),
    CompanionModuleEntry(
        module="companions.cvr.stream_ak",
        pillar="cvr",
        tier="C",
        subdir="cvr/ak",
        description="Alaska Open CVR ballot-level residual votes and RCV exhaustion summary.",
    ),
    CompanionModuleEntry(
        module="companions.cvr.stream_clark_nv",
        pillar="cvr",
        tier="C",
        subdir="cvr/clark_nv",
        description="Clark County, NV Open CVR ballot-level residual votes and voting methods.",
    ),
    CompanionModuleEntry(
        module="companions.cvr.stream_ga",
        pillar="cvr",
        tier="C",
        subdir="cvr/ga",
        description="Georgia Open CVR ballot-level residual vote forensics.",
    ),
    CompanionModuleEntry(
        module="companions.cvr.stream_kuriwaki",
        pillar="cvr",
        tier="C",
        subdir="cvr/kuriwaki",
        description="Kuriwaki et al. (2020) multi-state Open CVR county residual-vote panel.",
    ),
    CompanionModuleEntry(
        module="companions.cvr.stream_nyc",
        pillar="cvr",
        tier="C",
        subdir="cvr/nyc",
        description="New York City ED-level residual votes and RCV CVR exhaustion summary.",
    ),
    CompanionModuleEntry(
        module="companions.equity_api.ipums_crosscheck",
        pillar="equity_api",
        tier="C",
        subdir="equity_api/ipums_crosscheck",
        env_vars=("IPUMS_API_KEY",),
        description="IPUMS CPS voting supplement catalog and state-level cross-check.",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.acs_b18101",
        pillar="equity_public",
        tier="C",
        subdir="equity_public/acs_b18101",
        description="ACS B18101 adult & senior disability rates (county, state, and AIANNH).",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.bls_laus",
        pillar="equity_public",
        tier="C",
        subdir="equity_public/bls_laus",
        description="BLS Local Area Unemployment Statistics (LAUS) 2004-present county panel.",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.pdb_county",
        pillar="equity_public",
        tier="C",
        subdir="equity_public/pdb_county",
        description="Census Planning Database (PDB 2026) county Low Response Score & indicators.",
    ),
    CompanionModuleEntry(
        module="companions.equity_public.tribal_aiannh",
        pillar="equity_public",
        tier="C",
        subdir="equity_public/tribal_aiannh",
        description="Tribal AIANNH county overlap shares and 2020-2024 Special Tabulation CVAP.",
    ),
    CompanionModuleEntry(
        module="companions.litigation.purcell_shadow_docket",
        pillar="litigation",
        tier="C",
        subdir="litigation/purcell_shadow_docket",
        description=(
            "SCOTUS shadow-docket election orders, Purcell principle injunctions, and "
            "Democracy Docket / Healthy Elections litigation timelines."
        ),
    ),
    CompanionModuleEntry(
        module="companions.pdf_ingest",
        pillar="pdf_ingest",
        tier="C",
        subdir="pdf_ingest",
        description="Verified JSONL-to-Parquet ingestion for 6 offline PDF extraction suites.",
    ),
    CompanionModuleEntry(
        module="companions.policy.law_in_force",
        pillar="policy",
        tier="C",
        subdir="policy/law_in_force",
        description=(
            "Point-in-time Law-in-Force master panel integrating TPM, COVI 1996-2024, "
            "VRL/NCSL statutes, and pre-election judicial overrides."
        ),
    ),
    CompanionModuleEntry(
        module="companions.policy.map_scores",
        pillar="policy",
        tier="C",
        subdir="policy/map_scores",
        description="Movement Advancement Project (MAP) Democracy Maps scores & ERIC timeline.",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.noaa_storms",
        pillar="shocks_polls",
        tier="C",
        subdir="shocks_polls/noaa_storms",
        description="NOAA Storm Events 2004-2026 county weather shocks with NWS zone crosswalk.",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.tenex_electionlink",
        pillar="shocks_polls",
        tier="C",
        subdir="shocks_polls/tenex_electionlink",
        description="Tenex ElectionLink 2024-2026 county hourly check-in telemetry feeds.",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.wait_calibration_archives",
        pillar="shocks_polls",
        tier="C",
        subdir="shocks_polls/wait_calibration_archives",
        description=(
            "Wait-time calibration archives: Chen et al. (2016) smartphone waits, "
            "Stein/BPC/NCSL studies, NC 2020-2026 polling sites, and SPAE panels."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.direct_sw_az",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/az",
        description="Arizona county and legislative district voter registration totals.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.race_nc",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/race_nc",
        description=(
            "North Carolina streaming absentee/provisional race aggregates & sample audits."
        ),
    ),
    CompanionModuleEntry(
        module="companions.finance.alfin_units",
        pillar="finance",
        tier="C",
        subdir="finance/alfin",
        description="Census Bureau Individual Unit Government Finance (ALFIN/COG) county panel.",
    ),
    CompanionModuleEntry(
        module="companions.finance.budget_harmonizer",
        pillar="finance",
        tier="C",
        subdir="finance/budget_harmonizer",
        description=(
            "Harmonized county election budgets (4-yr cycle metrics, COA tiers, ALFIN "
            "denominators) and voting-system vendor contract pricing."
        ),
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.wait_times_ingest",
        pillar="shocks_polls",
        tier="C",
        subdir="shocks_polls/wait_times",
        description="Live polling-place wait-time telemetry & county shock feature Tier C reader.",
    ),
    CompanionModuleEntry(
        module="companions.shocks_polls.wait_times_mrp_ingest",
        pillar="shocks_polls",
        tier="C",
        subdir="shocks_polls/wait_times_mrp",
        description=(
            "Individual-level SPAE 2024 MRP county wait-time oracle output & T-14 AGOL "
            "wait-time feed discovery catalog Tier C reader."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.eric_exit_panel",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/eric_exit_panel",
        description=(
            "ERIC-exit natural experiment panel (FL/MD/CO/VA/OH/LA), Jansa DORI scores, "
            "and internal Rosenman/WRU name priors."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_late_risk_ingest",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/mail_late_risk",
        description=(
            "3,144-county USPS modernization late-arrival risk panel and k>=11 "
            "self-reported race mail disparity tables."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_lifecycle_funnel",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/mail_lifecycle_funnel",
        description="Unified 7-state 8-stage mail-ballot lifecycle funnel & arrival curves.",
    ),
    CompanionModuleEntry(
        module="companions.state_admin.mail_rejections_multistate",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/mail_rejections_multistate",
        description=(
            "Multi-state mail ballot rejection, cure, and racial-disparity panels "
            "(GA, PA, WA, NC, FL)."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.sentinel_churn_ingest",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/sentinel_churn",
        description=(
            "Tier-1 k>=11 sentinel voter-churn aggregates and national multilevel/NMF "
            "anomaly scores."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.usps_rto_routing",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/usps_rto_routing",
        description=(
            "USPS post-RTO 2026 50-mile hub routing exposure, ZIP3 transit, and IMb "
            "probe sampling strata."
        ),
    ),
    CompanionModuleEntry(
        module="companions.state_admin.voter_panel_agg_ingest",
        pillar="state_admin",
        tier="C",
        subdir="state_admin/voter_panel_agg",
        description="Standalone Partner Kit k>=11 county voter-churn aggregate Tier C reader.",
    ),
    CompanionModuleEntry(
        module="companions.mart",
        pillar="marts",
        tier="C",
        subdir="marts",
        description=(
            "Cross-pillar EAVS + companion analytical marts (mart_1..mart_8) and all-9 "
            "orchestrator with ODCS parity."
        ),
    ),
    CompanionModuleEntry(
        module="companions.vcu_mart",
        pillar="marts",
        tier="C",
        subdir="marts",
        description=(
            "Mart 9 native sub-county Vote-Counting Unit (VCU) analytical mart "
            "(mart_9_vcu_jurisdictions) with ODCS parity."
        ),
    ),
)


def list_companion_modules(
    *,
    tier: ConnectorTier | None = None,
    pillar: str | None = None,
) -> tuple[CompanionModuleEntry, ...]:
    """Return registered companion module entries filtered optionally by `tier` and/or `pillar`."""
    out = COMPANION_REGISTRY
    if tier is not None:
        out = tuple(entry for entry in out if entry.tier == tier)
    if pillar is not None:
        clean_pillar = str(pillar).strip().lower()
        out = tuple(entry for entry in out if entry.pillar == clean_pillar)
    return out


def companions_by_tier() -> dict[ConnectorTier, tuple[CompanionModuleEntry, ...]]:
    """Group all registered companion modules cleanly by tier (`A`, `B`, `C`)."""
    return {
        "A": list_companion_modules(tier="A"),
        "B": list_companion_modules(tier="B"),
        "C": list_companion_modules(tier="C"),
    }


__all__ = [
    "COMPANION_REGISTRY",
    "CompanionModuleEntry",
    "CompanionPaths",
    "ConnectorTier",
    "EntityGrain",
    "assert_disk_headroom",
    "assert_entity_grain_pii_clean",
    "assert_tier_a_url_safe",
    "companions_by_tier",
    "fetch_arcgis_paginated",
    "fetch_socrata_paginated",
    "fetch_with_content_guard",
    "list_companion_modules",
    "load_env_key",
    "normalize_county_fips",
    "normalize_state_abbr",
    "paths_for",
    "verify_parquet_receipt",
    "write_parquet_with_receipt",
]
