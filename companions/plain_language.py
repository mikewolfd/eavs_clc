"""Displayed titles, descriptions and row meanings for the public catalog.

Written for a reader who has never seen the data, following the DDK content guide. The precise
technical description stays on each ``DatasetSpec`` and is published as ``technicalNotes``.
A table that isn't listed here is published with its technical description.
"""

from __future__ import annotations

from typing import NamedTuple


class PlainWording(NamedTuple):
    title: str
    description: str
    row_meaning: str


PLAIN_WORDING: dict[str, PlainWording] = {
    "alfin_county_units": PlainWording(
        title="Local government spending by county",
        description=(
            "What counties, cities and other general local governments reported spending, from "
            "the Census Bureau. Election costs aren't listed separately, so use this for context "
            "on local budgets."
        ),
        row_meaning="One county or local government in one year.",
    ),
    "alfin_state_benchmarks": PlainWording(
        title="State and local government spending by state",
        description=(
            "Census Bureau totals for state and local government spending, for each state and the"
            " country, from 2017 to 2024. Use it for context on election budgets."
        ),
        row_meaning="One spending item for one state, or the whole country, in one year.",
    ),
    "bridge_county_2020_2022": PlainWording(
        title="County codes matched, 2020 to 2022",
        description=(
            "Matches the Census Bureau's 2020 county codes to those used since 2022. They differ "
            "mainly because Connecticut replaced its counties with planning regions, which don't "
            "line up one to one."
        ),
        row_meaning="One old county code and one new code it overlaps.",
    ),
    "census_rdo_2027_bef_cd120_sld26": PlainWording(
        title="Census blocks in new congressional and legislative districts",
        description=(
            "Shows which 120th Congress district and 2026 state legislative districts each 2020 "
            "census block falls in. From the Census Bureau."
        ),
        row_meaning="One census block.",
    ),
    "chen_2016_county_wait_times": PlainWording(
        title="Voting wait times by county, 2016",
        description=(
            "Estimates of how long people waited to vote on Election Day 2016, based on "
            "smartphone locations. Covers 2,313 counties. From a study by Chen and others (2022)."
        ),
        row_meaning="One county.",
    ),
    "chen_2016_polling_buildings": PlainWording(
        title="Polling places in 2016",
        description=(
            "Locations of 93,658 polling places used in 2016, with the building's size and type. "
            "From a study by Chen and others (2022)."
        ),
        row_meaning="One polling place.",
    ),
    "chen_2016_site_bg_wait_summary": PlainWording(
        title="Voting wait times by polling place, 2016",
        description=(
            "Estimates of how long people from each neighborhood spent at each polling place on "
            "Election Day 2016, based on smartphone locations. From a study by Chen and others "
            "(2022). It holds no personal details."
        ),
        row_meaning="One polling place and one census neighborhood (block group).",
    ),
    "county_cvap_5yr": PlainWording(
        title="Citizens old enough to vote, by county",
        description=(
            "Census Bureau estimates of citizens aged 18 or older in each county, from surveys "
            "taken 2020 to 2024. Small counties have large margins of error. Don't compare these "
            "with single-year estimates."
        ),
        row_meaning="One county.",
    ),
    "county_election_budgets_harmonized": PlainWording(
        title="What counties spend on elections",
        description=(
            "Election spending by county, pieced together from research, state reports and "
            "audits. Some figures cover only elections and others include more, so check what "
            "each one covers. Not adjusted for inflation."
        ),
        row_meaning=(
            "One spending figure for one county in one year. A county can have several, from "
            "different sources."
        ),
    ),
    "county_polling_shock_features": PlainWording(
        title="Polling place closures and conditions by county",
        description=(
            "Changes in polling places, distance to vote, commuting and Election Day weather by "
            "county. Some figures are estimates. Prepared for estimating wait times."
        ),
        row_meaning="One county in one election year.",
    ),
    "courtlistener_purcell_citations": PlainWording(
        title="Court opinions citing major voting rights cases",
        description=(
            "Federal and state court opinions that cite Purcell v. Gonzalez, on changing rules "
            "close to an election, and other major voting rights rulings. From CourtListener. "
            "Some citations may be missing."
        ),
        row_meaning="One opinion citing one case.",
    ),
    "covi_raw_statutory_1996_2024": PlainWording(
        title="State voting rules behind the Cost of Voting Index",
        description=(
            "State rules on registration, voter ID, early voting and more that researchers use to"
            " score how hard it is to vote. Covers 1996 to 2024, with a separate entry for "
            "emergency rules in 2020."
        ),
        row_meaning="One state in one edition of the index.",
    ),
    "dataverse_hill_ca_election_finance": PlainWording(
        title="California county election spending, 1992 to 2003",
        description=(
            "What 57 California counties spent on elections and equipment, and the voting systems"
            " they used, from 1992 to 2003. San Francisco isn't included. From a study by Hill "
            "(2012)."
        ),
        row_meaning="One county in one year.",
    ),
    "dataverse_pope_mohr_nc_spending": PlainWording(
        title="North Carolina county election spending, 1994 to 2014",
        description=(
            "What North Carolina counties spent on elections, and which party controlled local "
            "government, from 1994 to 2014. From a study by Pope, Kropf, Shepherd and Mohr "
            "(2019)."
        ),
        row_meaning="One county in one year.",
    ),
    "dataverse_ritter_tolbert_cea_index": PlainWording(
        title="How well counties ran elections, 2016 to 2020",
        description=(
            "Scores for how well counties ran elections, built from 19 measures by researchers "
            "Ritter and Tolbert (2024). The scores reflect the researchers' choices about what to"
            " count."
        ),
        row_meaning="One county in one election year.",
    ),
    "dim_cd_118": PlainWording(
        title="Congressional districts in the 118th Congress",
        description=(
            "Codes for the 441 House districts in the 118th Congress (2023 to 2025), including "
            "nonvoting seats. Use it to connect other datasets."
        ),
        row_meaning="One congressional district.",
    ),
    "dim_cd_119": PlainWording(
        title="Congressional districts in the 119th Congress",
        description=(
            "Codes for the 441 House districts in the 119th Congress (2025 to 2027), including "
            "nonvoting seats. Use it to connect other datasets."
        ),
        row_meaning="One congressional district.",
    ),
    "dim_cd_120": PlainWording(
        title="Congressional districts in the 120th Congress",
        description=(
            "Codes for the 441 House districts in the 120th Congress (2027 to 2029), including "
            "nonvoting seats. Use it to connect other datasets."
        ),
        row_meaning="One congressional district.",
    ),
    "dim_county_2020": PlainWording(
        title="Counties as of the 2020 census",
        description=(
            "Names and Census Bureau codes for U.S. counties and similar areas in 2020. "
            "Connecticut still had its eight counties. Use it to connect older county data."
        ),
        row_meaning="One county or similar area.",
    ),
    "dim_county_2022": PlainWording(
        title="Counties since 2022",
        description=(
            "Names and Census Bureau codes for U.S. counties and similar areas since 2022, when "
            "Connecticut's planning regions replaced its counties. Use it to connect newer county"
            " data."
        ),
        row_meaning="One county or similar area.",
    ),
    "dim_state": PlainWording(
        title="States and territories",
        description=(
            "Names and codes for the states, D.C. and U.S. territories in the federal election "
            "survey. Use it to connect other datasets."
        ),
        row_meaning="One state, D.C. or territory.",
    ),
    "dim_vcu_jurisdiction": PlainWording(
        title="Local election offices",
        description=(
            "The counties, cities and towns that run elections or report results. In some states,"
            " such as Wisconsin and those in New England, towns and cities do this instead of "
            "counties."
        ),
        row_meaning="One place that runs elections or reports results.",
    ),
    "eavs_geo_bridge": PlainWording(
        title="Election offices matched to counties, 2004 to 2024",
        description=(
            "Matches each office in the federal election survey to its county, using both the "
            "2020 and 2022 county codes. An office can cover a town or a whole state."
        ),
        row_meaning="One election office in one election year.",
    ),
    "election_vendor_checkbooks": PlainWording(
        title="What governments pay election companies",
        description=(
            "Payments and contracts for voting equipment and election services, from 15 state and"
            " local spending websites. A contract's limit isn't money spent, so keep the two "
            "apart. Most places aren't covered."
        ),
        row_meaning="One payment, contract or price listed by one government.",
    ),
    "eric_exit_multistate_panel_2009_2026": PlainWording(
        title="Voter roll changes after leaving ERIC",
        description=(
            "Voter list changes in Florida and Virginia, which left the voter list sharing group "
            "ERIC, compared with Maryland and Colorado, which stayed. Covers 2009 to 2026."
        ),
        row_meaning="One place in one time period.",
    ),
    "fl_2012_2016_evid_5min_checkins": PlainWording(
        title="Early voting check-ins in Florida, 2012 and 2016",
        description=(
            "How many people checked in to vote early every five minutes in 12 Florida counties, "
            "and how long lines took to clear after polls closed at 7 p.m. It holds no personal "
            "details."
        ),
        row_meaning="One five-minute period at one early voting site.",
    ),
    "irs_990_election_grants_2021_2025": PlainWording(
        title="Private grants for election offices",
        description=(
            "Grants for election work that four nonprofits reported to the IRS: CTCL, CEIR, "
            "Democracy Fund and the Verified Voting Foundation. Grants from other groups aren't "
            "included."
        ),
        row_meaning="One grant on one tax return.",
    ),
    "irs_990_funder_filings_summary": PlainWording(
        title="Tax returns of election grant makers",
        description=(
            "Income, spending and assets from the tax returns of four nonprofits that fund "
            "election work: CTCL, CEIR, Democracy Fund and the Verified Voting Foundation."
        ),
        row_meaning="One tax return.",
    ),
    "jansa_dori_2004_2024": PlainWording(
        title="How easy it is to register to vote, by state",
        description=(
            "A score for each state's voter registration rules, and whether it belonged to the "
            "voter list sharing group ERIC, from 2004 to 2024. The scoring is by researcher Jansa"
            " (2026)."
        ),
        row_meaning="One state in one year.",
    ),
    "law_in_force_context": PlainWording(
        title="Other state election rules and their dates",
        description=(
            "State rules on handling mail ballots, checking signatures, helping voters in line "
            "and keeping voter lists, with the dates they applied. This isn't legal advice."
        ),
        row_meaning="One rule in one state for one period.",
    ),
    "law_in_force_elections": PlainWording(
        title="State voting laws on each Election Day",
        description=(
            "Which of 16 main voting rules applied in each state and D.C. on each federal "
            "Election Day from 2016 to 2026, such as voter ID and early voting. This isn't legal "
            "advice."
        ),
        row_meaning="One state on one Election Day.",
    ),
    "law_in_force_events": PlainWording(
        title="Changes to state voting laws",
        description=(
            "Dates when voting laws were passed, took effect, or were changed by officials or "
            "courts, with the legal citation. This isn't legal advice, and some changes may be "
            "missing."
        ),
        row_meaning="One change to one state's rules.",
    ),
    "law_in_force_master_panel": PlainWording(
        title="State voting laws with court orders and other sources",
        description=(
            "State voting rules on each Election Day, including temporary and court-ordered "
            "changes, compared with the Cost of Voting Index. Also has audit laws and lawsuit "
            "counts. This isn't legal advice."
        ),
        row_meaning="One state in one election year.",
    ),
    "macoupin_alliance_grant_items": PlainWording(
        title="How one Illinois county spent an election grant",
        description=(
            "What Macoupin County, Illinois, reported buying with its grant from the U.S. "
            "Alliance for Election Excellence. Covers this county only. One row is the total, so "
            "leave it out before you add."
        ),
        row_meaning="One item the county paid for, or the total.",
    ),
    "mail_lifecycle_birdie_disparities_k11": PlainWording(
        title="Mail ballots rejected, late or fixed, by race",
        description=(
            "How often mail ballots were rejected, arrived late or were corrected, by the race "
            "voters reported for themselves. Groups under 11 people are hidden, so counties may "
            "not add up to the state."
        ),
        row_meaning="One racial or ethnic group and one measure, in one state or county and year.",
    ),
    "mail_lifecycle_funnel_7state": PlainWording(
        title="What happened to mail ballots in seven states",
        description=(
            "How many mail ballots were requested, sent, returned, rejected, fixed and counted in"
            " North Carolina, Maine, Georgia, Pennsylvania, Florida, California and Washoe "
            "County, Nevada. States count some steps differently."
        ),
        row_meaning="One way of returning a mail ballot, in one place and election.",
    ),
    "mail_lifecycle_late_risk": PlainWording(
        title="Estimated risk of late mail ballots by county",
        description=(
            "Estimates of how likely mail ballots are to arrive late in 2024 and 2026, using mail"
            " delivery scores, postal changes and storms. The risk scores come from a statistical"
            " model. They aren't counts of late ballots."
        ),
        row_meaning="One county and way of returning ballots, in one election year.",
    ),
    "mart_1_turnout_residual_votes": PlainWording(
        title="Voter turnout and uncounted votes by state",
        description=(
            "Turnout and ballots with no valid vote for president, by state and year. Combines "
            "the federal election survey, election results and other sources, which may count "
            "voters differently."
        ),
        row_meaning="One state in one year.",
    ),
    "mart_2_mail_rejection_lost_votes": PlainWording(
        title="Mail ballots rejected and fixed, by county",
        description=(
            "Mail ballots returned, rejected and corrected in each county, with mail delivery "
            "scores and storm risk. Ballots that were never returned aren't counted as rejected. "
            "Some risk figures are estimates."
        ),
        row_meaning="One county in one election year.",
    ),
    "mart_3_list_maintenance_policy": PlainWording(
        title="Voter roll removals by county",
        description=(
            "How many people were removed from voter lists and why, with state policies. Also "
            "flags places with more removals than expected. That is an estimate and doesn't show "
            "anything was done wrong."
        ),
        row_meaning="One county in one election year.",
    ),
    "mart_4_polling_access_voter_exp": PlainWording(
        title="Polling places, drop boxes and waits by county",
        description=(
            "Polling places, drop boxes, poll workers, distance and wait times in each county. "
            "Combines many sources. Some wait times are estimates."
        ),
        row_meaning="One county in one election year.",
    ),
    "mart_5_tech_audits_certification": PlainWording(
        title="Voting equipment and election audits by state",
        description=(
            "Voting equipment, federal certification and post-election audit laws in each state, "
            "from Verified Voting, the Election Assistance Commission and others."
        ),
        row_meaning="One state in one year.",
    ),
    "mart_6_governance_finance_shocks": PlainWording(
        title="Election budgets, local control and disasters by county",
        description=(
            "What counties spent on elections, who runs them, and the storms and disasters they "
            "faced. Combines many sources. Counties report spending differently, so check before "
            "you compare."
        ),
        row_meaning="One county in one election year.",
    ),
    "mart_7_equity_disability_tribal_litigation": PlainWording(
        title="Voting access, disability and lawsuits by county",
        description=(
            "Race, disability, tribal lands, language help and voting rights lawsuits for each "
            "county. Combines many sources. Some figures apply to the whole state or are "
            "estimates."
        ),
        row_meaning="One county in one election year.",
    ),
    "mart_8_cd_rollups_cvr_forensics": PlainWording(
        title="Election figures by congressional district",
        description=(
            "County election figures shared out to congressional districts by population, with a "
            "low and high estimate, plus ballot records where available. These are estimates, "
            "because counties don't match district lines."
        ),
        row_meaning="One measure for one congressional district in one year.",
    ),
    "mart_9_vcu_jurisdictions": PlainWording(
        title="Election figures by town, city and local office",
        description=(
            "Voters, turnout, spending and equipment for the local offices that run elections, "
            "including towns that county data hides. Combines many sources. Detail varies by "
            "state."
        ),
        row_meaning="One local election office in one election year.",
    ),
    "mcdonald_eric_ebu_rct_summary": PlainWording(
        title="Did mailings to unregistered voters work?",
        description=(
            "Results of a study in Pennsylvania and Nevada that mailed people who could vote but "
            "weren't registered. Compares registration and turnout for people who got a mailing "
            "and those who didn't."
        ),
        row_meaning="One group of people in the study, either sent a mailing or not.",
    ),
    "medsl_countypres_clean": PlainWording(
        title="Presidential election results by county",
        description=(
            "Votes for president by county in 2020 and 2024, from the MIT Election Data and "
            "Science Lab. Tidied for use with the other datasets here."
        ),
        row_meaning="One county in one election.",
    ),
    "mi_wa_va_election_coa_actuals": PlainWording(
        title="Election spending in Michigan, Washington and Virginia",
        description=(
            "What local governments in three states spent only on elections, from their audited "
            "financial reports. Each state uses its own categories, so take care when you "
            "compare."
        ),
        row_meaning="One spending line for one local government in one year.",
    ),
    "nc_2020_2026_early_vote_site_daily": PlainWording(
        title="Early voting by site and day in North Carolina",
        description=(
            "How many people checked in or registered at each early voting site in North Carolina"
            " each day, from 2020 to 2026. It holds no personal details."
        ),
        row_meaning="One way of voting at one early voting site on one day.",
    ),
    "nc_2020_2026_polling_places": PlainWording(
        title="Polling places in North Carolina",
        description=(
            "Where people voted in North Carolina elections from 2020 to 2026, and which sites "
            "opened or closed between elections."
        ),
        row_meaning="One polling place in one election.",
    ),
    "nc_mail_arrival_county_race_k11": PlainWording(
        title="Mail ballots in North Carolina by county and race",
        description=(
            "Mail ballots that arrived or were rejected in each North Carolina county, by the "
            "race and ethnicity voters reported. Groups under 11 people are hidden."
        ),
        row_meaning="One group of voters and way of returning ballots, in one county and year.",
    ),
    "openfema_disasters": PlainWording(
        title="Major disasters declared before the 2024 election",
        description=(
            "Counties and tribal areas under a federal major disaster declaration before the "
            "November 2024 election, from FEMA. Other election years aren't included."
        ),
        row_meaning="One area in one disaster declaration.",
    ),
    "policy_survey": PlainWording(
        title="State election rules reported to the federal government",
        description=(
            "How each state told the Election Assistance Commission it runs elections: "
            "registration, mail voting, recounts and more. Answers are stored as codes, so check "
            "the column notes."
        ),
        row_meaning="One state in one survey year.",
    ),
    "polling_wait_times_mrp_county": PlainWording(
        title="Estimated voting wait times by county, 2024",
        description=(
            "Estimates of voting wait times in 2024, worked out by a statistical model from a "
            "national voter survey. Estimates that weren't reliable enough are hidden. These "
            "aren't measured times."
        ),
        row_meaning="One county in 2024.",
    ),
    "precinct_2026_rdh": PlainWording(
        title="Voting precincts for the 2026 election, early version",
        description=(
            "Early 2026 general election results and boundaries for some voting precincts, with "
            "voting-age population from the 2020 census. Many precincts are missing."
        ),
        row_meaning="One precinct in one election.",
    ),
    "precinct_block_weights_2024": PlainWording(
        title="2024 voting precincts matched to census blocks",
        description=(
            "How much of each 2020 census block belongs to each 2024 voting precinct. Where a "
            "precinct line cuts through a block, the split is an estimate."
        ),
        row_meaning="One precinct and one census block.",
    ),
    "precinct_crosswalk_2024": PlainWording(
        title="Voting precincts in the 2024 election",
        description=(
            "Voting precincts used in the 2024 general election in all 50 states and D.C., with "
            "population by race from the 2020 census. Some have no usable map and are marked."
        ),
        row_meaning="One precinct.",
    ),
    "precinct_monotone_ei_diagnostics": PlainWording(
        title="Limits on estimating how groups voted, 2024",
        description=(
            "How high or low each group's support could be, given only precinct totals. Use it to"
            " judge claims about how a racial or other group voted. These are estimates, not a "
            "record of individual votes."
        ),
        row_meaning="One group and contest in one county or state.",
    ),
    "purcell_litigation_cases": PlainWording(
        title="Lawsuits over voting and elections",
        description=(
            "Election and voting rights cases from four public trackers, with the court, any "
            "emergency request, and signs that the closeness of the election mattered. Links to "
            "court orders where available. Cases may be missing."
        ),
        row_meaning="One lawsuit.",
    ),
    "ri_2018_ds200_scanner_calibration": PlainWording(
        title="Ballot scanner speed and jams in Rhode Island, 2018",
        description=(
            "How long ballot scanners took and how often they jammed in Rhode Island's 2018 "
            "election, by precinct."
        ),
        row_meaning="One ballot scanner in one precinct.",
    ),
    "scotus_shadow_docket_elections": PlainWording(
        title="Emergency election cases at the Supreme Court",
        description=(
            "Emergency requests to the Supreme Court about voting, elections and district maps, "
            "and what the Court ordered. Cases may be missing."
        ),
        row_meaning="One emergency request or order.",
    ),
    "sentinel_churn_anomaly_scores": PlainWording(
        title="Counties with unusual voter roll changes",
        description=(
            "Estimates of which counties changed their voter rolls more than expected. A "
            "statistical model produced the scores. A high score is a reason to look closer. It "
            "doesn't show anything was done wrong."
        ),
        row_meaning="One county in one year, from one type of source.",
    ),
    "sentinel_voter_churn_k11": PlainWording(
        title="Voter roll changes in selected counties",
        description=(
            "How many voters were added, removed or changed on the rolls of selected counties "
            "over time. Groups under 11 people are hidden, and it holds no personal details."
        ),
        row_meaning="One type of change for one group in one county and period.",
    ),
    "socrata_county_polls_dropboxes_w7d": PlainWording(
        title="Polling places and ballot drop boxes in selected counties",
        description=(
            "Locations published on selected counties' open data websites, plus daily early "
            "voting numbers for Fulton County, Georgia. Most counties aren't included."
        ),
        row_meaning="One location, or one early voting site on one day.",
    ),
    "state_comptroller_elections": PlainWording(
        title="Local election spending in New York, Wisconsin and Connecticut",
        description=(
            "What local governments reported spending on elections and general government in "
            "three states. Each state uses its own categories, so take care when you compare."
        ),
        row_meaning="One spending line for one local government in one year.",
    ),
    "state_cvap_1yr": PlainWording(
        title="Citizens old enough to vote, by state",
        description=(
            "Census Bureau estimates of citizens aged 18 or older in each state, by year. Each "
            "estimate has a margin of error."
        ),
        row_meaning="One state in one year.",
    ),
    "street_50state_sigrej_2010_2022": PlainWording(
        title="Mail ballots rejected over signatures, 2010 to 2022",
        description=(
            "How many mail ballots each state rejected because of a signature problem, and "
            "whether voters could fix it, from 2010 to 2022. From a research dataset by Street."
        ),
        row_meaning="One state in one election year.",
    ),
    "tenex_hourly_checkins_2024_2026": PlainWording(
        title="Voter check-ins by hour in 18 places",
        description=(
            "How many people checked in to vote each hour, from public dashboards for 18 places "
            "that use Tenex software. Covers early voting and Election Day, 2024 to 2026. The "
            "counts are unofficial."
        ),
        row_meaning="One hour in one county.",
    ),
    "tenex_wayback_wait_snapshots": PlainWording(
        title="Past wait times at polling places in selected counties",
        description=(
            "Wait times shown on some counties' public dashboards at certain moments, recovered "
            "from the Internet Archive. Many moments and places are missing."
        ),
        row_meaning="One polling place at one moment.",
    ),
    "timeseries": PlainWording(
        title="Federal election survey by local office",
        description=(
            "What local election offices reported to the Election Assistance Commission about "
            "registration, voting by mail, turnout and rejected ballots, election by election. In"
            " some early years, a zero may mean the answer was missing."
        ),
        row_meaning="One election office in one election year.",
    ),
    "transparency_scorecard_jurisdiction": PlainWording(
        title="How fully local offices answered the election survey",
        description=(
            "How many questions each local office answered in the federal election survey. It "
            "measures missing answers, not how well elections were run."
        ),
        row_meaning="One election office in one election year.",
    ),
    "transparency_scorecard_state": PlainWording(
        title="How fully states answered the election survey",
        description=(
            "How many questions each state's offices answered in the federal election survey, and"
            " how often they said data wasn't available. It measures missing answers, not how "
            "well elections were run."
        ),
        row_meaning="One state in one election year.",
    ),
    "tx_sb1_mail_rejections_county": PlainWording(
        title="Mail ballots rejected under Texas's 2021 voting law",
        description=(
            "Mail ballots and ballot applications rejected in Texas counties under Senate Bill 1,"
            " with the reason. Groups under 11 people are hidden."
        ),
        row_meaning="One rejection reason in one county and election.",
    ),
    "ucs_7county_precinct_rejections": PlainWording(
        title="Rejected ballots by precinct in selected counties",
        description=(
            "Turnout and rejected ballots by precinct in seven counties in closely fought states,"
            " for 2016, 2020 and 2024. From the Union of Concerned Scientists."
        ),
        row_meaning="One precinct in one election.",
    ),
    "usda_ers_ersct_2025": PlainWording(
        title="What drives each county's economy",
        description=(
            "The Agriculture Department's 2025 labels for each county, such as farming, mining or"
            " lasting poverty. Connecticut appears under both its old and new areas, so choose "
            "one before you count."
        ),
        row_meaning="One county.",
    ),
    "usda_ers_rucc_2023": PlainWording(
        title="How rural or urban each county is, by population",
        description=(
            "The Agriculture Department's 2023 rural-urban codes. They sort counties by the size "
            "of their cities and whether they are next to a metro area."
        ),
        row_meaning="One county.",
    ),
    "usda_ers_uic_2024": PlainWording(
        title="How close each county is to a city",
        description=(
            "The Agriculture Department's 2024 urban influence codes. They sort counties by their"
            " links to larger cities and towns."
        ),
        row_meaning="One county.",
    ),
    "usps_3d_base_service_standards_202611": PlainWording(
        title="Expected mail delivery times between areas",
        description=(
            "How many days the Postal Service allows for First-Class and Priority Mail between "
            "areas, starting November 1, 2026. These are targets, not actual delivery times."
        ),
        row_meaning="One sending area and one receiving area, by first three ZIP Code digits.",
    ),
    "usps_district_tail_variance_fy21_fy26": PlainWording(
        title="How late the mail runs, by postal district",
        description=(
            "The share of First-Class letters that arrived on time or within one, two or three "
            "days after, by postal district, for fiscal years 2021 to 2026. From Postal Service "
            "reports."
        ),
        row_meaning="One postal district, larger area or the whole country, in one quarter.",
    ),
    "usps_fast_facility_routing_2026": PlainWording(
        title="Which mail plant handles each ZIP Code",
        description=(
            "The postal plant that processes letters for each ZIP Code in 2026, with the "
            "straight-line distance. Marks rural areas more than 50 miles away."
        ),
        row_meaning="One ZIP Code.",
    ),
    "usps_rto_county_exposure_2026": PlainWording(
        title="Counties affected by later mail pickup",
        description=(
            "How much of each county is more than 50 miles from a mail plant, where the Postal "
            "Service's 2026 changes can mean later pickup. It shows who may be affected, not "
            "actual delays."
        ),
        row_meaning="One county.",
    ),
    "usps_spm_county_rollup": PlainWording(
        title="Mail delivery on time by county",
        description=(
            "How often election mail and First-Class letters arrived on time around Election Day."
            " County figures are estimates, worked out from scores for larger postal areas."
        ),
        row_meaning="One county and type of mail in one week.",
    ),
    "usps_spm_zcta3": PlainWording(
        title="Mail delivery on time by ZIP Code area",
        description=(
            "How often election mail and First-Class letters arrived on time each week, for areas"
            " that share the first three ZIP Code digits. From the Postal Service."
        ),
        row_meaning="One ZIP Code area and type of mail in one week.",
    ),
    "verified_voting_2024": PlainWording(
        title="Voting equipment used in 2024",
        description=(
            "The voting machines and ballot scanners each local office used in 2024, from the "
            "nonprofit Verified Voting."
        ),
        row_meaning="One local election office.",
    ),
    "verified_voting_audit_recount_laws": PlainWording(
        title="State laws on election audits and recounts",
        description=(
            "What each state's law says about checking ballots after an election and about "
            "recounts, from the nonprofit Verified Voting. This isn't legal advice."
        ),
        row_meaning="One state.",
    ),
    "verified_voting_dre_audit_2024_jurisdiction": PlainWording(
        title="Voting machines without paper records, by local office",
        description=(
            "Compares two sources on where voters used machines with no paper record in 2024: the"
            " federal election survey and Verified Voting. Shows where they disagree."
        ),
        row_meaning="One local election office.",
    ),
    "verified_voting_dre_audit_2024_state": PlainWording(
        title="Voting machines without paper records, by state",
        description=(
            "Compares two sources on where voters used machines with no paper record in 2024: the"
            " federal election survey and Verified Voting. Shows how often they agree in each "
            "state."
        ),
        row_meaning="One state.",
    ),
    "vra_sec203": PlainWording(
        title="Where ballots must be offered in other languages",
        description=(
            "States, counties and towns that must offer voting help in a language besides English"
            " under Section 203 of the Voting Rights Act, as the Census Bureau decided in 2021."
        ),
        row_meaning="One place and one language.",
    ),
    "wa_signature_late_rejections": PlainWording(
        title="Late and mismatched mail ballots in Washington, by race",
        description=(
            "Mail ballots rejected in Washington state for arriving late or for signature "
            "problems. Voters' race was estimated from their names, so treat the group figures "
            "with care."
        ),
        row_meaning="One group in one county and election.",
    ),
    "wi_md_or_az_mail_returns_2024_2026": PlainWording(
        title="Mail ballots returned in four states",
        description=(
            "Mail ballots sent and returned in Wisconsin, Maryland, Oregon and Maricopa County, "
            "Arizona, for 2024 and 2026. States report at different times and in different ways."
        ),
        row_meaning="One place, and party where reported, on one report date.",
    ),
}
