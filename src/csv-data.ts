import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseCsv } from "./csv-parse.js";

export { parseCsv };

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DATA_DIR = path.join(__dirname, "data");

export function loadJsonFile<T>(filename: string): T {
  const raw = fs.readFileSync(path.join(DATA_DIR, filename), "utf-8");
  return JSON.parse(raw) as T;
}

export function loadJsonlFile<T>(filename: string): T[] {
  const raw = fs.readFileSync(path.join(DATA_DIR, filename), "utf-8");
  return raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => JSON.parse(line) as T);
}

export function loadCsvFile(filename: string): Array<Record<string, string>> {
  const raw = fs.readFileSync(path.join(DATA_DIR, filename), "utf-8");
  return parseCsv(raw);
}

export interface MartCatalogEntry {
  id: string;
  table: string;
  domain: string;
  description: string;
}

export const ANALYTICAL_MARTS: readonly MartCatalogEntry[] = [
  {
    id: "mart_1",
    table: "mart_1_turnout_residual_votes.parquet",
    domain: "Turnout & Residual Votes",
    description:
      "EAVS state/county turnout + UF VEP + MIT EPI + FEC + MEDSL Presidential/Senate residual vote rates.",
  },
  {
    id: "mart_2",
    table: "mart_2_mail_rejection_lost_votes.parquet",
    domain: "Mail Voting & Lifecycle",
    description:
      "EAVS mail sent/returned/rejected/cured + 7-state mail lifecycle funnel + USPS SPM Election Mail + postal/storm late-risk tiers.",
  },
  {
    id: "mart_3",
    table: "mart_3_list_maintenance_policy.parquet",
    domain: "List Maintenance & Policy",
    description:
      "EAVS A12e (remov_novote) + ERIC timeline + COVI + SDI 2.0 + MAP + LegiScan/OpenStates legislation + Expected-Churn detector.",
  },
  {
    id: "mart_4",
    table: "mart_4_polling_access_voter_exp.parquet",
    domain: "Polling Access & Experience",
    description:
      "PublicI 2012-2020 + 50-feed National Polling/Drop-Box Registry + MIT SPAE 2024 + Cumulative CES + scale-separated live wait telemetry.",
  },
  {
    id: "mart_5",
    table: "mart_5_tech_audits_certification.parquet",
    domain: "Technology, Audits & Cert",
    description:
      "Verified Voting 2006-2026 equipment & Audit Laws 2022-2026 + EAC VVSG/VSTL + Federal Register EAC notices + state RLA/audits.",
  },
  {
    id: "mart_6",
    table: "mart_6_governance_finance_shocks.parquet",
    domain: "Governance, Finance & Shocks",
    description:
      "Mohr + CTCL + USAspending HAVA + CA SCO + harmonized COA election budgets + OpenFEMA 2004-2026 + NOAA Storm Events 2004-2026.",
  },
  {
    id: "mart_7",
    table: "mart_7_equity_disability_tribal_litigation.parquet",
    domain: "Equity, Tribal & Litigation",
    description:
      "Self-reported race/SVRA anchors + CDC SVI + ACS B18101/S1810 + Hur-Achen CPS Disability + Tribal AIANNH/CVAP + UMich VRA Section 2 + CourtListener v4.",
  },
  {
    id: "mart_8",
    table: "mart_8_cd_rollups_cvr_forensics.parquet",
    domain: "CD Rollups & CVR Forensics",
    description:
      "CD118/CD119/CD120 county-to-district rollups via sharp Manski bounds + bitemporal precinct-to-block spine + Open CVR ballot forensics.",
  },
  {
    id: "mart_9",
    table: "mart_9_vcu_jurisdictions.parquet",
    domain: "VCU & Town Jurisdictions",
    description:
      "Native Vote-Counting Unit (town/municipality/board) EAVS & companion analytics across NE, WI, IL, MO, and NYC with statistical-county rollup isolation.",
  },
];
