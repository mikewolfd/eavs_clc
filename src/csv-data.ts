import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const DATA_DIR = path.join(__dirname, "data");
export const EAVS_ASSETS_DIR = path.resolve(__dirname, "..", "eavs", "assets");

/**
 * Resolves a packaged CSV asset, preferring the canonical checkout copy under
 * `eavs/assets/` when available and falling back to bundled `DATA_DIR`.
 */
export function resolveCsvPath(filename: string): string {
  const canonicalPath = path.join(EAVS_ASSETS_DIR, filename);
  if (fs.existsSync(canonicalPath)) {
    return canonicalPath;
  }
  return path.join(DATA_DIR, filename);
}

/** Minimal RFC-4180 CSV parser handling quoted fields and escaped double quotes. */
export function parseCsv(content: string): Array<Record<string, string>> {
  const rows: string[][] = [];
  let row: string[] = [];
  let field = "";
  let inQuotes = false;

  for (let i = 0; i < content.length; i++) {
    const ch = content[i]!;
    if (inQuotes) {
      if (ch === '"') {
        if (content[i + 1] === '"') {
          field += '"';
          i += 1;
        } else {
          inQuotes = false;
        }
      } else {
        field += ch;
      }
      continue;
    }

    if (ch === '"') {
      inQuotes = true;
    } else if (ch === ",") {
      row.push(field);
      field = "";
    } else if (ch === "\n") {
      row.push(field);
      rows.push(row);
      row = [];
      field = "";
    } else if (ch === "\r") {
      // ignore CR in CRLF
    } else {
      field += ch;
    }
  }

  if (field.length > 0 || row.length > 0) {
    row.push(field);
    rows.push(row);
  }

  const nonEmpty = rows.filter((r) => r.some((cell) => cell.length > 0));
  if (nonEmpty.length === 0) {
    return [];
  }

  const headers = nonEmpty[0]!.map((h) => h.trim());
  return nonEmpty.slice(1).map((cells) => {
    const record: Record<string, string> = {};
    for (let i = 0; i < headers.length; i++) {
      const header = headers[i]!;
      record[header] = cells[i] ?? "";
    }
    return record;
  });
}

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
  const raw = fs.readFileSync(resolveCsvPath(filename), "utf-8");
  return parseCsv(raw);
}

/**
 * Canonical sub-county / vote-counting unit (VCU) dimension table
 * (`dim_vcu_jurisdiction.parquet`) pairing NIST SP 1500-100r2 ReportingUnits
 * with `mart_9_vcu_jurisdictions.parquet`.
 */
export const VCU_DIMENSION_TABLE = "dim_vcu_jurisdiction.parquet";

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
      "CD118/CD119/CD120 county-to-district and direct VCU/precinct-to-district rollups via sharp Manski bounds + bitemporal precinct-to-block spine + Open CVR ballot forensics.",
  },
  {
    id: "mart_9",
    table: "mart_9_vcu_jurisdictions.parquet",
    domain: "Town & VCU Jurisdictions",
    description:
      "Native town, city, township, and municipal-board EAVS grain for New England (CT/MA/ME/NH/RI/VT), Wisconsin, and IL/MO boards, paired with dim_vcu_jurisdiction.parquet, state portals, Verified Voting equipment, PublicI polling, Mohr/comptroller finance, IRS 990 grants, VRA Section 203 MCD coverage, and VT/small-N guards.",
  },
];
