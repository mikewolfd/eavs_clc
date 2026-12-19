export const ALLOWED_TELEMETRY_KEYS = [
  "site_id",
  "facility_name",
  "county_fips_2022",
  "state_abbr",
  "lat",
  "lon",
  "wait_minutes",
  "wait_category",
  "wait_measurement_type",
  "people_in_line",
  "site_status",
  "source_edit_utc",
  "polled_utc",
] as const;

export type AllowedTelemetryKey = (typeof ALLOWED_TELEMETRY_KEYS)[number];
export type WaitMeasurementType = "continuous" | "coded_interval_right_censored";
export type FeedAdapter = "arcgis_feature_layer" | "tenex_mapbox_html";
export type PollScheduleMode = "active_window" | "disabled_off_cycle";
export type TenexDashboardKind = "election_day" | "early_voting";

export interface WaitTimeRecord {
  site_id: string;
  facility_name: string | null;
  county_fips_2022: string;
  state_abbr: string;
  lat: number | null;
  lon: number | null;
  wait_minutes: number | null;
  wait_category: string | null;
  wait_measurement_type: WaitMeasurementType;
  people_in_line: number | null;
  site_status: string | null;
  source_edit_utc: string | null;
  polled_utc: string;
}

export interface FeedFieldMap {
  site_id: string[];
  site_id_composite?: string[];
  facility_name: string[];
  wait_minutes: string[];
  wait_category: string[];
  people_in_line: string[];
  site_status: string[];
  source_edit_utc: string[];
}

export interface FeedConfig {
  feed_id: string;
  adapter?: FeedAdapter;
  poll_schedule?: PollScheduleMode;
  default_election_date?: string;
  default_dashboard_kind?: TenexDashboardKind;
  jurisdiction_name: string;
  county_fips_2022: string;
  state_abbr: string;
  wait_measurement_type: WaitMeasurementType;
  layer_url: string;
  where: string;
  out_fields: string[];
  field_map: FeedFieldMap;
  wait_code_labels?: Record<string, string>;
  status_code_labels?: Record<string, string>;
  notes?: string;
}

export interface FeedRegistry {
  schema_version: string;
  tier_mode_default: string;
  max_free_tier_feeds: number;
  feeds: FeedConfig[];
}

export interface ArcGisFeature {
  attributes?: Record<string, unknown> | null;
  geometry?: {
    x?: unknown;
    y?: unknown;
  } | null;
}

const FORBIDDEN_OUT_FIELD_RE =
  /^(?:contact|poc)\d*$|(^|_)(editor\d*|creator\d*|last_?edit(?:ed)?_?user\d*|last_?editor\d*|edit(?:ed)?_?user\d*|creat(?:e|ed)_?user\d*|modified_?by\d*|updated_?by\d*|last_?edit(?:ed)?_?by\d*|edited_?by\d*|created_?by\d*|contact\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|person|user|addr(?:ess)?|info|num(?:ber)?)\d*|poc\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|contact|person|user|addr(?:ess)?|info|num(?:ber)?)\d*|personal_?e_?mail\d*|e_?mail(?:_?addr(?:ess)?)?\d*|phone(?:_?num(?:ber)?)?\d*|tel(?:ephone)?(?:_?num(?:ber)?)?\d*|mobile(?:_?num(?:ber)?)?\d*|cell(?:_?phone|_?num(?:ber)?)?\d*|fax(?:_?num(?:ber)?)?\d*|(?:staff|clerk)_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|contact)\d*|ssn\d*|social_?sec(?:urity)?\d*|dob|date_?of_?birth|birth_?date|birth_?year|voter_?id\d*|sos_?voter|ncid|county_?voter_?id|drivers?_?lic(?:ense)?|(?:ip|remote)_?addr(?:ess)?|user_?ip|first_?name|last_?name|middle_?name|full_?name|voter_?name|(?:home|street|res|mail(?:ing)?)_?addr(?:ess)?\d*)($|_)/i;

const SINGLE_MINUTES_RE = /^(\d+(?:\.\d+)?)\s*(?:min|mins|minute|minutes)?$/i;
const NO_WAIT_RE = /^(?:no\s*wait(?:\s*time)?|none)$/i;
const MIN_VALID_EPOCH_MS = Date.UTC(2000, 0, 1);
const MAX_VALID_EPOCH_MS = Date.UTC(2100, 0, 1);
const SAFE_SEGMENT_RE = /[^a-zA-Z0-9_-]+/g;

function normalizeIdentifier(raw: string): string {
  return raw
    .trim()
    .replace(/([A-Z]+)([A-Z][a-z])/g, "$1_$2")
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .replace(/[\s\-./]+/g, "_")
    .replace(/_+/g, "_")
    .replace(/^_+|_+$/g, "")
    .toLowerCase();
}

export function isForbiddenPiiField(fieldName: string): boolean {
  const norm = normalizeIdentifier(fieldName);
  return FORBIDDEN_OUT_FIELD_RE.test(norm);
}

export function assertSafeOutFields(feedId: string, outFields: readonly string[]): void {
  if (outFields.length === 0) {
    throw new Error(`Feed ${feedId} must declare an explicit non-empty out_fields allowlist.`);
  }
  for (const field of outFields) {
    const trimmed = field.trim();
    if (!trimmed || trimmed === "*") {
      throw new Error(`Feed ${feedId} cannot use wildcard or empty out_fields entry: ${field}`);
    }
    if (isForbiddenPiiField(trimmed)) {
      throw new Error(`Feed ${feedId} requested forbidden PII/audit column in out_fields: ${trimmed}`);
    }
  }
}

function getAttrValue(attrs: Record<string, unknown>, key: string): unknown {
  if (Object.prototype.hasOwnProperty.call(attrs, key)) {
    return attrs[key];
  }
  const targetLow = key.toLowerCase();
  for (const [k, v] of Object.entries(attrs)) {
    if (k.toLowerCase() === targetLow) {
      return v;
    }
  }
  return undefined;
}

function pickFirstNonEmpty(attrs: Record<string, unknown>, candidates: readonly string[]): unknown {
  for (const key of candidates) {
    const val = getAttrValue(attrs, key);
    if (val === undefined || val === null) {
      continue;
    }
    if (typeof val === "string" && val.trim() === "") {
      continue;
    }
    return val;
  }
  return null;
}

function buildSiteToken(
  attrs: Record<string, unknown>,
  fieldMap: FeedFieldMap,
  fallbackIndex: number,
): string {
  if (fieldMap.site_id_composite && fieldMap.site_id_composite.length > 0) {
    const parts: string[] = [];
    for (const key of fieldMap.site_id_composite) {
      const val = getAttrValue(attrs, key);
      if (val !== undefined && val !== null) {
        const trimmed = String(val).trim();
        if (trimmed !== "") {
          parts.push(trimmed);
        }
      }
    }
    if (parts.length > 0) {
      return parts.join(":");
    }
  }
  const rawSiteId = pickFirstNonEmpty(attrs, fieldMap.site_id);
  return rawSiteId !== null ? String(rawSiteId).trim() : `row_${fallbackIndex}`;
}

export function parseWaitMinutes(raw: unknown): number | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  if (typeof raw === "number") {
    if (!Number.isFinite(raw) || raw < 0 || raw > 1440) {
      return null;
    }
    return Math.round(raw * 100) / 100;
  }
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (!trimmed) {
      return null;
    }
    if (NO_WAIT_RE.test(trimmed)) {
      return 0;
    }
    const match = SINGLE_MINUTES_RE.exec(trimmed);
    if (match && match[1] !== undefined) {
      const parsed = Number.parseFloat(match[1]);
      if (Number.isFinite(parsed) && parsed >= 0 && parsed <= 1440) {
        return Math.round(parsed * 100) / 100;
      }
    }
  }
  return null;
}

export function parseWaitCategory(
  raw: unknown,
  waitCodeLabels?: Record<string, string>,
): string | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  const key = String(raw).trim();
  if (!key) {
    return null;
  }
  if (waitCodeLabels && Object.prototype.hasOwnProperty.call(waitCodeLabels, key)) {
    const label = waitCodeLabels[key];
    return label ? label.trim() : null;
  }
  if (typeof raw === "string") {
    if (SINGLE_MINUTES_RE.test(key)) {
      return null;
    }
    return key.slice(0, 120);
  }
  return null;
}

export function parsePeopleInLine(raw: unknown): number | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  const num =
    typeof raw === "number"
      ? raw
      : typeof raw === "string" && /^\d+$/.test(raw.trim())
        ? Number.parseInt(raw.trim(), 10)
        : Number.NaN;
  if (!Number.isFinite(num) || num < 0 || num > 100000) {
    return null;
  }
  return Math.trunc(num);
}

export function parseSiteStatus(
  raw: unknown,
  statusCodeLabels?: Record<string, string>,
): string | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  const key = String(raw).trim();
  if (!key) {
    return null;
  }
  if (statusCodeLabels && Object.prototype.hasOwnProperty.call(statusCodeLabels, key)) {
    const label = statusCodeLabels[key];
    return label ? label.trim() : null;
  }
  return key.slice(0, 120);
}

export function parseSourceEditUtc(raw: unknown): string | null {
  if (raw === null || raw === undefined) {
    return null;
  }
  if (typeof raw === "number") {
    if (!Number.isFinite(raw)) {
      return null;
    }
    const ms = raw > 1e11 ? raw : raw * 1000;
    if (ms < MIN_VALID_EPOCH_MS || ms > MAX_VALID_EPOCH_MS) {
      return null;
    }
    return new Date(ms).toISOString();
  }
  if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (!trimmed) {
      return null;
    }
    if (/^\d{10,13}$/.test(trimmed)) {
      const numeric = Number.parseInt(trimmed, 10);
      const ms = trimmed.length >= 12 ? numeric : numeric * 1000;
      if (ms >= MIN_VALID_EPOCH_MS && ms <= MAX_VALID_EPOCH_MS) {
        return new Date(ms).toISOString();
      }
      return null;
    }
    const parsedMs = Date.parse(trimmed);
    if (Number.isFinite(parsedMs) && parsedMs >= MIN_VALID_EPOCH_MS && parsedMs <= MAX_VALID_EPOCH_MS) {
      return new Date(parsedMs).toISOString();
    }
  }
  return null;
}

export function parseCoordinates(
  geometry: ArcGisFeature["geometry"],
): { lat: number | null; lon: number | null } {
  if (!geometry) {
    return { lat: null, lon: null };
  }
  const lat = typeof geometry.y === "number" ? geometry.y : Number.NaN;
  const lon = typeof geometry.x === "number" ? geometry.x : Number.NaN;
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
    return { lat: null, lon: null };
  }
  if (lat < -90 || lat > 90 || lon < -180 || lon > 180) {
    return { lat: null, lon: null };
  }
  if (Math.abs(lat) < 1e-6 && Math.abs(lon) < 1e-6) {
    return { lat: null, lon: null };
  }
  return {
    lat: Math.round(lat * 1e6) / 1e6,
    lon: Math.round(lon * 1e6) / 1e6,
  };
}

/**
 * Return true when an upstream feature is an empty placeholder shell row
 * (no facility name, no valid coordinates, and no wait or queue telemetry).
 */
export function isEmptyShellRecord(rec: WaitTimeRecord): boolean {
  return (
    rec.facility_name === null &&
    rec.lat === null &&
    rec.lon === null &&
    rec.wait_minutes === null &&
    rec.wait_category === null &&
    rec.people_in_line === null
  );
}

/**
 * Normalize one upstream ArcGIS feature using strict positive allowlist projection.
 * Constructs a fresh 13-field WaitTimeRecord so unlisted upstream fields (Editor,
 * Creator, last_edited_user, pocname, pocphone, pocemail, CONTACT, EMAIL, PHONE)
 * can never leak into R2 or D1.
 */
export function normalizeFeature(
  feature: ArcGisFeature,
  feed: FeedConfig,
  polledUtc: string,
  fallbackIndex: number,
): WaitTimeRecord {
  const attrs: Record<string, unknown> =
    feature.attributes && typeof feature.attributes === "object" ? feature.attributes : {};

  const siteToken = buildSiteToken(attrs, feed.field_map, fallbackIndex);
  const rawName = pickFirstNonEmpty(attrs, feed.field_map.facility_name);
  const rawWaitMin = pickFirstNonEmpty(attrs, feed.field_map.wait_minutes);
  const rawWaitCat = pickFirstNonEmpty(attrs, feed.field_map.wait_category);
  const rawPeople = pickFirstNonEmpty(attrs, feed.field_map.people_in_line);
  const rawStatus = pickFirstNonEmpty(attrs, feed.field_map.site_status);
  const rawEdit = pickFirstNonEmpty(attrs, feed.field_map.source_edit_utc);
  const { lat, lon } = parseCoordinates(feature.geometry);

  return {
    site_id: `${feed.feed_id}:${siteToken}`,
    facility_name: rawName !== null ? String(rawName).trim().slice(0, 200) : null,
    county_fips_2022: feed.county_fips_2022,
    state_abbr: feed.state_abbr,
    lat,
    lon,
    wait_minutes: parseWaitMinutes(rawWaitMin),
    wait_category: parseWaitCategory(rawWaitCat, feed.wait_code_labels),
    wait_measurement_type: feed.wait_measurement_type,
    people_in_line: parsePeopleInLine(rawPeople),
    site_status: parseSiteStatus(rawStatus, feed.status_code_labels),
    source_edit_utc: parseSourceEditUtc(rawEdit),
    polled_utc: polledUtc,
  };
}

export function buildTickR2Key(electionId: string, polledAt: Date): string {
  const safeElection =
    electionId
      .trim()
      .replace(SAFE_SEGMENT_RE, "_")
      .replace(/^_+|_+$/g, "")
      .slice(0, 64)
      .replace(/_+$/, "") || "staging_canary";
  const yyyy = String(polledAt.getUTCFullYear()).padStart(4, "0");
  const mm = String(polledAt.getUTCMonth() + 1).padStart(2, "0");
  const dd = String(polledAt.getUTCDate()).padStart(2, "0");
  const hh = String(polledAt.getUTCHours()).padStart(2, "0");
  const min = String(polledAt.getUTCMinutes()).padStart(2, "0");
  return `raw/${safeElection}/${yyyy}/${mm}/${dd}/${hh}_${min}.ndjson.gz`;
}

export function serializeAllowlistedNdjson(records: readonly WaitTimeRecord[]): string {
  if (records.length === 0) {
    return "";
  }
  const lines: string[] = new Array(records.length);
  for (let i = 0; i < records.length; i++) {
    const rec = records[i]!;
    const projected: Record<AllowedTelemetryKey, string | number | null> = {
      site_id: rec.site_id,
      facility_name: rec.facility_name,
      county_fips_2022: rec.county_fips_2022,
      state_abbr: rec.state_abbr,
      lat: rec.lat,
      lon: rec.lon,
      wait_minutes: rec.wait_minutes,
      wait_category: rec.wait_category,
      wait_measurement_type: rec.wait_measurement_type,
      people_in_line: rec.people_in_line,
      site_status: rec.site_status,
      source_edit_utc: rec.source_edit_utc,
      polled_utc: rec.polled_utc,
    };
    lines[i] = JSON.stringify(projected);
  }
  return `${lines.join("\n")}\n`;
}

export async function gzipUtf8(text: string): Promise<Uint8Array> {
  const encoder = new TextEncoder();
  const rawBytes = encoder.encode(text);
  const stream = new Blob([rawBytes]).stream().pipeThrough(new CompressionStream("gzip"));
  const compressedBuffer = await new Response(stream).arrayBuffer();
  return new Uint8Array(compressedBuffer);
}

const TENEX_EMAIL_RE = /[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/gi;
const TENEX_PHONE_RE = /(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}\b/g;
const TENEX_NO_DATA_RE = /^(?:na|n\/a|none|no\s*data(?:\s*available(?:\s*today)?)?|-+)$/i;
const TENEX_VALID_WAIT_TEXT_RE =
  /^(?:[<>]=?\s*\d{1,3}|\d{1,3}\s*(?:-|to)\s*\d{1,3}|\d{1,3}\+?)(?:\s*(?:min|mins|minute|minutes))?$/i;
const ISO_DATE_RE = /\b(20\d{2}-\d{2}-\d{2})\b/;
const MAX_JS_LITERAL_SCAN = 8192;

export interface TenexUrlContext {
  electionDate?: string | null;
  dashboardKind?: TenexDashboardKind | null;
}

/**
 * Derive an ISO YYYY-MM-DD election date from an active D1 election_calendar row
 * (preferring an explicit date in election_id, else deriving Election Day from window_end_utc).
 */
export function resolveElectionDateFromWindow(
  electionId: string | null,
  windowEndUtc: string | null,
): string | null {
  if (electionId) {
    const m = ISO_DATE_RE.exec(electionId);
    if (m && m[1]) {
      return m[1];
    }
  }
  if (windowEndUtc) {
    const parsedMs = Date.parse(windowEndUtc);
    if (Number.isFinite(parsedMs)) {
      const endDate = new Date(parsedMs);
      // US Election Night windows frequently close early morning UTC the next calendar day
      // (e.g., 2028-11-08T06:00:00Z for Election Day 2028-11-07).
      const adjustedMs = endDate.getUTCHours() < 12 ? parsedMs - 12 * 3600 * 1000 : parsedMs;
      return new Date(adjustedMs).toISOString().slice(0, 10);
    }
  }
  return null;
}

/**
 * Infer Early Voting vs Election Day dashboard kind from current UTC date vs election date.
 */
export function inferTenexDashboardKind(
  nowIso: string,
  electionDate: string | null,
): TenexDashboardKind {
  if (!electionDate) {
    return "election_day";
  }
  const nowDay = nowIso.slice(0, 10);
  return nowDay < electionDate ? "early_voting" : "election_day";
}

/**
 * Resolve concrete HTTPS URL for any feed, expanding Tenex URL templates
 * (`{election_date}` and `{dashboard_file}`) from the active election window or defaults.
 */
export function resolveFeedUrl(feed: FeedConfig, context?: TenexUrlContext): string {
  if (feed.adapter !== "tenex_mapbox_html") {
    return feed.layer_url;
  }
  let url = feed.layer_url;
  const electionDate =
    (context?.electionDate && ISO_DATE_RE.test(context.electionDate)
      ? context.electionDate
      : null) ??
    feed.default_election_date ??
    "2026-11-03";
  const dashboardKind: TenexDashboardKind =
    context?.dashboardKind ?? feed.default_dashboard_kind ?? "election_day";
  const dashboardFile =
    dashboardKind === "early_voting"
      ? "Early%20Voting%20Dashboard.html"
      : "Election%20Day%20Voting%20Dashboard.html";
  url = url.replace("{election_date}", electionDate);
  url = url.replace("{dashboard_file}", dashboardFile);
  return url;
}

function unescapeJsString(raw: string): string {
  return raw
    .replace(/\\'/g, "'")
    .replace(/\\"/g, '"')
    .replace(/\\n/g, " ")
    .replace(/\\r/g, " ")
    .replace(/\\t/g, " ")
    .replace(/\\\//g, "/")
    .replace(/\\\\/g, "\\");
}

function decodeHtmlEntities(raw: string): string {
  return raw
    .replace(/&nbsp;/gi, " ")
    .replace(/&amp;/gi, "&")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&quot;/gi, '"')
    .replace(/&#39;|&apos;/gi, "'")
    .replace(/&#(\d+);/g, (_m, dec: string) => {
      const code = Number.parseInt(dec, 10);
      return Number.isFinite(code) && code >= 32 && code <= 0x10ffff
        ? String.fromCodePoint(code)
        : " ";
    })
    .replace(/&#x([0-9a-f]+);/gi, (_m, hex: string) => {
      const code = Number.parseInt(hex, 16);
      return Number.isFinite(code) && code >= 32 && code <= 0x10ffff
        ? String.fromCodePoint(code)
        : " ";
    });
}

/**
 * Linear O(N) removal of `<tag ...>...</tag>` blocks (drops unclosed trailing blocks too).
 */
function stripHtmlBlockLinear(input: string, tagName: string): string {
  const lower = input.toLowerCase();
  const openNeedle = `<${tagName}`;
  const closeNeedle = `</${tagName}`;
  let cursor = 0;
  const parts: string[] = [];

  while (cursor < input.length) {
    const start = lower.indexOf(openNeedle, cursor);
    if (start === -1) {
      parts.push(input.slice(cursor));
      break;
    }
    const nextChar = lower[start + openNeedle.length];
    if (nextChar !== undefined && /[a-z0-9_-]/.test(nextChar)) {
      parts.push(input.slice(cursor, start + openNeedle.length));
      cursor = start + openNeedle.length;
      continue;
    }
    parts.push(input.slice(cursor, start));
    const closeStart = lower.indexOf(closeNeedle, start + openNeedle.length);
    if (closeStart === -1) {
      // Unclosed script/style tag: drop remainder cleanly in O(1).
      break;
    }
    const closeEnd = lower.indexOf(">", closeStart + closeNeedle.length);
    if (closeEnd === -1) {
      break;
    }
    parts.push(" ");
    cursor = closeEnd + 1;
  }
  return parts.join("");
}

/**
 * Linear O(N) HTML tag stripper without backtracking.
 */
function stripHtmlTagsLinear(input: string): string {
  let cursor = 0;
  const parts: string[] = [];
  while (cursor < input.length) {
    const lt = input.indexOf("<", cursor);
    if (lt === -1) {
      parts.push(input.slice(cursor));
      break;
    }
    parts.push(input.slice(cursor, lt));
    const gt = input.indexOf(">", lt + 1);
    if (gt === -1) {
      break;
    }
    parts.push(" ");
    cursor = gt + 1;
  }
  return parts.join("");
}

function sanitizeTenexText(raw: string, maxLen: number): string | null {
  const noScript = stripHtmlBlockLinear(raw, "script");
  const noStyle = stripHtmlBlockLinear(noScript, "style");
  const stripped = decodeHtmlEntities(stripHtmlTagsLinear(noStyle));
  const scrubbed = stripped
    .replace(TENEX_EMAIL_RE, " ")
    .replace(TENEX_PHONE_RE, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (!scrubbed) {
    return null;
  }
  return scrubbed.slice(0, maxLen);
}

/**
 * Linear O(L) reader for a single- or double-quoted JS string literal starting at `startIdx`,
 * bounded strictly to `maxLen` characters.
 */
function readJsStringLiteral(
  source: string,
  startIdx: number,
  maxLen: number = MAX_JS_LITERAL_SCAN,
): { value: string; endIdx: number } | null {
  let pos = startIdx;
  while (pos < source.length && /\s/.test(source[pos]!)) {
    pos += 1;
  }
  const quote = source[pos];
  if (quote !== "'" && quote !== '"') {
    return null;
  }
  pos += 1;
  const contentStart = pos;
  const limit = Math.min(source.length, contentStart + maxLen);
  while (pos < limit) {
    const ch = source[pos]!;
    if (ch === "\\") {
      pos += 2;
      continue;
    }
    if (ch === quote) {
      return { value: unescapeJsString(source.slice(contentStart, pos)), endIdx: pos + 1 };
    }
    pos += 1;
  }
  return null;
}

function slugifySiteName(name: string | null, fallbackIndex: number): string {
  if (!name) {
    return `m${fallbackIndex}`;
  }
  const slug = name
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 64);
  return slug || `m${fallbackIndex}`;
}

export function parseTenexLegend(
  html: string,
  fallbackLabels?: Record<string, string>,
): Record<string, string> {
  const legend: Record<string, string> = {};
  if (fallbackLabels) {
    for (const [k, v] of Object.entries(fallbackLabels)) {
      if (v && v.trim()) {
        legend[k.toLowerCase()] = v.trim();
      }
    }
  }
  const legendRe =
    /Marker(Green|Yellow|Red|Blue)\.png['"][^>]{0,200}>\s*(?:<\/td>\s*)?<td[^>]{0,200}>([^<]{1,120})</gi;
  let match: RegExpExecArray | null;
  while ((match = legendRe.exec(html)) !== null) {
    const color = match[1]!.toLowerCase();
    const label = sanitizeTenexText(match[2] ?? "", 80);
    if (label) {
      legend[color] = label;
    }
  }
  return legend;
}

/**
 * Linear O(N) extractor for popup table cells without any unbounded `[\s\S]*?` regex.
 */
function extractTenexPopupParts(popupHtml: string): {
  facilityName: string | null;
  rawWaitText: string | null;
} {
  const lower = popupHtml.toLowerCase();
  let cursor = 0;
  let idx = 0;
  let firstCell: string | null = null;
  let secondCell: string | null = null;
  let waitCell: string | null = null;

  while (cursor < popupHtml.length && idx < 16) {
    const tdOpen = lower.indexOf("<td", cursor);
    if (tdOpen === -1) {
      break;
    }
    const afterTag = lower[tdOpen + 3];
    if (afterTag !== undefined && afterTag !== ">" && !/\s/.test(afterTag)) {
      cursor = tdOpen + 3;
      continue;
    }
    const openEnd = lower.indexOf(">", tdOpen + 3);
    if (openEnd === -1) {
      break;
    }
    const tdClose = lower.indexOf("</td>", openEnd + 1);
    const nextTd = lower.indexOf("<td", openEnd + 1);
    let cellEnd: number;
    if (tdClose !== -1 && (nextTd === -1 || tdClose < nextTd)) {
      cellEnd = tdClose;
      cursor = tdClose + 5;
    } else if (nextTd !== -1) {
      cellEnd = nextTd;
      cursor = nextTd;
    } else {
      cellEnd = popupHtml.length;
      cursor = popupHtml.length;
    }
    const attrs = lower.slice(tdOpen + 3, openEnd);
    const inner = popupHtml.slice(openEnd + 1, cellEnd);
    if (idx === 0) {
      firstCell = inner;
    } else if (idx === 1) {
      secondCell = inner;
    }
    if (/font-size\s*:\s*24px/i.test(attrs)) {
      waitCell = inner;
    }
    idx += 1;
  }

  let facilityName: string | null = null;
  if (firstCell !== null) {
    const brMatch = /<br\s*\/?>/i.exec(firstCell);
    const beforeBr = brMatch ? firstCell.slice(0, brMatch.index) : firstCell;
    facilityName = sanitizeTenexText(beforeBr, 200);
  }
  const rawWaitSource = waitCell ?? secondCell;
  const rawWaitText = rawWaitSource !== null ? sanitizeTenexText(rawWaitSource, 80) : null;
  return { facilityName, rawWaitText };
}

function buildTenexWaitFields(
  color: string,
  rawWaitText: string | null,
  legend: Readonly<Record<string, string>>,
  measurementType: WaitMeasurementType,
): { wait_minutes: number | null; wait_category: string | null; site_status: string } {
  const normColor = color.toLowerCase();
  const isKnownWaitColor = normColor === "green" || normColor === "yellow" || normColor === "red";
  const isBlueOrNoData =
    normColor === "blue" || (rawWaitText !== null && TENEX_NO_DATA_RE.test(rawWaitText));

  if (isBlueOrNoData) {
    return {
      wait_minutes: null,
      wait_category: null,
      site_status: "No data available",
    };
  }

  const validRawWait =
    rawWaitText !== null && TENEX_VALID_WAIT_TEXT_RE.test(rawWaitText) ? rawWaitText : null;

  if (!isKnownWaitColor) {
    // Unknown marker color: only accept validated numeric/interval wait syntax; else fail soft.
    if (!validRawWait) {
      return {
        wait_minutes: null,
        wait_category: null,
        site_status: "unknown",
      };
    }
    const waitCategory = /min/i.test(validRawWait) ? validRawWait : `${validRawWait} minutes`;
    const waitMinutes =
      measurementType === "continuous" ? parseWaitMinutes(validRawWait) : null;
    return {
      wait_minutes: waitMinutes,
      wait_category: waitCategory.slice(0, 120),
      site_status: "Active",
    };
  }

  const legendLabel = legend[normColor] ?? null;
  let waitCategory: string | null = legendLabel;
  if (!waitCategory && validRawWait) {
    waitCategory = /min/i.test(validRawWait) ? validRawWait : `${validRawWait} minutes`;
  }

  // Right-censored coded interval feeds (e.g. 0-20, 21-50, >51) never fabricate numeric minutes.
  const waitMinutes =
    measurementType === "continuous" && validRawWait !== null
      ? parseWaitMinutes(validRawWait)
      : null;

  return {
    wait_minutes: waitMinutes,
    wait_category: waitCategory ? waitCategory.slice(0, 120) : null,
    site_status: "Active",
  };
}

/**
 * Linear O(N) extractor for `var popupN = new mapboxgl.Popup(...).setHTML('...')`.
 */
function extractMapboxPopupsLinear(html: string): Map<string, string> {
  const popups = new Map<string, string>();
  const lower = html.toLowerCase();
  const needle = "new mapboxgl.popup(";
  let cursor = 0;

  while (cursor < html.length) {
    const pos = lower.indexOf(needle, cursor);
    if (pos === -1) {
      break;
    }
    cursor = pos + needle.length;
    const prefix = html.slice(Math.max(0, pos - 64), pos);
    const varMatch = /\bvar\s+popup(\d+)\s*=\s*$/i.exec(prefix);
    if (!varMatch) {
      continue;
    }
    const windowEnd = Math.min(html.length, cursor + 240);
    const setHtmlRel = lower.slice(cursor, windowEnd).indexOf(".sethtml(");
    if (setHtmlRel === -1) {
      continue;
    }
    const litStart = cursor + setHtmlRel + ".sethtml(".length;
    const lit = readJsStringLiteral(html, litStart, MAX_JS_LITERAL_SCAN);
    if (lit !== null) {
      popups.set(varMatch[1]!, lit.value);
      cursor = lit.endIdx;
    }
  }
  return popups;
}

/**
 * Linear O(N) extractor for `new mapboxgl.Marker(elN) ... .setLngLat([lng, lat])`.
 */
function extractMapboxMarkersLinear(
  html: string,
): Array<{ idx: string; lng: number; lat: number }> {
  const markers: Array<{ idx: string; lng: number; lat: number }> = [];
  const lower = html.toLowerCase();
  const needle = "new mapboxgl.marker(";
  let cursor = 0;

  while (cursor < html.length) {
    const pos = lower.indexOf(needle, cursor);
    if (pos === -1) {
      break;
    }
    cursor = pos + needle.length;
    const slice = html.slice(cursor, Math.min(html.length, cursor + 260));
    const elMatch = /^\s*el(\d+)\s*\)/i.exec(slice);
    if (!elMatch) {
      continue;
    }
    const lngLatMatch =
      /\.setLngLat\(\s*\[\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\]\s*\)/i.exec(slice);
    if (!lngLatMatch) {
      continue;
    }
    markers.push({
      idx: elMatch[1]!,
      lng: Number.parseFloat(lngLatMatch[1]!),
      lat: Number.parseFloat(lngLatMatch[2]!),
    });
  }
  return markers;
}

/**
 * Linear O(N) extractor for legacy 2022 `new google.maps.Marker({...})` + `infowindow.setContent(...)`.
 */
function extractGmapsMarkersLinear(
  html: string,
): Array<{ lat: number; lng: number; color: string; title: string | null; popupHtml: string }> {
  const markers: Array<{
    lat: number;
    lng: number;
    color: string;
    title: string | null;
    popupHtml: string;
  }> = [];
  const lower = html.toLowerCase();
  const needle = "new google.maps.marker(";
  let cursor = 0;

  while (cursor < html.length) {
    const pos = lower.indexOf(needle, cursor);
    if (pos === -1) {
      break;
    }
    cursor = pos + needle.length;
    const nextMarkerPos = lower.indexOf(needle, cursor);
    const markerBound = nextMarkerPos === -1 ? html.length : nextMarkerPos;
    const headEnd = Math.min(markerBound, cursor + 64);
    const braceRel = html.slice(cursor, headEnd).indexOf("{");
    if (braceRel === -1) {
      if (nextMarkerPos === -1) {
        break;
      }
      cursor = nextMarkerPos;
      continue;
    }
    const braceOpen = cursor + braceRel;
    // Bounded brace scan capped at both 1600 chars and nextMarkerPos prevents O(N^2) scans.
    const braceLimit = Math.min(markerBound, braceOpen + 1600);
    let depth = 0;
    let braceClose = -1;
    for (let i = braceOpen; i < braceLimit; i++) {
      const ch = html[i]!;
      if (ch === "{") {
        depth += 1;
      } else if (ch === "}") {
        depth -= 1;
        if (depth === 0) {
          braceClose = i;
          break;
        }
      }
    }
    if (braceClose === -1) {
      if (nextMarkerPos === -1) {
        break;
      }
      cursor = nextMarkerPos;
      continue;
    }
    const body = html.slice(braceOpen + 1, braceClose);
    const latLngMatch = /LatLng\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)/i.exec(body);
    const iconMatch = /Marker(Green|Yellow|Red|Blue)\.png/i.exec(body);
    let title: string | null = null;
    const titleKeyMatch = /Title\s*:\s*/i.exec(body);
    if (titleKeyMatch) {
      const lit = readJsStringLiteral(body, titleKeyMatch.index + titleKeyMatch[0].length, 512);
      if (lit) {
        title = sanitizeTenexText(lit.value, 200);
      }
    }

    // Search bounded tail up to next marker declaration (max 1600 chars) for infowindow.setContent(...)
    const tailEnd = Math.min(markerBound, braceClose + 1 + 1600);
    const tailLower = lower.slice(braceClose + 1, tailEnd);
    const infoRel = tailLower.indexOf("infowindow.setcontent(");
    let popupHtml = "";
    if (infoRel !== -1) {
      const litStart = braceClose + 1 + infoRel + "infowindow.setcontent(".length;
      const lit = readJsStringLiteral(html, litStart, MAX_JS_LITERAL_SCAN);
      if (lit) {
        popupHtml = lit.value;
      }
    }

    markers.push({
      lat: latLngMatch ? Number.parseFloat(latLngMatch[1]!) : Number.NaN,
      lng: latLngMatch ? Number.parseFloat(latLngMatch[2]!) : Number.NaN,
      color: iconMatch ? iconMatch[1]!.toLowerCase() : "unknown",
      title,
      popupHtml,
    });
    cursor = braceClose + 1;
  }
  return markers;
}

/**
 * Parse a Tenex ElectionLink Election Day / Early Voting Dashboard HTML payload
 * (modern Mapbox GL v2 markers or legacy Google Maps markers) in guaranteed linear O(N) time
 * into strictly allowlisted 13-key WaitTimeRecord objects. Blanked post-election HTML shells
 * with 0 markers cleanly yield an empty array.
 */
export function parseTenexDashboardHtml(
  html: string,
  feed: FeedConfig,
  polledUtc: string,
): WaitTimeRecord[] {
  if (!html || !html.trim()) {
    return [];
  }

  const legend = parseTenexLegend(html, feed.wait_code_labels);
  const records: WaitTimeRecord[] = [];
  const slugCounts = new Map<string, number>();

  const nextSiteId = (facilityName: string | null, fallbackIndex: number): string => {
    const base = slugifySiteName(facilityName, fallbackIndex);
    const seen = slugCounts.get(base) ?? 0;
    slugCounts.set(base, seen + 1);
    const token = seen === 0 ? base : `${base}_${seen + 1}`;
    return `${feed.feed_id}:${token}`;
  };

  // 1. Modern Tenex Mapbox GL markers (linear scan)
  const popupByIdx = extractMapboxPopupsLinear(html);
  const colorByIdx = new Map<string, string>();
  const classRe =
    /el(\d+)\.(?:classList\.add\(\s*|className\s*=\s*)['"](green|yellow|red|blue)-marker['"]/gi;
  let cm: RegExpExecArray | null;
  while ((cm = classRe.exec(html)) !== null) {
    colorByIdx.set(cm[1]!, cm[2]!.toLowerCase());
  }

  const mapboxMarkers = extractMapboxMarkersLinear(html);
  for (let i = 0; i < mapboxMarkers.length; i++) {
    const m = mapboxMarkers[i]!;
    const coords = parseCoordinates({ x: m.lng, y: m.lat });
    const popupHtml = popupByIdx.get(m.idx) ?? "";
    const { facilityName, rawWaitText } = extractTenexPopupParts(popupHtml);
    const color = colorByIdx.get(m.idx) ?? "unknown";
    const { wait_minutes, wait_category, site_status } = buildTenexWaitFields(
      color,
      rawWaitText,
      legend,
      feed.wait_measurement_type,
    );

    records.push({
      site_id: nextSiteId(facilityName, i),
      facility_name: facilityName,
      county_fips_2022: feed.county_fips_2022,
      state_abbr: feed.state_abbr,
      lat: coords.lat,
      lon: coords.lon,
      wait_minutes,
      wait_category,
      wait_measurement_type: feed.wait_measurement_type,
      people_in_line: null,
      site_status,
      source_edit_utc: null,
      polled_utc: polledUtc,
    });
  }

  if (records.length > 0) {
    return records;
  }

  // 2. Legacy Tenex Google Maps markers (2022-era dashboards, linear scan)
  const gmapsMarkers = extractGmapsMarkersLinear(html);
  for (let i = 0; i < gmapsMarkers.length; i++) {
    const gm = gmapsMarkers[i]!;
    const coords = parseCoordinates({ x: gm.lng, y: gm.lat });
    const { facilityName: popupFacility, rawWaitText } = extractTenexPopupParts(gm.popupHtml);
    const facilityName = gm.title ?? popupFacility;
    const { wait_minutes, wait_category, site_status } = buildTenexWaitFields(
      gm.color,
      rawWaitText,
      legend,
      feed.wait_measurement_type,
    );

    records.push({
      site_id: nextSiteId(facilityName, i),
      facility_name: facilityName,
      county_fips_2022: feed.county_fips_2022,
      state_abbr: feed.state_abbr,
      lat: coords.lat,
      lon: coords.lon,
      wait_minutes,
      wait_category,
      wait_measurement_type: feed.wait_measurement_type,
      people_in_line: null,
      site_status,
      source_edit_utc: null,
      polled_utc: polledUtc,
    });
  }

  return records;
}
