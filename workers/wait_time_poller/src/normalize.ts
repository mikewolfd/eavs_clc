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
