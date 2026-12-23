import type { PeerComparison, PeerStatus, QuantileSummary, WilsonCI } from './types.js';

export const MUNICIPALITY_EAVS_STATES = new Set(['CT', 'MA', 'ME', 'NH', 'RI', 'VT', 'WI']);
export const COUNTY_AND_BOARD_EAVS_STATES = new Set(['IL', 'MO']);
export const MUNICIPALITY_AND_COUNTY_ADMIN_STATES = new Set(['MI']);
export const STATEWIDE_EAVS_STATES = new Set(['AK']);
export const VT_SHIFT_YEARS = new Set([2014, 2016, 2020, 2024]);
export const KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS: Readonly<Record<string, string>> = {
  '25017': 'Cambridge',
  '25025': 'Boston',
  '26163': 'Detroit',
  '55079': 'Milwaukee',
};

const EAVS_SENTINELS = new Set([-99, -88, -77, -999, -888, -777, -9999]);

/**
 * Normalizes raw Parquet numeric values (including BigInt) and treats EAVS
 * negative sentinel codes (-99, -88, -77) and NaN/null as missing (null).
 * Blank is never zero.
 */
export function cleanNumeric(
  value: unknown,
  opts: { allowNegative?: boolean; maxRate?: number } = {},
): number | null {
  if (value === null || value === undefined || value === '') return null;
  const num = typeof value === 'bigint' ? Number(value) : Number(value);
  if (!Number.isFinite(num)) return null;
  if (EAVS_SENTINELS.has(num)) return null;
  if (!opts.allowNegative && num < 0) return null;
  if (opts.maxRate !== undefined && num > opts.maxRate) return null;
  return num;
}

/**
 * Exact 95% Wilson score confidence interval for a binomial proportion.
 */
export function wilsonInterval(
  successes: number | null,
  total: number | null,
  z = 1.959963984540054,
): WilsonCI | null {
  if (successes === null || total === null || total <= 0 || successes < 0) return null;
  const clamped = Math.min(successes, total);
  const p = clamped / total;
  const z2 = z * z;
  const denom = 1 + z2 / total;
  const center = (p + z2 / (2 * total)) / denom;
  const half = (z * Math.sqrt((p * (1 - p) + z2 / (4 * total)) / total)) / denom;
  return {
    rate: p,
    low: Math.max(0, center - half),
    high: Math.min(1, center + half),
    n: total,
  };
}

/**
 * Linear interpolation quantile on a pre-sorted ascending array.
 */
function percentileSorted(sorted: number[], p: number): number {
  if (sorted.length === 0) return NaN;
  if (sorted.length === 1) return sorted[0]!;
  const idx = (sorted.length - 1) * p;
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  const weight = idx - lo;
  return sorted[lo]! * (1 - weight) + sorted[hi]! * weight;
}

/**
 * Computes robust summary statistics (median, IQR, mean, SD) over valid numeric values.
 */
export function computeQuantiles(rawValues: Array<number | null | undefined>): QuantileSummary | null {
  const valid = rawValues.filter((v): v is number => typeof v === 'number' && Number.isFinite(v));
  if (valid.length === 0) return null;
  const sorted = [...valid].sort((a, b) => a - b);
  const median = percentileSorted(sorted, 0.5);
  const p25 = percentileSorted(sorted, 0.25);
  const p75 = percentileSorted(sorted, 0.75);
  const p10 = percentileSorted(sorted, 0.1);
  const p90 = percentileSorted(sorted, 0.9);
  const mean = valid.reduce((acc, v) => acc + v, 0) / valid.length;
  const variance =
    valid.length > 1
      ? valid.reduce((acc, v) => acc + (v - mean) * (v - mean), 0) / (valid.length - 1)
      : 0;
  const sd = Math.sqrt(variance);
  return {
    count: valid.length,
    median,
    p25,
    p75,
    p10,
    p90,
    mean,
    sd,
    iqr: p75 - p25,
  };
}

/**
 * Compares a single jurisdiction's value to its peer group using robust IQR/median
 * and standardized z-score thresholds.
 */
export function classifyVsPeers(
  value: number | null,
  peerValues: Array<number | null | undefined>,
  opts: { higherIsNotable?: boolean; zThreshold?: number; minAbsoluteDiff?: number } = {},
): PeerComparison {
  const q = computeQuantiles(peerValues);
  if (value === null || !Number.isFinite(value)) {
    return {
      status: 'not_reported',
      label: 'Not reported',
      value: null,
      peerMedian: q?.median ?? null,
      peerP25: q?.p25 ?? null,
      peerP75: q?.p75 ?? null,
      peerCount: q?.count ?? 0,
      ratio: null,
      zScore: null,
      diff: null,
    };
  }
  if (!q || q.count < 3) {
    return {
      status: 'typical',
      label: 'In line with peers',
      value,
      peerMedian: q?.median ?? null,
      peerP25: q?.p25 ?? null,
      peerP75: q?.p75 ?? null,
      peerCount: q?.count ?? 0,
      ratio: null,
      zScore: null,
      diff: null,
    };
  }

  const zThreshold = opts.zThreshold ?? 1.5;
  const minDiff = opts.minAbsoluteDiff ?? 0.002;
  const robustScale = q.iqr > 1e-9 ? q.iqr / 1.349 : q.sd > 1e-9 ? q.sd : 0;
  const zScore = robustScale > 1e-9 ? (value - q.median) / robustScale : 0;
  const diff = value - q.median;
  const ratio = q.median > 1e-9 ? value / q.median : null;

  let status: PeerStatus = 'typical';
  let label = 'In line with peers';
  if ((zScore >= zThreshold || value > q.p90) && diff >= minDiff) {
    status = 'higher';
    label = 'Higher than most';
  } else if ((zScore <= -zThreshold || value < q.p10) && -diff >= minDiff) {
    status = 'lower';
    label = 'Lower than most';
  }

  return {
    status,
    label,
    value,
    peerMedian: q.median,
    peerP25: q.p25,
    peerP75: q.p75,
    peerCount: q.count,
    ratio,
    zScore,
    diff,
  };
}

/**
 * Assigns a county to a reproducible size x rural-share peer bucket.
 * Town-grouped statistical county areas (New England & Wisconsin) are isolated
 * into dedicated rollup buckets so they are never compared head-to-head against
 * single-clerk administrative counties.
 */
export function computePeerBucket(
  registeredVoters: number | null,
  ruralPct: number | null,
  options?: { isStatisticalCountyRollup?: boolean },
): { bucketKey: string; label: string } {
  let sizeKey = 'mid';
  let sizeLabel = 'mid-sized';
  if (registeredVoters !== null) {
    if (registeredVoters < 15_000) {
      sizeKey = 'small';
      sizeLabel = 'small';
    } else if (registeredVoters < 75_000) {
      sizeKey = 'mid';
      sizeLabel = 'mid-sized';
    } else if (registeredVoters < 250_000) {
      sizeKey = 'large';
      sizeLabel = 'large';
    } else {
      sizeKey = 'metro';
      sizeLabel = 'major metro';
    }
  }

  let ruralKey = 'mixed';
  let ruralLabel = 'mixed urban-rural';
  if (ruralPct !== null) {
    // Census PDB pdb_pct_rural_pop_cen_2020 is strictly on a 0..100 percentage scale.
    const pct = ruralPct;
    if (pct >= 65) {
      ruralKey = 'rural';
      ruralLabel = 'rural';
    } else if (pct >= 25) {
      ruralKey = 'mixed';
      ruralLabel = 'suburban and small-town';
    } else {
      ruralKey = 'urban';
      ruralLabel = 'urban';
    }
  }

  if (options?.isStatisticalCountyRollup) {
    return {
      bucketKey: `statistical_rollup_${sizeKey}_${ruralKey}`,
      label: `${sizeLabel} ${ruralLabel} town-grouped county areas`,
    };
  }

  return {
    bucketKey: `${sizeKey}_${ruralKey}`,
    label: `${sizeLabel} ${ruralLabel} counties`,
  };
}

/**
 * Parses Law-in-Force `tpm_mail_cure` codes (`notice_and_cure`, `notice_only`, `no_notice`).
 * Only `notice_and_cure` guarantees a voter notice-and-fix curing process.
 */
export function hasBallotCuring(raw: unknown): boolean {
  if (raw === null || raw === undefined) return false;
  const val = String(raw).trim().toLowerCase();
  if (!val) return false;
  return val === 'notice_and_cure' || (val.includes('cure') && !val.startsWith('no_'));
}

/**
 * Parses Law-in-Force `tpm_same_day_registration` codes (`yes`, `early_voting_only`, `no`).
 */
export function hasSameDayRegistration(raw: unknown): boolean {
  if (raw === null || raw === undefined) return false;
  const val = String(raw).trim().toLowerCase();
  if (!val || val === 'no' || val === 'none' || val === 'false') return false;
  return val === 'yes' || val === 'early_voting_only' || val === 'true';
}

/**
 * Sums numerators and denominators strictly over rows where both values are present
 * and the denominator is positive, preventing unpaired missing rows from biasing rates.
 */
export function sumPairedRatio<T>(
  rows: T[],
  getNum: (row: T) => number | null,
  getDen: (row: T) => number | null,
): { numerator: number; denominator: number; rate: number | null; matchedCount: number } {
  let numerator = 0;
  let denominator = 0;
  let matchedCount = 0;
  for (const row of rows) {
    const n = getNum(row);
    const d = getDen(row);
    if (n !== null && d !== null && d > 0) {
      numerator += n;
      denominator += d;
      matchedCount += 1;
    }
  }
  return {
    numerator,
    denominator,
    rate: denominator > 0 ? numerator / denominator : null,
    matchedCount,
  };
}

export interface WaitTimeEstimate {
  minutes: number | null;
  over30Prob: number | null;
  source: 'county_mrp' | 'spae_direct' | 'state_mrp' | 'unavailable';
  sourceLabel: string;
  sampleN: number | null;
  mrpKilled: boolean;
  siteLoadChangePct: number | null;
}

/**
 * Resolves a county's 2024 wait-time baseline while honoring the pipeline's county MRP
 * quality kill gate (`mrp_point_estimates_killed`). Falls back to direct SPAE county
 * survey means only when valid_n >= 10, otherwise to the state-level MRP baseline.
 */
export function resolveWaitTimeEstimate(
  row: Record<string, unknown> | null | undefined,
  minSpaeN = 10,
): WaitTimeEstimate {
  if (!row) {
    return {
      minutes: null,
      over30Prob: null,
      source: 'unavailable',
      sourceLabel: 'Not modeled',
      sampleN: null,
      mrpKilled: false,
      siteLoadChangePct: null,
    };
  }
  const mrpKilled =
    row.mrp_point_estimates_killed === true ||
    String(row.polling_wait_source ?? '').trim() === 'suppressed_kill_gate';
  const siteLoadChangePct = cleanNumeric(row.site_load_change_pct ?? row.site_load_spike_pct, {
    allowNegative: true,
  });
  const sampleN = cleanNumeric(row.spae_direct_wait_valid_n);

  const countyMrpMin = !mrpKilled
    ? cleanNumeric(row.mrp_wait_mean_minutes ?? row.polling_wait_minutes)
    : null;
  if (countyMrpMin !== null) {
    return {
      minutes: countyMrpMin,
      over30Prob: cleanNumeric(row.mrp_wait_over_30m_prob, { maxRate: 1 }),
      source: 'county_mrp',
      sourceLabel: 'County MRP estimate',
      sampleN,
      mrpKilled: false,
      siteLoadChangePct,
    };
  }

  const spaeMin = cleanNumeric(row.spae_direct_wait_mean_minutes);
  if (spaeMin !== null && sampleN !== null && sampleN >= minSpaeN) {
    return {
      minutes: spaeMin,
      over30Prob: cleanNumeric(row.spae_direct_wait_over_30m_share, { maxRate: 1 }),
      source: 'spae_direct',
      sourceLabel: `Direct SPAE survey (n=${Math.round(sampleN)})`,
      sampleN: Math.round(sampleN),
      mrpKilled,
      siteLoadChangePct,
    };
  }

  const stateMrpMin = cleanNumeric(row.state_mrp_wait_mean_minutes);
  if (stateMrpMin !== null) {
    return {
      minutes: stateMrpMin,
      over30Prob: cleanNumeric(row.state_mrp_wait_over_30m_prob, { maxRate: 1 }),
      source: 'state_mrp',
      sourceLabel: 'Statewide MRP baseline',
      sampleN: sampleN !== null ? Math.round(sampleN) : null,
      mrpKilled,
      siteLoadChangePct,
    };
  }

  return {
    minutes: null,
    over30Prob: null,
    source: 'unavailable',
    sourceLabel: 'Not modeled',
    sampleN: sampleN !== null ? Math.round(sampleN) : null,
    mrpKilled,
    siteLoadChangePct,
  };
}

/**
 * Compares the gap between two groups across two election cycles so narrative headlines
 * match the actual numeric trajectory (widened vs narrowed vs unchanged).
 */
export function describeTwoGroupShift(
  priorA: number | null,
  latestA: number | null,
  priorB: number | null,
  latestB: number | null,
): {
  gapDirection: 'widened' | 'narrowed' | 'steady';
  groupAHigherNow: boolean;
  priorGap: number | null;
  latestGap: number | null;
} {
  const groupAHigherNow = latestA !== null && latestB !== null && latestA > latestB;
  if (priorA === null || latestA === null || priorB === null || latestB === null) {
    return { gapDirection: 'steady', groupAHigherNow, priorGap: null, latestGap: null };
  }
  const priorGap = Math.abs(priorA - priorB);
  const latestGap = Math.abs(latestA - latestB);
  const delta = latestGap - priorGap;
  if (delta > 0.0025) {
    return { gapDirection: 'widened', groupAHigherNow, priorGap, latestGap };
  }
  if (delta < -0.0025) {
    return { gapDirection: 'narrowed', groupAHigherNow, priorGap, latestGap };
  }
  return { gapDirection: 'steady', groupAHigherNow, priorGap, latestGap };
}

/**
 * Classifies an individual state's before-vs-after trajectory for StateMultiple small charts.
 * Counter-examples are always surfaced explicitly rather than hidden.
 */
export function classifyStateTrajectory(
  before: number | null,
  after: number | null,
  opts: {
    hasPolicyChange: boolean;
    riseLabel?: string;
    fallLabel?: string;
    steadyLabel?: string;
    noChangeLabel?: string;
    threshold?: number;
  },
): { tag: string; tone: 'orange' | 'blue' | 'neutral' } {
  const threshold = opts.threshold ?? 0.005;
  if (!opts.hasPolicyChange) {
    return { tag: opts.noChangeLabel ?? 'NO RULE CHANGE', tone: 'neutral' };
  }
  if (before === null || after === null) {
    return { tag: 'PARTIAL DATA', tone: 'neutral' };
  }
  const delta = after - before;
  if (delta > threshold) {
    return { tag: opts.riseLabel ?? 'ROSE AFTER CHANGE', tone: 'orange' };
  }
  if (delta < -threshold) {
    return { tag: opts.fallLabel ?? 'FELL AFTER CHANGE', tone: 'blue' };
  }
  return { tag: opts.steadyLabel ?? 'HELD STEADY', tone: 'neutral' };
}

const MEASURE_ERRATA_PATTERNS: Record<string, RegExp> = {
  mail_rejection_rate: /\bmail_(trans|ret|rej|cure)|turnout_mail\b/i,
  mail_return_rate: /\bmail_(trans|ret|rej)|turnout_mail\b/i,
  purge_rate: /\b(regist_tot|regist_actv|remov_|reg_tot|reg_valid|reg_rej)\b/i,
  nonvoting_removal_rate: /\b(regist_tot|regist_actv|remov_)\b/i,
  provisional_rejection_per_1k: /\b(prov_|turnout_tot)\b/i,
  uocava_rejection_rate: /\b(uocava|trans_tot|retrn_tot|count_tot|rej_tot|rej_late_tot)\b/i,
  turnout_rate: /\b(turnout_tot|regist_tot|cvap)\b/i,
  voters_per_pollworker: /\b(turnout_tot|pollworker|pworker_tot)\b|\bpollplace_/i,
};

/**
 * Determines whether an upstream errata row applies to a specific state/county, year,
 * and optional measure without over-flagging unrelated counties or unrelated measures.
 */
export function erratumMatchesPlace(
  erratum: Record<string, string>,
  target: { stateAbbr: string; fips?: string | null; year?: number; measureKey?: string },
): boolean {
  const errState = (erratum.state_abbr ?? '').trim().toUpperCase();
  if (!errState || errState !== target.stateAbbr.trim().toUpperCase()) return false;

  if (target.year !== undefined) {
    const yearsStr = (erratum.years ?? '').trim();
    if (yearsStr && !yearsStr.includes(String(target.year))) return false;
  }

  if (target.measureKey) {
    const pattern = MEASURE_ERRATA_PATTERNS[target.measureKey];
    const cols = (erratum.affected_columns ?? '').trim();
    const summary = (erratum.evidence_summary ?? '').trim();
    const haystack = `${cols} ${summary}`;
    if (pattern) {
      // UOCAVA errata that mention rej_tot/trans_tot/retrn_tot without mail_ret shouldn't match domestic mail
      if (
        (target.measureKey === 'mail_rejection_rate' || target.measureKey === 'mail_return_rate') &&
        /\buocava\b/i.test(summary) &&
        !/\bmail_ret\b/i.test(cols) &&
        !/\bmail_rej/i.test(cols)
      ) {
        return false;
      }
      if (!pattern.test(haystack)) return false;
    }
  }

  // If checking a specific county FIPS, respect jurisdiction-scoped FIPS mentions
  if (target.fips) {
    const scope = (erratum.scope ?? '').trim().toLowerCase();
    if (scope === 'jurisdiction' || scope === 'multi_jurisdiction') {
      const summary = erratum.evidence_summary ?? '';
      const fipsMatches = Array.from(summary.matchAll(/\b(\d{5})\d{5}\b/g)).map((m) => m[1]!);
      if (fipsMatches.length > 0) {
        const norm = target.fips.padStart(5, '0');
        return fipsMatches.includes(norm);
      }
    }
  }

  return true;
}

/**
 * Formats a rate (0..1) into plain-English "About N in every 100 ..." phrasing
 * per Data and Democracy voice rules.
 */
export function formatPer100(rate: number | null, nounPlural: string): string {
  if (rate === null || !Number.isFinite(rate)) {
    return `No reported count of ${nounPlural}`;
  }
  const per100 = rate * 100;
  if (per100 < 0.05) {
    return `Almost none of the ${nounPlural}`;
  }
  if (per100 < 0.75) {
    const per1000 = Math.max(1, Math.round(rate * 1000));
    return `About ${per1000} in every 1,000 ${nounPlural}`;
  }
  if (per100 < 1.5) {
    return `About 1 in every 100 ${nounPlural}`;
  }
  const rounded = per100 < 10 ? Number(per100.toFixed(1)) : Math.round(per100);
  return `About ${rounded} in every 100 ${nounPlural}`;
}

export function formatMeasureValue(
  value: number | null,
  unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score',
): string {
  if (value === null || !Number.isFinite(value)) return 'Not reported';
  switch (unit) {
    case 'percent': {
      const pct = value * 100;
      return `${pct >= 10 ? pct.toFixed(1) : pct.toFixed(2)}%`;
    }
    case 'per1k':
      return `${value.toFixed(1)} per 1,000`;
    case 'minutes':
      return `${value.toFixed(1)} min`;
    case 'ratio':
      return `${Math.round(value).toLocaleString('en-US')}`;
    case 'score':
      return `${Math.round(value * 100)}%`;
  }
}

export function toTitleCaseCounty(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return '';
  // If already mixed case, keep as is
  if (trimmed !== trimmed.toUpperCase() && trimmed !== trimmed.toLowerCase()) {
    return trimmed;
  }
  const smallWords = new Set(['of', 'and', 'the', 'in', 'on', 'de', 'la', 'du']);
  const parts = trimmed.toLowerCase().split(/(\s+|-|')/);
  return parts
    .map((part, idx) => {
      if (!part || /^[\s\-']+$/.test(part)) return part;
      if (part === 's' && parts[idx - 1] === "'") return 's';
      if (idx > 0 && smallWords.has(part)) return part;
      if (part.startsWith('mc') && part.length > 2) {
        return 'Mc' + part[2]!.toUpperCase() + part.slice(3);
      }
      return part[0]!.toUpperCase() + part.slice(1);
    })
    .join('');
}

export function formatCompactNumber(n: number | null): string {
  if (n === null || !Number.isFinite(n)) return 'Not reported';
  if (Math.abs(n) >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (Math.abs(n) >= 10_000) return `${Math.round(n / 1_000).toLocaleString('en-US')}k`;
  return Math.round(n).toLocaleString('en-US');
}

/**
 * Formats Census pdb_pct_rural_pop_cen_2020 (strictly 0..100 scale) cleanly without
 * misinterpreting <1% urban counties like Los Angeles (0.88%) as 0..1 fractions.
 */
export function formatRuralPercent(ruralPct: number | null): string {
  if (ruralPct === null || !Number.isFinite(ruralPct)) return '—';
  if (ruralPct <= 0) return '0%';
  if (ruralPct < 0.1) return '<0.1%';
  if (ruralPct < 10) return `${ruralPct.toFixed(1)}%`;
  return `${Math.round(ruralPct)}%`;
}

/**
 * Formats a 95% Wilson confidence interval using the measure's display unit so
 * per-1,000 measures render in "/ 1,000" instead of mismatched "%" units.
 */
export function formatWilsonCI(
  ci: WilsonCI | null | undefined,
  unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score',
): string | null {
  if (!ci) return null;
  if (unit === 'per1k') {
    return `${(ci.low * 1000).toFixed(1)} – ${(ci.high * 1000).toFixed(1)} / 1,000`;
  }
  return `${(ci.low * 100).toFixed(2)}% – ${(ci.high * 100).toFixed(2)}%`;
}

const POLICY_NAME_LABELS: Record<string, string> = {
  mail_eligibility: 'Mail voting eligibility',
  mail_automatic: 'Automatic mailings',
  permanent_mail_list: 'Permanent mail voter list',
  mail_cure: 'Mail ballot curing',
  mail_receipt_deadline: 'Mail ballot receipt deadline',
  drop_boxes: 'Ballot drop boxes',
  early_voting: 'Early in-person voting',
  voter_id: 'Voter ID',
  student_id: 'Student ID at polls',
  same_day_registration: 'Same-day registration',
  automatic_registration: 'Automatic voter registration',
  online_registration: 'Online voter registration',
  no_dpoc: 'Proof of citizenship',
  felony_restoration: 'Voting rights restoration',
  no_witness: 'Mail ballot witness / notary',
  ballot_return_assistance: 'Ballot return assistance',
};

const POLICY_VALUE_LABELS: Record<string, string> = {
  no_excuse: 'No-excuse mail voting',
  excuse_required: 'Excuse required',
  excuse_covid_accepted: 'Excuse required (COVID accepted)',
  all_mail: 'All-mail voting',
  universal_mail: 'Universal mail ballots',
  ballots_mailed: 'Ballots mailed automatically',
  applications_mailed: 'Applications mailed automatically',
  any_voter: 'Any voter can join',
  limited: 'Limited eligibility',
  notice_and_cure: 'Notice and cure',
  notice_only: 'Notice only (no formal cure)',
  no_notice: 'No statewide notice required',
  postmark_grace: 'Postmarked by Election Day (grace period)',
  election_day: 'Must arrive by Election Day',
  before_election_day: 'Must arrive before Election Day',
  strict_photo: 'Strict photo ID',
  strict_non_photo: 'Strict non-photo ID',
  non_strict_photo: 'Non-strict photo ID',
  non_strict_non_photo: 'Non-strict non-photo ID',
  early_voting_only: 'Early voting only',
  election_day_and_early: 'Election Day & early voting',
  available: 'Available',
  not_available: 'Not available',
  required: 'Required statewide',
  local_option: 'Local option',
  not_addressed: 'Not addressed in statute',
  permitted: 'Permitted locally',
  prohibited: 'Prohibited',
  authorized: 'Authorized',
  dpoc_required_some: 'Required for some voters',
  dpoc_required_all: 'Required for all voters',
  dpoc_state_only: 'Required for state-only ballot',
  attestation_only: 'Citizenship attestation only',
  witness_required: 'Witness signature required',
  notary_required: 'Notary required',
  designated_agent: 'Designated agent permitted',
  family_only: 'Family members only',
  voter_only: 'Voter only',
  anyone: 'Anyone may return',
  accepted: 'Accepted',
  some: 'Some accepted',
  not_accepted: 'Not accepted',
  on_release: 'Restored upon release',
  after_parole: 'After parole',
  after_full_sentence: 'After full sentence',
  after_full_sentence_plus_fines: 'After sentence and fines',
  permanent_unless_restored: 'Permanent unless individually restored',
  never_lost: 'Never lost',
  yes: 'Yes',
  no: 'No',
  true: 'Yes',
  false: 'No',
};

const POLICY_NONE_LABELS: Record<string, string> = {
  voter_id: 'No ID document required',
  tpm_voter_identification: 'No ID document required',
  mail_automatic: 'No automatic mailings',
  permanent_mail_list: 'No permanent mail list',
  early_voting: 'Not offered',
  tpm_early_voting: 'Not offered',
  no_witness: 'No witness or notary required',
  drop_boxes: 'Not offered',
  tpm_drop_boxes: 'Not offered',
};

/**
 * Translates raw Law-in-Force policy keys (e.g. `no_dpoc`, `voter_id`) into plain English.
 */
export function formatPolicyName(policyKey: unknown): string {
  const raw = String(policyKey ?? '').trim();
  if (!raw) return 'Voting rule';
  const k = raw.toLowerCase();
  if (POLICY_NAME_LABELS[k]) return POLICY_NAME_LABELS[k]!;
  return raw.replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase());
}

/**
 * Translates raw Law-in-Force snake_case policy enum values into plain English,
 * resolving context-dependent tokens like `none` using the optional `policyKey`.
 */
export function formatPolicyRuleValue(raw: unknown, daysRaw?: unknown, policyKey?: string): string {
  if (raw === null || raw === undefined) return 'Not recorded';
  const strVal = String(raw).trim();
  if (!strVal) return 'Not recorded';
  const key = strVal.toLowerCase();
  const pKey = policyKey ? policyKey.trim().toLowerCase() : '';
  const base =
    key === 'none'
      ? POLICY_NONE_LABELS[pKey] ?? 'None'
      : POLICY_VALUE_LABELS[key] ??
        strVal
          .replace(/_/g, ' ')
          .replace(/^\w/, (c) => c.toUpperCase());
  const days = cleanNumeric(daysRaw);
  if (days !== null && days > 0) {
    return `${base} (${Math.round(days)} ${Math.round(days) === 1 ? 'day' : 'days'})`;
  }
  return base;
}

const COURT_STATUS_LABELS: Record<string, string> = {
  pending_or_open: 'Pending / open',
  terminated: 'Terminated',
  decided: 'Decided',
  filed: 'Filed',
  appealed: 'Appealed',
  victory: 'Victory',
  active: 'Active',
  closed: 'Closed',
};

/**
 * Normalizes court status tokens and joins optional court name without stray separators.
 */
export function formatCourtDetail(courtName: unknown, status: unknown): string {
  const court = String(courtName ?? '').trim();
  const rawStatus = String(status ?? '').trim();
  const cleanStatus = rawStatus
    ? rawStatus
        .split(';')
        .map((part) => {
          const p = part.trim();
          const k = p.toLowerCase();
          return COURT_STATUS_LABELS[k] ?? p.replace(/_/g, ' ').replace(/^\w/, (c) => c.toUpperCase());
        })
        .filter(Boolean)
        .join('; ')
    : '';
  return [court, cleanStatus].filter(Boolean).join(' · ') || 'Court filing';
}

/**
 * Sorts items chronologically newest-first BEFORE taking a top-N slice so recent
 * laws and court filings are never truncated away by raw file order.
 */
export function sortEventsNewestFirst<T>(
  items: T[],
  getDate: (item: T) => string,
  limit?: number,
): T[] {
  const sorted = [...items].sort((a, b) => getDate(b).localeCompare(getDate(a)));
  return limit !== undefined ? sorted.slice(0, limit) : sorted;
}

export interface JargonMatch {
  questionSlug: string;
  note: string;
  expandedTerms: string[];
}

const JARGON_MAP: Array<{ pattern: RegExp; match: JargonMatch }> = [
  {
    pattern: /\b(cure|curing|signature|nomatchsign|novotersign|usps|postmark|absentee|vbm)\b/i,
    match: {
      questionSlug: 'mail',
      note: 'Showing results for mail ballots (including ballot curing, signature checks, and postal delivery).',
      expandedTerms: ['mail', 'rejection', 'cure', 'absentee'],
    },
  },
  {
    pattern: /\b(purge|purges|a12e|a12d|nvra|eric|inactive|confirmation notice|list maintenance|churn)\b/i,
    match: {
      questionSlug: 'removals',
      note: 'Showing results for voter list removals (EAVS items A12a–A12e, NVRA confirmation notices, and ERIC membership).',
      expandedTerms: ['removals', 'purge', 'eric', 'list'],
    },
  },
  {
    pattern: /\b(prov|provisional|e1a|e1d|wrong precinct)\b/i,
    match: {
      questionSlug: 'provisional',
      note: 'Showing results for provisional ballots cast and rejected at the polls.',
      expandedTerms: ['provisional', 'rejected'],
    },
  },
  {
    pattern: /\b(uocava|fvap|fpca|fwab|military|overseas)\b/i,
    match: {
      questionSlug: 'uocava',
      note: 'Showing results for overseas and military voters (UOCAVA / FVAP records).',
      expandedTerms: ['uocava', 'overseas', 'military'],
    },
  },
  {
    pattern: /\b(dre|vvpat|bmd|rla|scanner|paperless|verified voting|audit|pollbook|epb)\b/i,
    match: {
      questionSlug: 'equipment',
      note: 'Showing results for voting equipment, paper trails (VVPAT), and post-election audits (RLA).',
      expandedTerms: ['equipment', 'dre', 'audit', 'paperless'],
    },
  },
  {
    pattern: /\b(errata|missing|sentinel|-99|-88|scorecard|completeness|blank)\b/i,
    match: {
      questionSlug: 'missing',
      note: 'Showing results for missing data, reporting completeness scores, and known EAVS errata.',
      expandedTerms: ['missing', 'reporting', 'scorecard', 'errata'],
    },
  },
];

export function expandSearchQuery(rawQuery: string): {
  tokens: string[];
  jargon: JargonMatch | null;
} {
  const cleaned = rawQuery.trim().toLowerCase();
  const tokens = cleaned
    .split(/[^a-z0-9]+/)
    .filter((t) => t.length >= 2);
  for (const entry of JARGON_MAP) {
    if (entry.pattern.test(cleaned)) {
      return {
        tokens: Array.from(new Set([...tokens, ...entry.match.expandedTerms])),
        jargon: entry.match,
      };
    }
  }
  return { tokens, jargon: null };
}

/**
 * Generates an RFC 4180 CSV string with formula-injection neutralization.
 */
export function toCsv(headers: string[], rows: Array<Array<string | number | boolean | null | undefined>>): string {
  const escapeCell = (val: string | number | boolean | null | undefined): string => {
    if (val === null || val === undefined) return '';
    let s = String(val);
    if (/^[=+\-@\t\r]/.test(s) && typeof val === 'string') {
      s = `'${s}`;
    }
    if (/[",\r\n]/.test(s)) {
      return `"${s.replace(/"/g, '""')}"`;
    }
    return s;
  };
  const lines = [headers.map(escapeCell).join(',')];
  for (const row of rows) {
    lines.push(row.map(escapeCell).join(','));
  }
  return lines.join('\r\n') + '\r\n';
}
