/**
 * Turns computed facts into plain sentences. Every number, place, year and direction in a
 * sentence is an argument, so the words can only say what the data says.
 */
import type { CheckItem, CheckVerdict } from './types.js';

/** "about 4 in every 100". Small rates switch to every 1,000 or 10,000 so they never read as zero. */
export function perHundred(rate: number): string {
  const per100 = rate * 100;
  if (per100 >= 9.5) return `about ${Math.round(per100)} in every 100`;
  if (per100 >= 0.95) return `about ${Number(per100.toFixed(1))} in every 100`;
  if (per100 >= 0.095) return `about ${Math.round(rate * 1000)} in every 1,000`;
  if (rate > 0) return `about ${Math.max(1, Math.round(rate * 10_000))} in every 10,000`;
  return 'none';
}

/** Same as perHundred, without "about" and shortened for the second half of a comparison. */
export function perHundredShort(rate: number): string {
  return perHundred(rate).replace(/^about /, '').replace('in every', 'in');
}

export function capitalize(s: string): string {
  return s ? s[0]!.toUpperCase() + s.slice(1) : s;
}

/** Compares a rate with a typical one, e.g. "about 2.5 times as often as". Needs value > typical. */
export function timesAsOften(value: number, typical: number | null): string {
  if (typical === null || typical <= 0) return 'more often than';
  const ratio = value / typical;
  if (ratio >= 10) return `about ${Math.round(ratio)} times as often as`;
  if (ratio >= 2.25) return `about ${Number((Math.round(ratio * 2) / 2).toFixed(1))} times as often as`;
  if (ratio >= 1.75) return 'about twice as often as';
  if (ratio >= 1.25) return 'about one and a half times as often as';
  return 'more often than';
}

export type Direction = 'rose' | 'fell' | 'steady';

/** A change smaller than `tolerance` (a share of the earlier value) is called steady. */
export function changeDirection(before: number, after: number, tolerance: number): Direction {
  const band = Math.abs(before) * tolerance;
  if (after - before > band) return 'rose';
  if (before - after > band) return 'fell';
  return 'steady';
}

export function joinWords(items: string[]): string {
  if (items.length <= 1) return items[0] ?? '';
  if (items.length === 2) return `${items[0]} and ${items[1]}`;
  return `${items.slice(0, -1).join(', ')} and ${items[items.length - 1]}`;
}

/** "Texas, Ohio and 7 others" when the list is long. */
export function joinWithLimit(items: string[], limit: number): string {
  if (items.length <= limit) return joinWords(items);
  const rest = items.length - limit;
  return `${items.slice(0, limit).join(', ')} and ${rest} ${rest === 1 ? 'other' : 'others'}`;
}

export function countOf(n: number, singular: string, plural = `${singular}s`): string {
  return `${n.toLocaleString('en-US')} ${n === 1 ? singular : plural}`;
}

export function yearSpan(years: number[]): string {
  if (years.length === 0) return 'No years reported';
  const lo = Math.min(...years);
  const hi = Math.max(...years);
  return lo === hi ? String(lo) : `${lo}–${hi}`;
}

/** Says a share as a common fraction where one fits: 0.2 is "a fifth". */
export function fractionWords(share: number): string {
  const known: Array<[number, string]> = [
    [0.5, 'half'],
    [1 / 3, 'a third'],
    [0.25, 'a quarter'],
    [0.2, 'a fifth'],
    [0.1, 'a tenth'],
  ];
  const hit = known.find(([v]) => Math.abs(v - share) < 0.005);
  return hit ? hit[1] : `${Math.round(share * 100)} in every 100`;
}

/** Builds a check. A check without data is shown, and counted as one that does not agree. */
export function makeCheck(
  id: string,
  source: string,
  agrees: boolean | null,
  plainSummary: string,
  technicalDetail: string,
): CheckItem {
  const verdict: CheckVerdict = agrees === null ? 'no_data' : agrees ? 'agrees' : 'differs';
  return { id, source, verdict, agrees: agrees === true, plainSummary, technicalDetail };
}
