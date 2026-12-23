// Short descriptions of court cases, always shown with who wrote them.

import { str } from './core-store.js';

/** Trackers whose summaries are written for readers. The other two feeds hold only codes. */
const WRITERS: Record<string, string> = {
  democracy_docket: 'Democracy Docket',
  healthy_elections_2020: 'Stanford-MIT Healthy Elections Project',
};

const MAX_LENGTH = 220;

/**
 * Takes out one tracker's labels for which side it favors, "pro-voting" and "anti-voting", and mends
 * "a" or "an" before them. The rest of the summary stays in the tracker's words.
 */
export function withoutSideLabels(text: string): string {
  // "Pro-voting rights" means voting rights, so only the prefix goes.
  const plain = text.replace(/\b(?:an?\s+)?(pro|anti)-voting rights\b/gi, (m) => m.replace(/^an\b/, 'a').replace(/^An\b/, 'A').replace(/(pro|anti)-/i, ''));
  return plain.replace(/\b(?:(an?)\s+)?(?:pro|anti)-vot(?:ing|er)(\s+)(\w)/gi, (_, article: string | undefined, space: string, next: string) => {
    if (!article) return next;
    const mended = /[aeiou]/i.test(next) ? 'an' : 'a';
    return `${article[0] === 'A' ? 'A' : 'a'}${mended.slice(1)}${space}${next}`;
  });
}

function shorten(text: string): string {
  if (text.length <= MAX_LENGTH) return text;
  return `${text.slice(0, MAX_LENGTH).replace(/\s+\S*$/, '').replace(/[,;:.]$/, '')}…`;
}

export function caseSummary(c: Record<string, unknown>): { summary: string; summaryBy: string; summaryUrl: string } {
  const summaryBy = WRITERS[str(c.source_feed)] ?? '';
  const text = str(c.summary_excerpt);
  if (!summaryBy || !text) return { summary: '', summaryBy: '', summaryUrl: '' };
  const url = str(c.source_url);
  return { summary: shorten(withoutSideLabels(text)), summaryBy, summaryUrl: /^https:\/\//.test(url) ? url : '' };
}
