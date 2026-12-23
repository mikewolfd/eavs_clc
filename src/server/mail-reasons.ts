// Why mail ballots were rejected, from every reason the federal survey asks about and every reason an
// office wrote in itself. The county answer table keeps only three of them, so this reads the survey table.

import { cleanNumeric } from './analytics.js';
import { str } from './core-store.js';

export interface MailReason {
  key: string;
  count: number;
  /** Finishes "3 in every 100 rejected ballots ...". */
  clause: string;
  /** Question number in the 2024 survey, or null for one that survey no longer asks. */
  item: string | null;
  /** False for "other" and other catch-alls, which don't say why. */
  specific: boolean;
}

export interface MailReasonKind {
  key: string;
  column: string;
  item: string | null;
  clause: string;
  label: string;
}

/** The survey's own list. Wording follows the 2024 questionnaire, C9b to C9q. */
export const MAIL_REASONS: MailReasonKind[] = [
  { key: 'late', column: 'mail_rej_late', item: 'C9b', clause: 'arrived too late', label: 'Arrived too late' },
  { key: 'unsigned', column: 'mail_rej_novotersign', item: 'C9c', clause: 'had no voter signature', label: 'No voter signature' },
  { key: 'no-witness', column: 'mail_rej_nowitnsign', item: 'C9d', clause: 'had no witness signature', label: 'No witness signature' },
  { key: 'mismatch', column: 'mail_rej_nomatchsign', item: 'C9e', clause: "had a signature that didn't match or was incomplete", label: 'Signature did not match or was incomplete' },
  { key: 'unofficial-envelope', column: 'mail_rej_unofenvel', item: 'C9f', clause: 'came in an unofficial envelope', label: 'Unofficial envelope' },
  { key: 'missing-ballot', column: 'mail_rej_missballot', item: 'C9g', clause: 'were missing from the envelope', label: 'No ballot in the envelope' },
  { key: 'no-secrecy-envelope', column: 'mail_rej_nosecrenvel', item: 'C9h', clause: 'were not in the required secrecy envelope', label: 'No secrecy envelope' },
  { key: 'several-ballots', column: 'mail_rej_multballot', item: 'C9i', clause: 'shared an envelope with another ballot', label: 'Several ballots in one envelope' },
  { key: 'unsealed', column: 'mail_rej_unsealenvel', item: 'C9j', clause: 'came in an unsealed envelope', label: 'Envelope not sealed' },
  { key: 'no-postmark', column: 'mail_rej_postmark', item: 'C9k', clause: 'had no required postmark', label: 'No required postmark' },
  { key: 'no-address', column: 'mail_rej_noaddress', item: 'C9l', clause: 'had no home address on the envelope', label: 'No home address on the envelope' },
  { key: 'died', column: 'mail_rej_death', item: 'C9m', clause: 'were from voters who had died', label: 'Voter had died' },
  { key: 'already-voted', column: 'mail_rej_othcounted', item: 'C9n', clause: 'were from voters who already had another ballot accepted', label: 'Another ballot was already accepted' },
  { key: 'no-document', column: 'mail_rej_noreqdoc', item: 'C9o', clause: 'came without a required document, such as ID', label: 'Required document missing, such as ID' },
  { key: 'not-eligible', column: 'mail_rej_ineligible', item: 'C9p', clause: 'were from people not eligible to vote there', label: 'Voter not eligible there' },
  { key: 'no-application', column: 'mail_rej_noapp', item: 'C9q', clause: 'had no ballot application on record', label: 'No ballot application on record' },
  { key: 'no-official-signature', column: 'mail_rej_noeosign', item: null, clause: 'had no election official signature', label: 'No election official signature' },
];

const WRITE_INS = [1, 2, 3, 4].map((i) => ({ count: `mail_rej_oth${i}`, text: `mail_rej_oth${i}_str` }));
const WRITE_IN_ITEMS = 'C9r–C9t';

export const MAIL_REASON_COLUMNS = [
  'Year',
  'county_fips',
  'mail_rej_tot',
  ...MAIL_REASONS.map((r) => r.column),
  ...WRITE_INS.flatMap((w) => [w.count, w.text]),
];

/** Longer write-ins are lists of several reasons run together. */
const MAX_WRITE_IN = 70;
const CATCH_ALL = /\bother\b|not specified|unspecified|no specific|no reason|misc|various|remaining|\bmix\b/i;

function writeIn(text: string, count: number): MailReason {
  const specific = text !== '' && text.length <= MAX_WRITE_IN && !CATCH_ALL.test(text);
  const words = text.toLowerCase().replace(/[.\s]+$/, '').replace(/\b(id|usps|dmv|ssn)\b/g, (w) => w.toUpperCase());
  return specific
    ? { key: `own:${words}`, count, clause: `were marked “${words}” by the county`, item: WRITE_IN_ITEMS, specific }
    : { key: 'other', count, clause: 'were marked “other” or with a mix of reasons', item: WRITE_IN_ITEMS, specific };
}

/**
 * Adds up each county's reasons across its election offices, largest first. The key is the county code.
 * `total` is the county's rejected ballots in the same rows, so a caller can check that it is reading
 * the same report as the rest of the site.
 */
export function mailReasonsByCounty(rows: Array<Record<string, unknown>>): Map<string, { total: number; reasons: MailReason[] }> {
  const byCounty = new Map<string, { total: number; reasons: Map<string, MailReason> }>();
  for (const r of rows) {
    const code = str(r.county_fips);
    if (!code) continue;
    const fips = code.padStart(5, '0');
    const own = byCounty.get(fips) ?? { total: 0, reasons: new Map<string, MailReason>() };
    byCounty.set(fips, own);
    own.total += cleanNumeric(r.mail_rej_tot) ?? 0;
    const add = (reason: MailReason) => {
      const known = own.reasons.get(reason.key);
      if (known) known.count += reason.count;
      else own.reasons.set(reason.key, { ...reason });
    };
    for (const { key, column, item, clause } of MAIL_REASONS) {
      const count = cleanNumeric(r[column]);
      if (count !== null) add({ key, count, clause, item, specific: true });
    }
    for (const w of WRITE_INS) {
      const count = cleanNumeric(r[w.count]);
      if (count) add(writeIn(str(r[w.text]), count));
    }
  }
  return new Map(
    Array.from(byCounty, ([fips, { total, reasons }]) => [
      fips,
      { total, reasons: [...reasons.values()].sort((a, b) => b.count - a.count) },
    ]),
  );
}
