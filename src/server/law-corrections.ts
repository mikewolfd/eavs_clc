// Voting rules that the source table codes wrongly, each checked against the law itself. Remove an entry once
// the table is fixed.

import { str } from './core-store.js';

interface RuleCorrection {
  stateAbbr: string;
  policy: string;
  /** First year the correct value applies to. */
  fromYear: number;
  wrong: string;
  right: string;
}

export const RULE_CORRECTIONS: RuleCorrection[] = [
  // N.C. Gen. Stat. 163-231(c), the law the table cites: handing in a ballot in person "does not include
  // depositing the voted absentee ballot in a drop box".
  { stateAbbr: 'NC', policy: 'drop_boxes', fromYear: 2024, wrong: 'local_option', right: 'prohibited' },
];

type Row = Record<string, unknown>;

/** Fixes one rule change. Rows that don't hold the wrong value pass through as they are. */
export function correctRuleChange<T extends Row>(e: T): T {
  const c = RULE_CORRECTIONS.find(
    (x) =>
      x.stateAbbr === str(e.State_Abbr) &&
      x.policy === str(e.policy) &&
      x.wrong === str(e.value) &&
      Number(str(e.effective_date).slice(0, 4)) >= x.fromYear,
  );
  return c ? { ...e, value: c.right } : e;
}

/** Fixes a state's rules for one year. */
export function correctStateRules<T extends Row>(r: T): T {
  const fixes = RULE_CORRECTIONS.filter(
    (x) => x.stateAbbr === str(r.State_Abbr) && Number(r.Year) >= x.fromYear && str(r[`tpm_${x.policy}`]) === x.wrong,
  );
  return fixes.length > 0 ? { ...r, ...Object.fromEntries(fixes.map((x) => [`tpm_${x.policy}`, x.right])) } : r;
}
