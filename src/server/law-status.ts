// Whether a voting rule in the change list is still in force. Courts often block, reverse or replace a rule
// soon after it starts, so a list of rules has to say when each one stopped.

import { boolVal, str } from './core-store.js';

type LawEvent = Record<string, unknown>;

const HOW_IT_ENDED: Record<string, string> = {
  stayed: 'Put on hold by a court',
  enjoined: 'Blocked by a court',
  reversed: 'Reversed by a court',
  vacated: 'Thrown out by a court',
  withdrawn: 'Withdrawn',
  superseded: 'Replaced by a later rule or ruling',
  expired: 'Expired',
};

/** "April 28, 2023" from "2023-04-28". */
export function formatDay(iso: string): string {
  const d = new Date(`${iso.slice(0, 10)}T00:00:00Z`);
  return Number.isNaN(d.getTime())
    ? iso
    : d.toLocaleDateString('en-US', { timeZone: 'UTC', year: 'numeric', month: 'long', day: 'numeric' });
}

/**
 * Says when and how each rule stopped, by event id. A rule with no entry is still in force, or hasn't
 * started. Follows the same reading as `query_law_in_force` in companions/policy/law_in_force.py: a rule
 * runs from its start date up to its end date, and the newest running rule on a subject is the one in force.
 */
export function rulesNoLongerInForce(events: LawEvent[], today = new Date().toISOString().slice(0, 10)): Map<string, string> {
  const started = events.filter((e) => str(e.effective_date) && str(e.effective_date) <= today);
  const running = (e: LawEvent) => !str(e.end_date) || str(e.end_date) > today;
  const bySubject = new Map<string, LawEvent[]>();
  for (const e of started) {
    const key = `${str(e.State_Abbr)}:${str(e.policy)}`;
    bySubject.set(key, [...(bySubject.get(key) ?? []), e]);
  }

  const ended = new Map<string, string>();
  for (const group of bySubject.values()) {
    for (const e of group) {
      const end = str(e.end_date);
      if (!running(e)) {
        ended.set(str(e.event_id), `${HOW_IT_ENDED[str(e.ends_kind)] ?? 'Ended'} on ${formatDay(end)}`);
        continue;
      }
      const later = group
        // A later row with the same value restates the rule, for example with a new citation.
        .filter((x) => running(x) && str(x.effective_date) > str(e.effective_date) && str(x.value) !== str(e.value))
        .sort((a, b) => str(a.effective_date).localeCompare(str(b.effective_date)));
      const lasting = later.find((x) => !boolVal(x.is_temporary));
      if (lasting) {
        ended.set(str(e.event_id), `Replaced by a later rule or ruling on ${formatDay(str(lasting.effective_date))}`);
      } else if (later[0]) {
        ended.set(str(e.event_id), `On hold since ${formatDay(str(later[0].effective_date))} under a temporary order`);
      }
    }
  }
  return ended;
}
