import type { HeldCount } from '../../server/held-back';

/** Tells the reader why some of the page's numbers are missing. */
export function HeldBackNote({ note }: { note: string }) {
  return (
    <div role="note" aria-label="Numbers left out" className="mt-5 bg-[var(--orange-soft)] border-l-4 border-[var(--orange)] p-4 rounded-r-[6px] text-[15px] text-[var(--ink)]">
      {note}
    </div>
  );
}

/** What to write for a missing number: "Left out" when it needs a count we hold back, "Not reported" when nobody sent it. */
export function missing(heldBack: HeldCount[] | undefined, ...needs: HeldCount[]): string {
  return needs.some((n) => heldBack?.includes(n)) ? 'Left out' : 'Not reported';
}
