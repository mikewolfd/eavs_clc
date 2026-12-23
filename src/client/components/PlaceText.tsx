import React from 'react';
import { Link } from 'react-router-dom';
import { findStates, statePath } from '../../places';

const linkClass = 'text-[var(--blue)] hover:underline';

/** A sentence from the data, with a link on each state it names. `except` is the state the page is already about. */
export function PlaceText({ text, except, dark = false }: { text: string; except?: string | null; dark?: boolean }) {
  return (
    <>
      {findStates(text, except).map((part, i) =>
        part.stateAbbr ? (
          <Link key={i} to={statePath(part.stateAbbr)} className={dark ? 'text-[var(--on-night)] underline' : 'text-[var(--blue)] underline'}>
            {part.text}
          </Link>
        ) : (
          <React.Fragment key={i}>{part.text}</React.Fragment>
        ),
      )}
    </>
  );
}

export interface MeasureView {
  level: 'state' | 'county' | 'town';
  state?: string;
  year?: number;
}

export function measurePath(measure: string, view: MeasureView): string {
  const q = new URLSearchParams({ measure, level: view.level });
  if (view.state) q.set('state', view.state);
  if (view.year) q.set('year', String(view.year));
  return `/explore?${q}`;
}

/** A measure's name, leading to the same measure for every place like this one. */
export function MeasureLink({ measure, view, children }: { measure: string; view: MeasureView; children: React.ReactNode }) {
  return (
    <Link to={measurePath(measure, view)} className={linkClass}>
      {children}
    </Link>
  );
}
