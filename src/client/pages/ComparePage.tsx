import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api, type CountyOption } from '../api';
import type { StateMeasureCompare } from '../../server/types';
import { TOPICS } from '../../server/topics';
import { ErrorState, LoadingState, StatusChip } from '../components/UiPrimitives';
import { MeasureLink } from '../components/PlaceText';
import { SortHeader } from '../components/SortableTable';
import { compareSortValues, nextSort, type SortState } from '../sort';
import { standing } from '../../server/analytics';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

const MAX_PLACES = 4;

interface Place {
  id: string;
  name: string;
  to: string;
  year: number;
  comparedWith: string;
  measures: StateMeasureCompare[];
}

/** A place is a state's two letters or a county's five-digit code. */
async function loadPlace(id: string, year?: number): Promise<Place> {
  if (/^\d{5}$/.test(id)) {
    const c = await api.getCountyDetail(id, year);
    return {
      id,
      name: `${c.countyName}, ${c.stateAbbr}`,
      to: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}?year=${c.year}`,
      year: c.year,
      comparedWith: 'similar counties',
      measures: c.measures,
    };
  }
  const s = await api.getStateDetail(id, year);
  return {
    id,
    name: s.stateName,
    to: `/places/${s.stateAbbr.toLowerCase()}?year=${s.year}`,
    year: s.year,
    comparedWith: 'other states',
    measures: s.measures,
  };
}

/** Null when no place has this code, so one bad code in a link doesn't stop the others. */
async function findPlace(id: string, year?: number): Promise<Place | null> {
  try {
    return await loadPlace(id, year);
  } catch (e) {
    if (e instanceof Error && /not found/i.test(e.message)) return null;
    throw e;
  }
}

export function ComparePage() {
  const [params, setParams] = useSearchParams();
  const ids = useMemo(
    () => [...new Set((params.get('p') ?? '').split(',').map((x) => x.trim().toUpperCase()).filter((x) => /^(\d{5}|[A-Z]{2})$/.test(x)))].slice(0, MAX_PLACES),
    [params],
  );
  const year = Number(params.get('year')) || undefined;
  const key = ids.join(',');

  const [states, setStates] = useState<Awaited<ReturnType<typeof api.getAllStates>> | null>(null);
  const [places, setPlaces] = useState<Place[] | null>(null);
  const [unknown, setUnknown] = useState<string[]>([]);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [pickState, setPickState] = useState('');
  const [counties, setCounties] = useState<CountyOption[]>([]);
  const [sort, setSort] = useState<SortState | null>(null);
  usePageTitle('Compare places');
  // The buttons that add or remove a place disappear when used, so focus moves to the list of places.
  const heading = useRef<HTMLHeadingElement>(null);
  const [changed, setChanged] = useState('');
  useEffect(() => {
    if (!changed || !places) return;
    heading.current?.focus();
    setChanged('');
  }, [places]);

  const load = () => {
    setError(null);
    latest(
      api.getAllStates().then(async (all) => {
        const known = new Set(all.states.map((s) => s.stateAbbr));
        const loaded = await Promise.all(ids.map((id) => (/^\d/.test(id) || known.has(id) ? findPlace(id, year) : null)));
        return { all, loaded };
      }),
      ({ all, loaded }) => {
        setStates(all);
        setPlaces(loaded.filter((p) => p !== null));
        setUnknown(ids.filter((_, i) => loaded[i] === null));
      },
      setError,
    );
  };

  useEffect(() => {
    load();
  }, [key, year]);

  useEffect(() => {
    setCounties([]);
    if (!pickState) return;
    let current = true;
    api
      .getCounties(pickState)
      .then((list) => current && setCounties(list))
      .catch((e) => current && setError(e instanceof Error ? e.message : String(e)));
    return () => {
      current = false;
    };
  }, [pickState]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!states || !places) return <LoadingState message="Loading the places..." />;

  const setIds = (next: string[]) => {
    const sp = new URLSearchParams(params);
    if (next.length > 0) sp.set('p', next.join(','));
    else sp.delete('p');
    setChanged(next.join(',') || 'none');
    setParams(sp);
  };
  const add = (id: string) => {
    if (id && !ids.includes(id) && ids.length < MAX_PLACES) setIds([...ids, id]);
    setPickState('');
  };

  const rowsByTopic = TOPICS.map((t) => {
    const labels = new Map<string, string>();
    for (const p of places) for (const m of p.measures) if (m.topicSlug === t.slug) labels.set(m.key, m.label);
    return { topic: t, rows: [...labels.entries()] };
  }).filter((g) => g.rows.length > 0);
  // Measures come in different units, so a place's column sorts by how far each one is from typical there.
  const sortPlace = places.find((p) => p.id === sort?.key);
  const sortedRows =
    sort && (sortPlace || sort.key === 'measure')
      ? rowsByTopic
          .flatMap((g) => g.rows)
          .map(([mk, label]) => {
            const m = sortPlace?.measures.find((x) => x.key === mk);
            return { row: [mk, label] as [string, string], by: sortPlace ? (m ? standing(m) : null) : label };
          })
          .sort((a, b) => compareSortValues(a.by, b.by, sort.dir))
          .map((x) => x.row)
      : null;
  const groups: Array<{ topic: (typeof TOPICS)[number] | null; rows: Array<[string, string]> }> = sortedRows
    ? [{ topic: null, rows: sortedRows }]
    : rowsByTopic;
  const years = new Set(places.map((p) => p.year));

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-8">
        <header className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="eyebrow m-0 mb-2">Compare places</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">How do these places compare?</h1>
            <p className="text-[17px] text-[var(--ink-soft)] mt-2 mb-0 max-w-[68ch]">
              Pick two to four counties or states. The tag under each number says how the place compares
              with similar counties, or with other states.
            </p>
          </div>
          <div>
            <label htmlFor="compare-year" className="sr-only">
              Election year
            </label>
            <select
              id="compare-year"
              value={year ?? states.year}
              onChange={(e) => {
                const sp = new URLSearchParams(params);
                sp.set('year', e.target.value);
                setParams(sp);
              }}
              className="dd-select font-mono-data"
            >
              {states.availableYears.map((y) => (
                <option key={y} value={y}>
                  {y} election
                </option>
              ))}
            </select>
          </div>
        </header>
        {unknown.length > 0 && (
          <p role="status" className="dd-card p-4 m-0 text-[15px]">
            We could not find {unknown.join(' or ')}, so it is not shown.
          </p>
        )}

        <section aria-labelledby="pick-heading" className="dd-card p-5">
          <h2 id="pick-heading" ref={heading} tabIndex={-1} className="font-serif text-[20px] font-semibold m-0 mb-3">
            {places.length > 0 && <span className="sr-only">Now comparing {places.map((p) => p.name).join(', ')}. </span>}
            {ids.length === MAX_PLACES ? `That's all ${MAX_PLACES}. Remove one to add another.` : 'Add a place'}
          </h2>
          {ids.length < MAX_PLACES && (
            <div className="flex flex-wrap items-end gap-3">
              <div>
                <label htmlFor="pick-state" className="block text-[14px] font-medium text-[var(--ink-soft)] mb-1">
                  State
                </label>
                <select id="pick-state" value={pickState} onChange={(e) => setPickState(e.target.value)} className="dd-select">
                  <option value="">Pick a state</option>
                  {states.states.map((s) => (
                    <option key={s.stateAbbr} value={s.stateAbbr}>
                      {s.stateName}
                    </option>
                  ))}
                </select>
              </div>
              {pickState && (
                <>
                  <div>
                    <label htmlFor="pick-county" className="block text-[14px] font-medium text-[var(--ink-soft)] mb-1">
                      County
                    </label>
                    <select id="pick-county" value="" onChange={(e) => add(e.target.value)} className="dd-select max-w-full">
                      <option value="">{counties.length > 0 ? 'Pick a county' : 'Loading...'}</option>
                      {counties.map((c) => (
                        <option key={c.fips} value={c.fips}>
                          {c.name}
                        </option>
                      ))}
                    </select>
                  </div>
                  <button type="button" onClick={() => add(pickState)} className="dd-btn dd-btn-secondary">
                    Add the whole state
                  </button>
                </>
              )}
            </div>
          )}
        </section>

        {places.length === 0 ? (
          <p className="text-[16px] text-[var(--ink-soft)] m-0">
            No places yet. Try{' '}
            <Link to="/places/compare?p=PA,GA,AZ" className="text-[var(--blue)] underline">
              Pennsylvania, Georgia and Arizona
            </Link>
            .
          </p>
        ) : (
          <>
            {years.size > 1 && (
              <p role="status" className="text-[15px] text-[var(--ink-soft)] m-0">
                These places have data for different years. The year is under each name.
              </p>
            )}
            <div className="flex flex-wrap items-center gap-x-4 gap-y-2 min-h-[44px]">
              <p role="status" className="text-[15px] text-[var(--ink-soft)] m-0">
                {!sortedRows
                  ? 'Grouped by topic. Sort by a place to see where it stands out most.'
                  : sortPlace
                    ? `Sorted by how ${sortPlace.name} compares with ${sortPlace.comparedWith}, ${sort?.dir === 'asc' ? 'lowest' : 'highest'} first.`
                    : `Sorted by measure name, ${sort?.dir === 'asc' ? 'A to Z' : 'Z to A'}.`}
              </p>
              {sortedRows && (
                <button type="button" onClick={() => setSort(null)} className="dd-btn dd-btn-secondary">
                  Group by topic
                </button>
              )}
            </div>
            <div className="table-scroll" tabIndex={0} role="region" aria-label="Places side by side">
              <table className="dd-table">
                <thead>
                  <tr>
                    <SortHeader
                      label="Measure"
                      dir={sort?.key === 'measure' ? sort.dir : null}
                      onSort={() => setSort(nextSort(sort, 'measure', false))}
                    />
                    {places.map((p) => (
                      <SortHeader
                        key={p.id}
                        label={p.name}
                        sortName={`how ${p.name} compares with ${p.comparedWith}`}
                        dir={sort?.key === p.id ? sort.dir : null}
                        onSort={() => setSort(nextSort(sort, p.id, true))}
                        className="!whitespace-normal min-w-[132px] sm:min-w-[160px] align-top"
                        below={
                          <>
                            <span className="block font-normal text-[var(--ink-muted)] normal-case">
                              {p.year}, against {p.comparedWith}
                            </span>
                            <button
                              type="button"
                              onClick={() => setIds(ids.filter((x) => x !== p.id))}
                              className="bg-transparent border-0 p-0 min-h-[32px] text-[13px] text-[var(--ink-soft)] underline cursor-pointer normal-case"
                              aria-label={`Remove ${p.name}`}
                            >
                              Remove
                            </button>
                          </>
                        }
                      >
                        <Link to={p.to} className="text-[15px] font-semibold text-[var(--blue)] hover:underline normal-case">
                          {p.name}
                        </Link>
                      </SortHeader>
                    ))}
                  </tr>
                </thead>
                {groups.map((g) => (
                  <tbody key={g.topic?.slug ?? 'sorted'}>
                    {g.topic && (
                      <tr>
                        <th scope="rowgroup" colSpan={places.length + 1} className="text-left bg-[var(--paper-sunk)]">
                          <Link to={`/topics/${g.topic.slug}`} className="text-[var(--ink)] hover:underline">
                            {g.topic.name}
                          </Link>
                        </th>
                      </tr>
                    )}
                    {g.rows.map(([mk, label]) => (
                      <tr key={mk}>
                        <th
                          scope="row"
                          className="min-w-[116px] sm:min-w-[200px]"
                        >
                          <MeasureLink
                            measure={mk}
                            view={{ level: places.every((p) => /^\d/.test(p.id) && p.measures.some((m) => m.key === mk)) ? 'county' : 'state', year }}
                          >
                            {label}
                          </MeasureLink>
                        </th>
                        {places.map((p) => {
                          const m = p.measures.find((x) => x.key === mk);
                          return (
                            <td key={p.id}>
                              {!m ? (
                                <span className="text-[13px] text-[var(--ink-muted)]">States only</span>
                              ) : m.value === null ? (
                                <span className="text-[13px] text-[var(--ink-muted)]">Not reported</span>
                              ) : (
                                <>
                                  <span className="block font-mono-data text-[16px] font-semibold mb-1">{m.formattedValue}</span>
                                  <StatusChip status={m.status} label={m.statusLabel} />
                                </>
                              )}
                            </td>
                          );
                        })}
                      </tr>
                    ))}
                  </tbody>
                ))}
              </table>
            </div>
          </>
        )}
      </div>
    </div>
  );
}
