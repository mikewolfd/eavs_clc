import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { useLatest } from '../use-latest';
import { StateTileMap } from './Charts';

/** Only measures that most states have and whose extremes can be trusted. Places has the rest. */
const MEASURES = [
  'mail_rejection_rate',
  'purge_rate',
  'wait_minutes',
  'voters_per_polling_place',
  'turnout_rate',
  'provisional_rejection_per_1k',
  'reporting_score',
];

/** The front page's map: one measure at a time, and every state opens its page. */
export function HomeMap() {
  const [measure, setMeasure] = useState(MEASURES[0]!);
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getAllStates>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();

  const load = () => {
    setError(null);
    latest(api.getAllStates(undefined, measure), setData, setError);
  };

  useEffect(load, [measure]);

  if (error) {
    return (
      <div>
        <p className="m-0 mb-3">The map couldn't load.</p>
        <button type="button" onClick={load} className="dd-btn dd-btn-secondary">
          Try again
        </button>
      </div>
    );
  }
  if (!data) return <div className="min-h-[520px]" aria-busy="true" />;

  const { tileMap, year } = data;
  const reported = tileMap.states.filter((s) => s.value !== null).sort((a, b) => b.value! - a.value!);
  const highest = reported[0];
  const lowest = reported.at(-1);
  const missing = tileMap.states.filter((s) => s.value === null).map((s) => s.stateName);

  return (
    <section
      aria-labelledby="home-map-heading"
      className={`transition-opacity ${data.measureKey === measure ? '' : 'opacity-60'}`}
    >
      <h2 id="home-map-heading" className="font-serif text-[24px] leading-snug font-semibold m-0 mb-3">
        How did states compare in {year}?
      </h2>
      <StateTileMap
        bare
        states={tileMap.states}
        legend={tileMap.legend}
        measureLabel={`${tileMap.measureLabel} (${year})`}
        header={
          <div className="flex-1 min-w-[200px]">
            <label htmlFor="home-map-measure" className="sr-only">
              What the map shows
            </label>
            <select
              id="home-map-measure"
              value={measure}
              onChange={(e) => setMeasure(e.target.value)}
              className="dd-select w-full"
            >
              {MEASURES.flatMap((key) => data.measureOptions.find((o) => o.key === key && o.years.includes(year)) ?? []).map((o) => (
                <option key={o.key} value={o.key}>
                  {o.label}
                </option>
              ))}
            </select>
          </div>
        }
      />
      <p className="mt-4 mb-0 text-[14px] text-[var(--ink-soft)]">
        {highest && lowest && (
          <>
            Highest: {highest.stateName}, {highest.formattedValue}. Lowest: {lowest.stateName}, {lowest.formattedValue}.{' '}
          </>
        )}
        {missing.length > 0 &&
          (missing.length > 6 ? `No usable number for ${missing.length} states. ` : `No usable number: ${missing.join(', ')}. `)}
        <Link to={`/places?measure=${measure}`} className="text-[var(--blue)] underline whitespace-nowrap">
          More measures and years
        </Link>
      </p>
    </section>
  );
}
