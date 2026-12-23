import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { useLatest } from '../use-latest';
import { StateTileMap } from './Charts';
import { PlaceText } from './PlaceText';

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

  const problem = error && (
    <p role="alert" className="mt-0 mb-4 text-[15px]">
      This map couldn't load.{' '}
      <button type="button" onClick={load} className="p-0 bg-transparent border-0 text-[var(--blue)] underline cursor-pointer">
        Try again
      </button>
    </p>
  );
  // As tall as the finished map, so that the page below it stays put.
  if (!data) return <div className="min-h-[779px] sm:min-h-[709px]">{problem}</div>;

  const { tileMap, year } = data;
  const reported = tileMap.states.filter((s) => s.value !== null).sort((a, b) => b.value! - a.value!);
  const highest = reported[0];
  const lowest = reported.at(-1);
  const missing = tileMap.states.filter((s) => s.value === null).map((s) => s.stateName).sort();

  return (
    <section
      aria-labelledby="home-map-heading"
      className={`transition-opacity ${data.measureKey === measure ? '' : 'opacity-60'}`}
    >
      <h2 id="home-map-heading" className="font-serif text-[24px] leading-snug font-semibold m-0 mb-3">
        How did states compare in {year}?
      </h2>
      {problem}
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
        note={data.measureOptions.find((o) => o.key === tileMap.measureKey)?.description}
      />
      <p className="mt-4 mb-0 text-[14px] text-[var(--ink-soft)]">
        {highest && lowest && (
          <>
            <PlaceText
              text={`Highest: ${highest.stateName}, ${highest.formattedValue}. Lowest: ${lowest.stateName}, ${lowest.formattedValue}.`}
            />{' '}
          </>
        )}
        {missing.length > 0 && (
          <PlaceText
            text={missing.length > 6 ? `No usable number for ${missing.length} states. ` : `No usable number: ${missing.join(', ')}. `}
          />
        )}
        <Link to={`/places?measure=${measure}`} className="text-[var(--blue)] underline whitespace-nowrap">
          More measures and years
        </Link>
      </p>
    </section>
  );
}
