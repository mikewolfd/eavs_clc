import React, { useEffect, useState } from 'react';
import { Link, Navigate, useNavigate, useSearchParams } from 'react-router-dom';
import { api, type ZipLookup } from '../api';
import { ErrorState, LoadingState } from '../components/UiPrimitives';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';
import { roughShare, searchAddress, zipIn } from '../zip';

/** Leads from a ZIP code to its county page. When the ZIP code crosses counties, it asks which one. */
export function ZipPage() {
  const [params] = useSearchParams();
  const code = params.get('code') ?? '';
  const zip = zipIn(code);
  const navigate = useNavigate();
  const [input, setInput] = useState(code);
  const [found, setFound] = useState<{ zip: string; place: ZipLookup | null } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();

  const load = () => {
    setError(null);
    if (zip) latest(api.getZip(zip).then((place) => ({ zip, place })), setFound, setError);
  };

  useEffect(() => {
    setInput(code);
    load();
  }, [code]);

  const place = found && found.zip === zip ? found.place : undefined;
  const counties = place?.counties ?? [];
  const asking = counties.length > 1;
  usePageTitle(zip ? (place === undefined ? null : `ZIP code ${zip}`) : 'Find your ZIP code');

  if (zip && error) return <ErrorState message={error} onRetry={load} />;
  if (zip && place === undefined) return <LoadingState message="Looking up your ZIP code..." />;

  const countyPath = (c: { stateAbbr: string; fips: string }) => `/places/${c.stateAbbr.toLowerCase()}/${c.fips}?zip=${zip}`;
  if (counties.length === 1) return <Navigate to={countyPath(counties[0]!)} replace />;

  const heading = asking
    ? 'Which county do you live in?'
    : place
      ? `We have no election records for ${zip}`
      : zip
        ? `We don't know the ZIP code ${zip}`
        : 'What is your ZIP code?';

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-8">
        <div>
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/places" className="text-[var(--blue)] hover:underline">
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <span>{zip ? `ZIP code ${zip}` : 'ZIP code'}</span>
          </nav>
          {place?.city && (
            <p className="eyebrow m-0 mb-2">
              ZIP code {zip} · {place.city}, {place.stateAbbr}
            </p>
          )}
          <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">{heading}</h1>
          <p className="text-[17px] text-[var(--ink-soft)] mt-3 mb-0 max-w-[66ch]">
            {asking
              ? `${zip} crosses county lines, and our records are kept by county. Pick yours to see everything we have for it.`
              : place
                ? 'This ZIP code is in a place our sources do not cover.'
                : zip
                  ? 'Check the number, or search for your county by name. Some ZIP codes belong to one building or the military, and those are not on our list.'
                  : 'We use it to find your county, and we show you everything we have for that county.'}
          </p>
        </div>

        {asking && (
          <div className="max-w-2xl">
            <ul className="list-none m-0 p-0 border-b border-[var(--line-strong)]">
              {counties.map((c) => (
                <li key={c.fips}>
                  <Link to={countyPath(c)} className="dd-row-link flex items-center justify-between gap-4 px-1 py-3.5">
                    <span>
                      <span className="block font-serif text-[21px] leading-snug font-semibold">
                        {c.name}, {c.stateAbbr}
                      </span>
                      <span className="block text-[15px] text-[var(--ink-soft)]">
                        {roughShare(c.share)} of the addresses in {zip}
                      </span>
                    </span>
                    <span aria-hidden="true">→</span>
                  </Link>
                </li>
              ))}
            </ul>
            <p className="text-[15px] text-[var(--ink-soft)] mt-4 mb-0">
              Not sure?{' '}
              <a
                href="https://geocoding.geo.census.gov/geocoder/geographies/address?form"
                className="text-[var(--blue)] underline"
              >
                Look up your street address with the Census Bureau
              </a>
              .
            </p>
            <p className="text-[13px] text-[var(--ink-muted)] mt-3 mb-0">
              Source: U.S. Department of Housing and Urban Development. Shares count home addresses, or all
              addresses where a ZIP code has no homes.
            </p>
          </div>
        )}

        {!asking && (
          <form
            onSubmit={(e) => {
              e.preventDefault();
              if (input.trim()) navigate(searchAddress(input));
            }}
            role="search"
            className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-xl"
          >
            <label htmlFor="zip-input" className="sr-only">
              ZIP code or county name
            </label>
            <input
              id="zip-input"
              type="search"
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="ZIP code or county name"
              className="dd-input flex-1 min-w-[200px]"
            />
            <button type="submit" className="dd-btn dd-btn-primary">
              Find my county
            </button>
          </form>
        )}

        {zip && place === null && (
          <p className="text-[15px] m-0">
            <Link to={`/search?q=${zip}`} className="text-[var(--blue)] underline">
              Search the site for “{zip}” instead
            </Link>
          </p>
        )}
      </div>
    </div>
  );
}
