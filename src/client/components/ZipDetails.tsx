import React from 'react';
import { Link } from 'react-router-dom';
import type { ZipLookup } from '../api';
import { roughShare } from '../zip';

/** A range wider than this says nothing about how the mail runs. */
const MAX_WEEKLY_SPREAD = 30;

interface ZipDetailsProps {
  place: ZipLookup;
  county: { fips: string; name: string; stateAbbr: string; stateName: string };
}

const linkClass = 'text-[var(--blue)] underline';

/** Says why the reader landed on this county, and lets them pick another one. */
export function ZipNote({ place, county }: ZipDetailsProps) {
  const here = place.counties.find((c) => c.fips === county.fips);
  if (!here || place.counties.length < 2) return null;
  return (
    <p className="text-[15px] text-[var(--ink-soft)] mt-3 mb-0">
      {roughShare(here.share)} of the addresses in {place.zip} are in {county.name}.{' '}
      <Link to={`/places/zip?code=${place.zip}`} className={linkClass}>
        Not your county?
      </Link>
    </p>
  );
}

const day = (iso: string, withYear: boolean) =>
  new Date(`${iso}T00:00:00Z`).toLocaleDateString('en-US', {
    timeZone: 'UTC',
    month: 'long',
    day: 'numeric',
    ...(withYear ? { year: 'numeric' } : {}),
  });

function Fact({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="dd-card p-4">
      <h3 className="text-[14px] font-normal text-[var(--ink-soft)] m-0" style={{ fontFamily: 'inherit' }}>{label}</h3>
      {children}
    </div>
  );
}

const Value = ({ children }: { children: React.ReactNode }) => (
  <p className="m-0 mt-1 text-[18px] font-semibold text-[var(--ink)]">{children}</p>
);
const Detail = ({ children }: { children: React.ReactNode }) => (
  <p className="m-0 mt-1 text-[14px] text-[var(--ink-soft)]">{children}</p>
);

/** What we know about the ZIP code itself, next to what the page says about its county. */
export function ZipDetails({ place, county }: ZipDetailsProps) {
  const here = place.counties.find((c) => c.fips === county.fips);
  const districts = here?.districts ?? [];
  const statePath = `/places/${county.stateAbbr.toLowerCase()}`;
  const mail = place.mail;
  const onTime = place.electionMail;
  if (!here?.hasDistricts && !mail && !onTime) return null;

  const pct = (v: number) => `${Math.round(v)}%`;
  const spread = onTime ? onTime.highPct - onTime.lowPct : 0;

  return (
    <section aria-labelledby="zip-heading">
      <h2 id="zip-heading" className="font-serif text-[28px] font-semibold m-0 mb-4">
        What do we know about ZIP code {place.zip}?
      </h2>
      <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
        {here?.hasDistricts && (
          <Fact label="Congressional district">
            {districts.map((d) => (
              <Value key={d.code}>
                <Link to={`${statePath}/districts/${d.code}`} className={linkClass}>
                  {d.name}
                </Link>
              </Value>
            ))}
            {districts.length > 1 && (
              <Detail>
                {place.counties.length > 1 ? `The ${county.name} part of ${place.zip}` : 'This ZIP code'} is split between{' '}
                {districts.length} districts. The main one is first.
              </Detail>
            )}
            {districts.length === 0 && (
              <>
                <Value>
                  <Link to={`${statePath}#districts`} className={linkClass}>
                    See the districts in {county.stateName}
                  </Link>
                </Value>
                <Detail>The Census Bureau's ZIP code map does not show {place.zip} in {county.name}, so we can't say which district it is in. It may be for post office boxes.</Detail>
              </>
            )}
          </Fact>
        )}
        {mail && (
          <Fact label="Where your mail is sorted">
            <Value>
              {mail.city}, {mail.stateAbbr}
            </Value>
            <Detail>
              {mail.miles !== null && mail.miles >= 1 &&
                `About ${Math.round(mail.miles).toLocaleString('en-US')} miles away in a straight line. `}
              A mail ballot may be postmarked there, not at your post office, and that can be a day or more after you mail it.
            </Detail>
          </Fact>
        )}
        {onTime && (
          <Fact label="Election mail delivered on time">
            <Value>
              {spread > MAX_WEEKLY_SPREAD
                ? 'Too uneven to say'
                : pct(onTime.lowPct) === pct(onTime.highPct)
                  ? pct(onTime.lowPct)
                  : `${pct(onTime.lowPct)} to ${pct(onTime.highPct)} a week`}
            </Value>
            <Detail>
              {spread > MAX_WEEKLY_SPREAD && `It ran from ${pct(onTime.lowPct)} to ${pct(onTime.highPct)} from week to week. `}
              For all ZIP codes that start with {place.zip.slice(0, 3)}, {day(onTime.from, onTime.from.slice(0, 4) !== onTime.to.slice(0, 4))} to{' '}
              {day(onTime.to, true)}.
            </Detail>
          </Fact>
        )}
      </div>
      <p className="text-[13px] text-[var(--ink-muted)] mt-3 mb-0">
        Sources: U.S. Department of Housing and Urban Development ZIP code list, Census Bureau files
        for the districts of the 120th Congress, and Postal Service tables for{' '}
        <Link to="/data/usps-fast-facility-routing-2026" className={linkClass}>
          mail sorting
        </Link>{' '}
        and{' '}
        <Link to="/data/usps-spm-zcta3" className={linkClass}>
          delivery times
        </Link>
        .
      </p>
    </section>
  );
}
