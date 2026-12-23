/**
 * ZIP codes. A ZIP code is a mail route, not a place on a map, so one can cross county, district and
 * even state lines. When it crosses counties, the site asks which one the reader lives in.
 */
import { cleanNumeric } from './analytics.js';
import { str, type CoreStore } from './core-store.js';
import { allDistricts, newestCongress } from './districts.js';
import { loadOptionalParquetTable, loadZipPlaces } from './sources.js';
import type { ZipAreaResponse, ZipPlace } from './types.js';

export const ROUTING_TABLE = 'usps-fast-facility-routing-2026';
export const DELIVERY_TABLE = 'usps-spm-zcta3';

/** The Congress whose district lines the ZIP code list uses. Another Congress's districts can't be matched to it. */
const ZIP_LIST_CONGRESS = 120;

/** "48113:0.93 48085:0.07", largest first. */
function parseShares(packed: string): Array<{ geoid: string; share: number }> {
  return packed
    .split(' ')
    .filter(Boolean)
    .map((pair) => {
      const [geoid = '', share = ''] = pair.split(':');
      return { geoid, share: Number(share) };
    });
}

async function loadZipAreas(store: CoreStore): Promise<Map<string, ZipAreaResponse>> {
  const [places, districts, congress, routing, delivery] = await Promise.all([
    loadZipPlaces(),
    allDistricts(store),
    newestCongress(store),
    loadOptionalParquetTable(ROUTING_TABLE, [
      'zip5', 'processing_facility_city', 'processing_facility_state', 'distance_to_processing_miles', 'zip_centroid_source',
    ]),
    loadOptionalParquetTable(DELIVERY_TABLE, [
      'Year', 'zcta3', 'mail_class', 'returned_geo_level', 'rptg_start_date', 'rptg_end_date', 'on_time_pct',
    ]),
  ]);

  const districtByGeoid = new Map(congress === ZIP_LIST_CONGRESS ? districts.map((d) => [d.geoid, d]) : []);
  const statesWithDistricts = new Set(districts.map((d) => d.stateAbbr));

  const mailByZip = new Map<string, ZipPlace['mail']>();
  for (const r of routing) {
    const city = str(r.processing_facility_city);
    if (!city) continue;
    // Some ZIP codes are only placed at the middle of their county, which is too rough for a distance.
    const placed = /_zcta5$/.test(str(r.zip_centroid_source));
    mailByZip.set(str(r.zip5), {
      city: city.toLowerCase().replace(/\b[a-z]/g, (c) => c.toUpperCase()),
      stateAbbr: str(r.processing_facility_state),
      miles: placed ? cleanNumeric(r.distance_to_processing_miles) : null,
    });
  }

  // Older rows hold the figure for a whole postal district, so they say nothing about one ZIP code area.
  const own = delivery.filter((r) => str(r.mail_class) === 'election_mail' && str(r.returned_geo_level) === 'zip3');
  const year = Math.max(0, ...own.map((r) => Number(r.Year)));
  const weeksByPrefix = new Map<string, Array<{ start: string; end: string; pct: number }>>();
  for (const r of own) {
    const pct = cleanNumeric(r.on_time_pct);
    if (Number(r.Year) !== year || pct === null || pct > 100) continue;
    const prefix = str(r.zcta3).padStart(3, '0');
    const weeks = weeksByPrefix.get(prefix) ?? [];
    weeks.push({ start: str(r.rptg_start_date), end: str(r.rptg_end_date), pct });
    weeksByPrefix.set(prefix, weeks);
  }

  const areas = new Map<string, ZipAreaResponse>();
  for (const row of places) {
    const zip = str(row.zip5);
    const prefix = zip.slice(0, 3);
    let area = areas.get(prefix);
    if (!area) {
      const weeks = weeksByPrefix.get(prefix) ?? [];
      area = {
        prefix,
        electionMail:
          weeks.length > 0
            ? {
                from: weeks.map((w) => w.start).sort()[0]!,
                to: weeks.map((w) => w.end).sort().at(-1)!,
                weeks: weeks.length,
                lowPct: Math.min(...weeks.map((w) => w.pct)),
                highPct: Math.max(...weeks.map((w) => w.pct)),
              }
            : null,
        zips: {},
      };
      areas.set(prefix, area);
    }
    const inCounty = new Map(
      str(row.county_districts)
        .split(' ')
        .filter(Boolean)
        .map((part): [string, string[]] => {
          const [fips = '', geoids = ''] = part.split(':');
          return [fips, geoids.split(',')];
        }),
    );
    const all = parseShares(str(row.districts)).map(({ geoid }) => geoid);
    area.zips[zip] = {
      zip,
      city: str(row.city),
      stateAbbr: str(row.state),
      counties: parseShares(str(row.counties)).flatMap(({ geoid: fips, share }) => {
        const county = store.countiesByFips.get(fips);
        if (!county) return [];
        const known = (inCounty.get(fips) ?? all).flatMap((geoid) => districtByGeoid.get(geoid) ?? []);
        return [
          {
            fips,
            name: county.name,
            stateAbbr: county.stateAbbr,
            share,
            districts: known.filter((d) => d.stateAbbr === county.stateAbbr).map(({ name, code }) => ({ name, code })),
            hasDistricts: statesWithDistricts.has(county.stateAbbr),
          },
        ];
      }),
      mail: mailByZip.get(zip) ?? null,
    };
  }
  return areas;
}

const cache = new WeakMap<CoreStore, Promise<Map<string, ZipAreaResponse>>>();

/** Every ZIP code that starts with these three digits. */
export async function buildZipArea(store: CoreStore, prefix: string): Promise<ZipAreaResponse | null> {
  if (!/^\d{3}$/.test(prefix)) return null;
  let pending = cache.get(store);
  if (!pending) {
    pending = loadZipAreas(store);
    pending.catch(() => cache.delete(store));
    cache.set(store, pending);
  }
  return (await pending).get(prefix) ?? { prefix, electionMail: null, zips: {} };
}
