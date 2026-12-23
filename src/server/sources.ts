// Where the data code gets its inputs on a server: live tables, packaged files and the wait-time poller.
// The static site swaps this file for src/static/sources.ts, which has the same exports.

import { loadCsvFile } from '../csv-data.js';

export { mockStore } from '../mock-storage.js';
export { FEED_REGISTRY } from '../poller.js';
export { getDdkCatalog, loadOptionalParquetTable, loadParquetTable } from './ddk-client.js';

export const loadErrata = () => loadCsvFile('upstream_errata.csv');
/** Survey numbers that are left out, one line per place. */
export const loadCorrections = () => loadCsvFile('corrections.csv');
/** ZIP codes and the counties and districts they reach. Built by scripts/zip_lookup. */
export const loadZipPlaces = async () => loadCsvFile('zip_places.csv');
/** Adults in each county's part of each congressional district. Built by scripts/zip_lookup. */
export const loadCountyDistricts = () => loadCsvFile('county_districts.csv');
export const loadEricTimeline = () => loadCsvFile('eric_membership_timeline.csv');
