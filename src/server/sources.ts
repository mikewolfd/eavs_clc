// Where the data code gets its inputs on a server: live tables, packaged files and the wait-time poller.
// The static site swaps this file for src/static/sources.ts, which has the same exports.

import { loadCsvFile } from '../csv-data.js';

export { mockStore } from '../mock-storage.js';
export { FEED_REGISTRY } from '../poller.js';
export { getDdkCatalog, loadOptionalParquetTable, loadParquetTable } from './ddk-client.js';

export const loadErrata = () => loadCsvFile('upstream_errata.csv');
export const loadEricTimeline = () => loadCsvFile('eric_membership_timeline.csv');
