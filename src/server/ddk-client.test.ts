import test from 'node:test';
import assert from 'node:assert/strict';
import {
  clearDdkCacheForTest,
  getDdkCatalog,
  loadOptionalParquetTable,
  loadParquetTable,
  validateParquetColumns,
} from './ddk-client.js';

test('validateParquetColumns fails closed when a required column is missing', () => {
  assert.throws(
    () => validateParquetColumns('mart-9-vcu-jurisdictions', ['Year', 'State_Abbr'], ['Year', 'nonexistent_col']),
    (err: unknown) =>
      err instanceof Error &&
      err.message.includes('mart-9-vcu-jurisdictions') &&
      err.message.includes('nonexistent_col'),
  );
});

test('validateParquetColumns allows missing columns explicitly marked optional and returns present projection', () => {
  const cols = validateParquetColumns(
    'mart-9-vcu-jurisdictions',
    ['Year', 'State_Abbr'],
    ['Year', 'optional_future_col'],
    { optionalColumns: ['optional_future_col'] },
  );
  assert.deepEqual(cols, ['Year']);
});

test('loadOptionalParquetTable returns [] cleanly when table is absent from manifest', async () => {
  const originalFetch = globalThis.fetch;
  clearDdkCacheForTest();
  let fetchedUrls: string[] = [];
  globalThis.fetch = (async (input: string | URL | Request) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    fetchedUrls.push(url);
    if (url.includes('/api/catalogs/eavs-clc')) {
      return new Response(
        JSON.stringify({
          catalogVersion: 'test',
          activeReleaseId: 'test-release',
          catalog: { datasets: [], extensions: {} },
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    }
    if (url.includes('current.json')) {
      return new Response(
        JSON.stringify({ release_manifest: { remote_key: 'https://example.invalid/manifest.json' } }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    }
    if (url.includes('manifest.json')) {
      return new Response(
        JSON.stringify({
          release_id: 'test-release',
          logical_tables: [
            {
              table_name: 'dim-state',
              members: [{ url: 'https://example.invalid/dim_state.parquet', row_count: 1, size_bytes: 100 }],
            },
          ],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      );
    }
    throw new Error(`Unexpected fetch for missing table test: ${url}`);
  }) as typeof fetch;

  try {
    const rows = await loadOptionalParquetTable('state-rates', ['Year', 'State_Abbr']);
    assert.deepEqual(rows, []);
    assert.equal(fetchedUrls.some((u) => u.endsWith('.parquet')), false, 'must not fetch absent optional table');
  } finally {
    globalThis.fetch = originalFetch;
    clearDdkCacheForTest();
  }
});

test('loadParquetTable and loadOptionalParquetTable fail closed on missing columns against live catalog', async () => {
  clearDdkCacheForTest();
  const catalog = await getDdkCatalog();
  assert.ok(catalog.tableMap.has('dim-state'), 'dim-state must exist in active DDK catalog');

  await assert.rejects(
    () => loadParquetTable('dim-state', ['State_Abbr', 'definitely_missing_column_xyz']),
    (err: unknown) =>
      err instanceof Error &&
      err.message.includes('dim-state') &&
      err.message.includes('definitely_missing_column_xyz'),
  );

  // An optional table that IS present must still fail closed on missing required columns
  await assert.rejects(
    () => loadOptionalParquetTable('dim-state', ['State_Abbr', 'another_missing_column_xyz']),
    (err: unknown) =>
      err instanceof Error &&
      err.message.includes('dim-state') &&
      err.message.includes('another_missing_column_xyz'),
  );

  // Explicit optionalColumns skips the throw while returning available columns cleanly
  const rows = await loadParquetTable('dim-state', ['State_Abbr', 'optional_missing_xyz'], {
    optionalColumns: ['optional_missing_xyz'],
  });
  assert.ok(rows.length >= 51);
  assert.ok('State_Abbr' in rows[0]!);
});
