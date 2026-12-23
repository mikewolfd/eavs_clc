import assert from 'node:assert/strict';
import test from 'node:test';
import { standing } from '../server/analytics.js';
import { compareSortValues, nextSort, type SortDir, type SortValue } from './sort.js';

const sorted = (values: SortValue[], dir: SortDir) => [...values].sort((a, b) => compareSortValues(a, b, dir));

test('numbers sort as numbers, and missing values stay last in both directions', () => {
  assert.deepEqual(sorted([9, null, 10, -2, 0], 'asc'), [-2, 0, 9, 10, null]);
  assert.deepEqual(sorted([9, null, 10, -2, 0], 'desc'), [10, 9, 0, -2, null]);
  assert.deepEqual(sorted(['b', '', 'A'], 'desc'), ['b', 'A', '']);
});

test('names sort without regard to case, and numbers inside them count up', () => {
  assert.deepEqual(sorted(['District 10', 'district 9', 'Adams'], 'asc'), ['Adams', 'district 9', 'District 10']);
});

test('the first click shows the highest number or the letter A, and the next one turns it around', () => {
  assert.deepEqual(nextSort(null, 'x', true), { key: 'x', dir: 'desc' });
  assert.deepEqual(nextSort(null, 'x', false), { key: 'x', dir: 'asc' });
  assert.deepEqual(nextSort({ key: 'x', dir: 'desc' }, 'x', true), { key: 'x', dir: 'asc' });
  assert.deepEqual(nextSort({ key: 'y', dir: 'asc' }, 'x', true), { key: 'x', dir: 'desc' });
});

test('standing never puts a "typical" measure above one tagged "higher"', () => {
  const higher = standing({ status: 'higher', zScore: 1.2 })!;
  const typical = standing({ status: 'typical', zScore: 40 })!;
  const lower = standing({ status: 'lower', zScore: -1.6 })!;
  assert.ok(higher > typical && typical > lower);
  assert.ok(standing({ status: 'higher', zScore: 3 })! > higher);
  assert.equal(standing({ status: 'not_reported', zScore: null }), null);
});
