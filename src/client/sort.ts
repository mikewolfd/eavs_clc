export type SortDir = 'asc' | 'desc';
/** Null means the place has no number or name here, whatever the cell says instead. */
export type SortValue = string | number | null;

export interface SortState {
  key: string;
  dir: SortDir;
}

/** Orders two values. Missing ones go last in both directions, so they never look like the lowest. */
export function compareSortValues(a: SortValue, b: SortValue, dir: SortDir): number {
  const aMissing = a === null || a === '';
  const bMissing = b === null || b === '';
  if (aMissing || bMissing) return Number(aMissing) - Number(bMissing);
  const order =
    typeof a === 'number' && typeof b === 'number'
      ? a - b
      : String(a).localeCompare(String(b), 'en', { numeric: true, sensitivity: 'base' });
  return dir === 'asc' ? order : -order;
}

/** The first click puts the highest number first, or starts names at A. The next click turns that around. */
export function nextSort(current: SortState | null, key: string, isNumber: boolean): SortState {
  if (current?.key === key) return { key, dir: current.dir === 'asc' ? 'desc' : 'asc' };
  return { key, dir: isNumber ? 'desc' : 'asc' };
}
