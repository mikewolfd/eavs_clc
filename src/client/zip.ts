/** The five digits when the text is a ZIP code, with or without the four extra digits. */
export function zipIn(text: string): string | null {
  return /^\s*(\d{5})(?:[-\s]?\d{4})?\s*$/.exec(text)?.[1] ?? null;
}

/** Where a search box leads: a ZIP code goes to its place, anything else to the search results. */
export function searchAddress(text: string): string {
  const zip = zipIn(text);
  if (zip) return `/places/zip?code=${zip}`;
  return text.trim() ? `/search?q=${encodeURIComponent(text.trim())}` : '/search';
}

/** "About 93%", never rounded up to all or down to none. */
export function roughShare(share: number): string {
  if (share >= 0.995) return 'More than 99%';
  if (share < 0.01) return 'Less than 1%';
  return `About ${Math.round(share * 100)}%`;
}
