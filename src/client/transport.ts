// How the site gets its answers. With a server, it asks the server. The static site has none, so it
// reads a file saved at build time, or works the answer out in the browser.

import { useSyncExternalStore } from 'react';
import type { ApiResult } from '../server/api-routes';
import type { SearchIndex } from '../server/search';
import { fits, savedAnswer } from '../static/files';

export const IS_STATIC = import.meta.env.MODE === 'static';

async function fromServer<T>(url: string): Promise<T> {
  const res = await fetch(url, { headers: { Accept: 'application/json' } });
  if (!res.ok) {
    let message = `Request failed (${res.status})`;
    try {
      const body = (await res.json()) as { error?: string };
      if (body?.error) message = body.error;
    } catch {
      // ignore non-JSON error bodies
    }
    throw new Error(message);
  }
  return (await res.json()) as T;
}

/** A saved file, or null when there isn't one. */
async function savedFile<T>(file: string): Promise<T | null> {
  const res = await fetch(file);
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`Request failed (${res.status})`);
  return (await res.json()) as T;
}

let working = 0;
const listeners = new Set<() => void>();
const setWorking = (change: number) => {
  working += change;
  for (const tell of listeners) tell();
};

/** Whether an answer is being worked out right now. The first one can take a few seconds. */
export function useIsWorking(): boolean {
  return useSyncExternalStore(
    (tell) => {
      listeners.add(tell);
      return () => listeners.delete(tell);
    },
    () => working > 0,
  );
}

/** Runs the same code as the server, here in the browser. It downloads the data on first use. */
async function workOut(url: URL): Promise<ApiResult> {
  setWorking(1);
  try {
    const { handleApi } = await import('../server/api-routes');
    const result = await handleApi(url.pathname, url.searchParams);
    return result ?? { status: 404, error: 'Not found' };
  } finally {
    setWorking(-1);
  }
}

let searchIndexFile: Promise<SearchIndex | null> | null = null;

async function fromFiles<T>(address: string): Promise<T> {
  const url = new URL(address, window.location.origin);

  if (url.pathname === '/api/search') {
    searchIndexFile ??= savedFile<SearchIndex>('/api/search-index.json');
    const [{ searchIndex }, index] = await Promise.all([import('../server/search'), searchIndexFile]).catch((e) => {
      searchIndexFile = null;
      throw e;
    });
    if (index) return searchIndex(index, url.searchParams.get('q') ?? '') as T;
  }

  const saved = savedAnswer(url.pathname, url.searchParams);
  if (saved) {
    const answer = await savedFile<T>(saved.file);
    if (answer && fits(answer, saved.mustMatch)) return answer;
    // Every place, topic, finding and table has a file, so one without a file doesn't exist.
    if (!answer && url.search === '') throw new Error('Not found');
  }

  const result = await workOut(url);
  if (!('json' in result)) throw new Error('error' in result ? result.error : 'Not found');
  return result.json as T;
}

export const fetchJson: <T>(url: string) => Promise<T> = IS_STATIC ? fromFiles : fromServer;

/** Makes a download the server would have sent, and saves it to the reader's device. */
export async function saveDownload(address: string): Promise<void> {
  const url = new URL(address, window.location.origin);
  let blob: Blob;
  let name: string;
  if (url.pathname.endsWith('.csv')) {
    const result = await workOut(url);
    if (!('csv' in result)) throw new Error('error' in result ? result.error : 'Not found');
    blob = new Blob([result.csv], { type: 'text/csv;charset=utf-8' });
    name = result.filename;
  } else {
    blob = new Blob([JSON.stringify(await fromFiles(address), null, 2)], { type: 'application/json' });
    name = `${url.pathname.replace(/^\/api\//, '').replace(/\//g, '-')}.json`;
  }
  const href = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = href;
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(href), 10_000);
}
