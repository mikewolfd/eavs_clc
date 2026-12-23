const KEY = 'reloaded-for-new-version';
const WAIT_MS = 60_000;

/**
 * Reloads a page that was open when a newer build went live, because the files it needs are gone.
 * Waits a minute before doing it again, so a file that is really missing can't cause a loop.
 */
export function loadNewVersion(): void {
  try {
    if (Date.now() - Number(sessionStorage.getItem(KEY) ?? 0) < WAIT_MS) return;
    sessionStorage.setItem(KEY, String(Date.now()));
  } catch {
    return; // Without storage there is no way to stop a loop, so leave the error on the page.
  }
  window.location.reload();
}
