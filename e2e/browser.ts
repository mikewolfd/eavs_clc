import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import { after, before } from 'node:test';

interface PwLocator {
  waitFor(opts?: { timeout?: number; state?: string }): Promise<void>;
  click(): Promise<void>;
  fill(value: string): Promise<void>;
  selectOption(value: string): Promise<string[]>;
  count(): Promise<number>;
  textContent(): Promise<string | null>;
  innerText(): Promise<string>;
  getAttribute(name: string): Promise<string | null>;
  isDisabled(): Promise<boolean>;
  first(): PwLocator;
  nth(index: number): PwLocator;
  locator(selector: string, opts?: { hasText?: string | RegExp }): PwLocator;
  evaluateAll<R>(fn: (elements: Element[]) => R): Promise<Awaited<R>>;
  evaluateAll<R, A>(fn: (elements: Element[], arg: A) => R, arg: A): Promise<Awaited<R>>;
}

interface PwPage {
  setViewportSize(size: { width: number; height: number }): Promise<void>;
  goto(url: string, opts?: { waitUntil?: string; timeout?: number }): Promise<unknown>;
  url(): string;
  locator(selector: string, opts?: { hasText?: string | RegExp }): PwLocator;
  getByRole(role: string, opts?: { name?: string | RegExp }): PwLocator;
  waitForSelector(selector: string, opts?: { timeout?: number; state?: string }): Promise<unknown>;
  waitForTimeout(ms: number): Promise<void>;
  waitForEvent(event: 'download', opts?: { timeout?: number }): Promise<{ path(): Promise<string> }>;
  on(event: string, listener: (...args: any[]) => void): void;
  close(): Promise<void>;
}

interface PwBrowser {
  newContext(opts?: { viewport?: { width: number; height: number } }): Promise<{
    newPage(): Promise<PwPage>;
    close(): Promise<void>;
  }>;
  close(): Promise<void>;
}

interface PwModule {
  chromium: {
    launch(opts?: { headless?: boolean }): Promise<PwBrowser>;
  };
}

export const BASE_URL = (process.env.E2E_BASE_URL || 'http://localhost:3000').replace(/\/+$/, '');
/** Set when testing the files built by `npm run build:static`, which have no server behind them. */
export const IS_STATIC = process.env.E2E_STATIC === '1';

async function loadPlaywright(): Promise<PwModule> {
  const candidates = [
    process.env.PLAYWRIGHT_MODULE_PATH,
    'playwright',
    '/usr/local/share/bun-global/node_modules/playwright/index.mjs',
    '/usr/local/share/bun-global/node_modules/playwright-core/index.mjs',
  ].filter((c): c is string => Boolean(c));

  const require = createRequire(import.meta.url);
  for (const mod of candidates) {
    if (mod.startsWith('/') && !fs.existsSync(mod)) continue;
    try {
      const loaded = (await import(mod)) as PwModule & { default?: PwModule };
      if (loaded?.chromium) return loaded;
      if (loaded?.default?.chromium) return loaded.default;
    } catch {
      try {
        const cjs = require(mod) as PwModule;
        if (cjs?.chromium) return cjs;
      } catch {
        // try next candidate
      }
    }
  }
  throw new Error(
    'Playwright runtime not found. Install playwright or set PLAYWRIGHT_MODULE_PATH.',
  );
}

async function waitForServerReady(timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${BASE_URL}/`);
      if (res.ok) return;
    } catch {
      // retry until server is ready
    }
    await new Promise((r) => setTimeout(r, 400));
  }
  throw new Error(`App server at ${BASE_URL} did not become ready within ${timeoutMs}ms`);
}

let browser: PwBrowser;

before(async () => {
  await waitForServerReady();
  const pw = await loadPlaywright();
  browser = await pw.chromium.launch({ headless: true });
});

after(async () => {
  if (browser) {
    await browser.close();
  }
});

/**
 * Opens an isolated browser context, runs the journey, and enforces a strict
 * zero-console-error, zero-pageerror, and zero-failed-API-request gate.
 */
export async function withCleanPage(fn: (page: PwPage) => Promise<void>): Promise<void> {
  const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await ctx.newPage();
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  const failedApiCalls: string[] = [];
  const openedAddresses = new Set<string>();

  page.on('console', (msg: { type(): string; text(): string; location(): { url: string } }) => {
    if (msg.type() === 'error') {
      const text = msg.text();
      if (/WebSocket|HMR/i.test(text)) return;
      // A file host sends its "not found" page for an address it has no file for, and the site takes over from there.
      if (IS_STATIC && /status of 404/.test(text) && openedAddresses.has(msg.location().url)) return;
      consoleErrors.push(text);
    }
  });
  page.on('pageerror', (err: Error) => {
    pageErrors.push(err.message || String(err));
  });
  page.on('request', (req: { url(): string; isNavigationRequest(): boolean }) => {
    if (req.isNavigationRequest()) openedAddresses.add(req.url());
  });
  page.on('response', (res: { url(): string; status(): number }) => {
    const url = res.url();
    if (/^\/(api|engine)\//.test(url.slice(BASE_URL.length)) && res.status() >= 400) {
      failedApiCalls.push(`${res.status()} ${url}`);
    }
  });

  try {
    await fn(page);
    assert.deepEqual(pageErrors, [], `Uncaught page errors detected: ${pageErrors.join(' | ')}`);
    assert.deepEqual(consoleErrors, [], `Console errors detected: ${consoleErrors.join(' | ')}`);
    assert.deepEqual(failedApiCalls, [], `Failed API requests detected: ${failedApiCalls.join(' | ')}`);
  } finally {
    await ctx.close();
  }
}
