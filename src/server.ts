import express, { type Request, type Response, type NextFunction } from 'express';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  ANALYTICAL_MARTS,
  loadCsvFile,
  loadJsonFile,
  loadJsonlFile,
} from './csv-data.js';
import { mockStore } from './mock-storage.js';
import {
  ALLOWED_TELEMETRY_KEYS,
  type ArcGisFeature,
  assertSafeOutFields,
  isForbiddenPiiField,
  normalizeFeature,
  parseTenexDashboardHtml,
} from './normalize.js';
import { FEED_REGISTRY, runPollTick, timingSafeEqualStrings } from './poller.js';
import {
  exportExploreCsv,
  exportFindingCsv,
  getAllStatesSummary,
  getCountyDetail,
  getExploreData,
  getDataLibrary,
  getDistrictDetail,
  getDistricts,
  getElectionResults,
  getFindingById,
  getFindingsList,
  getHomeSummary,
  getMethodPayload,
  getQuestionDetail,
  getStateDetail,
  getTableDetail,
  getTopicDetail,
  getWaitTimesPayload,
  searchAll,
  warmCoreData,
} from './server/data-service.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, '..');
const CLIENT_DIST_DIR = path.resolve(__dirname, 'client');

const PORT = Number.parseInt(process.env.PORT || '3000', 10);
const HOST = '0.0.0.0';
const IS_PROD = process.env.NODE_ENV === 'production';

// Load packaged official CSV & manifest datasets once at startup.
const errataRows = loadCsvFile('upstream_errata.csv');
const ericTimelineRows = loadCsvFile('eric_membership_timeline.csv');
const geoOverridesRows = loadCsvFile('historical_geo_overrides.csv');
const manifests = {
  eavs_timeseries: loadJsonlFile<Record<string, unknown>>('eavs_manifest.jsonl'),
  policy_survey: loadJsonFile<Record<string, unknown>>('policy_survey_manifest.json'),
  state_cvap_1yr: loadJsonFile<Record<string, unknown>>('cvap_manifest.json'),
  usda_ers: loadJsonFile<Array<Record<string, unknown>>>('usda_ers_manifest.json'),
  medsl: loadJsonFile<Record<string, unknown>>('medsl_manifest.json'),
  verified_voting: loadJsonFile<Record<string, unknown>>('verified_voting_manifest.json'),
  census_context: loadJsonFile<Record<string, unknown>>('census_context_manifest.json'),
  analytical_marts: ANALYTICAL_MARTS,
};

function getConfiguredCanarySecret(): string | null {
  const secret = process.env.MANUAL_CANARY_TOKEN;
  return typeof secret === 'string' && secret.trim().length > 0 ? secret.trim() : null;
}

function parseIntQuery(val: unknown): number | undefined {
  if (typeof val !== 'string' || !val.trim()) return undefined;
  const n = Number.parseInt(val, 10);
  return Number.isFinite(n) ? n : undefined;
}

function parseBoolQuery(val: unknown): boolean {
  return val === '1' || val === 'true' || val === 'yes';
}

export async function createApp(options?: { attachFrontend?: boolean }) {
  const app = express();
  app.use(express.json({ limit: '2mb' }));

  // =========================================================================
  // Data and Democracy Live DDK Parquet API Routes
  // =========================================================================

  app.get('/api/ddk/summary', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const payload = await getHomeSummary();
      res.json(payload);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/findings', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const question = typeof req.query.question === 'string' ? req.query.question.trim() : undefined;
      const topic = typeof req.query.topic === 'string' ? req.query.topic.trim() : undefined;
      const list = await getFindingsList({ question, topic });
      res.json({ findings: list });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/findings/:id/export.csv', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const id = String(req.params.id ?? '');
      const exported = await exportFindingCsv(id);
      if (!exported) {
        res.status(404).json({ error: 'Finding not found' });
        return;
      }
      res.setHeader('Content-Type', 'text/csv; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="${exported.filename}"`);
      res.send(exported.csv);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/findings/:id', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const id = String(req.params.id ?? '');
      const detail = await getFindingById(id);
      if (!detail) {
        res.status(404).json({ error: 'Finding not found' });
        return;
      }
      res.json(detail);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/questions/:slug', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const slug = String(req.params.slug ?? '').toLowerCase();
      const detail = await getQuestionDetail(slug);
      if (!detail) {
        res.status(404).json({ error: 'Question not found' });
        return;
      }
      res.json(detail);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/topics/:slug', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const detail = await getTopicDetail(String(req.params.slug ?? '').toLowerCase());
      if (!detail) {
        res.status(404).json({ error: 'Topic not found' });
        return;
      }
      res.json(detail);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/data', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      res.json(await getDataLibrary());
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/data/:alias', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const detail = await getTableDetail(String(req.params.alias ?? ''));
      if (!detail) {
        res.status(404).json({ error: 'Table not found' });
        return;
      }
      res.json(detail);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/background/president', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const state = typeof req.query.state === 'string' ? req.query.state : undefined;
      const results = await getElectionResults(parseIntQuery(req.query.year), state);
      if (!results) {
        res.status(404).json({ error: 'Results not found' });
        return;
      }
      res.json(results);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/places/districts', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      res.json({ districts: await getDistricts() });
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/places/district/:state/:code', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { state, code } = req.params;
      const detail = await getDistrictDetail(String(state ?? ''), String(code ?? ''), parseIntQuery(req.query.year));
      if (!detail) {
        res.status(404).json({ error: 'District not found' });
        return;
      }
      res.json(detail);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/places/states', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const year = parseIntQuery(req.query.year);
      const measure = typeof req.query.measure === 'string' ? req.query.measure.trim() : undefined;
      const data = await getAllStatesSummary(year, measure);
      res.json(data);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/places/state/:abbr', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const abbr = String(req.params.abbr ?? '');
      const year = parseIntQuery(req.query.year);
      const measure = typeof req.query.measure === 'string' ? req.query.measure.trim() : undefined;
      const data = await getStateDetail(abbr, year, measure);
      if (!data) {
        res.status(404).json({ error: 'State not found' });
        return;
      }
      res.json(data);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/places/county/:fips', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const fips = String(req.params.fips ?? '');
      const year = parseIntQuery(req.query.year);
      const data = await getCountyDetail(fips, year);
      if (!data) {
        res.status(404).json({ error: 'County not found' });
        return;
      }
      res.json(data);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/explore', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const data = await getExploreData({
        measure: typeof req.query.measure === 'string' ? req.query.measure : undefined,
        compareWith: typeof req.query.compareWith === 'string' ? req.query.compareWith : undefined,
        level: req.query.level === 'state' ? 'state' : 'county',
        year: parseIntQuery(req.query.year),
        state: typeof req.query.state === 'string' ? req.query.state : undefined,
        hideErrata: parseBoolQuery(req.query.hideErrata),
        minCoverage80: parseBoolQuery(req.query.minCoverage80),
        sortBy: typeof req.query.sortBy === 'string' ? req.query.sortBy : undefined,
        sortDir: req.query.sortDir === 'asc' ? 'asc' : 'desc',
        page: parseIntQuery(req.query.page),
        pageSize: parseIntQuery(req.query.pageSize),
      });
      res.json(data);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/explore/export.csv', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { filename, csv } = await exportExploreCsv({
        measure: typeof req.query.measure === 'string' ? req.query.measure : undefined,
        compareWith: typeof req.query.compareWith === 'string' ? req.query.compareWith : undefined,
        level: req.query.level === 'state' ? 'state' : 'county',
        year: parseIntQuery(req.query.year),
        state: typeof req.query.state === 'string' ? req.query.state : undefined,
        hideErrata: parseBoolQuery(req.query.hideErrata),
        minCoverage80: parseBoolQuery(req.query.minCoverage80),
        sortBy: typeof req.query.sortBy === 'string' ? req.query.sortBy : undefined,
        sortDir: req.query.sortDir === 'asc' ? 'asc' : 'desc',
      });
      res.setHeader('Content-Type', 'text/csv; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
      res.send(csv);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/wait-times', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const payload = await getWaitTimesPayload();
      res.json(payload);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/method', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const payload = await getMethodPayload();
      res.json(payload);
    } catch (err) {
      next(err);
    }
  });

  app.get('/api/search', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const q = typeof req.query.q === 'string' ? req.query.q : '';
      const payload = await searchAll(q);
      res.json(payload);
    } catch (err) {
      next(err);
    }
  });

  // =========================================================================
  // Migrated Wait-Time Poller & Official Registry Endpoints
  // =========================================================================

  app.get('/health', (_req: Request, res: Response) => {
    const nowIso = new Date().toISOString();
    const activeWindow = mockStore.getActiveWindow(nowIso);
    const tenexFeedCount = FEED_REGISTRY.feeds.filter(
      (f) => f.adapter === 'tenex_mapbox_html',
    ).length;
    res.json({
      status: 'ok',
      tier_mode: process.env.POLL_TIER_MODE || FEED_REGISTRY.tier_mode_default,
      feed_count: FEED_REGISTRY.feeds.length,
      arcgis_feed_count: FEED_REGISTRY.feeds.length - tenexFeedCount,
      tenex_feed_count: tenexFeedCount,
      active_election_id: activeWindow?.election_id ?? null,
      checked_utc: nowIso,
      canary_configured: getConfiguredCanarySecret() !== null,
      storage_mode: 'in_memory_mock',
    });
  });

  app.post('/canary', async (req: Request, res: Response) => {
    const configuredSecret = getConfiguredCanarySecret();
    if (configuredSecret === null) {
      res.status(503).json({
        error: 'Manual canary endpoint disabled: MANUAL_CANARY_TOKEN secret not configured',
      });
      return;
    }
    const authHeader = req.header('Authorization') ?? '';
    const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
    const authorized = token.length > 0 && timingSafeEqualStrings(token, configuredSecret);
    if (!authorized) {
      res.status(401).json({ error: 'Unauthorized' });
      return;
    }
    const electionIdParam =
      typeof req.query.election_id === 'string' ? req.query.election_id : undefined;
    const result = await runPollTick({
      triggerMode: 'manual_canary',
      electionIdOverride: electionIdParam,
      ignoreBackoff: true,
    });
    res.status(result.status === 'skipped_existing' ? 409 : 200).json(result);
  });

  app.get('/api/feeds', (req: Request, res: Response) => {
    const adapter = typeof req.query.adapter === 'string' ? req.query.adapter.trim() : '';
    const state = typeof req.query.state === 'string' ? req.query.state.trim().toUpperCase() : '';
    const schedule = typeof req.query.schedule === 'string' ? req.query.schedule.trim() : '';

    let feeds = FEED_REGISTRY.feeds;
    if (adapter) {
      feeds = feeds.filter((f) => (f.adapter ?? 'arcgis_feature_layer') === adapter);
    }
    if (state) {
      feeds = feeds.filter((f) => f.state_abbr.toUpperCase() === state);
    }
    if (schedule) {
      feeds = feeds.filter((f) => (f.poll_schedule ?? 'active_window') === schedule);
    }

    res.json({
      schema_version: FEED_REGISTRY.schema_version,
      tier_mode_default: FEED_REGISTRY.tier_mode_default,
      max_free_tier_feeds: FEED_REGISTRY.max_free_tier_feeds,
      allowed_telemetry_keys: ALLOWED_TELEMETRY_KEYS,
      total_count: FEED_REGISTRY.feeds.length,
      filtered_count: feeds.length,
      feeds,
    });
  });

  app.post('/api/normalize/preview', (req: Request, res: Response) => {
    const body = (req.body ?? {}) as {
      feed_id?: string;
      arcgis_feature?: ArcGisFeature;
      tenex_html?: string;
      out_fields?: string[];
    };
    const feedId = typeof body.feed_id === 'string' ? body.feed_id : 'la_county_ca';
    const feed = FEED_REGISTRY.feeds.find((f) => f.feed_id === feedId);
    if (!feed) {
      res.status(404).json({ error: `Unknown feed_id: ${feedId}` });
      return;
    }

    const polledUtc = new Date().toISOString();
    const fieldCheck = Array.isArray(body.out_fields) ? body.out_fields : feed.out_fields;
    let safeFieldsOk = true;
    let safeFieldsError: string | null = null;
    try {
      assertSafeOutFields(feed.feed_id, fieldCheck);
    } catch (err) {
      safeFieldsOk = false;
      safeFieldsError = err instanceof Error ? err.message : String(err);
    }

    if (typeof body.tenex_html === 'string') {
      const records = parseTenexDashboardHtml(body.tenex_html, feed, polledUtc);
      res.json({
        feed_id: feed.feed_id,
        adapter: 'tenex_mapbox_html',
        out_fields_safe: safeFieldsOk,
        out_fields_error: safeFieldsError,
        allowed_keys: ALLOWED_TELEMETRY_KEYS,
        records,
      });
      return;
    }

    const feature: ArcGisFeature = body.arcgis_feature ?? { attributes: {}, geometry: null };
    const attrs =
      feature.attributes && typeof feature.attributes === 'object' ? feature.attributes : {};
    const droppedKeys = Object.keys(attrs).filter(
      (k) =>
        isForbiddenPiiField(k) ||
        !feed.out_fields.some((f) => f.toLowerCase() === k.toLowerCase()),
    );
    const normalized = normalizeFeature(feature, feed, polledUtc, 0);

    res.json({
      feed_id: feed.feed_id,
      adapter: feed.adapter ?? 'arcgis_feature_layer',
      out_fields_safe: safeFieldsOk,
      out_fields_error: safeFieldsError,
      allowed_keys: ALLOWED_TELEMETRY_KEYS,
      dropped_input_keys: droppedKeys,
      records: [normalized],
    });
  });

  app.get('/api/storage', (_req: Request, res: Response) => {
    res.json({
      mode: 'in_memory_mock',
      election_calendar: Array.from(mockStore.electionCalendar.values()),
      feed_health: Array.from(mockStore.feedHealth.values()),
      poll_ticks: Array.from(mockStore.pollTicks.values()),
      r2_objects: Array.from(mockStore.r2Objects.values()).map((obj) => ({
        key: obj.key,
        size: obj.size,
        httpMetadata: obj.httpMetadata,
        customMetadata: obj.customMetadata,
        uploaded_utc: obj.uploaded_utc,
      })),
    });
  });

  app.post('/api/election-calendar', (req: Request, res: Response) => {
    const body = (req.body ?? {}) as {
      election_id?: string;
      is_active?: boolean;
      window_start_utc?: string;
      window_end_utc?: string;
      notes?: string;
    };
    const electionId = typeof body.election_id === 'string' ? body.election_id.trim() : '';
    const windowStart =
      typeof body.window_start_utc === 'string' ? body.window_start_utc.trim() : '';
    const windowEnd = typeof body.window_end_utc === 'string' ? body.window_end_utc.trim() : '';

    if (!electionId || !windowStart || !windowEnd) {
      res.status(400).json({
        error: 'election_id, window_start_utc, and window_end_utc are required.',
      });
      return;
    }
    if (Number.isNaN(Date.parse(windowStart)) || Number.isNaN(Date.parse(windowEnd))) {
      res.status(400).json({
        error: 'window_start_utc and window_end_utc must be valid ISO timestamps.',
      });
      return;
    }
    if (windowStart > windowEnd) {
      res.status(400).json({ error: 'window_start_utc must be <= window_end_utc.' });
      return;
    }

    const row = mockStore.upsertElectionWindow({
      election_id: electionId.slice(0, 64),
      is_active: Boolean(body.is_active),
      window_start_utc: new Date(windowStart).toISOString(),
      window_end_utc: new Date(windowEnd).toISOString(),
      notes: typeof body.notes === 'string' ? body.notes.slice(0, 200) : null,
    });
    res.status(201).json(row);
  });

  app.get('/api/errata', (req: Request, res: Response) => {
    const state = typeof req.query.state === 'string' ? req.query.state.trim().toUpperCase() : '';
    const severity =
      typeof req.query.severity === 'string' ? req.query.severity.trim().toLowerCase() : '';
    const q = typeof req.query.q === 'string' ? req.query.q.trim().toLowerCase() : '';

    let rows = errataRows;
    if (state) rows = rows.filter((r) => (r.state_abbr ?? '').toUpperCase() === state);
    if (severity) rows = rows.filter((r) => (r.severity ?? '').toLowerCase() === severity);
    if (q) rows = rows.filter((r) => Object.values(r).some((v) => v.toLowerCase().includes(q)));
    res.json({ total_count: errataRows.length, filtered_count: rows.length, rows });
  });

  app.get('/api/eric-timeline', (req: Request, res: Response) => {
    const state = typeof req.query.state === 'string' ? req.query.state.trim().toUpperCase() : '';
    const status =
      typeof req.query.status === 'string' ? req.query.status.trim().toLowerCase() : '';

    let rows = ericTimelineRows;
    if (state) rows = rows.filter((r) => (r.state_abbr ?? '').toUpperCase() === state);
    if (status === 'active') rows = rows.filter((r) => !(r.exit_effective_date ?? '').trim());
    else if (status === 'exited') rows = rows.filter((r) => Boolean((r.exit_effective_date ?? '').trim()));
    res.json({ total_count: ericTimelineRows.length, filtered_count: rows.length, rows });
  });

  app.get('/api/geo-overrides', (req: Request, res: Response) => {
    const state = typeof req.query.state === 'string' ? req.query.state.trim().toUpperCase() : '';
    const resolution =
      typeof req.query.resolution === 'string' ? req.query.resolution.trim().toLowerCase() : '';

    let rows = geoOverridesRows;
    if (state) rows = rows.filter((r) => (r.state_abbr ?? '').toUpperCase() === state);
    if (resolution) rows = rows.filter((r) => (r.geo_resolution ?? '').toLowerCase() === resolution);
    res.json({ total_count: geoOverridesRows.length, filtered_count: rows.length, rows });
  });

  app.get('/api/manifests', (_req: Request, res: Response) => {
    res.json(manifests);
  });

  // Explicit JSON 404 for unknown /api/* routes before frontend fallback
  app.use('/api', (_req: Request, res: Response) => {
    res.status(404).json({ error: 'Not found' });
  });

  // =========================================================================
  // Vite Dev Middleware or Built SPA Static Assets
  // =========================================================================

  if (options?.attachFrontend !== false) {
    if (!IS_PROD) {
      const { createServer: createViteServer } = await import('vite');
      const vite = await createViteServer({
        root: ROOT_DIR,
        server: { middlewareMode: true, hmr: false },
        appType: 'spa',
      });
      app.use(vite.middlewares);
    } else {
      const staticDir = fs.existsSync(CLIENT_DIST_DIR)
        ? CLIENT_DIST_DIR
        : path.resolve(ROOT_DIR, 'dist', 'client');
      app.use(express.static(staticDir));
      app.use((_req: Request, res: Response) => {
        res.sendFile(path.join(staticDir, 'index.html'));
      });
    }
  }

  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    const message = err instanceof Error ? err.message : String(err);
    console.error(JSON.stringify({ event: 'server_error', error: message }));
    res.status(500).json({ error: 'Internal server error' });
  });

  return app;
}

async function startServer() {
  const app = await createApp({ attachFrontend: true });
  app.listen(PORT, HOST, () => {
    console.log(`Data and Democracy server listening on http://${HOST}:${PORT}`);
    warmCoreData();
  });
}

const isDirectEntry =
  typeof process.argv[1] === 'string' &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);

if (isDirectEntry) {
  void startServer();
}
