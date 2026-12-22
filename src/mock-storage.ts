// MOCKED — in-memory replacements for Cloudflare D1 (WAIT_TIMES_DB) and R2 (WAIT_TIMES_BUCKET).
// Data is ephemeral and resets when the container restarts.

export interface ElectionCalendarRow {
  election_id: string;
  is_active: 0 | 1;
  window_start_utc: string;
  window_end_utc: string;
  notes: string | null;
  updated_utc: string;
}

export interface FeedHealthRow {
  feed_id: string;
  county_fips_2022: string;
  state_abbr: string;
  last_attempt_utc: string;
  last_success_utc: string | null;
  last_http_status: number | null;
  last_row_count: number;
  consecutive_failures: number;
  backoff_until_utc: string | null;
  last_error: string | null;
}

export interface PollTickRow {
  r2_key: string;
  election_id: string;
  polled_utc: string;
  feeds_attempted: number;
  feeds_succeeded: number;
  feeds_failed: number;
  total_records: number;
  gzip_bytes: number;
  trigger_mode: string;
}

export interface MockR2Object {
  key: string;
  body: Uint8Array;
  size: number;
  httpMetadata: {
    contentType?: string;
    contentEncoding?: string;
  };
  customMetadata: Record<string, string>;
  uploaded_utc: string;
}

export class InMemoryWaitTimesStore {
  public readonly electionCalendar = new Map<string, ElectionCalendarRow>();
  public readonly feedHealth = new Map<string, FeedHealthRow>();
  public readonly pollTicks = new Map<string, PollTickRow>();
  public readonly r2Objects = new Map<string, MockR2Object>();

  public getActiveWindow(nowIso: string): ElectionCalendarRow | null {
    const active = Array.from(this.electionCalendar.values())
      .filter(
        (row) =>
          row.is_active === 1 &&
          row.window_start_utc <= nowIso &&
          row.window_end_utc >= nowIso,
      )
      .sort((a, b) => b.window_start_utc.localeCompare(a.window_start_utc));
    return active[0] ?? null;
  }

  public upsertElectionWindow(input: {
    election_id: string;
    is_active: boolean;
    window_start_utc: string;
    window_end_utc: string;
    notes?: string | null;
  }): ElectionCalendarRow {
    const row: ElectionCalendarRow = {
      election_id: input.election_id,
      is_active: input.is_active ? 1 : 0,
      window_start_utc: input.window_start_utc,
      window_end_utc: input.window_end_utc,
      notes: input.notes ?? null,
      updated_utc: new Date().toISOString(),
    };
    this.electionCalendar.set(row.election_id, row);
    return row;
  }

  public headObject(key: string): { size: number } | null {
    const obj = this.r2Objects.get(key);
    return obj ? { size: obj.size } : null;
  }

  public putObjectIfAbsent(
    key: string,
    body: Uint8Array,
    options: {
      httpMetadata?: { contentType?: string; contentEncoding?: string };
      customMetadata?: Record<string, string>;
    },
  ): MockR2Object | null {
    if (this.r2Objects.has(key)) {
      return null;
    }
    const obj: MockR2Object = {
      key,
      body: new Uint8Array(body),
      size: body.byteLength,
      httpMetadata: options.httpMetadata ?? {},
      customMetadata: options.customMetadata ?? {},
      uploaded_utc: new Date().toISOString(),
    };
    this.r2Objects.set(key, obj);
    return obj;
  }

  public upsertFeedHealth(row: FeedHealthRow): void {
    const existing = this.feedHealth.get(row.feed_id);
    this.feedHealth.set(row.feed_id, {
      ...row,
      last_success_utc: row.last_success_utc ?? existing?.last_success_utc ?? null,
    });
  }

  public insertPollTick(row: PollTickRow): void {
    if (!this.pollTicks.has(row.r2_key)) {
      this.pollTicks.set(row.r2_key, row);
    }
  }
}

export const mockStore = new InMemoryWaitTimesStore();
