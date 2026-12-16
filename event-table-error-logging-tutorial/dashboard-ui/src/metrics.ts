// Types and aggregations ported from the pandas code in the original Streamlit dashboard.

export interface StreamEvent {
  ts: string;
  event_name: string;
  severity: string | null;
  channel: string;
  row_count: number | null;
  rows_parsed: number | null;
  error_count: number | null;
  latency_ms: number | null;
  offset_end: string | null;
  error_code: string | null;
  error_message: string | null;
  error_offset: string | null;
  error_type: string | null;
  lifecycle_type: string | null;
  client_version: string | null;
}

export interface Position {
  norad_id: number;
  satellite_name: string;
  constellation: string;
  event_ts: string;
  latitude: number;
  longitude: number;
  altitude_km: number;
  velocity_kms: number;
}

export interface ChannelHealth {
  channel: string;
  rows_ingested: number;
  rows_rejected: number;
  commits: number;
  last_commit: string;
  last_offset: string | null;
  p95_latency_ms: number | null;
  row_error_events: number;
}

export const CHANNEL_COLORS: Record<string, string> = {
  SAT_ISS: "#29B5E8",
  SAT_TIANGONG: "#FF9F36",
  SAT_STARLINK: "#7D44CF",
};
export const CONSTELLATION_COLORS: Record<string, string> = {
  ISS: "#29B5E8",
  TIANGONG: "#FF9F36",
  STARLINK: "#7D44CF",
};
const FALLBACK_COLORS = ["#11567F", "#D45B90", "#71D3DC", "#8A999E"];

export function channelColor(channel: string, index: number): string {
  return CHANNEL_COLORS[channel] ?? FALLBACK_COLORS[index % FALLBACK_COLORS.length];
}

/** Linear-interpolated quantile, matching pandas Series.quantile defaults. */
export function quantile(values: number[], q: number): number | null {
  if (!values.length) return null;
  const s = [...values].sort((a, b) => a - b);
  const pos = (s.length - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  return s[lo] + (s[hi] - s[lo]) * (pos - lo);
}

const sum = (xs: (number | null)[]) => xs.reduce<number>((a, x) => a + (x ?? 0), 0);
/** Event-table timestamps are TIMESTAMP_NTZ in UTC and arrive without a zone suffix; parse them as UTC. */
const parseUtc = (iso: string | number) =>
  new Date(typeof iso === "string" && !/[zZ]|[+-]\d\d:?\d\d$/.test(iso) ? iso + "Z" : iso);
const time = (e: { ts: string }) => parseUtc(e.ts).getTime();

function groupBy<T>(items: T[], key: (t: T) => string): Map<string, T[]> {
  const m = new Map<string, T[]>();
  for (const it of items) {
    const k = key(it);
    m.set(k, [...(m.get(k) ?? []), it]);
  }
  return m;
}

export function summarize(events: StreamEvent[]) {
  const byName = (n: string) => events.filter((e) => e.event_name === n);
  const commits = byName("commit");
  const latency = byName("latency").filter((e) => e.latency_ms != null);
  const rowErrors = byName("row_error");
  const channelErrors = byName("channel_error");
  const lifecycle = byName("channel_lifecycle");

  const rowsIngested = sum(commits.map((e) => e.row_count));
  const rowsParsed = sum(commits.map((e) => e.rows_parsed));
  const rowsRejected = sum(commits.map((e) => e.error_count));
  const errorRate = rowsParsed ? rowsRejected / rowsParsed : 0;
  const p95 = quantile(latency.map((e) => e.latency_ms!), 0.95);

  // A channel is active if its latest OPEN is newer than its latest DROP.
  const lastOf = (type: string) => {
    const m = new Map<string, number>();
    for (const e of lifecycle.filter((e) => e.lifecycle_type === type))
      m.set(e.channel, Math.max(m.get(e.channel) ?? 0, time(e)));
    return m;
  };
  const opened = lastOf("OPEN");
  const dropped = lastOf("DROP");
  const activeChannels = [...opened].filter(([ch, t]) => !dropped.has(ch) || dropped.get(ch)! < t).length;

  const channels = [...new Set(commits.concat(latency).map((e) => e.channel))].sort();

  // Rows committed per minute, pivoted to one key per channel for stacked bars.
  const perMinuteMap = new Map<number, Record<string, number>>();
  for (const e of commits) {
    const minute = Math.floor(time(e) / 60000) * 60000;
    const row = perMinuteMap.get(minute) ?? { minute };
    row[e.channel] = (row[e.channel] ?? 0) + (e.row_count ?? 0);
    perMinuteMap.set(minute, row);
  }
  const perMinute = [...perMinuteMap.values()].sort((a, b) => a.minute - b.minute);

  const latencySeries = new Map(
    [...groupBy(latency, (e) => e.channel)].map(([ch, es]) => [
      ch,
      es.map((e) => ({ t: time(e), latency_ms: e.latency_ms! })),
    ]),
  );

  const latencyByChannel = groupBy(latency, (e) => e.channel);
  const rowErrorsByChannel = groupBy(rowErrors, (e) => e.channel);
  const health: ChannelHealth[] = [...groupBy(commits, (e) => e.channel)]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([channel, es]) => ({
      channel,
      rows_ingested: sum(es.map((e) => e.row_count)),
      rows_rejected: sum(es.map((e) => e.error_count)),
      commits: es.length,
      last_commit: es.reduce((a, e) => (time(e) > time(a) ? e : a)).ts,
      // pandas "last" = last non-null value in time order
      last_offset: [...es].reverse().find((e) => e.offset_end != null)?.offset_end ?? null,
      p95_latency_ms: quantile((latencyByChannel.get(channel) ?? []).map((e) => e.latency_ms!), 0.95),
      row_error_events: rowErrorsByChannel.get(channel)?.length ?? 0,
    }));

  const errors = [...rowErrors, ...channelErrors].sort((a, b) => time(b) - time(a));
  const lifecycleDesc = [...lifecycle].sort((a, b) => time(b) - time(a));

  return {
    rowsIngested, rowsRejected, errorRate, p95, activeChannels,
    rowErrors, channelErrors, channels, perMinute, latencySeries, health,
    errors, lifecycle: lifecycleDesc,
  };
}

export const fmtInt = (n: number) => n.toLocaleString();
/** HH:mm:ss in UTC, like the Streamlit DatetimeColumn on UTC timestamps. */
export const fmtTime = (iso: string | number) => parseUtc(iso).toISOString().slice(11, 19);
