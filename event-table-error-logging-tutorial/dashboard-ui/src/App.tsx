import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Bar, BarChart, CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { CircleMarker, MapContainer, TileLayer, Tooltip as MapTooltip } from "react-leaflet";
import {
  CONSTELLATION_COLORS, Position, StreamEvent, channelColor, fmtInt, fmtTime, summarize,
} from "./metrics";

const WINDOWS: Record<string, number> = { "15 min": 15, "1 hour": 60, "6 hours": 360, "24 hours": 1440 };
const REFRESH_MS = 10_000;

interface Config { database: string; schema: string; table: string; event_table: string; since: string | null }

async function getJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.detail ?? `${res.status} ${res.statusText}`);
  }
  return res.json();
}

export default function App() {
  const [windowLabel, setWindowLabel] = useState("1 hour");
  const [live, setLive] = useState(true);
  const [config, setConfig] = useState<Config | null>(null);
  const [events, setEvents] = useState<StreamEvent[] | null>(null);
  const [positions, setPositions] = useState<Position[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [refreshedAt, setRefreshedAt] = useState<Date | null>(null);

  useEffect(() => {
    getJson<Config>("/api/config").then(setConfig).catch((e) => setError(String(e.message ?? e)));
  }, []);

  // Events and positions load independently so a slow or failing request for one
  // doesn't hold back the other (e.g. the map waiting on a long events query).
  const load = useCallback(async () => {
    const results = await Promise.allSettled([
      getJson<StreamEvent[]>(`/api/events?minutes=${WINDOWS[windowLabel]}`).then(setEvents),
      getJson<Position[]>("/api/positions").then(setPositions),
    ]);
    const failed = results.filter((r): r is PromiseRejectedResult => r.status === "rejected");
    setError(failed.length ? failed.map((r) => r.reason?.message ?? String(r.reason)).join(" · ") : null);
    if (failed.length < results.length) setRefreshedAt(new Date());
  }, [windowLabel]);

  useEffect(() => {
    load();
    if (!live) return;
    const id = setInterval(load, REFRESH_MS);
    return () => clearInterval(id);
  }, [load, live]);

  const fqn = config ? `${config.database}.${config.schema}.${config.table}` : "…";

  return (
    <div className="page">
      <header className="header">
        <h1>🛰 Snowpipe Streaming monitor</h1>
        <div className="controls">
          <div className="segmented">
            {Object.keys(WINDOWS).map((w) => (
              <button key={w} className={w === windowLabel ? "active" : ""} onClick={() => setWindowLabel(w)}>
                {w}
              </button>
            ))}
          </div>
          <label className="toggle">
            <input type="checkbox" checked={live} onChange={(e) => setLive(e.target.checked)} />
            <span className="slider" /> Live (10s)
          </label>
        </div>
      </header>
      <p className="caption">
        table <code>{fqn}</code> · events from <code>{config?.event_table ?? "…"}</code> · telemetry usually
        lands within about a minute
        {config?.since && <> · showing only events since <code>{config.since} UTC</code></>}
      </p>

      {error && (
        <div className="alert error">
          <strong>Failed to load data:</strong> {error}
          <div>Check that <code>api.py</code> is running and its SAT_* connection settings (see dashboard.sh).</div>
        </div>
      )}

      {events === null ? (
        !error && <p className="caption">Loading…</p>
      ) : events.length === 0 ? (
        <div className="alert info">
          ⏳ No Snowpipe Streaming events for <code>{fqn}</code> in the last {windowLabel}. Start the tracker
          with <code>./run.sh</code> and give telemetry a minute to arrive.
        </div>
      ) : (
        <Dashboard events={events} positions={positions} />
      )}

      {refreshedAt && events && (
        <p className="caption">
          Refreshed {refreshedAt.toLocaleTimeString([], { hour12: false })} · {fmtInt(events.length)} events in window
        </p>
      )}
    </div>
  );
}

function Dashboard({ events, positions }: { events: StreamEvent[]; positions: Position[] }) {
  const s = useMemo(() => summarize(events), [events]);
  const colorOf = (ch: string) => channelColor(ch, s.channels.indexOf(ch));

  return (
    <>
      <div className="kpis">
        <Kpi label="Rows ingested" value={fmtInt(s.rowsIngested)} />
        <Kpi
          label="Rows rejected"
          value={fmtInt(s.rowsRejected)}
          delta={`${(s.errorRate * 100).toFixed(3)}% error rate`}
          deltaBad={s.rowsRejected > 0}
        />
        <Kpi label="p95 processing latency" value={s.p95 != null ? `${(s.p95 / 1000).toFixed(1)} s` : "—"} />
        <Kpi label="Active channels" value={String(s.activeChannels)} />
        <Kpi label="Channel errors" value={String(s.channelErrors.length)} />
      </div>

      <div className="row two">
        <Card title="Rows committed per minute">
          <ResponsiveContainer width="100%" height={260}>
            <BarChart data={s.perMinute}>
              <CartesianGrid strokeDasharray="3 3" vertical={false} />
              <XAxis dataKey="minute" type="number" scale="time" domain={["dataMin - 30000", "dataMax + 30000"]}
                tickFormatter={(t) => fmtTime(t).slice(0, 5)} />
              <YAxis tickFormatter={fmtInt} label={{ value: "rows", angle: -90, position: "insideLeft" }} />
              <Tooltip labelFormatter={(t) => fmtTime(t)} formatter={(v: number) => fmtInt(v)} />
              <Legend verticalAlign="bottom" />
              {s.channels.map((ch) => (
                <Bar key={ch} dataKey={ch} stackId="rows" fill={colorOf(ch)} isAnimationActive={false} />
              ))}
            </BarChart>
          </ResponsiveContainer>
        </Card>
        <Card title="Server processing latency (receipt → commit)">
          {s.latencySeries.size === 0 ? (
            <p className="caption">No latency events yet.</p>
          ) : (
            <ResponsiveContainer width="100%" height={260}>
              <LineChart>
                <CartesianGrid strokeDasharray="3 3" vertical={false} />
                <XAxis dataKey="t" type="number" scale="time" domain={["dataMin", "dataMax"]}
                  tickFormatter={(t) => fmtTime(t).slice(0, 5)} allowDuplicatedCategory={false} />
                <YAxis dataKey="latency_ms" tickFormatter={fmtInt}
                  label={{ value: "ms", angle: -90, position: "insideLeft" }} />
                <Tooltip labelFormatter={(t) => fmtTime(t)} formatter={(v: number) => fmtInt(v)} />
                <Legend verticalAlign="bottom" />
                {[...s.latencySeries].map(([ch, pts]) => (
                  <Line key={ch} name={ch} data={pts} dataKey="latency_ms" stroke={colorOf(ch)}
                    dot={{ r: 3 }} isAnimationActive={false} />
                ))}
              </LineChart>
            </ResponsiveContainer>
          )}
        </Card>
      </div>

      <Card title="Channel health">
        <Table
          headers={["Channel", "Rows ingested", "Rows rejected", "Commit events", "Last commit (UTC)",
            "Last committed offset", "p95 latency (ms)", "row_error events"]}
          rows={s.health.map((h) => [
            h.channel, fmtInt(h.rows_ingested), fmtInt(h.rows_rejected), String(h.commits),
            fmtTime(h.last_commit), h.last_offset ?? "", h.p95_latency_ms != null ? String(Math.round(h.p95_latency_ms)) : "",
            String(h.row_error_events),
          ])}
        />
      </Card>

      <div className="row three-two">
        <Card title={`⚠ Errors · ${s.rowErrors.length} row · ${s.channelErrors.length} channel`}>
          {s.errors.length === 0 ? (
            <div className="alert success">✔ No row or channel errors in this window.</div>
          ) : (
            <Table
              maxHeight={280}
              headers={["Time (UTC)", "Event", "Channel", "Code", "Message", "Offset to replay", "Type"]}
              rows={s.errors.map((e) => [
                fmtTime(e.ts), e.event_name, e.channel, e.error_code ?? "", e.error_message ?? "",
                e.error_offset ?? "", e.error_type ?? "",
              ])}
            />
          )}
        </Card>
        <Card title="⇄ Channel lifecycle">
          {s.lifecycle.length === 0 ? (
            <p className="caption">No OPEN/DROP events in this window.</p>
          ) : (
            <Table
              maxHeight={280}
              headers={["Time (UTC)", "Channel", "Operation", "Client"]}
              rows={s.lifecycle.map((e) => [fmtTime(e.ts), e.channel, e.lifecycle_type ?? "", e.client_version ?? ""])}
            />
          )}
        </Card>
      </div>

      <Card title="🌐 Latest satellite positions (last 10 minutes of data)">
        {positions.length === 0 ? (
          <p className="caption">No positions in the last 10 minutes; the tracker isn't running.</p>
        ) : (
          <Positions positions={positions} />
        )}
      </Card>
    </>
  );
}

function Positions({ positions }: { positions: Position[] }) {
  const stations = positions.filter((p) => p.constellation !== "STARLINK");
  // Draw Starlink first so the stations stay on top.
  const ordered = [...positions].sort((a, b) => Number(a.constellation !== "STARLINK") - Number(b.constellation !== "STARLINK"));
  return (
    <>
      <MapContainer center={[20, 0]} zoom={2} minZoom={1} worldCopyJump style={{ height: 420, borderRadius: 8 }}>
        <TileLayer
          url="https://{s}.basemaps.cartocdn.com/light_all/{z}/{x}/{y}{r}.png"
          attribution='&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> &copy; <a href="https://carto.com/">CARTO</a>'
        />
        {ordered.map((p) => {
          const color = CONSTELLATION_COLORS[p.constellation] ?? "#888";
          return (
            <CircleMarker key={p.norad_id} center={[p.latitude, p.longitude]}
              radius={p.constellation === "STARLINK" ? 3 : 8}
              pathOptions={{ color, fillColor: color, fillOpacity: 0.8, weight: 1 }}>
              <MapTooltip>
                <strong>{p.satellite_name}</strong> ({p.norad_id})<br />
                {p.altitude_km.toFixed(1)} km · {p.velocity_kms.toFixed(3)} km/s
              </MapTooltip>
            </CircleMarker>
          );
        })}
      </MapContainer>
      <Table
        headers={["Station", "Position time", "Lat", "Lon", "Altitude (km)", "Speed (km/s)"]}
        rows={stations.map((p) => [
          p.satellite_name, fmtTime(p.event_ts), p.latitude.toFixed(3), p.longitude.toFixed(3),
          p.altitude_km.toFixed(1), p.velocity_kms.toFixed(3),
        ])}
      />
    </>
  );
}

function Kpi({ label, value, delta, deltaBad }: { label: string; value: string; delta?: string; deltaBad?: boolean }) {
  return (
    <div className="kpi">
      <div className="kpi-label">{label}</div>
      <div className="kpi-value">{value}</div>
      {delta && <div className={`kpi-delta ${deltaBad ? "bad" : "off"}`}>{delta}</div>}
    </div>
  );
}

function Card({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <section className="card">
      <h3>{title}</h3>
      {children}
    </section>
  );
}

function Table({ headers, rows, maxHeight }: { headers: string[]; rows: string[][]; maxHeight?: number }) {
  return (
    <div className="table-wrap" style={{ maxHeight }}>
      <table>
        <thead>
          <tr>{headers.map((h) => <th key={h}>{h}</th>)}</tr>
        </thead>
        <tbody>
          {rows.map((r, i) => (
            <tr key={i}>{r.map((c, j) => <td key={j}>{c}</td>)}</tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
