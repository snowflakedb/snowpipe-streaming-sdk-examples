"""
Satellite tracker: streams live ISS, Tiangong and Starlink positions into
Snowflake with the Snowpipe Streaming (high-performance) Python SDK.

Positions are computed locally with SGP4 (skyfield) from CelesTrak orbital
elements, so there is no per-second API rate limit. Each spacecraft group gets
its own channel (ISS, TIANGONG, STARLINK), which makes per-channel commit,
latency, and error events easy to compare in the event table.

Interactive commands (type while it runs):
  glitch <iss|tiangong|starlink> [type] [count]   inject bad rows
      types: altitude  - string in a FLOAT column      (row_error)
             timestamp - unparseable timestamp          (row_error)
             norad     - NULL in a NOT NULL column      (row_error)
             random    - mix of the above (default)
  status                                          print channel status
  quit                                            close channels and exit
"""

import argparse
import os
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("SS_LOG_LEVEL", "warn")

import numpy as np
from skyfield.api import EarthSatellite, load, wgs84
from snowflake.ingest.streaming import StreamingIngestClient

HERE = Path(__file__).resolve().parent
TLE_CACHE_HOURS = 6
CELESTRAK = "https://celestrak.org/NORAD/elements/gp.php?GROUP={group}&FORMAT=tle"

ISS_NORAD = 25544
TIANGONG_NORAD = 48274
GLITCH_TYPES = ["altitude", "timestamp", "norad"]


def fetch_tle(group):
    """Download a CelesTrak TLE group, reusing a local cache to respect their rate limits."""
    cache = HERE / ".tle_cache" / f"{group}.tle"
    cache.parent.mkdir(exist_ok=True)
    fresh = cache.exists() and time.time() - cache.stat().st_mtime < TLE_CACHE_HOURS * 3600
    if not fresh:
        import urllib.error
        import urllib.request
        try:
            with urllib.request.urlopen(CELESTRAK.format(group=group), timeout=30) as r:
                cache.write_bytes(r.read())
        except urllib.error.URLError as e:
            # CelesTrak refuses repeat downloads of unchanged data; an older cache is fine for a demo.
            if not cache.exists():
                raise
            print(f"CelesTrak fetch for '{group}' failed ({e}); using cached elements")
    lines = [l.rstrip() for l in cache.read_text().splitlines() if l.strip()]
    return [(lines[i].strip(), lines[i + 1], lines[i + 2]) for i in range(0, len(lines) - 2, 3)]


def load_satellites(starlink_count):
    ts = load.timescale()
    stations = {sat.model.satnum: sat
                for sat in (EarthSatellite(l1, l2, name, ts) for name, l1, l2 in fetch_tle("stations"))}
    starlink = [EarthSatellite(l1, l2, name, ts) for name, l1, l2 in fetch_tle("starlink")]
    starlink = starlink[:starlink_count]
    groups = {
        "ISS": ("ISS", [stations[ISS_NORAD]]),
        "TIANGONG": ("TIANGONG", [stations[TIANGONG_NORAD]]),
        "STARLINK": ("STARLINK", starlink),
    }
    return ts, groups


def position_rows(ts, constellation, sats, now):
    t = ts.from_datetime(now)
    rows = []
    for sat in sats:
        geo = sat.at(t)
        sub = wgs84.subpoint_of(geo)
        rows.append({
            "NORAD_ID": int(sat.model.satnum),
            "SATELLITE_NAME": sat.name,
            "CONSTELLATION": constellation,
            "EVENT_TS": now,
            "LATITUDE": round(float(sub.latitude.degrees), 5),
            "LONGITUDE": round(float(sub.longitude.degrees), 5),
            "ALTITUDE_KM": round(float(wgs84.height_of(geo).km), 3),
            "VELOCITY_KMS": round(float(np.linalg.norm(geo.velocity.km_per_s)), 4),
            "GLITCH_TYPE": None,
        })
    return rows


def make_glitch(row, kind):
    bad = dict(row)
    bad["GLITCH_TYPE"] = kind
    if kind == "altitude":
        bad["ALTITUDE_KM"] = "SENSOR_FAULT"
    elif kind == "timestamp":
        bad["EVENT_TS"] = "not-a-timestamp"
    elif kind == "norad":
        bad["NORAD_ID"] = None
    return bad


class Tracker:
    def __init__(self, args):
        self.args = args
        self.ts, self.groups = load_satellites(args.starlink_count)
        self.pending_glitches = {name: [] for name in self.groups}
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.offsets = {}
        self.channels = {}
        self.sent = {name: 0 for name in self.groups}
        self.glitched = {name: 0 for name in self.groups}

    def open_channels(self, client):
        for name in self.groups:
            channel, status = client.open_channel(f"{self.args.channel_prefix}{name}")
            token = channel.get_latest_committed_offset_token()
            # Resume after the last committed offset so a restart never re-sends rows.
            self.offsets[name] = int(token) + 1 if token else 0
            self.channels[name] = channel
            print(f"opened channel {channel.channel_name} (resume offset {self.offsets[name]})")

    def tick(self):
        now = datetime.now(timezone.utc)
        for name, (constellation, sats) in self.groups.items():
            rows = position_rows(self.ts, constellation, sats, now)
            with self.lock:
                glitches, self.pending_glitches[name] = self.pending_glitches[name], []
            for kind in glitches:
                rows.append(make_glitch(random.choice(rows), kind))
            start = self.offsets[name]
            end = start + len(rows) - 1
            self.channels[name].append_rows(rows, str(start), str(end))
            self.offsets[name] = end + 1
            self.sent[name] += len(rows)
            self.glitched[name] += len(glitches)

    def queue_glitch(self, target, kind, count):
        names = [n for n in self.groups if n.lower() == target.lower()]
        if not names:
            print(f"unknown target '{target}', use one of: {', '.join(self.groups).lower()}")
            return
        kinds = [random.choice(GLITCH_TYPES) if kind == "random" else kind for _ in range(count)]
        with self.lock:
            self.pending_glitches[names[0]].extend(kinds)
        print(f"queued {count} '{kind}' glitch(es) on {names[0]}")

    def print_status(self):
        for name, channel in self.channels.items():
            self.print_channel_status(name, channel)

    def print_channel_status(self, name, channel):
        s = channel.get_channel_status()
        print(f"{s.channel_name:<22} sent={self.sent[name]:<8} glitches={self.glitched[name]:<4} "
              f"inserted={s.rows_inserted_count:<8} errors={s.rows_error_count:<4} "
              f"committed_offset={s.latest_committed_offset_token} "
              f"last_error={s.last_error_message or '-'}")

    def command_loop(self):
        print(__doc__.split("Interactive commands")[1].strip(" (type while it runs):\n"))
        for line in sys.stdin:
            parts = line.split()
            if not parts:
                continue
            cmd = parts[0].lower()
            if cmd == "glitch" and len(parts) >= 2:
                kind = parts[2].lower() if len(parts) > 2 else "random"
                if kind not in GLITCH_TYPES + ["random"]:
                    print(f"unknown glitch type '{kind}'")
                    continue
                count = int(parts[3]) if len(parts) > 3 else 1
                self.queue_glitch(parts[1], kind, count)
            elif cmd == "status":
                self.print_status()
            elif cmd in ("quit", "exit"):
                break
            else:
                print("commands: glitch <target> [type] [count] | status | quit")
        self.stop.set()

    def run(self):
        a = self.args
        with StreamingIngestClient.from_table(
            client_name=f"SAT_TRACKER_{uuid.uuid4().hex[:8]}",
            db_name=a.database,
            schema_name=a.schema,
            table_name=a.table,
            **connection_kwargs(a),
        ) as client:
            self.open_channels(client)
            if a.duration is None:
                threading.Thread(target=self.command_loop, daemon=True).start()
            total = sum(len(s) for _, s in self.groups.values())
            print(f"streaming {total} satellites every {a.interval}s into {a.database}.{a.schema}.{a.table}")
            started = time.time()
            last_report = started
            # last_health_check = started  # WITHOUT EVENT TABLES: see poll_channel_health()
            while not self.stop.is_set():
                tick_start = time.time()
                self.tick()
                if tick_start - last_report >= 30:
                    print(f"[{datetime.now():%H:%M:%S}] sent " +
                          ", ".join(f"{n}={c}" for n, c in self.sent.items()))
                    last_report = tick_start
                # WITHOUT EVENT TABLES: the producer itself has to poll channel status on a timer
                # and turn the snapshots into metrics and alerts.
                # if tick_start - last_health_check >= 10:
                #     self.poll_channel_health(client)
                #     last_health_check = tick_start
                if a.duration is not None and tick_start - started >= a.duration:
                    break
                self.stop.wait(max(0.0, a.interval - (time.time() - tick_start)))
            print("closing channels (waiting for server commit)...")
            for name, channel in self.channels.items():
                last = self.offsets[name] - 1
                if last >= 0:
                    # Dropping right after a flush can cancel in-flight server commits, so wait for
                    # the final offset to be committed before closing.
                    try:
                        channel.wait_for_commit(lambda tok, last=last: tok is not None and int(tok) >= last,
                                                timeout_seconds=a.commit_timeout)
                    except Exception as e:
                        print(f"{channel.channel_name}: final offset {last} not confirmed ({e})")
                self.print_channel_status(name, channel)
                channel.close(drop=a.drop_channels_on_exit)

    # =========================================================================
    # WITHOUT EVENT TABLES: client-side channel monitoring
    #
    # Before Snowpipe Streaming wrote commit / latency / row_error / channel_error /
    # channel_lifecycle events to the event table, the only way to see what happened to
    # a channel was to ask the SDK for its status from inside the producer and build
    # monitoring yourself. Every producer had to:
    #   1. poll get_channel_statuses() on a timer (one round trip per poll),
    #   2. keep the previous snapshot in memory to turn running totals into per-interval
    #      deltas (the status only has cumulative counters and the *last* error),
    #   3. log / alert / ship those numbers somewhere queryable itself,
    #   4. accept the gaps: intermediate errors between polls are lost (only the most
    #      recent last_error_message survives), history is gone when the process
    #      restarts, there are no per-row error details or failing column, and there is
    #      one view per producer instead of one SQL-queryable view across all of them.
    #
    # The event table replaces all of this with SQL over SNOWFLAKE.TELEMETRY.EVENTS
    # (see events.sql and dashboard.py). Uncomment this method and the call in run()
    # to demo the old approach side by side.
    # =========================================================================
    #
    # def poll_channel_health(self, client):
    #     names = [channel.channel_name for channel in self.channels.values()]
    #     try:
    #         statuses = client.get_channel_statuses(names)
    #     except Exception as e:
    #         # A failed status call means *no* visibility for this interval.
    #         print(f"[health] channel status call failed: {e}")
    #         return
    #
    #     if not hasattr(self, "_health_prev"):
    #         self._health_prev = {}  # channel -> (inserted, errors, last_error_ts)
    #
    #     now = datetime.now(timezone.utc)
    #     for channel_name, s in statuses.items():
    #         prev_inserted, prev_errors, prev_error_ts = self._health_prev.get(channel_name, (0, 0, None))
    #         new_rows = s.rows_inserted_count - prev_inserted
    #         new_errors = s.rows_error_count - prev_errors
    #         self._health_prev[channel_name] = (s.rows_inserted_count, s.rows_error_count, s.last_error_timestamp)
    #
    #         # Throughput / latency: hand-rolled "metrics" printed to the console. To chart them
    #         # you would also need to push them to Prometheus, CloudWatch, a Snowflake table, ...
    #         print(f"[health] {now:%H:%M:%S} {channel_name:<14} status={s.status_code} "
    #               f"+rows={new_rows} +errors={new_errors} "
    #               f"committed_offset={s.latest_committed_offset_token} "
    #               f"latest_offset={s.latest_offset_token} "
    #               f"avg_server_latency={s.server_avg_processing_latency}")
    #
    #         # Channel health: anything other than SUCCESS means the channel needs attention
    #         # (for example it was invalidated and must be reopened). You only find out at
    #         # the next poll.
    #         if s.status_code != "SUCCESS":
    #             print(f"[health][ALERT] {channel_name} status is {s.status_code}")
    #
    #         # Row errors: only a count plus the *last* error. If five different rows failed
    #         # for five different reasons since the last poll, four of those messages are gone.
    #         if new_errors > 0:
    #             print(f"[health][ALERT] {channel_name} rejected {new_errors} row(s) since last poll; "
    #                   f"last error at {s.last_error_timestamp}: {s.last_error_message} "
    #                   f"(offset <= {s.last_error_offset_token_upper_bound})")
    #
    #         # Lag: compare what we sent with what Snowflake has committed.
    #         sent_offset = self.offsets.get(channel_name.removeprefix(self.args.channel_prefix), 0) - 1
    #         committed = int(s.latest_committed_offset_token or -1)
    #         if sent_offset - committed > 1000:
    #             print(f"[health][WARN] {channel_name} commit lag is {sent_offset - committed} rows")
    #
    #         # Persisting history is also on you, e.g. append each snapshot to your own table
    #         # with a second connection, and keep that table's schema in sync yourself:
    #         # monitoring_conn.cursor().execute(
    #         #     "INSERT INTO SATELLITE_DEMO.TRACKER.CHANNEL_HEALTH_LOG VALUES (%s, %s, %s, %s, %s, %s)",
    #         #     (now, channel_name, s.status_code, new_rows, new_errors, s.last_error_message),
    #         # )


def read_private_key(path):
    """Return PEM key content, adding the PKCS#8 header/footer if the file holds only the base64 body."""
    text = Path(path).expanduser().read_text().strip()
    if "-----BEGIN" in text:
        return text
    body = "\n".join(line.strip() for line in text.splitlines() if line.strip())
    return f"-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----"


def connection_kwargs(a):
    """Build client auth from a key file (JWT) or PAT file, falling back to profile.json."""
    if not (a.private_key_file or a.token_file):
        return {"profile_json": a.profile}
    missing = [n for n in ("account", "user", "url") if not getattr(a, n)]
    if missing:
        sys.exit(f"key/token auth needs --{' --'.join(missing)}")
    props = {"account": a.account, "user": a.user, "url": a.url}
    if a.private_key_file:
        props["authorization_type"] = "JWT"
        props["private_key"] = read_private_key(a.private_key_file)
    else:
        props["authorization_type"] = "PAT"
        props["personal_access_token"] = Path(a.token_file).expanduser().read_text().strip()
    if a.role:
        props["role"] = a.role
    return {"properties": props}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--database", default=os.environ.get("SAT_DATABASE"), required="SAT_DATABASE" not in os.environ)
    p.add_argument("--schema", default=os.environ.get("SAT_SCHEMA", "TRACKER"))
    p.add_argument("--table", default="SATELLITE_POSITIONS")
    p.add_argument("--profile", default=str(HERE / "profile.json"))
    p.add_argument("--private-key-file", default=os.environ.get("SAT_PRIVATE_KEY_FILE"),
                   help="unencrypted PKCS#8 key for key-pair (JWT) auth; takes precedence over --token-file")
    p.add_argument("--token-file", default=os.environ.get("SAT_TOKEN_FILE"),
                   help="file containing a PAT; use with --account/--user/--url instead of a profile")
    p.add_argument("--account", default=os.environ.get("SAT_ACCOUNT"))
    p.add_argument("--user", default=os.environ.get("SAT_USER"))
    p.add_argument("--url", default=os.environ.get("SAT_URL"))
    p.add_argument("--role", default=os.environ.get("SAT_ROLE"))
    p.add_argument("--starlink-count", type=int, default=200,
                   help="number of Starlink satellites to stream (CelesTrak lists 10k+)")
    p.add_argument("--interval", type=float, default=1.0, help="seconds between position updates")
    p.add_argument("--channel-prefix", default="SAT_")
    p.add_argument("--duration", type=float, help="run non-interactively for N seconds, then exit")
    p.add_argument("--glitch", action="append", default=[], metavar="TARGET:TYPE:COUNT",
                   help="queue glitches at startup, e.g. --glitch iss:altitude:3 (useful with --duration)")
    p.add_argument("--drop-channels-on-exit", action="store_true",
                   help="drop channels on exit (emits channel_lifecycle DROP events)")
    p.add_argument("--commit-timeout", type=int, default=60,
                   help="seconds to wait for the final offset to commit on shutdown")
    args = p.parse_args()

    tracker = Tracker(args)
    for spec in args.glitch:
        target, kind, count = (spec.split(":") + ["random", "1"])[:3]
        tracker.queue_glitch(target, kind, int(count))
    tracker.run()


if __name__ == "__main__":
    main()
