import asyncio
import logging
import sqlite3
import time

log = logging.getLogger("state")


class StateStore:
    """SQLite-журнал событий переключений и системных событий связи."""

    def __init__(self, path: str):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS events (
                ts REAL NOT NULL,
                relay TEXT NOT NULL,
                channel INTEGER NOT NULL,
                state INTEGER NOT NULL
            )"""
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_events ON events(relay, ts)")

        self._conn.execute(
            """CREATE TABLE IF NOT EXISTS sys_events (
                ts REAL NOT NULL,
                relay TEXT NOT NULL,
                kind TEXT NOT NULL,
                detail TEXT NOT NULL
            )"""
        )
        self._conn.execute("CREATE INDEX IF NOT EXISTS idx_sys_events ON sys_events(relay, ts)")
        self._conn.commit()

    def add(self, ts: float, relay: str, channel: int, state: bool):
        self._conn.execute(
            "INSERT INTO events (ts, relay, channel, state) VALUES (?, ?, ?, ?)",
            (ts, relay, channel, int(state)),
        )
        self._conn.commit()

    def add_sys_event(self, ts: float, relay: str, kind: str, detail: str):
        self._conn.execute(
            "INSERT INTO sys_events (ts, relay, kind, detail) VALUES (?, ?, ?, ?)",
            (ts, relay, kind, detail),
        )
        self._conn.commit()

    def recent(self, limit: int = 100) -> list[dict]:
        rows = self._conn.execute(
            """SELECT ts, relay, channel, state FROM events
               ORDER BY ts DESC LIMIT ?""", (limit,)
        ).fetchall()
        return [
            {"ts": ts, "relay": r, "channel": ch, "state": bool(s)}
            for ts, r, ch, s in rows
        ]

    def recent_sys(self, limit: int = 100) -> list[dict]:
        rows = self._conn.execute(
            """SELECT ts, relay, kind, detail FROM sys_events
               ORDER BY ts DESC LIMIT ?""", (limit,)
        ).fetchall()
        return [
            {"ts": ts, "relay": r, "kind": k, "detail": d}
            for ts, r, k, d in rows
        ]

    def since(self, since_ts: float, relay: str | None = None) -> list[dict]:
        if relay:
            rows = self._conn.execute(
                """SELECT ts, relay, channel, state FROM events
                   WHERE ts >= ? AND relay = ? ORDER BY ts ASC""",
                (since_ts, relay),
            ).fetchall()
        else:
            rows = self._conn.execute(
                """SELECT ts, relay, channel, state FROM events
                   WHERE ts >= ? ORDER BY ts ASC""",
                (since_ts,),
            ).fetchall()
        return [
            {"ts": ts, "relay": r, "channel": ch, "state": bool(s)}
            for ts, r, ch, s in rows
        ]

    def intervals(self, since_ts: float, relay: str | None = None) -> list[dict]:
        """Собирает интервалы работы [{relay, channel, start, end}],
        учитывая каналы, которые уже были включены на момент since_ts."""
        params: list = [since_ts]
        where_relay = ""
        if relay:
            where_relay = " AND relay = ?"
            params.append(relay)

        rows = self._conn.execute(
            f"""SELECT e.relay, e.channel, e.state FROM events e
                JOIN (SELECT relay, channel, MAX(ts) AS ts FROM events
                      WHERE ts < ?{where_relay} GROUP BY relay, channel) m
                  ON e.relay = m.relay AND e.channel = m.channel AND e.ts = m.ts""",
            params,
        ).fetchall()

        open_iv: dict[tuple, float] = {}
        for r, ch, st in rows:
            if st:
                open_iv[(r, ch)] = since_ts

        out: list[dict] = []
        for e in self.since(since_ts, relay=relay):
            key = (e["relay"], e["channel"])
            if e["state"]:
                if key not in open_iv:
                    open_iv[key] = e["ts"]
            else:
                start = open_iv.pop(key, None)
                if start is not None:
                    out.append({"relay": e["relay"], "channel": e["channel"],
                                "start": start, "end": e["ts"]})

        for (r, ch), start in open_iv.items():
            out.append({"relay": r, "channel": ch, "start": start, "end": None})

        out.sort(key=lambda x: (x["relay"], x["channel"], x["start"]))
        return out

    def summary(self, since_ts: float) -> list[dict]:
        """Сводка за период: суммарное время включения и число включений."""
        now = time.time()
        before: dict[tuple, bool] = {}
        rows = self._conn.execute(
            """SELECT e.relay, e.channel, e.state FROM events e
               JOIN (SELECT relay, channel, MAX(ts) AS ts FROM events
                     WHERE ts < ? GROUP BY relay, channel) m
                 ON e.relay = m.relay AND e.channel = m.channel AND e.ts = m.ts""",
            (since_ts,),
        ).fetchall()
        for relay, channel, state in rows:
            before[(relay, channel)] = bool(state)

        out: dict[tuple, dict] = {}
        open_since: dict[tuple, float] = {}

        def acc(key):
            if key not in out:
                out[key] = {"relay": key[0], "channel": key[1] + 1,
                            "on_sec": 0.0, "switches": 0}
            return out[key]

        for key, state in before.items():
            if state:
                open_since[key] = since_ts

        for e in self.since(since_ts):
            key = (e["relay"], e["channel"])
            a = acc(key)
            if e["state"]:
                if key not in open_since:
                    open_since[key] = e["ts"]
                    a["switches"] += 1
            elif key in open_since:
                a["on_sec"] += e["ts"] - open_since.pop(key)

        for key, start in open_since.items():
            acc(key)["on_sec"] += now - start

        return sorted(out.values(), key=lambda x: (x["relay"], x["channel"]))

    def link_summary(self, since_ts: float, relay_names: list[str], online_map: dict[str, bool | None]) -> list[dict]:
        """Статистика надёжности связи за период: число обрывов, простой (сек) и Uptime %."""
        now = time.time()
        total_span = max(now - since_ts, 1.0)
        res = []

        for name in relay_names:
            row = self._conn.execute(
                """SELECT kind FROM sys_events
                   WHERE relay = ? AND kind IN ('offline', 'online') AND ts < ?
                   ORDER BY ts DESC LIMIT 1""",
                (name, since_ts),
            ).fetchone()

            events = self._conn.execute(
                """SELECT ts, kind FROM sys_events
                   WHERE relay = ? AND kind IN ('offline', 'online') AND ts >= ?
                   ORDER BY ts ASC""",
                (name, since_ts),
            ).fetchall()

            offline_since: float | None = None
            if row and row[0] == "offline":
                offline_since = since_ts
            elif not row and not events and online_map.get(name) is False:
                offline_since = since_ts

            drops = 0
            downtime = 0.0
            for ts, kind in events:
                if kind == "offline":
                    drops += 1
                    if offline_since is None:
                        offline_since = ts
                elif kind == "online":
                    if offline_since is not None:
                        downtime += max(0.0, ts - offline_since)
                        offline_since = None

            if offline_since is not None:
                downtime += max(0.0, now - offline_since)

            downtime = min(downtime, total_span)
            uptime_pct = round(max(0.0, (total_span - downtime) / total_span * 100.0), 1)
            res.append({
                "relay": name,
                "drops": drops,
                "downtime_sec": round(downtime, 1),
                "uptime_pct": uptime_pct,
                "online": online_map.get(name),
            })
        return res

    def cleanup(self, keep_days: int = 90):
        border = time.time() - keep_days * 86400
        cur1 = self._conn.execute("DELETE FROM events WHERE ts < ?", (border,))
        cur2 = self._conn.execute("DELETE FROM sys_events WHERE ts < ?", (border,))
        self._conn.commit()
        if cur1.rowcount or cur2.rowcount:
            log.info("Чистка журнала: удалено %s переключений и %s системных записей",
                     cur1.rowcount, cur2.rowcount)


def _natural_key(name: str):
    import re
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", name)]


class EventBroker:
    """Шина событий: опросчик публикует, WebSocket-клиенты получают."""

    def __init__(self):
        self._subscribers: set[asyncio.Queue] = set()

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue):
        self._subscribers.discard(q)

    def publish(self, event: dict):
        for q in self._subscribers:
            if not q.full():
                q.put_nowait(event)


def make_poller(drivers: dict, store: StateStore, broker: EventBroker, period: float, on_state_cb=None):
    async def poll_one(name: str, d, last: dict, known_online: dict):
        if getattr(d, "busy", False):
            return
        now = time.time()
        try:
            channels = await d.read_coils(2, retries=1)
        except Exception:
            if known_online.get(name) is not False:
                known_online[name] = False
                last.pop(name, None)
                store.add_sys_event(now, name, "offline", f"Потеряна связь с реле {name}")
                broker.publish({"type": "unreachable", "relay": name})
                log.warning("потеряна связь с реле: %s", name)
            return

        if known_online.get(name) is False:
            store.add_sys_event(now, name, "online", f"Связь с реле {name} восстановлена")
            log.info("связь с реле восстановлена: %s", name)
        known_online[name] = True

        prev = last.get(name)
        if prev is None:
            for ch, state in enumerate(channels):
                if on_state_cb:
                    on_state_cb(name, ch, state, now)
                broker.publish({"ts": now, "relay": name, "channel": ch + 1, "state": state})
            broker.publish({"type": "timers_sync"})
        elif prev != channels:
            for ch, (old, new) in enumerate(zip(prev, channels)):
                if old != new:
                    if on_state_cb:
                        on_state_cb(name, ch, new, now)
                    event = {"ts": now, "relay": name, "channel": ch + 1, "state": new}
                    store.add(now, name, ch, new)
                    broker.publish(event)
                    log.info("изменение: %s канал %s -> %s", name, ch + 1, new)
        last[name] = channels

    async def run():
        last: dict[str, list[bool]] = {}
        known_online: dict[str, bool] = {}
        while True:
            await asyncio.gather(
                *(poll_one(n, d, last, known_online) for n, d in list(drivers.items())),
                return_exceptions=True,
            )
            await asyncio.sleep(period)

    return run
