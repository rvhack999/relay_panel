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
                details TEXT NOT NULL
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

    def add_sys(self, ts: float, relay: str, kind: str, details: str = ""):
        """Запись системного события: offline, online, auto_off."""
        self._conn.execute(
            "INSERT INTO sys_events (ts, relay, kind, details) VALUES (?, ?, ?, ?)",
            (ts, relay, kind, details),
        )
        self._conn.commit()

    def recent_sys(self, limit: int = 100) -> list[dict]:
        rows = self._conn.execute(
            """SELECT ts, relay, kind, details FROM sys_events
               ORDER BY ts DESC LIMIT ?""", (limit,)
        ).fetchall()
        return [
            {"ts": ts, "relay": r, "kind": k, "details": d}
            for ts, r, k, d in rows
        ]

    def link_summary(self, since_ts: float, relay_names: list[str]) -> list[dict]:
        """Статистика надёжности связи за период: число обрывов, время простоя и Uptime %."""
        now = time.time()
        period_sec = max(now - since_ts, 1.0)
        out = []

        for r in relay_names:
            # Статус связи перед началом периода
            row = self._conn.execute(
                """SELECT kind FROM sys_events
                   WHERE relay = ? AND kind IN ('offline', 'online') AND ts < ?
                   ORDER BY ts DESC LIMIT 1""",
                (r, since_ts),
            ).fetchone()
            was_offline = (row is not None and row[0] == "offline")

            events = self._conn.execute(
                """SELECT ts, kind FROM sys_events
                   WHERE relay = ? AND kind IN ('offline', 'online') AND ts >= ?
                   ORDER BY ts ASC""",
                (r, since_ts),
            ).fetchall()

            offline_start = since_ts if was_offline else None
            downtime = 0.0
            drops = 0

            for ts, kind in events:
                if kind == "offline":
                    drops += 1
                    if offline_start is None:
                        offline_start = ts
                elif kind == "online":
                    if offline_start is not None:
                        downtime += ts - offline_start
                        offline_start = None

            if offline_start is not None:
                downtime += now - offline_start

            downtime = min(downtime, period_sec)
            uptime_pct = max(0.0, min(100.0, 100.0 * (1.0 - downtime / period_sec)))
            out.append({
                "relay": r,
                "drops": drops,
                "downtime_sec": round(downtime, 1),
                "uptime_pct": round(uptime_pct, 2),
                "currently_offline": offline_start is not None,
            })
        return out

    def recent(self, limit: int = 100) -> list[dict]:
        rows = self._conn.execute(
            """SELECT ts, relay, channel, state FROM events
               ORDER BY ts DESC LIMIT ?""", (limit,)
        ).fetchall()
        return [
            {"ts": ts, "relay": r, "channel": ch, "state": bool(s)}
            for ts, r, ch, s in rows
        ]

    def since(self, since_ts: float, relay: str | None = None) -> list[dict]:
        """События за период по возрастанию времени (для отчётов)."""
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
        """Сводка за период: суммарное время включения и число включений
        по каждому реле/каналу. Возвращает [{relay, channel, on_sec, switches}]."""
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

    def cleanup(self, keep_days: int = 90):
        border = time.time() - keep_days * 86400
        cur1 = self._conn.execute("DELETE FROM events WHERE ts < ?", (border,))
        cur2 = self._conn.execute("DELETE FROM sys_events WHERE ts < ?", (border,))
        self._conn.commit()
        if cur1.rowcount or cur2.rowcount:
            log.info("Чистка журнала: удалено %s событий, %s системных записей",
                     cur1.rowcount, cur2.rowcount)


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


def make_poller(drivers: dict, store: StateStore, broker: EventBroker, period: float,
                on_since: dict[tuple[str, int], float] | None = None):
    if on_since is None:
        on_since = {}

    async def poll_one(name: str, d, last: dict, link_state: dict):
        if getattr(d, "busy", False):
            return
        now = time.time()
        try:
            channels = await d.read_coils(2, retries=1)
        except Exception:
            if link_state.get(name) is not False:
                link_state[name] = False
                last.pop(name, None)
                store.add_sys(now, name, "offline", "Потеряна связь с устройством")
                broker.publish({"type": "unreachable", "relay": name})
                log.warning("потеряна связь с реле: %s", name)
            return

        if link_state.get(name) is False:
            store.add_sys(now, name, "online", "Связь восстановлена")
            log.info("связь восстановлена: %s", name)
        link_state[name] = True

        prev = last.get(name)
        if prev is None:
            for ch, state in enumerate(channels):
                if state:
                    on_since.setdefault((name, ch), now)
                else:
                    on_since.pop((name, ch), None)
                broker.publish({"ts": now, "relay": name, "channel": ch + 1, "state": state})
        elif prev != channels:
            for ch, (old, new) in enumerate(zip(prev, channels)):
                if old != new:
                    if new:
                        on_since.setdefault((name, ch), now)
                    else:
                        on_since.pop((name, ch), None)
                    event = {"ts": now, "relay": name, "channel": ch + 1, "state": new}
                    store.add(now, name, ch, new)
                    broker.publish(event)
                    log.info("изменение: %s канал %s -> %s", name, ch + 1, new)
        last[name] = channels

    async def run():
        last: dict[str, list[bool]] = {}
        link_state: dict[str, bool] = {}
        while True:
            await asyncio.gather(
                *(poll_one(n, d, last, link_state) for n, d in drivers.items()),
                return_exceptions=True,
            )
            await asyncio.sleep(period)

    return run
