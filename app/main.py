import asyncio
import logging
import time
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles

from . import admin, reports
from .config import settings
from .modbus import RelayDriver
from .state import EventBroker, StateStore, make_poller

log = logging.getLogger("main")
logging.basicConfig(level=logging.INFO)

app = FastAPI(title="Relay Backend", version="3.6")

ACTIONS = ("on", "off", "toggle")
MASS_ACTIONS = ("on", "off")

store = StateStore(settings.db_path)
broker = EventBroker()

drivers: dict[str, RelayDriver] = {
    name: RelayDriver(cfg["host"], cfg["port"], cfg["unit"], settings.timeout)
    for name, cfg in settings.relays.items()
}

group_channels: dict[str, list[tuple[str, int]]] = {}
for name, cfg in settings.relays.items():
    for idx, g in enumerate(cfg.get("groups", [])):
        group_channels.setdefault(g, []).append((name, idx))

poller_task: asyncio.Task | None = None
# Время (unix timestamp), когда каждый включённый канал перешёл в состояние ВКЛ: {(name, ch): ts}
channel_on_since: dict[tuple[str, int], float] = {}


def track_channel_time(name: str, ch: int, state: bool, ts: float | None = None):
    key = (name, ch)
    if state:
        if key not in channel_on_since:
            channel_on_since[key] = ts or time.time()
    else:
        channel_on_since.pop(key, None)


def timer_payload() -> dict:
    return {
        "type": "timers",
        "max_on_minutes": settings.max_on_minutes,
        "on_since": {f"{n}:{ch + 1}": ts for (n, ch), ts in channel_on_since.items()},
    }


def broadcast_timers():
    broker.publish(timer_payload())


async def drive(name: str, d: RelayDriver, action: str, ch: int, retries: int = 2):
    d.busy = True
    try:
        if action == "on":
            await d.write_coil(ch, True, retries=retries)
        elif action == "off":
            await d.write_coil(ch, False, retries=retries)
        else:
            await d.toggle_coil(ch)
    finally:
        d.busy = False


def publish_ui(name: str, ch: int, state: bool):
    now = time.time()
    track_channel_time(name, ch, state, now)
    broker.publish({"ts": now, "relay": name, "channel": ch + 1, "state": state})
    broadcast_timers()


async def current_status() -> dict:
    async def one(name: str, d: RelayDriver):
        if d.online is False:
            return name, "unreachable"
        try:
            st = await d.read_coils(2, retries=1)
            for ch, val in enumerate(st):
                track_channel_time(name, ch, val)
            return name, st
        except Exception:
            return name, "unreachable"

    pairs = await asyncio.gather(*(one(n, d) for n, d in drivers.items()))
    return dict(pairs)


# --- ступенчатое массовое включение ---

staged_running = False
staged_task: asyncio.Task | None = None


async def staged_on(pairs: list[tuple[str, int]], label: str):
    global staged_running
    broker.publish({"type": "staged", "running": True, "label": label})
    try:
        active_pairs = [
            (n, ch) for n, ch in pairs
            if n in drivers and drivers[n].online is not False
        ]
        for i, (n, ch) in enumerate(active_pairs):
            d = drivers[n]
            if d.online is False:
                continue
            try:
                await drive(n, d, "on", ch, retries=1)
                publish_ui(n, ch, True)
                log.info("Ступень %s/%s (%s): %s канал %s ВКЛ",
                         i + 1, len(active_pairs), label, n, ch + 1)
                if i < len(active_pairs) - 1:
                    await asyncio.sleep(settings.switch_delay)
            except Exception as e:
                log.warning("Ступень %s (%s) — сбой связи: %r", n, label, e)
                broker.publish({"type": "unreachable", "relay": n})
    except asyncio.CancelledError:
        log.info("Ступенчатое включение (%s) отменено выключением", label)
        raise
    finally:
        staged_running = False
        broker.publish({"type": "staged", "running": False})


def cancel_staged():
    global staged_task, staged_running
    if staged_task is not None and not staged_task.done():
        staged_task.cancel()
    staged_task = None
    staged_running = False


async def start_staged(pairs: list[tuple[str, int]], label: str):
    global staged_task, staged_running
    if staged_running:
        raise HTTPException(409, "Массовое включение уже идёт, дождитесь завершения")

    skipped = sorted({n for n, _ in pairs if n in drivers and drivers[n].online is False})
    active_pairs = [(n, ch) for n, ch in pairs if n in drivers and drivers[n].online is not False]

    if not active_pairs:
        return {"ok": True, "action": "on", "staged": True, "count": 0, "skipped": skipped}

    staged_running = True
    staged_task = asyncio.create_task(staged_on(active_pairs, label))
    app.state.tasks.append(staged_task)
    return {
        "ok": True, "action": "on", "staged": True,
        "count": len(active_pairs),
        "delay": settings.switch_delay,
        "approx_sec": round(len(active_pairs) * settings.switch_delay, 1),
        "skipped": skipped,
    }


async def run_action(action: str, pairs: list[tuple[str, int]], label: str):
    if action == "on":
        resp = await start_staged(pairs, label)
        resp["label"] = label
        return resp

    cancel_staged()
    skipped = {n for n, _ in pairs if n in drivers and drivers[n].online is False}
    active = [(n, ch) for n, ch in pairs if n in drivers and drivers[n].online is not False]

    jobs = [drive(n, drivers[n], action, ch, retries=1) for n, ch in active]
    results = await asyncio.gather(*jobs, return_exceptions=True)

    for (n, ch), res in zip(active, results):
        if isinstance(res, Exception):
            skipped.add(n)
            broker.publish({"type": "unreachable", "relay": n})
        else:
            publish_ui(n, ch, False)

    return {
        "ok": True,
        "action": action,
        "label": label,
        "skipped": sorted(skipped),
    }


# --- фоновые задачи: очистка БД и таймер автоотключения ---

async def periodic_cleanup():
    while True:
        await asyncio.sleep(86400)
        store.cleanup(keep_days=90)


async def auto_off_watchdog():
    """Контролирует максимальное время непрерывной работы каналов."""
    while True:
        await asyncio.sleep(2)
        limit_min = settings.max_on_minutes
        if not limit_min or limit_min <= 0:
            continue
        limit_sec = limit_min * 60
        now = time.time()
        expired = [
            (n, ch) for (n, ch), started in list(channel_on_since.items())
            if now - started >= limit_sec and n in drivers
        ]
        for n, ch in expired:
            d = drivers.get(n)
            if not d or d.online is False:
                channel_on_since.pop((n, ch), None)
                broadcast_timers()
                continue
            try:
                await drive(n, d, "off", ch, retries=1)
                publish_ui(n, ch, False)
                msg = f"Автоотключение: {n} канал {ch + 1} (превышен лимит {limit_min} мин)"
                store.add_sys_event(now, n, "auto_off", msg)
                broker.publish({"type": "notice", "text": msg})
                log.info(msg)
            except Exception as e:
                log.warning("Не удалось выполнить автоотключение %s к.%s: %r", n, ch + 1, e)


def _start_poller():
    global poller_task
    if poller_task is not None:
        poller_task.cancel()
    poller_task = asyncio.create_task(
        make_poller(drivers, store, broker, settings.poll_period, on_state_cb=track_channel_time)()
    )
    app.state.tasks.append(poller_task)


@app.on_event("startup")
async def startup():
    app.state.tasks = []
    _start_poller()
    app.state.tasks.append(asyncio.create_task(periodic_cleanup()))
    app.state.tasks.append(asyncio.create_task(auto_off_watchdog()))


# --- устройства и группы ---

@app.get("/devices")
async def devices_list():
    return [
        {"name": n, "host": c["host"], "port": c["port"],
         "unit": c["unit"], "groups": c["groups"]}
        for n, c in settings.relays.items()
    ]


@app.get("/groups")
async def list_groups():
    return {g: [n for n, _ in members] for g, members in group_channels.items()}


# --- отчёты и системный журнал ---

@app.get("/relays/export/csv")
async def export_csv(hours: float = 24, relay: str | None = None):
    if not 0.1 <= hours <= 24 * 90:
        raise HTTPException(400, "hours: 0.1..2160")
    intervals = store.intervals(time.time() - hours * 3600, relay=relay or None)
    filename = f"relays_{relay or 'all'}_{hours:g}h.csv"
    return StreamingResponse(
        iter([reports.csv_bytes(intervals)]),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


@app.get("/relays/chart.png")
async def chart(hours: float = 24, relay: str | None = None):
    if not 0.1 <= hours <= 24 * 90:
        raise HTTPException(400, "hours: 0.1..2160")
    intervals = store.intervals(time.time() - hours * 3600, relay=relay or None)
    title = f"Работа реле ({relay or 'все'}) за {hours:g} ч"
    png = reports.chart_png(intervals, title=title, hours=hours)
    return Response(content=png, media_type="image/png")


@app.get("/relays/summary")
async def summary(hours: float = 24):
    if not 0.1 <= hours <= 24 * 90:
        raise HTTPException(400, "hours: 0.1..2160")
    return store.summary(time.time() - hours * 3600)


@app.get("/relays/history")
async def history(limit: int = 100):
    if not 1 <= limit <= 1000:
        raise HTTPException(400, "limit: 1..1000")
    return store.recent(limit)


@app.get("/relays/link_summary")
async def link_summary(hours: float = 24):
    if not 0.1 <= hours <= 24 * 90:
        raise HTTPException(400, "hours: 0.1..2160")
    online_map = {n: d.online for n, d in drivers.items()}
    return store.link_summary(time.time() - hours * 3600, list(drivers.keys()), online_map)


@app.get("/relays/sys_history")
async def sys_history(limit: int = 100):
    if not 1 <= limit <= 1000:
        raise HTTPException(400, "limit: 1..1000")
    return store.recent_sys(limit)


# --- горячая перенастройка ---

async def apply_config():
    cancel_staged()
    settings.reload()

    for name in [n for n in drivers if n not in settings.relays]:
        d = drivers.pop(name)
        asyncio.create_task(d.close())
        for k in [k for k in channel_on_since if k[0] == name]:
            channel_on_since.pop(k, None)

    rebuilt_drivers: dict[str, RelayDriver] = {}
    for name, cfg in settings.relays.items():
        cur = drivers.get(name)
        if cur is None or (cur.host, cur.port, cur.unit) != (cfg["host"], cfg["port"], cfg["unit"]):
            if cur is not None:
                asyncio.create_task(cur.close())
            rebuilt_drivers[name] = RelayDriver(cfg["host"], cfg["port"], cfg["unit"], settings.timeout)
        else:
            cur.timeout = settings.timeout
            rebuilt_drivers[name] = cur

    drivers.clear()
    drivers.update(rebuilt_drivers)

    gc: dict[str, list[tuple[str, int]]] = {}
    for name, cfg in settings.relays.items():
        for idx, g in enumerate(cfg.get("groups", [])):
            gc.setdefault(g, []).append((name, idx))
    group_channels.clear()
    group_channels.update(gc)

    _start_poller()
    broadcast_timers()
    log.info("Конфигурация применена: %s реле, опросчик перезапущен", len(drivers))


admin.setup(apply_config)
app.include_router(admin.router)


# --- статусы и массовые действия ---

@app.get("/relays")
async def relays_status():
    return await current_status()


@app.post("/relays/all/{action}")
async def all_action(action: str):
    if action not in MASS_ACTIONS:
        raise HTTPException(404, f"Действие {action!r}: доступны {MASS_ACTIONS}")
    pairs = [(n, ch) for n in drivers for ch in (0, 1)]
    return await run_action(action, pairs, "все реле")


@app.post("/relays/groups/{group}/{action}")
async def group_action(group: str, action: str):
    if group not in group_channels:
        raise HTTPException(404, f"Неизвестная группа: {group}. Доступны: {list(group_channels)}")
    if action not in MASS_ACTIONS:
        raise HTTPException(404, f"Действие {action!r}: доступны {MASS_ACTIONS}")
    return await run_action(action, list(group_channels[group]), f"группа {group}")


# --- одиночные действия ---

@app.post("/relays/{name}/{action}")
async def relay_action(name: str, action: str, channel: int = 1):
    if name not in drivers:
        raise HTTPException(404, f"Неизвестное реле: {name}")
    if action not in ACTIONS:
        raise HTTPException(404, f"Действие {action!r}: доступны {ACTIONS}")
    if channel not in (1, 2):
        raise HTTPException(400, "channel: 1 или 2")
    try:
        await drive(name, drivers[name], action, channel - 1)
    except Exception as e:
        raise HTTPException(503, f"Реле {name}: {e!r}")
    if action in ("on", "off"):
        publish_ui(name, channel - 1, action == "on")
    return {"ok": True, "relay": name, "channel": channel, "action": action}


# --- WebSocket ---

@app.websocket("/ws")
async def ws(sock: WebSocket):
    await sock.accept()
    q = broker.subscribe()
    try:
        await sock.send_json({"type": "snapshot", "relays": await current_status()})
        await sock.send_json(timer_payload())
        await sock.send_json({"type": "staged", "running": staged_running})
        while True:
            ev = await q.get()
            if ev.get("type") in ("unreachable", "staged", "notice", "timers"):
                await sock.send_json(ev)
            else:
                await sock.send_json({"type": "state", "relay": ev["relay"],
                                      "channel": ev["channel"], "state": ev["state"],
                                      "ts": ev["ts"]})
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        broker.unsubscribe(q)


# --- инструкция из README.md и статика ---

BASE_DIR = Path(__file__).resolve().parent.parent
WEB_DIR = Path(__file__).parent / "web"


@app.get("/readme")
async def get_readme():
    readme_file = BASE_DIR / "README.md"
    if not readme_file.exists():
        raise HTTPException(404, "Файл README.md не найден")
    return {"content": readme_file.read_text(encoding="utf-8")}


@app.get("/settings.html", dependencies=[Depends(admin.check_auth)])
async def settings_page():
    return FileResponse(WEB_DIR / "settings.html")


app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="web")
