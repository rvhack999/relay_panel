"""Интервалы работы, CSV и PNG-график из журнала событий."""
import csv as _csv
import io
import time
from datetime import datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

PALETTE = ["#4f8cff", "#3ecf6f", "#ffb84f", "#e05a8f", "#8f6fff", "#4fd8d0"]

BG_CARD = "#1e293b"
BG_PLOT = "#0f172a"
TEXT_MAIN = "#e2e8f0"
TEXT_MUT = "#94a3b8"
GRID_LINE = "#334155"


def intervals_from_events(events: list[dict]) -> list[dict]:
    """Собирает интервалы включения из потока событий.
    Возвращает [{relay, channel, start, end}]; end = None — включено сейчас."""
    events = sorted(events, key=lambda e: e["ts"])
    open_iv: dict[tuple, float] = {}
    out: list[dict] = []
    for e in events:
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


def csv_bytes(intervals: list[dict]) -> bytes:
    buf = io.StringIO()
    w = _csv.writer(buf, delimiter=";", lineterminator="\r\n")
    w.writerow(["relay", "channel", "start", "end", "duration_sec"])
    for iv in intervals:
        start = datetime.fromtimestamp(iv["start"]).strftime("%Y-%m-%d %H:%M:%S")
        end = (datetime.fromtimestamp(iv["end"]).strftime("%Y-%m-%d %H:%M:%S")
               if iv["end"] is not None else "(вкл.)")
        dur = f"{iv['end'] - iv['start']:.1f}" if iv["end"] is not None else ""
        w.writerow([iv["relay"], iv["channel"] + 1, start, end, dur])
    return b"\xef\xbb\xbf" + buf.getvalue().encode("utf-8")


def chart_png(intervals: list[dict], title: str = "Работа реле", hours: float = 24) -> bytes:
    """Диаграмма Ганта в тёмной теме интерфейса: полосы включения по каналам."""
    if not intervals:
        fig, ax = plt.subplots(figsize=(8, 2.2), facecolor=BG_CARD)
        ax.set_facecolor(BG_CARD)
        ax.text(0.5, 0.5, "За выбранный период включений не зафиксировано",
                ha="center", va="center", fontsize=12, color=TEXT_MUT)
        ax.axis("off")
        buf = io.BytesIO()
        fig.savefig(buf, format="png", dpi=120, bbox_inches="tight", facecolor=BG_CARD)
        plt.close(fig)
        return buf.getvalue()

    rows = sorted({(iv["relay"], iv["channel"]) for iv in intervals})
    relays = sorted({r for r, _ in rows})
    colors = {r: PALETTE[i % len(PALETTE)] for i, r in enumerate(relays)}
    t0 = min(iv["start"] for iv in intervals)
    t1 = max((iv["end"] or time.time()) for iv in intervals)
    if t1 - t0 < 1:
        t1 = t0 + 1

    fig_h = max(2.2 + 0.55 * len(rows), 3)
    fig, ax = plt.subplots(figsize=(10, fig_h), facecolor=BG_CARD)
    ax.set_facecolor(BG_PLOT)

    for yi, (r, ch) in enumerate(rows):
        for iv in intervals:
            if (iv["relay"], iv["channel"]) != (r, ch):
                continue
            start = max(iv["start"], t0)
            end = iv["end"] or time.time()
            ax.barh(yi, datetime.fromtimestamp(end) - datetime.fromtimestamp(start),
                    left=datetime.fromtimestamp(start), height=0.55,
                    color=colors[r], edgecolor="none")

    ax.set_yticks(range(len(rows)))
    ax.set_yticklabels([f"{r} · канал {ch + 1}" for r, ch in rows], color=TEXT_MAIN)
    ax.invert_yaxis()
    ax.set_title(title, fontsize=12, color=TEXT_MAIN, pad=12)
    ax.set_ylabel("")

    fmt = "%d.%m %H:%M" if hours > 24 else "%H:%M"
    ax.xaxis.set_major_formatter(mdates.DateFormatter(fmt))
    ax.tick_params(axis="x", colors=TEXT_MUT)
    ax.tick_params(axis="y", colors=TEXT_MAIN)

    for spine in ax.spines.values():
        spine.set_color(GRID_LINE)

    ax.grid(True, axis="x", color=GRID_LINE, linestyle="--", alpha=0.6)
    ax.set_axisbelow(True)
    ax.set_xlim(datetime.fromtimestamp(t0), datetime.fromtimestamp(t1))
    fig.autofmt_xdate()

    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=120, bbox_inches="tight", facecolor=BG_CARD)
    plt.close(fig)
    return buf.getvalue()
