import json
import logging
import os
import re

from .devices import DEVICES, DEVICE_DEFAULTS

log = logging.getLogger("config")

# Файл конфигурации. Держите его на томе — тогда настройки переживают пересборку.
CONFIG_PATH = os.getenv("RELAY_CONFIG", "data/config.json")
DEFAULT_GROUPS = ["GROZA", "PEROED"]


def _natural_key(name: str):
    """Ключ для естественной сортировки: relay-2 будет перед relay-10."""
    return [int(part) if part.isdigit() else part.lower()
            for part in re.split(r"(\d+)", name)]


def _from_devices() -> dict:
    items = sorted(DEVICES, key=lambda d: _natural_key(d["name"]))
    return {
        d["name"]: {
            "host": d["host"],
            "port": d.get("port", DEVICE_DEFAULTS["port"]),
            "unit": d.get("unit", DEVICE_DEFAULTS["unit"]),
            "groups": list(d.get("groups", DEFAULT_GROUPS)),
        }
        for d in items
    }


class Settings:
    def __init__(self):
        self.relays: dict = {}
        self.timeout = float(os.getenv("RELAY_TIMEOUT", "0.8"))
        self.poll_period = float(os.getenv("RELAY_POLL_PERIOD", "2"))
        self.switch_delay = float(os.getenv("RELAY_SWITCH_DELAY", "0.5"))
        self.max_on_minutes = int(os.getenv("RELAY_MAX_ON_MINUTES", "0"))
        self.db_path = os.getenv("RELAY_DB", "events.db")
        self.load()

    def load(self):
        if not os.path.exists(CONFIG_PATH):
            # Первый запуск: переносим список из devices.py в config.json.
            self.relays = _from_devices()
            self.save()
            log.info("Настройки перенесены из devices.py в %s", CONFIG_PATH)
            return
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                data = json.load(f)
        except Exception as e:
            log.error("Не удалось прочитать %s (%r) — работаю от devices.py", CONFIG_PATH, e)
            self.relays = _from_devices()
            return

        valid_relays = [
            r for r in data.get("relays", [])
            if r.get("name") and r.get("host")
        ]
        valid_relays.sort(key=lambda r: _natural_key(r["name"]))

        self.relays = {
            r["name"]: {
                "host": r["host"],
                "port": int(r.get("port", DEVICE_DEFAULTS["port"])),
                "unit": int(r.get("unit", DEVICE_DEFAULTS["unit"])),
                "groups": list(r.get("groups") or DEFAULT_GROUPS),
            }
            for r in valid_relays
        }
        s = data.get("settings", {})
        try:
            self.switch_delay = float(s.get("switch_delay", self.switch_delay))
            self.poll_period = float(s.get("poll_period", self.poll_period))
            self.timeout = float(s.get("timeout", self.timeout))
            self.max_on_minutes = int(s.get("max_on_minutes", self.max_on_minutes))
        except (TypeError, ValueError):
            pass

    def save(self):
        sorted_items = sorted(self.relays.items(), key=lambda item: _natural_key(item[0]))
        self.relays = dict(sorted_items)
        data = {
            "relays": [
                {"name": n, "host": c["host"], "port": c["port"],
                 "unit": c["unit"], "groups": c["groups"]}
                for n, c in self.relays.items()
            ],
            "settings": {
                "switch_delay": self.switch_delay,
                "poll_period": self.poll_period,
                "timeout": self.timeout,
                "max_on_minutes": self.max_on_minutes,
            },
        }
        os.makedirs(os.path.dirname(CONFIG_PATH) or ".", exist_ok=True)
        tmp = CONFIG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, CONFIG_PATH)  # атомарная запись — файл не побоится сбоя

    def reload(self) -> "Settings":
        self.load()
        return self


settings = Settings()
