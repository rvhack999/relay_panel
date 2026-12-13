"""Админ-API: управление реле и настройками со страницы «Настройки».

Каждое изменение сразу применяется к работающему серверу (apply_config
из main.py) и сохраняется в data/config.json. Перезапуск не нужен.
"""
import os
import re
import secrets

from fastapi import APIRouter, Depends, HTTPException
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field

from .config import DEFAULT_GROUPS, settings

security = HTTPBasic()

ADMIN_USER = os.getenv("ADMIN_USER", "admin")
ADMIN_PASS = os.getenv("ADMIN_PASS", "admin")


def check_auth(creds: HTTPBasicCredentials = Depends(security)):
    ok_user = secrets.compare_digest(creds.username.encode("utf-8"), ADMIN_USER.encode("utf-8"))
    ok_pass = secrets.compare_digest(creds.password.encode("utf-8"), ADMIN_PASS.encode("utf-8"))
    if not (ok_user and ok_pass):
        raise HTTPException(
            status_code=401,
            detail="Неверный логин или пароль",
            headers={"WWW-Authenticate": "Basic"},
        )


router = APIRouter(prefix="/api", dependencies=[Depends(check_auth)])

NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
GROUP_RE = re.compile(r"^[А-Яа-яЁёA-Za-z0-9_ -]{1,32}$")

_apply = None  # сюда main.py передаёт свою apply_config


def setup(apply_fn):
    global _apply
    _apply = apply_fn


async def _apply_now():
    if _apply is None:
        raise HTTPException(500, "Админ-модуль не инициализирован")
    await _apply()


class RelayIn(BaseModel):
    name: str
    host: str
    port: int = 5000
    unit: int = 255
    groups: list[str] = Field(default_factory=lambda: list(DEFAULT_GROUPS))


class SettingsIn(BaseModel):
    switch_delay: float | None = Field(None, ge=0.1, le=30)
    poll_period: float | None = Field(None, ge=0.5, le=60)
    timeout: float | None = Field(None, ge=0.5, le=30)
    max_on_minutes: int | None = Field(None, ge=0, le=10080)


def _check_relay(r: RelayIn) -> list[str]:
    if not NAME_RE.fullmatch(r.name):
        raise HTTPException(400, "Имя: латиница, цифры, дефис или _, до 32 символов")
    if not r.host.strip():
        raise HTTPException(400, "Укажите IP или имя хоста реле")
    if not 1 <= r.port <= 65535:
        raise HTTPException(400, "Порт: 1–65535")
    if not 1 <= r.unit <= 255:
        raise HTTPException(400, "Modbus-адрес (unit): 1–255")
    groups: list[str] = []
    for g in r.groups:
        g = g.strip()
        if not g:
            continue
        if not GROUP_RE.fullmatch(g):
            raise HTTPException(400, f"Некорректное имя группы: {g!r}")
        if g not in groups:
            groups.append(g)
    if not groups:
        raise HTTPException(400, "Укажите хотя бы одну группу (она станет каналом 1)")
    return groups[:2]  # у реле два канала — больше двух групп не бывает


@router.get("/config")
async def get_config():
    return {
        "relays": [dict(name=n, **c) for n, c in settings.relays.items()],
        "switch_delay": settings.switch_delay,
        "poll_period": settings.poll_period,
        "timeout": settings.timeout,
        "max_on_minutes": settings.max_on_minutes,
    }


@router.post("/relays")
async def add_relay(r: RelayIn):
    groups = _check_relay(r)
    if r.name in settings.relays:
        raise HTTPException(409, f"Реле с именем {r.name!r} уже есть")
    if any(c["host"] == r.host for c in settings.relays.values()):
        raise HTTPException(409, f"Реле с адресом {r.host} уже зарегистрировано")
    settings.relays[r.name] = {
        "host": r.host, "port": r.port, "unit": r.unit, "groups": groups,
    }
    settings.save()
    await _apply_now()
    return {"ok": True, "name": r.name}


@router.put("/relays/{name}")
async def edit_relay(name: str, r: RelayIn):
    if name not in settings.relays:
        raise HTTPException(404, f"Реле {name!r} не найдено")
    groups = _check_relay(r)
    if r.name != name and r.name in settings.relays:
        raise HTTPException(409, f"Имя {r.name!r} уже занято")
    if any(c["host"] == r.host for n, c in settings.relays.items() if n != name):
        raise HTTPException(409, f"Адрес {r.host} уже занят другим реле")
    new_cfg = {"host": r.host, "port": r.port, "unit": r.unit, "groups": groups}
    rebuilt = {}
    for k, v in settings.relays.items():
        rebuilt[r.name if k == name else k] = new_cfg if k == name else v
    settings.relays = rebuilt
    settings.save()
    await _apply_now()
    return {"ok": True}


@router.delete("/relays/{name}")
async def del_relay(name: str):
    if name not in settings.relays:
        raise HTTPException(404, f"Реле {name!r} не найдено")
    if len(settings.relays) == 1:
        raise HTTPException(400, "Нельзя удалить последнее реле")
    del settings.relays[name]
    settings.save()
    await _apply_now()
    return {"ok": True}


@router.post("/settings")
async def set_settings(s: SettingsIn):
    if s.switch_delay is not None:
        settings.switch_delay = s.switch_delay
    if s.poll_period is not None:
        settings.poll_period = s.poll_period
    if s.timeout is not None:
        settings.timeout = s.timeout
    if s.max_on_minutes is not None:
        settings.max_on_minutes = s.max_on_minutes
    settings.save()
    await _apply_now()
    return {
        "ok": True,
        "switch_delay": settings.switch_delay,
        "poll_period": settings.poll_period,
        "timeout": settings.timeout,
        "max_on_minutes": settings.max_on_minutes,
    }
