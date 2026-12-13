#!/usr/bin/env python3
"""Регистрация реле и генерация реестра devices.py.

Команды:
  python3 provision.py leases            — показать новые устройства в сети
  python3 provision.py enroll            — зарегистрировать новые WIZnet-платы:
                                           имя relay-NN, IP, резервация в dnsmasq
  python3 provision.py enroll --all      — то же, но брать ЛЮБЫЕ новые MAC
                                           (если у платы нестандартный префикс)
  python3 provision.py devices           — сгенерировать devices.py из relays.csv

Файлы:
  relays.csv — журнал регистрации (mac, name, ip, modbus, groups)
  relays.dnsmasq — сгенерированные резервации, подключается в dnsmasq.conf
"""
import csv
import os
import sys

CSV_PATH = os.getenv("RELAYS_CSV", "relays.csv")
LEASES_PATH = os.getenv("LEASES", "/var/lib/misc/dnsmasq.leases")
DNSMASQ_OUT = os.getenv("DNSMASQ_OUT", "relays.dnsmasq")
DNSMASQ_CONF = os.getenv("DNSMASQ_CONF", "/etc/dnsmasq.d/relays.conf")
IP_START = os.getenv("IP_START", "192.168.50.101")
# MAC-префикс плат на W5500 (WIZnet). Если у ваших плат другой — enroll --all.
WIZNET_PREFIX = "00:08:DC"

CSV_FIELDS = ["mac", "name", "ip", "modbus", "groups"]
DEFAULT_GROUPS = "GROZA;PEROED"


def load_csv() -> list[dict]:
    if not os.path.exists(CSV_PATH):
        return []
    with open(CSV_PATH, newline="") as f:
        return [r for r in csv.DictReader(f) if r.get("mac")]


def save_csv(rows: list[dict]):
    with open(CSV_PATH, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        w.writerows(rows)


def parse_leases() -> list[dict]:
    """Аренды dnsmasq: 'ts mac ip hostname clientid'."""
    out = []
    try:
        with open(LEASES_PATH) as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 3:
                    out.append({"mac": parts[1].lower(), "ip": parts[2],
                                "host": parts[3] if len(parts) > 3 else "*"})
    except FileNotFoundError:
        sys.exit(f"Не найден файл аренд: {LEASES_PATH}\n"
                 "Переопределите: LEASES=/путь/к/dnsmasq.leases python3 provision.py ...")
    return out


def next_ip(used: set[str]) -> str:
    base, start = IP_START.rsplit(".", 1)
    n = int(start)
    while f"{base}.{n}" in used:
        n += 1
    return f"{base}.{n}"


def cmd_leases():
    known = {r["mac"].lower() for r in load_csv()}
    new = [l for l in parse_leases() if l["mac"] not in known]
    if not new:
        print("Новых устройств нет.")
        return
    print("Новые устройства в сети:")
    for l in new:
        tag = "  (WIZnet — реле)" if l["mac"].startswith(WIZNET_PREFIX.lower()) else ""
        print(f"  {l['mac']}  {l['ip']:15s} {l['host']}{tag}")


def cmd_enroll(only_wiznet: bool = True):
    rows = load_csv()
    known = {r["mac"].lower() for r in rows}
    new = [l for l in parse_leases()
           if l["mac"] not in known
           and (l["mac"].startswith(WIZNET_PREFIX.lower()) or not only_wiznet)]
    if not new:
        print("Новых плат (WIZnet) не найдено. Для других MAC: enroll --all")
        return

    used_ips = {r["ip"] for r in rows}
    max_num = 0
    for r in rows:
        try:
            max_num = max(max_num, int(r["name"].replace("relay-", "")))
        except ValueError:
            pass

    for l in new:
        max_num += 1
        ip = next_ip(used_ips)
        used_ips.add(ip)
        rows.append({"mac": l["mac"], "name": f"relay-{max_num:02d}",
                     "ip": ip, "modbus": "255", "groups": DEFAULT_GROUPS})
        print(f"Зарегистрировано: {l['mac']} -> relay-{max_num:02d} ({ip})")

    save_csv(rows)
    write_dnsmasq(rows)

    print()
    print("Дальше руками:")
    if os.path.exists(DNSMASQ_CONF):
        print(f"  1) перезапустите dnsmasq:  systemctl restart dnsmasq")
    else:
        print(f"  1) добавьте в /etc/dnsmasq.conf строку:  conf-dir=/etc/dnsmasq.d")
        print(f"     скопируйте {DNSMASQ_OUT} -> {DNSMASQ_CONF}")
        print(f"  2) systemctl restart dnsmasq")
    print("  3) перезагрузите зарегистрированные платы (достаньте и вставьте патч-корд),")
    print("     чтобы они получили закреплённые IP")
    print("  4) наклейте на каждую плату ярлык с именем relay-NN")


def write_dnsmasq(rows: list[dict]):
    with open(DNSMASQ_OUT, "w") as f:
        f.write("# Резервации реле — генерируется provision.py, не правьте руками\n")
        f.write("dhcp-range=192.168.50.100,192.168.50.200,12h\n\n")
        for r in rows:
            f.write(f"dhcp-host={r['mac']},{r['ip']}  # {r['name']}\n")
    print(f"Резервации записаны: {DNSMASQ_OUT}")


def cmd_devices():
    rows = load_csv()
    if not rows:
        sys.exit("relays.csv пуст — сначала enroll.")
    backup = "devices.py.bak"
    if os.path.exists("devices.py"):
        os.replace("devices.py", backup)
        print(f"Старый реестр сохранён как {backup}")
    with open("devices.py", "w") as f:
        f.write('"""Реестр устройств панели — СГЕНЕРИРОВАНО provision.py.\n\n'
                'Ручные правки будут потеряны при следующем запуске provision.py devices.\n'
                'Правьте relays.csv и перегенерируйте.\n"""\n\n')
        f.write("DEVICE_DEFAULTS = {\"port\": 5000, \"unit\": 255}\n\n")
        f.write("DEVICES = [\n")
        for r in rows:
            groups = r.get("groups") or DEFAULT_GROUPS
            gl = ", ".join(f'"{g.strip()}"' for g in groups.split(";") if g.strip())
            f.write(f"    {{\"name\": \"{r['name']}\", \"host\": \"{r['ip']}\","
                    f" \"unit\": {r.get('modbus') or 255}, \"groups\": [{gl}]}},\n")
        f.write("]\n")
    print(f"Сгенерирован devices.py: {len(rows)} реле.")
    print("Дальше: docker compose up -d --build")


def main():
    args = sys.argv[1:]
    cmd = args[0] if args else ""
    if cmd == "leases":
        cmd_leases()
    elif cmd == "enroll":
        cmd_enroll(only_wiznet="--all" not in args)
    elif cmd == "devices":
        cmd_devices()
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
