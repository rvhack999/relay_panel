"""Драйвер 2-канального реле Modbus RTU over TCP (порт 5000, адрес 0xFF)."""
import asyncio
import logging

log = logging.getLogger("modbus")


def crc16(data: bytes) -> bytes:
    """Modbus CRC16, младший байт вперёд."""
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
    return bytes([crc & 0xFF, crc >> 8])


def build_frame(addr: int, func: int, payload: bytes = b"") -> bytes:
    pkt = bytes([addr, func]) + payload
    return pkt + crc16(pkt)


class RelayDriver:
    """Держит одно TCP-соединение, переподключается при обрыве.
    Все обмены сериализуются через asyncio.Lock — модуль не любит параллельные запросы."""

    def __init__(self, host: str, port: int, unit: int, timeout: float):
        self.host, self.port, self.unit, self.timeout = host, port, unit, timeout
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._lock = asyncio.Lock()
        self.busy = False  # команда в полёте — опросчик уступает это реле
        self.online: bool | None = None  # None = ещё не опрашивалось, True/False = статус

    async def _connect(self):
        log.info("Подключение к %s:%s", self.host, self.port)
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port), timeout=self.timeout
        )

    async def close(self):
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        self._reader = self._writer = None

    async def transact(self, frame: bytes, resp_len: int | None = None,
                       resp_timeout: float = 1.0, retries: int = 2) -> bytes:
        async with self._lock:
            for attempt in range(retries):
                try:
                    if self._writer is None or self._writer.is_closing():
                        await self._connect()
                    self._writer.write(frame)
                    await self._writer.drain()
                    if resp_len:
                        resp = await asyncio.wait_for(
                            self._reader.readexactly(resp_len), timeout=resp_timeout)
                    else:
                        resp = await asyncio.wait_for(
                            self._reader.read(256), timeout=resp_timeout)
                    self.online = True
                    return resp
                except Exception as e:
                    log.warning("Ошибка обмена с %s (попытка %s/%s): %r",
                                self.host, attempt + 1, retries, e)
                    await self.close()
                    if attempt < retries - 1:
                        await asyncio.sleep(0.05)
            self.online = False
            raise ConnectionError(f"Модуль {self.host} не отвечает")

    async def write_coil(self, channel: int, on: bool, retries: int = 2):
        value = 0xFF00 if on else 0x0000
        resp = await self.transact(
            build_frame(self.unit, 0x05,
                        channel.to_bytes(2, "big") + value.to_bytes(2, "big")),
            resp_len=8, resp_timeout=0.8, retries=retries,
        )
        self._check(resp)

    async def write_all(self, on: bool):
        value = 0xFF if on else 0x00
        resp = await self.transact(
            build_frame(self.unit, 0x0F,
                        (0).to_bytes(2, "big") + (32).to_bytes(2, "big")
                        + bytes([1, value])),
            resp_len=8, resp_timeout=0.8,
        )
        self._check(resp)

    async def toggle_coil(self, channel: int):
        states = await self.read_coils(2)
        await self.write_coil(channel, not states[channel])

    async def set_channels(self, channels: list[bool]):
        """Задать состояние каналов одной командой (маска)."""
        mask = sum((1 << i) for i, on in enumerate(channels) if on)
        resp = await self.transact(
            build_frame(self.unit, 0x0F,
                        (0).to_bytes(2, "big") + (32).to_bytes(2, "big")
                        + bytes([1, mask])),
            resp_len=8, resp_timeout=0.8,
        )
        self._check(resp)

    async def read_coils(self, count: int = 2, retries: int = 1) -> list[bool]:
        resp = await self.transact(
            build_frame(self.unit, 0x01,
                        (0).to_bytes(2, "big") + (32).to_bytes(2, "big")),
            resp_len=9, resp_timeout=0.8, retries=retries,
        )
        self._check(resp)
        raw = int.from_bytes(resp[3:7], "big")
        return [bool(raw >> i & 1) for i in range(count)]

    @staticmethod
    def _check(resp: bytes):
        if len(resp) >= 2 and resp[1] & 0x80:
            raise RuntimeError(f"Modbus exception: код {resp[2] if len(resp) > 2 else '?'}")
