import asyncio
import logging
from collections.abc import AsyncIterator
from time import monotonic

from bleak import BleakScanner
from bleak.backends.device import BLEDevice
from bleak.backends.scanner import AdvertisementData

from .models import DiscoveredHub, HubAdvertisement, HubKind
from .protocols import LWP_SERVICE, UART_SERVICE, WEDO_IO_SERVICE, WEDO_SERVICE

_LOG = logging.getLogger(__name__)
_WEDO_BUTTON_SERVICES = {WEDO_SERVICE, "1523", "00001523-0000-1000-8000-00805f9b34fb"}


def classify(name: str, services: set[str], manufacturer_ids: set[int],
             service_data: set[str]) -> HubKind | None:
    name = name.lower().strip()
    if name.startswith(("tudao_master", "nordic_tudao")):
        return HubKind.MAKERZOID
    if UART_SERVICE in services:
        if any(part in name for part in ("tenka", "circuit cube", "circuitcube")):
            return HubKind.CIRCUIT_CUBE
        return HubKind.POSSIBLE_CIRCUIT_CUBE
    if (services & {WEDO_SERVICE, WEDO_IO_SERVICE, LWP_SERVICE}
            or bool(_WEDO_BUTTON_SERVICES & service_data)
            or 0x0397 in manufacturer_ids
            or any(part in name for part in ("lpf2", "wedo", "smart hub"))):
        return HubKind.LEGO
    return None


async def discover(timeout: float = 10.0) -> list[DiscoveredHub]:
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    results = await BleakScanner.discover(timeout=timeout, return_adv=True)
    hubs = []
    for device, advertisement in results.values():
        name = advertisement.local_name or device.name or ""
        kind = classify(
            name, {u.lower() for u in advertisement.service_uuids},
            set(advertisement.manufacturer_data),
            {u.lower() for u in advertisement.service_data},
        )
        if kind is not None:
            hubs.append(DiscoveredHub(device.address, name or "Unnamed hub", kind,
                                      advertisement.rssi, device))
    return hubs


class HubScanner:
    """Continuously receive hub advertisements without connecting."""

    def __init__(self) -> None:
        self._scanner = BleakScanner(detection_callback=self._advertisement)
        self._events: asyncio.Queue[HubAdvertisement | None] = asyncio.Queue(maxsize=1024)
        self._states: dict[str, bool] = {}
        self._boost: set[str] = set()
        self._hubs: dict[str, DiscoveredHub] = {}
        self._timers: dict[str, asyncio.TimerHandle] = {}
        self._active = False

    async def __aenter__(self) -> "HubScanner":
        await self.start()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.stop()

    async def start(self) -> None:
        if self._active:
            raise RuntimeError("Scanner is already running")
        self._events = asyncio.Queue(maxsize=1024)
        self._states.clear()
        self._boost.clear()
        self._hubs.clear()
        self._active = True
        try:
            await self._scanner.start()
        except BaseException:
            self._active = False
            raise

    async def stop(self) -> None:
        if not self._active:
            return
        self._active = False
        for timer in self._timers.values():
            timer.cancel()
        self._timers.clear()
        try:
            await self._scanner.stop()
        finally:
            self._emit(None)

    def _emit(self, event: HubAdvertisement | None) -> None:
        if self._events.full():
            self._events.get_nowait()
            _LOG.warning("Advertisement queue full; dropping the oldest event")
        self._events.put_nowait(event)

    def _advertisement(self, device: BLEDevice, advertisement: AdvertisementData) -> None:
        if not self._active:
            return
        name = advertisement.local_name or device.name or ""
        service_data = {key.lower(): value for key, value in advertisement.service_data.items()}
        kind = classify(name, {u.lower() for u in advertisement.service_uuids},
                        set(advertisement.manufacturer_data), set(service_data))
        previous = self._hubs.get(device.address)
        if kind is None and previous is None:
            return
        if kind is None:
            assert previous is not None
            kind = previous.kind
        if not name and previous is not None:
            name = previous.name
        hub = DiscoveredHub(device.address, name or "Unnamed hub", kind,
                            advertisement.rssi, device)
        self._hubs[device.address] = hub
        wedo = next((service_data[key] for key in _WEDO_BUTTON_SERVICES if key in service_data), None)
        data = wedo if wedo is not None else advertisement.manufacturer_data.get(0x0397)
        boost = wedo is None and data is not None and len(data) >= 2 and data[1] == 0x40
        pressed = None
        if data and (data[0] in (0, 1) or (boost and data[0] == 2)):
            pressed = data[0] != 0
            self._states[device.address] = pressed
        if boost:
            self._boost.add(device.address)
        if device.address in self._boost:
            timer = self._timers.pop(device.address, None)
            if timer:
                timer.cancel()
            if self._states.get(device.address, False):
                self._timers[device.address] = asyncio.get_running_loop().call_later(
                    2.0, self._release_boost, hub)
        self._emit(HubAdvertisement(hub, pressed, monotonic()))

    def _release_boost(self, hub: DiscoveredHub) -> None:
        self._timers.pop(hub.address, None)
        if self._active and self._states.get(hub.address):
            self._states[hub.address] = False
            self._emit(HubAdvertisement(hub, False, monotonic(), synthetic=True))

    async def advertisements(self) -> AsyncIterator[HubAdvertisement]:
        """Yield every matching advertisement and inferred BOOST release."""
        if not self._active:
            raise RuntimeError("Scanner is not running")
        while True:
            event = await self._events.get()
            if event is None:
                return
            yield event
