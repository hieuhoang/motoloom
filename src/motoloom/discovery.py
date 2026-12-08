from bleak import BleakScanner

from .models import DiscoveredHub, HubKind
from .protocols import LWP_SERVICE, UART_SERVICE, WEDO_IO_SERVICE, WEDO_SERVICE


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
            or WEDO_SERVICE in service_data or "1523" in service_data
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
