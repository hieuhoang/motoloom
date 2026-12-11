import argparse
import asyncio

from motoloom import DiscoveredHub, Hub, HubKind, MakerzoidLayout


def add_hub_options(parser: argparse.ArgumentParser, *, other: bool = False) -> None:
    prefix = "other-" if other else ""
    parser.add_argument(f"--{prefix}address", required=True, help="Bluetooth address from discover.py")
    parser.add_argument(
        f"--{prefix}makerzoid-layout",
        choices=[layout.value for layout in MakerzoidLayout],
        help="Required for Makerzoid hubs",
    )
    parser.add_argument(
        f"--{prefix}confirm-circuit-cube", action="store_true",
        help="Confirm an unidentified UART device is a Circuit Cube",
    )


def select_hub_settings(
    hubs: list[DiscoveredHub], args: argparse.Namespace, *, other: bool = False,
) -> tuple[DiscoveredHub, MakerzoidLayout | None, bool]:
    prefix = "other_" if other else ""
    address = getattr(args, prefix + "address")
    device = next((hub for hub in hubs if hub.address.lower() == address.lower()), None)
    if device is None:
        raise ValueError(f"No supported hub found at {address}; run discover.py")
    layout_name = getattr(args, prefix + "makerzoid_layout")
    confirmed = getattr(args, prefix + "confirm_circuit_cube")
    if layout_name and device.kind != HubKind.MAKERZOID:
        raise ValueError(f"{address} is not a Makerzoid hub")
    if confirmed and device.kind != HubKind.POSSIBLE_CIRCUIT_CUBE:
        raise ValueError(f"{address} is not an unidentified UART device")
    layout = MakerzoidLayout(layout_name) if layout_name else None
    return device, layout, confirmed


def select_hub(hubs: list[DiscoveredHub], args: argparse.Namespace, *, other: bool = False) -> Hub:
    device, layout, confirmed = select_hub_settings(hubs, args, other=other)
    return Hub(device, makerzoid_layout=layout, confirm_circuit_cube=confirmed)


async def wait_for_motor(hub: Hub, port: str) -> None:
    for _ in range(100):
        if not hub.connected:
            raise RuntimeError("Hub disconnected while waiting for motor attachment")
        if hub.peripherals.get(port) in ("motor", "motor_output"):
            return
        await asyncio.sleep(0.1)
    raise RuntimeError(f"No motor output detected or configured on port {port}")
