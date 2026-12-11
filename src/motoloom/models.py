from dataclasses import dataclass
from enum import Enum, IntEnum
from time import monotonic


class HubKind(str, Enum):
    LEGO = "lego"
    CIRCUIT_CUBE = "circuit_cube"
    POSSIBLE_CIRCUIT_CUBE = "possible_circuit_cube"
    MAKERZOID = "makerzoid"


class MakerzoidLayout(str, Enum):
    SINGLE_INTERNAL = "single_internal"
    TWO_EXTERNAL = "two_external"
    TWO_INTERNAL_ONE_EXTERNAL = "two_internal_one_external"

    @property
    def motor_ports(self) -> tuple[str, ...]:
        return {
            self.SINGLE_INTERNAL: ("A",),
            self.TWO_EXTERNAL: ("A", "B"),
            self.TWO_INTERNAL_ONE_EXTERNAL: ("A", "B", "C"),
        }[self]


class RemoteButtonState(IntEnum):
    RELEASED = 0
    PLUS = 1
    MINUS = 2
    RED = 3


@dataclass(frozen=True)
class DiscoveredHub:
    address: str
    name: str
    kind: HubKind
    rssi: int
    device: object


@dataclass(frozen=True)
class HubAdvertisement:
    hub: DiscoveredHub
    button_pressed: bool | None
    timestamp: float
    synthetic: bool = False


@dataclass(frozen=True)
class SensorReading:
    port: str
    kind: str
    value: int | tuple[int, int]
    timestamp: float

    @classmethod
    def now(cls, port: str, kind: str, value: int | tuple[int, int]) -> "SensorReading":
        return cls(port, kind, value, monotonic())


class HubError(Exception):
    """A hub operation failed or its connection was lost."""


class StaleReadingError(HubError):
    """A sensor has not supplied a fresh reading within the requested age."""
