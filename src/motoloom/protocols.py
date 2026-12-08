"""Packet encoding and decoding based on Beyond Blocks' hub implementations."""

import math

WEDO_SERVICE = "00001523-1212-efde-1523-785feabcd123"
WEDO_IO_SERVICE = "00004f0e-1212-efde-1523-785feabcd123"
WEDO_PORTS = "00001527-1212-efde-1523-785feabcd123"
WEDO_INPUT = "00001563-1212-efde-1523-785feabcd123"
WEDO_OUTPUT = "00001565-1212-efde-1523-785feabcd123"
WEDO_VALUES = "00001560-1212-efde-1523-785feabcd123"
WEDO_BUTTON = "00001526-1212-efde-1523-785feabcd123"
WEDO_HIGH_CURRENT = "00001529-1212-efde-1523-785feabcd123"
BATTERY_LEVEL = "00002a19-0000-1000-8000-00805f9b34fb"
LWP_SERVICE = "00001623-1212-efde-1623-785feabcd123"
LWP_CHAR = "00001624-1212-efde-1623-785feabcd123"
UART_SERVICE = "6e400001-b5a3-f393-e0a9-e50e24dcca9e"
UART_WRITE = "6e400002-b5a3-f393-e0a9-e50e24dcca9e"
UART_NOTIFY = "6e400003-b5a3-f393-e0a9-e50e24dcca9e"


def signed(byte: int) -> int:
    return byte - 256 if byte >= 128 else byte


def lwp_port(port: str) -> int:
    if port == "hub_tilt":
        return 0x3A
    if port not in ("A", "B", "C", "D"):
        raise ValueError(f"Invalid LEGO port: {port}")
    return ord(port) - ord("A")


def lwp_motor(port: str, speed: int) -> bytes:
    return bytes((8, 0, 0x81, lwp_port(port), 0x10, 0x51, 0, speed & 0xFF))


def lwp_position_setup(port: str) -> bytes:
    return bytes((10, 0, 0x41, lwp_port(port), 2, 1, 0, 0, 0, 1))


def lwp_position_zero(port: str) -> bytes:
    return bytes((11, 0, 0x81, lwp_port(port), 0x11, 0x51, 2, 0, 0, 0, 0))


def lwp_position_goto(port: str, angle: int, speed: int, *, brake: bool) -> bytes:
    return (bytes((14, 0, 0x81, lwp_port(port), 0x11, 0x0D))
            + angle.to_bytes(4, "little", signed=True)
            + bytes((speed, speed, 127 if brake else 126, 0)))


def lwp_sensor_setup(port: str, kind: str) -> bytes:
    return bytes((10, 0, 0x41, lwp_port(port), 8 if kind == "color_distance" else 0,
                  1, 0, 0, 0, 1))


def wedo_motor(port: str, speed: int) -> bytes:
    return bytes((ord(port) - ord("A") + 1, 1, 2, speed & 0xFF))


def wedo_sensor_setup(port: str, device_type: int) -> bytes:
    return bytes((1, 2, ord(port) - ord("A") + 1, device_type, 0, 1, 0, 0, 0, 0, 1))


def cube_motor(port: str, speed: int) -> bytes:
    magnitude = math.floor(abs(speed) * 255 / 100 + 0.5)
    return f"{'-' if speed < 0 else '+'}{magnitude:03d}{port.lower()}".encode("ascii")


def _round_positive(value: float) -> int:
    return math.floor(value + 0.5)


def makerzoid_frame(speeds: list[int], lights: list[int] | None = None) -> bytes:
    if len(speeds) != 3 or (lights is not None and
                            (len(lights) != 4 or any(not 0 <= c <= 7 for c in lights))):
        raise ValueError("Expected three motor speeds and four light indices")
    encoded = []
    for speed in speeds:
        if speed == 0:
            encoded.append(0)
            continue
        power = max(1, min(10, _round_positive(1 + (abs(speed) - 40) * 9 / 60)))
        magnitude = _round_positive(7 + (power - 1) * 7 / 9)
        encoded.append((-magnitude if speed < 0 else magnitude) & 0xFF)
    return bytes((0xFF, 0xFE, 9, 1, 2, *encoded, *(lights or [0, 0, 0, 0]), 0xFD, 0xFC))


class LwpMessages:
    def __init__(self) -> None:
        self._buffer = bytearray()

    def feed(self, data: bytes) -> list[bytes]:
        self._buffer.extend(data)
        messages = []
        while self._buffer:
            extended = bool(self._buffer[0] & 0x80)
            if extended and len(self._buffer) < 2:
                break
            header = 2 if extended else 1
            length = ((self._buffer[0] & 0x7F) | (self._buffer[1] << 7)
                      if extended else self._buffer[0])
            if length < header + 2:
                self._buffer.clear()
                raise ValueError("Invalid LWP3 message length")
            if len(self._buffer) < length:
                break
            message = bytes(self._buffer[:length])
            del self._buffer[:length]
            messages.append(message)
        return messages
