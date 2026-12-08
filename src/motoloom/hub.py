import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Coroutine, Any

from bleak import BleakClient, BleakScanner
from bleak.exc import BleakDBusError, BleakError
from bleak.backends.characteristic import BleakGATTCharacteristic

from . import protocols as p
from .models import DiscoveredHub, HubError, HubKind, MakerzoidLayout, RemoteButtonState, SensorReading

_LOG = logging.getLogger(__name__)
_TYPES = {0x01: "motor", 0x02: "motor", 0x26: "motor", 0x27: "motor",
          0x22: "tilt", 0x23: "distance", 0x25: "color_distance"}


class Hub:
    """One explicitly selected Bluetooth hub. Use as an async context manager."""

    def __init__(self, device: DiscoveredHub, *,
                 makerzoid_layout: MakerzoidLayout | None = None,
                 confirm_circuit_cube: bool = False) -> None:
        if device.kind == HubKind.MAKERZOID and not isinstance(makerzoid_layout, MakerzoidLayout):
            raise ValueError("Makerzoid hubs require an explicit MakerzoidLayout")
        if device.kind == HubKind.POSSIBLE_CIRCUIT_CUBE and not confirm_circuit_cube:
            raise ValueError("Confirm that this unidentified UART device is a Circuit Cube")
        self.device = device
        self.layout = makerzoid_layout
        self._client = BleakClient(device.device, disconnected_callback=self._disconnected,
                                   timeout=20.0)
        self._protocol: str | None = None
        self._lock = asyncio.Lock()
        self._motor_lock = asyncio.Lock()
        self._peripherals: dict[str, str] = {}
        self._versions: dict[str, int] = {}
        self._readings: dict[tuple[str, str], SensorReading] = {}
        self._events: asyncio.Queue[SensorReading | Exception] = asyncio.Queue(maxsize=1024)
        self._tasks: set[asyncio.Task[None]] = set()
        self._speeds: dict[str, int] = {}
        self._uncertain_motors: set[str] = set()
        self._maker_speeds = [0, 0, 0]
        self._messages = p.LwpMessages()
        self._closing = False
        self._connecting = False
        self._remote_hub_setup_scheduled = False
        self._motor_types: dict[str, int] = {}
        self._position_zeroed: set[str] = set()
        self._position_uncertain: set[str] = set()
        self._position_motors: set[str] = set()
        self._position_port: str | None = None
        self._position_waiter: asyncio.Future[str | None] | None = None
        self._position_phase: str | None = None
        self._position_generation = 0
        self._position_timeout = 30.0
        self._position_target: int | None = None
        self._position_settled: asyncio.Future[None] | None = None
        self._position_settle_timer: asyncio.TimerHandle | None = None
        self._position_closest: int | None = None

    @property
    def connected(self) -> bool:
        return bool(self._client.is_connected)

    @property
    def peripherals(self) -> dict[str, str]:
        return self._peripherals.copy()

    async def __aenter__(self) -> "Hub":
        await self.connect()
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        await self.disconnect()

    def _disconnected(self, _: object) -> None:
        self._interrupt_position(None, "Hub disconnected during motor position command")
        for port in self._versions:
            self._versions[port] += 1
        for task in tuple(self._tasks):
            task.cancel()
        self._readings.clear()
        self._peripherals.clear()
        self._speeds.clear()
        self._uncertain_motors.clear()
        self._motor_types.clear()
        self._position_zeroed.clear()
        self._position_uncertain.clear()
        self._position_motors.clear()
        if not self._closing and not self._connecting:
            self._emit(HubError("Hub disconnected unexpectedly; motors may still be running"))

    async def connect(self) -> None:
        if self.connected:
            raise HubError("Hub is already connected")
        self._closing = False
        self._connecting = True
        self._messages = p.LwpMessages()
        self._maker_speeds = [0, 0, 0]
        self._remote_hub_setup_scheduled = False
        self._events = asyncio.Queue(maxsize=1024)
        refreshed_device = False
        try:
            for attempt in range(3):
                try:
                    await self._client.connect()
                    break
                except TimeoutError as error:
                    if (self.device.kind not in (HubKind.LEGO, HubKind.CIRCUIT_CUBE,
                                                 HubKind.POSSIBLE_CIRCUIT_CUBE)
                            or refreshed_device or attempt == 2):
                        raise
                    _LOG.warning("Hub connection timed out; scanning for a fresh advertisement")
                    refreshed_device = True
                    advertisements = await BleakScanner.discover(timeout=8.0, return_adv=True)
                    fresh_device = next(
                        (device for device, _ in advertisements.values()
                         if device.address.lower() == self.device.address.lower()),
                        None,
                    )
                    if fresh_device is None:
                        raise HubError("Hub connection timed out and it was not rediscovered") from error
                    self._client = BleakClient(
                        fresh_device, disconnected_callback=self._disconnected, timeout=20.0)
                except BleakDBusError as error:
                    if "le-connection-abort-by-local" not in str(error) or attempt == 2:
                        raise
                    _LOG.warning("BlueZ locally aborted the connection; retrying")
                    await asyncio.sleep(1)
                except BleakError as error:
                    if str(error) != "failed to discover services, device disconnected" or attempt == 2:
                        raise
                    _LOG.warning("Hub disconnected during service discovery; retrying")
                    await asyncio.sleep(1)
            services = self._client.services
            if self.device.kind == HubKind.MAKERZOID:
                self._require_characteristic(p.UART_WRITE)
                self._require_characteristic(p.UART_NOTIFY)
                self._protocol = "makerzoid"
                assert self.layout is not None
                self._peripherals = {port: "motor_output" for port in self.layout.motor_ports}
                await self._client.start_notify(p.UART_NOTIFY, self._maker_notification)
                await self._write(p.UART_WRITE, bytes((255, 254, 1, 4, 253, 252)))
            elif self.device.kind in (HubKind.CIRCUIT_CUBE, HubKind.POSSIBLE_CIRCUIT_CUBE):
                self._require_characteristic(p.UART_WRITE)
                self._protocol = "cube"
                self._peripherals = {port: "motor_output" for port in ("A", "B", "C")}
            elif services.get_characteristic(p.LWP_CHAR) is not None:
                self._protocol = "lwp"
                await self._client.start_notify(p.LWP_CHAR, self._lwp_notification)
            elif services.get_characteristic(p.WEDO_OUTPUT) is not None:
                self._protocol = "wedo"
                await self._setup_wedo()
            else:
                raise HubError("Connected LEGO device has no supported hub service")
            if not self.connected:
                raise HubError("Hub disconnected during connection setup")
        except BaseException:
            self._closing = True
            await self._cancel_tasks()
            if self.connected:
                await self._client.disconnect()
            self._protocol = None
            raise
        finally:
            self._connecting = False

    def _require_characteristic(self, uuid: str) -> BleakGATTCharacteristic:
        characteristic = self._client.services.get_characteristic(uuid)
        if characteristic is None:
            raise HubError(f"Required Bluetooth characteristic {uuid} is missing")
        return characteristic

    async def _write(self, uuid: str, data: bytes, *, response: bool | None = None,
                     port_version: tuple[str, int | None] | None = None,
                     skip_if_stale: bool = False, uncertain_motor: str | None = None) -> None:
        if not self.connected:
            raise HubError("Hub is disconnected")
        characteristic = self._require_characteristic(uuid)
        if response is None:
            response = "write" in characteristic.properties
        async with self._lock:
            if port_version is not None and self._versions.get(port_version[0]) != port_version[1]:
                if skip_if_stale:
                    return
                raise HubError(f"Peripheral on {port_version[0]} changed before the write")
            if uncertain_motor is not None:
                self._uncertain_motors.add(uncertain_motor)
            await self._client.write_gatt_char(characteristic, data, response=response)

    async def _setup_wedo(self) -> None:
        self._require_characteristic(p.WEDO_INPUT)
        port_char = self._require_characteristic(p.WEDO_PORTS)
        self._require_characteristic(p.WEDO_VALUES)
        if "read" in port_char.properties:
            for _ in range(3):
                try:
                    value = await self._client.read_gatt_char(port_char)
                except BleakError:
                    _LOG.warning("WeDo initial port read failed; subscribing instead",
                                 exc_info=True)
                    break
                self._wedo_port_notification(None, value)
                await asyncio.sleep(0.15)
        await self._client.start_notify(p.WEDO_PORTS, self._wedo_port_notification)
        await self._client.start_notify(p.WEDO_VALUES, self._wedo_value_notification)
        for port in ("A", "B"):
            kind = self._peripherals.get(port)
            command = (p.wedo_sensor_setup(port, 0x22 if kind == "tilt" else 0x23)
                       if kind in ("tilt", "distance")
                       else bytes((1, 2, ord(port) - 64, 1, 2, 1, 0, 0, 0, 0, 1)))
            await self._write(p.WEDO_INPUT, command, response=False)
            await asyncio.sleep(0.1)
        for port, kind in tuple(self._peripherals.items()):
            if kind in ("tilt", "distance"):
                await self._configure(port, kind, self._versions[port])

    def _schedule(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)

        def finished(done: asyncio.Task[None]) -> None:
            self._tasks.discard(done)
            if not done.cancelled() and (error := done.exception()) is not None:
                _LOG.error("Hub notification setup failed", exc_info=error)
                self._emit(HubError(f"Hub notification setup failed: {error}"))

        task.add_done_callback(finished)

    async def _cancel_tasks(self) -> None:
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _configure(self, port: str, kind: str, version: int) -> None:
        if self._versions.get(port) != version or not self.connected:
            return
        if self._protocol == "wedo":
            await self._write(p.WEDO_INPUT, p.wedo_sensor_setup(
                port, 0x22 if kind == "tilt" else 0x23), response=False,
                port_version=(port, version), skip_if_stale=True)
        elif self._protocol == "lwp":
            await self._write(p.LWP_CHAR, p.lwp_sensor_setup(port, kind),
                              port_version=(port, version), skip_if_stale=True)

    def _attached(self, port: str, kind: str | None, device_type: int | None = None) -> None:
        if (kind is not None and self._peripherals.get(port) == kind
                and self._motor_types.get(port) == (device_type if kind == "motor" else None)):
            return
        self._interrupt_position(port, f"Peripheral on {port} changed")
        self._motor_types.pop(port, None)
        self._position_zeroed.discard(port)
        self._position_motors.discard(port)
        self._versions[port] = self._versions.get(port, 0) + 1
        self._peripherals.pop(port, None)
        self._speeds.pop(port, None)
        for key in tuple(self._readings):
            if key[0] == port:
                del self._readings[key]
        if kind is not None:
            self._peripherals[port] = kind
            if kind == "motor" and device_type is not None:
                self._motor_types[port] = device_type
            if kind in ("tilt", "distance", "color_distance", "remote_button"):
                self._schedule(self._configure_attached(port, kind, self._versions[port]))
            if kind == "remote_button" and not self._remote_hub_setup_scheduled:
                self._remote_hub_setup_scheduled = True
                self._schedule(self._configure_remote_hub_button())

    async def _configure_remote_hub_button(self) -> None:
        await self._write(p.LWP_CHAR, bytes((5, 0, 1, 2, 2)))
        await self._write(p.LWP_CHAR, bytes((5, 0, 1, 2, 5)))

    async def _configure_attached(self, port: str, kind: str, version: int) -> None:
        await self._configure(port, kind, version)
        if self._protocol == "wedo":
            await asyncio.sleep(0.6)
            await self._configure(port, kind, version)

    def _publish(self, port: str, kind: str, value: int | tuple[int, int],
                 *, repeat_interval: float = 0) -> None:
        reading = SensorReading.now(port, kind, value)
        previous = self._readings.get((port, kind))
        if (previous is not None and previous.value == value
                and reading.timestamp - previous.timestamp < repeat_interval):
            return
        self._readings[(port, kind)] = reading
        self._emit(reading)

    def _emit(self, event: SensorReading | Exception) -> None:
        if self._events.full():
            self._events.get_nowait()
            _LOG.warning("Sensor event queue full; dropping the oldest event")
        self._events.put_nowait(event)

    def reading(self, port: str, kind: str) -> SensorReading:
        """Return the latest reading, or raise if none is available."""
        try:
            return self._readings[(port, kind)]
        except KeyError:
            raise HubError(f"No {kind} reading available on {port}") from None

    async def readings(self) -> AsyncIterator[SensorReading]:
        """Consume sensor notifications; errors and disconnects are raised."""
        while True:
            event = await self._events.get()
            if isinstance(event, Exception):
                raise event
            yield event

    def _wedo_port_notification(self, _: object, data: bytearray) -> None:
        if len(data) < 2 or data[0] not in (1, 2):
            return
        port = chr(64 + data[0])
        if data[1] == 0:
            self._attached(port, None)
        elif data[1] == 1 and len(data) >= 4:
            kind = {1: "motor", 0x26: "motor", 0x22: "tilt",
                    0x23: "distance"}.get(data[3])
            self._attached(port, kind)

    def _wedo_value_notification(self, _: object, data: bytearray) -> None:
        if len(data) < 3 or data[1] not in (1, 2):
            return
        port = chr(64 + data[1])
        kind = self._peripherals.get(port)
        if kind == "tilt" and len(data) == 4:
            self._publish(port, "tilt", (p.signed(data[2]), p.signed(data[3])))
        elif kind == "distance" and len(data) == 3:
            self._publish(port, "distance", data[2])

    def _lwp_notification(self, _: object, data: bytearray) -> None:
        try:
            messages = self._messages.feed(data)
        except ValueError as error:
            self._emit(HubError(str(error)))
            return
        for message in messages:
            header = 2 if message[0] & 0x80 else 1
            payload = message[header:]
            if len(payload) < 3:
                continue
            kind, port_id = payload[1], payload[2]
            if kind == 0x01 and len(payload) == 5 and port_id == 0x02 and payload[3] == 0x06:
                if payload[4] in (0, 1):
                    self._publish("hub", "hub_button", payload[4])
                else:
                    _LOG.warning("Invalid LWP3 hub button value: %s", payload[4])
                continue
            if kind == 0x05 and len(payload) >= 4 and port_id in (0x01, 0x41, 0x81):
                if port_id in (0x41, 0x81):
                    self._position_result(
                        f"LWP3 command rejected: {payload[3]:#x}",
                        "setup" if port_id == 0x41 else "command")
                self._emit(HubError(f"LWP3 command rejected: {payload[3]:#x}"))
                continue
            if kind == 0x82:
                for index in range(2, len(payload) - 1, 2):
                    feedback_port, status = payload[index:index + 2]
                    if self._position_port == chr(65 + feedback_port):
                        if status & 0x04:
                            self._position_result("Motor command discarded by hub", "command")
                        elif status & 0x02:
                            self._position_result(None, "command")
                continue
            port = "hub_tilt" if port_id == 0x3A else (
                chr(65 + port_id) if port_id < 4 else None)
            if port is None:
                continue
            if kind == 0x04 and len(payload) >= 4:
                if payload[3] == 0 and len(payload) == 4:
                    self._attached(port, None)
                elif payload[3] == 1 and len(payload) >= 14:
                    device_type = payload[4] | payload[5] << 8
                    peripheral = ("tilt" if port == "hub_tilt" and device_type == 0x28
                                  else "remote_button" if port in ("A", "B") and device_type == 0x37
                                  else _TYPES.get(device_type) if port != "hub_tilt" else None)
                    self._attached(port, peripheral, device_type)
            elif kind == 0x47 and len(payload) == 9:
                enabled = payload[3] == 2 and payload[8] == 1
                if port in self._motor_types:
                    if not enabled:
                        self._position_zeroed.discard(port)
                        self._readings.pop((port, "motor_angle"), None)
                    if port == self._position_port:
                        self._position_result(None if enabled else
                                              "Hub did not enable motor position notifications",
                                              "setup")
                        if not enabled:
                            self._position_result("Motor position notifications disabled", "command")
            elif kind == 0x45:
                value = payload[3:]
                peripheral = self._peripherals.get(port)
                if peripheral == "tilt" and len(value) == 2:
                    x, y = p.signed(value[0]), p.signed(value[1])
                    self._publish(port, "tilt", (x, -y if port == "hub_tilt" else y))
                elif peripheral == "distance" and len(value) == 1:
                    self._publish(port, "distance", min(value[0], 10))
                elif peripheral == "remote_button" and len(value) == 1:
                    button = {0: RemoteButtonState.RELEASED, 1: RemoteButtonState.PLUS,
                              255: RemoteButtonState.MINUS, 127: RemoteButtonState.RED}.get(value[0])
                    if button is None:
                        _LOG.warning("Invalid remote button value: %s", value[0])
                    elif (previous := self._readings.get((port, "remote_button"))) is None or previous.value != button:
                        self._publish(port, "remote_button", button)
                elif peripheral == "motor" and port in self._position_zeroed and len(value) == 4:
                    angle = int.from_bytes(value, "little", signed=True)
                    self._publish(port, "motor_angle", angle)
                    if port == self._position_port:
                        self._position_update_settle(angle)
                elif peripheral == "color_distance" and len(value) == 4:
                    if value[0] <= 10 or value[0] == 255:
                        self._publish(port, "color", value[0])
                        self._publish(port, "distance", min(value[1], 10))

    def _maker_notification(self, _: object, data: bytearray) -> None:
        if len(data) == 19 and data[:3] == b"\xff\xfe\x0e" and data[-2:] == b"\xfd\xfc":
            distance_offsets = (6, 7)
            if (self.layout != MakerzoidLayout.SINGLE_INTERNAL
                    and data[8] != 255 and data[9] != 255):
                self._publish("makerzoid_tilt", "tilt", (data[8] - 90, data[9] - 90),
                              repeat_interval=1)
            else:
                self._readings.pop(("makerzoid_tilt", "tilt"), None)
        elif len(data) == 11:
            distance_offsets = (7, 8)
        else:
            return
        if self.layout != MakerzoidLayout.SINGLE_INTERNAL:
            for channel, offset in enumerate(distance_offsets, 1):
                port = f"distance_{channel}"
                if data[offset] != 255:
                    self._publish(port, "distance", min(data[offset], 6),
                                  repeat_interval=1)
                else:
                    self._readings.pop((port, "distance"), None)

    def _motor_port(self, port: str) -> None:
        if not self.connected:
            raise HubError("Hub is disconnected")
        valid = {
            "wedo": ("A", "B"),
            "lwp": ("A", "B", "C", "D"),
            "cube": ("A", "B", "C"),
            "makerzoid": self.layout.motor_ports if self.layout else (),
        }.get(self._protocol, ())
        if port not in valid:
            raise ValueError(f"Motor port {port!r} is not available on this hub")
        if self._protocol in ("wedo", "lwp") and self._peripherals.get(port) != "motor":
            raise HubError(f"No supported motor detected on port {port}")

    def supports_motor_position(self, port: str) -> bool:
        """Whether the connected motor is known to support position control."""
        return self.connected and self._protocol == "lwp" and self._motor_types.get(port) in (0x26, 0x27)

    def _position_result(self, error: str | None, phase: str) -> None:
        waiter = self._position_waiter
        if self._position_phase == phase and waiter is not None and not waiter.done():
            waiter.set_result(error)

    def _interrupt_position(self, port: str | None, reason: str) -> None:
        active = self._position_port
        if active is None or (port is not None and port != active):
            return
        self._position_generation += 1
        self._position_uncertain.add(active)
        self._position_zeroed.discard(active)
        self._readings.pop((active, "motor_angle"), None)
        waiter = self._position_waiter
        if waiter is not None and not waiter.done():
            waiter.set_result(reason)

    def _check_position_operation(self, port: str, generation: int, version: int) -> None:
        if (self._position_generation != generation or not self.connected
                or self._versions.get(port) != version or self._closing):
            raise HubError("Motor position command interrupted")

    def _position_update_settle(self, angle: int) -> None:
        if self._position_target is None or self._position_settled is None:
            return
        distance = abs(self._position_target - angle)
        if distance > 2:
            if self._position_settle_timer is not None:
                self._position_settle_timer.cancel()
                self._position_settle_timer = None
            self._position_closest = None
        elif self._position_closest is None or distance < self._position_closest:
            self._position_closest = distance
            if self._position_settle_timer is not None:
                self._position_settle_timer.cancel()
            future = self._position_settled
            self._position_settle_timer = asyncio.get_running_loop().call_later(
                1.0, lambda: None if future.done() else future.set_result(None))

    async def _position_step(self, port: str, generation: int, version: int,
                             command: bytes, phase: str, *,
                             target: int | None = None) -> bool:
        waiter: asyncio.Future[str | None] = asyncio.get_running_loop().create_future()
        self._position_waiter = waiter
        self._position_phase = phase
        settled: asyncio.Future[None] | None = None
        if target is not None:
            settled = asyncio.get_running_loop().create_future()
            self._position_target = target
            self._position_settled = settled
            self._position_closest = None
        try:
            async with self._motor_lock:
                self._check_position_operation(port, generation, version)
                await asyncio.wait_for(
                    self._write(p.LWP_CHAR, command, port_version=(port, version),
                                uncertain_motor=port if target is not None else None),
                    self._position_timeout)
                if target is not None:
                    self._speeds.pop(port, None)
            self._check_position_operation(port, generation, version)
            stopped_near_target = False
            if settled is not None:
                await asyncio.wait_for(
                    asyncio.wait((waiter, settled), return_when=asyncio.FIRST_COMPLETED),
                    self._position_timeout)
                self._check_position_operation(port, generation, version)
                if not waiter.done():
                    async with self._motor_lock:
                        self._check_position_operation(port, generation, version)
                        await asyncio.wait_for(self._set_motor(port, 0), self._position_timeout)
                    stopped_near_target = True
            failure = await asyncio.wait_for(asyncio.shield(waiter), self._position_timeout)
            self._check_position_operation(port, generation, version)
            if failure is not None and not (
                    stopped_near_target and failure == "Motor command discarded by hub"):
                raise HubError(failure)
            if target is not None:
                self._uncertain_motors.discard(port)
            return stopped_near_target
        finally:
            if settled is not None:
                if self._position_settle_timer is not None:
                    self._position_settle_timer.cancel()
                    self._position_settle_timer = None
                self._position_target = None
                self._position_settled = None
                self._position_closest = None
                if not settled.done():
                    settled.cancel()
            if self._position_waiter is waiter:
                self._position_waiter = None
                self._position_phase = None
            if not waiter.done():
                waiter.cancel()

    async def _set_position_zero(self, port: str, generation: int, version: int) -> None:
        self._position_zeroed.discard(port)
        self._readings.pop((port, "motor_angle"), None)
        await self._position_step(port, generation, version, p.lwp_position_setup(port), "setup")
        await self._position_step(port, generation, version, p.lwp_position_zero(port), "command")
        self._position_zeroed.add(port)
        self._publish(port, "motor_angle", 0)

    async def _position_operation(self, port: str, angle: int | None, speed: int) -> None:
        self._motor_port(port)
        if not self.supports_motor_position(port):
            raise HubError(f"Motor on {port} does not support position control")
        if port in self._position_uncertain:
            raise HubError(f"Reconnect before using motor {port} position control")
        if self._position_port is not None:
            raise HubError("Another motor position command is running on this hub")
        self._position_port = port
        generation = self._position_generation
        version = self._versions[port]
        try:
            async with self._motor_lock:
                self._check_position_operation(port, generation, version)
                if (port in self._speeds or port in self._uncertain_motors
                        or (port in self._position_motors
                            and (angle is None or port not in self._position_zeroed))):
                    await self._set_motor(port, 0)
            if angle is None or port not in self._position_zeroed:
                await self._set_position_zero(port, generation, version)
            if angle is not None:
                stopped = await self._position_step(
                    port, generation, version,
                    p.lwp_position_goto(port, angle, speed,
                                        brake=self._motor_types[port] == 0x27),
                    "command", target=angle)
                if not stopped:
                    self._position_motors.add(port)
        except BaseException as error:
            if self._position_generation == generation:
                self._position_uncertain.add(port)
                self._position_zeroed.discard(port)
                self._readings.pop((port, "motor_angle"), None)
                try:
                    async with self._motor_lock:
                        if self.connected and self._versions.get(port) == version:
                            await asyncio.wait_for(self._set_motor(port, 0), self._position_timeout)
                except Exception as stop_error:
                    raise HubError(
                        f"Motor position command failed ({error}); stop also failed "
                        f"({stop_error}). Stop the hub manually"
                    ) from stop_error
                if isinstance(error, asyncio.CancelledError):
                    raise
                raise HubError(f"Motor position command failed ({error}); reconnect before retrying") from error
            raise
        finally:
            if self._position_port == port:
                self._position_port = None

    async def set_motor_zero(self, port: str) -> None:
        """Set the motor's current position as zero and enable angle readings."""
        await self._position_operation(port, None, 100)

    async def move_motor_to_angle(self, port: str, angle: int, speed: int = 50) -> None:
        """Move to a signed angle relative to zero, waiting for hub feedback."""
        if isinstance(angle, bool) or not isinstance(angle, int) or not -(2**31) <= angle < 2**31:
            raise ValueError("angle must be a signed 32-bit integer")
        if isinstance(speed, bool) or not isinstance(speed, int) or not 1 <= speed <= 100:
            raise ValueError("speed must be an integer from 1 to 100")
        await self._position_operation(port, angle, speed)

    async def start_motor(self, port: str, power: int) -> None:
        """Start in the sign's direction, with power from -100 to 100."""
        if isinstance(power, bool) or not isinstance(power, int) or not -100 <= power <= 100:
            raise ValueError("power must be an integer from -100 to 100")
        async with self._motor_lock:
            if self._closing:
                raise HubError("Hub is disconnecting")
            self._interrupt_position(port, "Motor position command interrupted")
            await self._set_motor(port, power)

    async def _set_motor(self, port: str, power: int) -> None:
        self._motor_port(port)
        version = self._versions.get(port)
        if self._protocol == "makerzoid":
            async with self._lock:
                speeds = self._maker_speeds.copy()
                speeds[ord(port) - 65] = power
                characteristic = self._require_characteristic(p.UART_WRITE)
                self._uncertain_motors.add(port)
                await self._client.write_gatt_char(
                    characteristic, p.makerzoid_frame(speeds),
                    response="write" in characteristic.properties)
                self._maker_speeds = speeds
        elif self._protocol == "cube":
            await self._write(p.UART_WRITE, p.cube_motor(port, power), uncertain_motor=port)
        elif self._protocol == "lwp":
            await self._write(p.LWP_CHAR, p.lwp_motor(port, power),
                              port_version=(port, version))
        else:
            await self._write(p.WEDO_OUTPUT, p.wedo_motor(port, power), response=True,
                              port_version=(port, version), uncertain_motor=port)
        if not self.connected or self._versions.get(port) != version:
            raise HubError(f"Motor on {port} changed or disconnected during the command")
        self._uncertain_motors.discard(port)
        self._position_motors.discard(port)
        if power:
            self._speeds[port] = power
        else:
            self._speeds.pop(port, None)

    async def set_power(self, port: str, power: int) -> None:
        """Change a running motor's power, retaining its direction."""
        if isinstance(power, bool) or not isinstance(power, int) or not 0 <= power <= 100:
            raise ValueError("power must be an integer from 0 to 100")
        async with self._motor_lock:
            if self._closing:
                raise HubError("Hub is disconnecting")
            if port not in self._speeds:
                raise HubError(f"Motor on {port} is not running")
            await self._set_motor(port, power if self._speeds[port] > 0 else -power)

    async def stop_motor(self, port: str) -> None:
        await self.start_motor(port, 0)

    async def disconnect(self, *, stop_motors: bool = True) -> None:
        """Stop motors commanded by this instance, then release the connection."""
        self._closing = True
        self._interrupt_position(None, "Hub disconnected during motor position command")
        failures: list[Exception] = []
        try:
            if stop_motors and self.connected:
                async with self._motor_lock:
                    for port in sorted(self._speeds.keys() | self._uncertain_motors
                                       | self._position_motors):
                        try:
                            await self._set_motor(port, 0)
                        except Exception as error:
                            failures.append(error)
        finally:
            await self._cancel_tasks()
            try:
                if self.connected:
                    await self._client.disconnect()
            finally:
                self._protocol = None
                self._peripherals.clear()
                self._readings.clear()
                self._speeds.clear()
                self._uncertain_motors.clear()
                self._position_motors.clear()
                self._emit(HubError("Hub disconnected"))
        if failures:
            raise HubError(
                f"Failed to stop {len(failures)} motor(s); motors may still be running: "
                + "; ".join(str(error) for error in failures)
            ) from failures[0]
