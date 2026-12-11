import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from motoloom import DiscoveredHub, Hub, HubError, HubKind, MakerzoidLayout, RemoteButtonState, StaleReadingError
from motoloom import protocols as p
from bleak.exc import BleakDBusError, BleakError


class Characteristic:
    def __init__(self, uuid):
        self.uuid = uuid
        self.properties = ["read", "write", "write-without-response", "notify"]


class Services:
    def __init__(self, uuids):
        self.items = {uuid: Characteristic(uuid) for uuid in uuids}

    def get_characteristic(self, uuid):
        return self.items.get(uuid)


class FakeClient:
    uuids = ()
    initial = {}
    connect_errors = ()

    def __init__(self, device, disconnected_callback, *, timeout):
        self.services = Services(self.uuids)
        self.disconnected_callback = disconnected_callback
        self.is_connected = False
        self.callbacks = {}
        self.writes = []
        self.fail_stop_ports = set()
        self.fail_once_data = set()
        self.connect_errors = list(self.connect_errors)
        self.connect_attempts = 0

    async def connect(self):
        self.connect_attempts += 1
        if self.connect_errors:
            raise self.connect_errors.pop(0)
        self.is_connected = True

    async def disconnect(self):
        self.is_connected = False
        self.disconnected_callback(self)

    async def read_gatt_char(self, characteristic):
        return bytearray()

    async def start_notify(self, uuid, callback):
        self.callbacks[uuid] = callback
        for data in self.initial.get(uuid, ()):
            callback(None, bytearray(data))

    async def write_gatt_char(self, characteristic, data, response):
        if (characteristic.uuid == p.LWP_CHAR and data[2] == 0x81
                and data[-1] == 0 and data[3] in self.fail_stop_ports):
            raise RuntimeError(f"stop failed on {data[3]}")
        self.writes.append((characteristic.uuid, bytes(data), response))
        if bytes(data) in self.fail_once_data:
            self.fail_once_data.remove(bytes(data))
            raise BleakError("write result unknown")

    def notify(self, uuid, data):
        self.callbacks[uuid](None, bytearray(data))


def device(kind):
    return DiscoveredHub("test", "test", kind, -40, object())


def attach(port, device_type):
    return [15, 0, 4, port, 1, device_type, 0, 0, 0, 0, 0, 0, 0, 0, 0]


class HubTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.patcher = patch("motoloom.hub.BleakClient", FakeClient)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        FakeClient.initial = {}
        FakeClient.connect_errors = ()

    async def test_event_waiters_broadcast_and_latch_threshold_without_consuming_stream(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            waits = [asyncio.create_task(hub.wait_for_reading(
                "C", "distance", predicate=lambda reading: reading.value == 3,
                timeout=1)) for _ in range(2)]
            await asyncio.sleep(0)
            hub._publish("D", "distance", 3)
            hub._publish("C", "distance", 3)
            hub._publish("C", "distance", 8)
            readings = await asyncio.gather(*waits)
            self.assertEqual([reading.value for reading in readings], [3, 3])
            self.assertEqual((await anext(hub.readings())).port, "D")
            self.assertFalse(hub._reading_waiters)

    async def test_event_wait_cached_exclusion_timeout_and_cancellation(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            hub._publish("C", "distance", 4)
            self.assertEqual((await hub.wait_for_reading("C", "distance")).value, 4)
            with self.assertRaises(TimeoutError):
                await hub.wait_for_reading("C", "distance", include_cached=False, timeout=0.01)
            pending = asyncio.create_task(hub.wait_for_reading(
                "C", "distance", predicate=lambda reading: False, max_age=1))
            await asyncio.sleep(0)
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending
            self.assertFalse(hub._reading_waiters)

    async def test_event_wait_freshness_resets_even_when_predicate_does_not_match(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            hub._publish("C", "distance", 8)
            pending = asyncio.create_task(hub.wait_for_reading(
                "C", "distance", predicate=lambda reading: reading.value == 3,
                max_age=0.08))
            await asyncio.sleep(0.05)
            hub._publish("C", "distance", 7)
            await asyncio.sleep(0.05)
            self.assertFalse(pending.done())
            with self.assertRaisesRegex(StaleReadingError, "stale"):
                await pending

    async def test_event_wait_fails_on_detach_disconnect_and_setup_error(self):
        FakeClient.uuids = (p.UART_WRITE,)
        for failure in ("detach", "disconnect", "setup"):
            with self.subTest(failure=failure):
                hub = Hub(device(HubKind.CIRCUIT_CUBE))
                await hub.connect()
                hub._peripherals["C"] = "distance"
                pending = asyncio.create_task(hub.wait_for_reading("C", "distance"))
                await asyncio.sleep(0)
                if failure == "detach":
                    hub._attached("C", None)
                    with self.assertRaisesRegex(HubError, "detached"):
                        await hub.wait_for_reading("C", "distance", timeout=1)
                elif failure == "disconnect":
                    await hub._client.disconnect()
                else:
                    hub._emit(HubError("setup failed"))
                with self.assertRaises(HubError):
                    await pending
                if failure == "setup":
                    with self.assertRaisesRegex(HubError, "setup failed"):
                        await hub.wait_for_reading("C", "distance")
                await hub.disconnect()

    async def test_event_predicate_failure_is_isolated_and_timeouts_are_validated(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            def fail(reading):
                raise ValueError("predicate failed")
            pending = asyncio.create_task(hub.wait_for_reading("C", "distance", predicate=fail))
            await asyncio.sleep(0)
            hub._publish("C", "distance", 3)
            with self.assertRaisesRegex(ValueError, "predicate failed"):
                await pending
            self.assertEqual((await hub.wait_for_reading("C", "distance")).value, 3)
            for value in (0, -1, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    await hub.wait_for_reading("C", "distance", timeout=value)
                with self.assertRaises(ValueError):
                    await hub.wait_for_reading("C", "distance", max_age=value)

    async def test_wait_disconnected_wakes_on_explicit_disconnect(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        pending = asyncio.create_task(hub.wait_disconnected())
        await asyncio.sleep(0)
        self.assertFalse(pending.done())
        await hub.disconnect()
        await pending

    async def test_group_start_validates_before_writes_and_rolls_back_partial_failure(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            with self.assertRaises(ValueError):
                await hub.start_motors({"A": 1, "B": 11})
            self.assertEqual(hub._client.writes, [])
            hub._client.fail_once_data.add(p.cube_motor("B", -40))
            with self.assertRaisesRegex(BleakError, "write result unknown"):
                await hub.start_motors({"A": 1, "B": -1})
            self.assertEqual([data for _, data, _ in hub._client.writes][-2:],
                             [p.cube_motor("A", 0), p.cube_motor("B", 0)])

    async def test_group_start_cancellation_stops_all_selected_ports(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            starting_b = asyncio.Event()
            start = hub.start_motor
            async def slow_start(port, power):
                if port == "B" and power:
                    starting_b.set()
                    await asyncio.sleep(60)
                await start(port, power)
            with patch.object(hub, "start_motor", side_effect=slow_start):
                pending = asyncio.create_task(hub.start_motors({"A": 1, "B": -1}))
                await starting_b.wait()
                pending.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await pending
            self.assertEqual([data for _, data, _ in hub._client.writes][-2:],
                             [p.cube_motor("A", 0), p.cube_motor("B", 0)])

    async def test_group_stop_attempts_other_ports_after_timeout_or_failure(self):
        FakeClient.uuids = (p.UART_WRITE,)
        async with Hub(device(HubKind.CIRCUIT_CUBE)) as hub:
            async def fail(port):
                if port == "A":
                    await asyncio.sleep(60)
                raise BleakError("B stop failed")
            with patch.object(hub, "stop_motor", side_effect=fail) as stop:
                with self.assertRaisesRegex(HubError, "TimeoutError; B stop failed"):
                    await hub.stop_motors(["A", "B"], timeout=0.01)
                self.assertEqual([call.args[0] for call in stop.await_args_list], ["A", "B"])

    async def test_lwp_attach_sensor_setup_and_fragmented_values(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x27), attach(1, 0x25),
                                          attach(0x3A, 0x28)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await asyncio.sleep(0)
        self.assertEqual(hub.peripherals, {"A": "motor", "B": "color_distance",
                                           "hub_tilt": "tilt"})
        self.assertIn((p.LWP_CHAR, p.lwp_sensor_setup("B", "color_distance"), True),
                      hub._client.writes)
        hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, 1, 9])
        hub._client.notify(p.LWP_CHAR, [4, 0, 0])
        hub._client.notify(p.LWP_CHAR, [6, 0, 0x45, 0x3A, 0xD3, 20])
        self.assertEqual(hub.reading("B", "color").value, 9)
        self.assertEqual(hub.reading("B", "distance").value, 4)
        self.assertEqual(hub.reading("hub_tilt", "tilt").value, (-45, -20))
        await hub.start_motor("A", -7)
        await hub.set_power("A", 3)
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", -53))
        await hub.set_power("A", 0)
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))
        hub._client.notify(p.LWP_CHAR, attach(0, 0x27))
        await hub.disconnect()
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))

    async def test_motor_power_levels_match_calibrated_speed_range(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x27)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        for power, speed in enumerate((40, 47, 53, 60, 67, 73, 80, 87, 93, 100), 1):
            with self.subTest(power=power):
                await hub.start_motor("A", power)
                self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", speed))
        for power, speed in ((-1, -40), (-5, -67), (-10, -100)):
            with self.subTest(power=power):
                await hub.start_motor("A", power)
                self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", speed))
        for power in (-11, 11, True):
            with self.subTest(invalid_power=power):
                with self.assertRaises(ValueError):
                    await hub.start_motor("A", power)
        with self.assertRaises(ValueError):
            await hub.set_power("A", 11)
        await hub.disconnect()

    async def test_control_hub_color_distance_sensor_across_ports(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        for port_id, port in enumerate(("A", "B", "C", "D")):
            with self.subTest(port=port):
                hub._client.notify(p.LWP_CHAR, attach(port_id, 0x25))
                await asyncio.sleep(0)
                self.assertEqual(hub.peripherals.get(port), "color_distance")
                self.assertIn(
                    (p.LWP_CHAR, bytes([10, 0, 0x41, port_id, 8, 1, 0, 0, 0, 1]), True),
                    hub._client.writes,
                )
                hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, port_id, 10, 1, 255, 1])
                self.assertEqual(hub.reading(port, "color").value, 10)
                self.assertEqual(hub.reading(port, "distance").value, 1)
                hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, port_id, 255, 10, 255, 0])
                self.assertEqual(hub.reading(port, "color").value, 255)
                self.assertEqual(hub.reading(port, "distance").value, 10)
                hub._client.notify(p.LWP_CHAR, [5, 0, 4, port_id, 0])
                for kind in ("color", "distance"):
                    with self.assertRaises(HubError):
                        hub.reading(port, kind)
        await hub.disconnect()

    async def test_position_zero_move_and_signed_encoder_readings(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26), attach(1, 1)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        write = hub._client.write_gatt_char

        async def respond(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, data[3], 2, 1, 0, 0, 0, 1])
            elif data[2] == 0x81 and data[4] == 0x11:
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, data[3], 2])

        hub._client.write_gatt_char = respond
        self.assertTrue(hub.supports_motor_position("A"))
        self.assertFalse(hub.supports_motor_position("B"))
        with self.assertRaises(HubError):
            await hub.move_motor_to_angle("B", 90)
        await hub.move_motor_to_angle("A", -90, 50)
        commands = [data for _, data, _ in hub._client.writes][6:]
        self.assertEqual(commands, [p.lwp_position_setup("A"), p.lwp_position_zero("A"),
                                    p.lwp_position_goto("A", -90, 50, brake=False)])
        hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, 0, 166, 255, 255, 255])
        self.assertEqual(hub.reading("A", "motor_angle").value, -90)
        await hub.move_motor_to_angle("A", 90, 30)
        self.assertEqual(hub._client.writes[-1][1],
                         p.lwp_position_goto("A", 90, 30, brake=False))
        self.assertEqual(len(hub._client.writes), 10)
        hub._client.notify(p.LWP_CHAR, attach(0, 0x27))
        with self.assertRaises(HubError):
            hub.reading("A", "motor_angle")
        await hub.move_motor_to_angle("A", 30, 50)
        self.assertEqual(hub._client.writes[-1][1],
                         p.lwp_position_goto("A", 30, 50, brake=True))
        await hub.disconnect()
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))

    async def test_position_timeout_stops_and_requires_reconnect(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        hub._position_timeout = 0.02
        await hub.connect()
        write = hub._client.write_gatt_char

        async def respond(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, data[3], 2, 1, 0, 0, 0, 1])
            elif data[2] == 0x81 and data[4:7] == bytes([0x11, 0x51, 2]):
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, data[3], 2])

        hub._client.write_gatt_char = respond
        with self.assertRaisesRegex(HubError, "reconnect"):
            await hub.move_motor_to_angle("A", 90)
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))
        with self.assertRaisesRegex(HubError, "Reconnect"):
            await hub.move_motor_to_angle("A", 90)
        with self.assertRaises(HubError):
            hub.reading("A", "motor_angle")
        await hub.disconnect()

    async def test_position_interrupted_by_stop_and_late_feedback_is_not_reused(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        write = hub._client.write_gatt_char
        sent = asyncio.Event()

        async def respond(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, data[3], 2, 1, 0, 0, 0, 1])
            elif data[2] == 0x81 and data[4:7] == bytes([0x11, 0x51, 2]):
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, data[3], 2])
            elif data[2] == 0x81 and data[5] == 0x0D:
                sent.set()

        hub._client.write_gatt_char = respond
        move = asyncio.create_task(hub.move_motor_to_angle("A", 90))
        await asyncio.wait_for(sent.wait(), 1)
        await hub.stop_motor("A")
        with self.assertRaisesRegex(HubError, "interrupted"):
            await move
        hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, 0, 2])
        with self.assertRaisesRegex(HubError, "Reconnect"):
            await hub.set_motor_zero("A")
        await hub.disconnect()

    async def test_position_near_target_stops_if_completion_is_delayed(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x27)]}
        hub = Hub(device(HubKind.LEGO))
        hub._position_timeout = 2
        await hub.connect()
        write = hub._client.write_gatt_char

        async def respond(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, data[3], 2, 1, 0, 0, 0, 1])
            elif data[2] == 0x81 and data[4:7] == bytes([0x11, 0x51, 2]):
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, data[3], 2])
            elif data == p.lwp_position_goto("A", 90, 50, brake=True):
                hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, 0, 89, 0, 0, 0])
            elif data == p.lwp_motor("A", 0):
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, 0, 4])

        hub._client.write_gatt_char = respond
        await hub.move_motor_to_angle("A", 90)
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))
        self.assertEqual(hub.reading("A", "motor_angle").value, 89)
        await hub.disconnect()

    async def test_position_rejected_setup_stops_and_requires_reconnect(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        write = hub._client.write_gatt_char

        async def reject(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [5, 0, 5, 0x41, 6])

        hub._client.write_gatt_char = reject
        with self.assertRaisesRegex(HubError, "rejected"):
            await hub.set_motor_zero("A")
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))
        with self.assertRaisesRegex(HubError, "Reconnect"):
            await hub.set_motor_zero("A")
        await hub.disconnect()

    async def test_cancelled_position_move_stops_and_requires_reconnect(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        write = hub._client.write_gatt_char
        sent = asyncio.Event()

        async def respond(characteristic, data, response):
            await write(characteristic, data, response)
            if data[2] == 0x41:
                hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, data[3], 2, 1, 0, 0, 0, 1])
            elif data[2] == 0x81 and data[4:7] == bytes([0x11, 0x51, 2]):
                hub._client.notify(p.LWP_CHAR, [5, 0, 0x82, data[3], 2])
            elif data[2] == 0x81 and data[5] == 0x0D:
                sent.set()

        hub._client.write_gatt_char = respond
        move = asyncio.create_task(hub.move_motor_to_angle("A", 90))
        await asyncio.wait_for(sent.wait(), 1)
        move.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await move
        self.assertEqual(hub._client.writes[-1][1], p.lwp_motor("A", 0))
        with self.assertRaisesRegex(HubError, "Reconnect"):
            await hub.set_motor_zero("A")
        await hub.disconnect()

    async def test_position_reports_stop_failure_after_timeout(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        hub._position_timeout = 0.02
        await hub.connect()
        hub._client.fail_once_data.add(p.lwp_motor("A", 0))
        with self.assertRaisesRegex(HubError, "stop also failed.*Stop the hub manually"):
            await hub.set_motor_zero("A")
        await hub.disconnect()

    async def test_remote_buttons_press_release_and_hub_button(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x37), attach(1, 0x37)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await asyncio.sleep(0)
        self.assertEqual(hub.peripherals, {"A": "remote_button", "B": "remote_button"})
        commands = [data for _, data, _ in hub._client.writes]
        self.assertIn(bytes([10, 0, 0x41, 0, 0, 1, 0, 0, 0, 1]), commands)
        self.assertIn(bytes([10, 0, 0x41, 1, 0, 1, 0, 0, 0, 1]), commands)
        self.assertEqual(commands.count(bytes([5, 0, 1, 2, 2])), 1)
        self.assertEqual(commands.count(bytes([5, 0, 1, 2, 5])), 1)
        hub._client.notify(p.LWP_CHAR, [5, 0, 0x45, 0, 1, 5, 0, 0x45, 0, 1])
        self.assertEqual(hub.reading("A", "remote_button").value, RemoteButtonState.PLUS)
        self.assertEqual(hub._events.qsize(), 1)
        hub._client.notify(p.LWP_CHAR, [5, 0, 0x45, 0, 0, 5, 0, 0x45, 1, 255])
        self.assertEqual(hub.reading("A", "remote_button").value, RemoteButtonState.RELEASED)
        self.assertEqual(hub.reading("B", "remote_button").value, RemoteButtonState.MINUS)
        hub._client.notify(p.LWP_CHAR, [5, 0, 0x45, 1, 127])
        self.assertEqual(hub.reading("B", "remote_button").value, RemoteButtonState.RED)
        hub._client.notify(p.LWP_CHAR, [6, 0, 1, 2, 6, 1])
        self.assertEqual(hub.reading("hub", "hub_button").value, 1)
        hub._client.notify(p.LWP_CHAR, [6, 0, 1, 2, 6, 0])
        self.assertEqual(hub.reading("hub", "hub_button").value, 0)
        with self.assertLogs("motoloom.hub", level="WARNING"):
            hub._client.notify(p.LWP_CHAR, [5, 0, 0x45, 1, 42])
        self.assertEqual(hub.reading("B", "remote_button").value, RemoteButtonState.RED)
        hub._client.notify(p.LWP_CHAR, [5, 0, 4, 1, 0])
        with self.assertRaises(HubError):
            hub.reading("B", "remote_button")
        await hub.disconnect()

    async def test_wedo_sensor_setup_reattaches_and_clears_readings(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES)
        FakeClient.initial = {p.WEDO_PORTS: [[1, 1, 0, 0x22], [2, 1, 0, 1]]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        hub._client.notify(p.WEDO_VALUES, [0, 1, 0xF6, 20])
        self.assertEqual(hub.reading("A", "tilt").value, (-10, 20))
        self.assertIn((p.WEDO_INPUT, p.wedo_sensor_setup("A", 0x22), False),
                      hub._client.writes)
        await hub.start_motor("B", 5)
        self.assertIn((p.WEDO_OUTPUT, p.wedo_motor("B", 67), True), hub._client.writes)
        hub._client.notify(p.WEDO_PORTS, [1, 0])
        with self.assertRaises(HubError):
            hub.reading("A", "tilt")
        hub._client.notify(p.WEDO_PORTS, [1, 1, 0, 0x22])
        await asyncio.sleep(0)
        hub._client.notify(p.WEDO_VALUES, [0, 1, 45, 0xD3])
        self.assertEqual(hub.reading("A", "tilt").value, (45, -45))
        await hub.disconnect()

    async def test_wedo_subscribes_when_optional_initial_read_fails(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES)
        FakeClient.initial = {p.WEDO_PORTS: [[1, 1, 0, 0x23]]}
        hub = Hub(device(HubKind.LEGO))
        with patch.object(hub._client, "read_gatt_char", side_effect=BleakError("read rejected")):
            with self.assertLogs("motoloom.hub", level="WARNING"):
                await hub.connect()
        hub._client.notify(p.WEDO_VALUES, [0, 1, 4])
        self.assertEqual(hub.reading("A", "distance").value, 4)
        await hub.disconnect()

    async def test_wedo_failed_start_is_stopped_during_disconnect(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES)
        FakeClient.initial = {p.WEDO_PORTS: [[1, 1, 0, 1]]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        hub._client.fail_once_data.add(p.wedo_motor("A", 67))
        with self.assertRaisesRegex(BleakError, "write result unknown"):
            await hub.start_motor("A", 5)
        await hub.disconnect()
        self.assertIn((p.WEDO_OUTPUT, p.wedo_motor("A", 0), True), hub._client.writes)

    async def test_wedo_skips_stale_queued_motor_command_without_false_stop(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES)
        FakeClient.initial = {p.WEDO_PORTS: [[1, 1, 0, 1]]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub._lock.acquire()
        pending = asyncio.create_task(hub.start_motor("A", 5))
        await asyncio.sleep(0)
        hub._client.notify(p.WEDO_PORTS, [1, 0])
        hub._client.notify(p.WEDO_PORTS, [1, 1, 0, 0x22])
        hub._lock.release()
        with self.assertRaisesRegex(HubError, "changed"):
            await pending
        await hub.disconnect()
        motor_writes = [data for uuid, data, _ in hub._client.writes if uuid == p.WEDO_OUTPUT]
        self.assertEqual(motor_writes, [])

    async def test_cube_requires_confirmation_and_controls_three_outputs(self):
        FakeClient.uuids = (p.UART_WRITE,)
        with self.assertRaises(ValueError):
            Hub(device(HubKind.POSSIBLE_CIRCUIT_CUBE))
        hub = Hub(device(HubKind.POSSIBLE_CIRCUIT_CUBE), confirm_circuit_cube=True)
        await hub.connect()
        await hub.start_motor("C", -10)
        self.assertEqual(hub._client.writes[-1][1], b"-255c")
        with self.assertRaises(ValueError):
            await hub.start_motor("D", 1)
        await hub.disconnect()

    async def test_cube_controls_three_motors_independently(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        await hub.start_motor("A", 4)
        await hub.start_motor("B", -4)
        await hub.start_motor("C", 4)
        await hub.set_power("B", 6)
        await hub.stop_motor("B")
        await hub.disconnect()
        self.assertEqual([data for _, data, _ in hub._client.writes], [
            b"+153a", b"-153b", b"+153c", b"-186b", b"+000b", b"+000a", b"+000c",
        ])

    async def test_cube_failed_start_is_stopped_during_disconnect(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        hub._client.fail_once_data.add(b"+153a")
        with self.assertRaisesRegex(BleakError, "write result unknown"):
            await hub.start_motor("A", 4)
        await hub.disconnect()
        self.assertEqual([data for _, data, _ in hub._client.writes],
                         [b"+153a", b"+000a"])

    async def test_cube_reports_failure_to_stop_an_uncertain_motor(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        hub._client.fail_once_data.update((b"+153a", b"+000a"))
        with self.assertRaises(BleakError):
            await hub.start_motor("A", 4)
        with self.assertRaisesRegex(HubError, "Failed to stop"):
            await hub.disconnect()
        self.assertFalse(hub.connected)

    async def test_makerzoid_layout_shared_frame_and_telemetry(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        with self.assertRaises(ValueError):
            Hub(device(HubKind.MAKERZOID))
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.TWO_EXTERNAL)
        await hub.connect()
        await hub.start_motor("A", 5)
        await hub.start_motor("B", -10)
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([67, -100, 0]))
        hub._client.notify(p.UART_NOTIFY, [255, 254, 14, 1, 0, 0, 2, 8, 101, 103,
                                         0, 0, 0, 0, 0, 0, 0, 253, 252])
        self.assertEqual(hub.reading("distance_2", "distance").value, 6)
        self.assertEqual(hub.reading("makerzoid_tilt", "tilt").value, (11, 13))
        await hub.disconnect()

    async def test_makerzoid_unchanged_telemetry_is_rate_limited(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.TWO_EXTERNAL)
        await hub.connect()
        packet = [255, 254, 14, 1, 0, 0, 2, 3, 90, 90,
                  0, 0, 0, 0, 0, 0, 0, 253, 252]
        with patch("motoloom.models.monotonic") as clock:
            clock.return_value = 10
            hub._client.notify(p.UART_NOTIFY, packet)
            hub._client.notify(p.UART_NOTIFY, packet)
            self.assertEqual(hub._events.qsize(), 3)
            clock.return_value = 10.5
            packet[6] = 4
            hub._client.notify(p.UART_NOTIFY, packet)
            self.assertEqual(hub._events.qsize(), 4)
            self.assertEqual(hub.reading("distance_1", "distance").value, 4)
            clock.return_value = 11
            hub._client.notify(p.UART_NOTIFY, packet)
            self.assertEqual(hub._events.qsize(), 6)
            self.assertEqual(hub.reading("makerzoid_tilt", "tilt").timestamp, 11)
            packet[8] = 255
            hub._client.notify(p.UART_NOTIFY, packet)
            with self.assertRaises(HubError):
                hub.reading("makerzoid_tilt", "tilt")
            packet[8] = 90
            hub._client.notify(p.UART_NOTIFY, packet)
            self.assertEqual(hub._events.qsize(), 7)
        await hub.disconnect()

    async def test_makerzoid_three_output_layout_motors_and_distance(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID),
                  makerzoid_layout=MakerzoidLayout.TWO_INTERNAL_ONE_EXTERNAL)
        await hub.connect()
        self.assertEqual(hub.peripherals, {port: "motor_output" for port in ("A", "B", "C")})
        await hub.start_motor("A", 4)
        await hub.start_motor("B", -7)
        await hub.start_motor("C", 10)
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([60, -80, 100]))
        await hub.stop_motor("A")
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([0, -80, 100]))
        hub._client.notify(p.UART_NOTIFY, [255, 254, 14, 1, 0, 0, 0, 4, 255, 255,
                                         0, 0, 0, 0, 0, 0, 0, 253, 252])
        self.assertEqual(hub.reading("distance_2", "distance").value, 4)
        with self.assertRaises(HubError):
            hub.reading("makerzoid_tilt", "tilt")
        await hub.disconnect()
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([0, 0, 0]))

    async def test_disconnect_attempts_all_motor_stops_and_reports_failure(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 1), attach(1, 1)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub.start_motor("A", 5)
        await hub.start_motor("B", 5)
        hub._client.fail_stop_ports.add(0)
        with self.assertRaisesRegex(HubError, "Failed to stop"):
            await hub.disconnect()
        self.assertIn((p.LWP_CHAR, p.lwp_motor("B", 0), True), hub._client.writes)
        self.assertFalse(hub.connected)

    async def test_unexpected_disconnect_surfaces_and_clears_values(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        await hub._client.disconnect()
        with self.assertRaisesRegex(HubError, "disconnected unexpectedly"):
            await anext(hub.readings())
        with self.assertRaisesRegex(HubError, "disconnected"):
            await hub.start_motor("A", 5)

    async def test_retries_only_the_known_bluez_local_abort(self):
        FakeClient.uuids = (p.UART_WRITE,)
        FakeClient.connect_errors = (BleakDBusError(
            "org.bluez.Error.Failed", ["le-connection-abort-by-local"]),)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        with patch("motoloom.hub.asyncio.sleep", return_value=None):
            await hub.connect()
        self.assertEqual(hub._client.connect_attempts, 2)
        await hub.disconnect()

    async def test_cube_timeout_rediscovers_and_retries_with_fresh_device(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))

        async def timeout_after_disconnect():
            hub._disconnected(hub._client)
            raise TimeoutError()

        with patch.object(hub._client, "connect", side_effect=timeout_after_disconnect):
            with patch("motoloom.hub.BleakScanner.discover",
                       return_value={"test": (SimpleNamespace(address="test"), None)}) as scan:
                with self.assertLogs("motoloom.hub", level="WARNING"):
                    await hub.connect()
        scan.assert_awaited_once_with(timeout=8.0, return_adv=True)
        self.assertTrue(hub.connected)
        self.assertTrue(hub._events.empty())
        await hub.disconnect()

    async def test_cube_timeout_reports_when_rediscovery_fails(self):
        FakeClient.uuids = (p.UART_WRITE,)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        with patch.object(hub._client, "connect", side_effect=TimeoutError()):
            with patch("motoloom.hub.BleakScanner.discover", return_value={}):
                with self.assertLogs("motoloom.hub", level="WARNING"):
                    with self.assertRaisesRegex(HubError, "not rediscovered"):
                        await hub.connect()

    async def test_lego_timeout_rediscovers_and_retries_with_fresh_device(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES)
        FakeClient.initial = {p.WEDO_PORTS: [[1, 1, 0, 1], [2, 1, 0, 0x22]]}
        hub = Hub(device(HubKind.LEGO))
        with patch.object(hub._client, "connect", side_effect=TimeoutError()):
            with patch("motoloom.hub.BleakScanner.discover",
                       return_value={"test": (SimpleNamespace(address="test"), None)}):
                with self.assertLogs("motoloom.hub", level="WARNING"):
                    await hub.connect()
        self.assertEqual(hub.peripherals, {"A": "motor", "B": "tilt"})
        await hub.disconnect()

    async def test_other_hub_timeouts_do_not_trigger_cube_rescan(self):
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.SINGLE_INTERNAL)
        with patch.object(hub._client, "connect", side_effect=TimeoutError()):
            with patch("motoloom.hub.BleakScanner.discover") as scan:
                with self.assertRaises(TimeoutError):
                    await hub.connect()
        scan.assert_not_awaited()

    async def test_does_not_send_queued_motor_command_after_port_changes(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 1)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub._lock.acquire()
        pending = asyncio.create_task(hub.start_motor("A", 5))
        await asyncio.sleep(0)
        hub._client.notify(p.LWP_CHAR, [5, 0, 4, 0, 0])
        hub._client.notify(p.LWP_CHAR, attach(0, 0x22))
        hub._lock.release()
        with self.assertRaisesRegex(HubError, "changed"):
            await pending
        self.assertFalse(any(data == p.lwp_motor("A", 67)
                             for _, data, _ in hub._client.writes))
        await hub.disconnect()

    async def test_makerzoid_single_internal_has_no_sensor_channels(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.SINGLE_INTERNAL)
        await hub.connect()
        hub._client.notify(p.UART_NOTIFY, [255, 254, 14, 1, 0, 0, 2, 3, 90, 90,
                                         0, 0, 0, 0, 0, 0, 0, 253, 252])
        for port, kind in (("distance_1", "distance"), ("distance_2", "distance"),
                           ("makerzoid_tilt", "tilt")):
            with self.assertRaises(HubError):
                hub.reading(port, kind)
        self.assertEqual(hub.peripherals, {"A": "motor_output"})
        with self.assertRaises(ValueError):
            await hub.start_motor("B", 5)
        await hub.disconnect()

    async def test_makerzoid_failed_start_is_stopped_during_disconnect(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.SINGLE_INTERNAL)
        await hub.connect()
        hub._client.fail_once_data.add(p.makerzoid_frame([67, 0, 0]))
        with self.assertRaises(BleakError):
            await hub.start_motor("A", 5)
        with self.assertRaisesRegex(HubError, "uncertain"):
            await hub.set_light(255, 0, 0)
        await hub.disconnect()
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([0, 0, 0]))

    async def test_disconnect_waits_for_inflight_start_then_stops_it(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 1), attach(1, 1)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub._lock.acquire()
        start = asyncio.create_task(hub.start_motor("A", 5))
        await asyncio.sleep(0)
        closing = asyncio.create_task(hub.disconnect())
        await asyncio.sleep(0)
        late_start = asyncio.create_task(hub.start_motor("B", 5))
        hub._lock.release()
        await start
        await closing
        with self.assertRaises(HubError):
            await late_start
        motor_writes = [data for _, data, _ in hub._client.writes if data[2] == 0x81]
        self.assertEqual(motor_writes, [p.lwp_motor("A", 67), p.lwp_motor("A", 0)])

    async def test_lwp_light_uses_detected_remote_port_and_button_setup(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0x34, 0x17)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub.set_light(12, 34, 56)
        self.assertEqual([data for _, data, _ in hub._client.writes[-2:]], [
            bytes([10, 0, 0x41, 0x34, 1, 1, 0, 0, 0, 0]),
            bytes([10, 0, 0x81, 0x34, 0x11, 0x51, 1, 12, 34, 56])])
        hub._client.notify(p.LWP_CHAR, [6, 0, 1, 2, 6, 1])
        self.assertEqual(hub.reading("hub", "hub_button").value, 1)
        hub._client.notify(p.LWP_CHAR, [5, 0, 4, 0x34, 0])
        with self.assertRaisesRegex(HubError, "not been detected"):
            await hub.set_light(1, 2, 3)
        await hub.disconnect()

    async def test_makerzoid_light_channels_preserve_motor_state_and_reverse(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID),
                  makerzoid_layout=MakerzoidLayout.TWO_INTERNAL_ONE_EXTERNAL)
        await hub.connect()
        await hub.start_motor("A", -5)
        await hub.set_light(0, 255, 0, channels=(1, 3))
        self.assertEqual(hub._client.writes[-1][1],
                         p.makerzoid_frame([-67, 0, 0], [4, 0, 4, 0]))
        await hub.start_motor("B", 8)
        self.assertEqual(hub._client.writes[-1][1],
                         p.makerzoid_frame([-67, 87, 0], [4, 0, 4, 0]))
        await hub.set_light(0, 0, 255, channels=(2, 4))
        await hub.disconnect()
        self.assertEqual(hub._client.writes[-1][1],
                         p.makerzoid_frame([0, 0, 0], [4, 6, 4, 6]))

    async def test_makerzoid_failed_light_write_does_not_change_tracked_frame(self):
        FakeClient.uuids = (p.UART_WRITE, p.UART_NOTIFY)
        hub = Hub(device(HubKind.MAKERZOID), makerzoid_layout=MakerzoidLayout.TWO_EXTERNAL)
        await hub.connect()
        await hub.set_light(255, 0, 0)
        hub._client.fail_once_data.add(p.makerzoid_frame([0, 0, 0], [6, 6, 0, 0]))
        with self.assertRaises(BleakError):
            await hub.set_light(0, 0, 255)
        await hub.start_motor("A", 4)
        self.assertEqual(hub._client.writes[-1][1], p.makerzoid_frame([60, 0, 0], [1, 1, 0, 0]))
        with self.assertRaises(ValueError):
            await hub.set_light(0, 0, 0, channels=(3,))
        await hub.disconnect()

    async def test_pending_light_write_does_not_run_during_disconnect(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0x32, 0x17)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub._lock.acquire()
        light = asyncio.create_task(hub.set_light(1, 2, 3))
        await asyncio.sleep(0)
        closing = asyncio.create_task(hub.disconnect())
        await asyncio.sleep(0)
        hub._lock.release()
        with self.assertRaises(HubError):
            await light
        await closing
        self.assertNotIn(bytes([10, 0, 0x81, 0x32, 0x11, 0x51, 1, 1, 2, 3]),
                         [data for _, data, _ in hub._client.writes])

    async def test_battery_and_unsupported_light(self):
        FakeClient.uuids = (p.UART_WRITE, p.BATTERY_LEVEL)
        hub = Hub(device(HubKind.CIRCUIT_CUBE))
        await hub.connect()
        with patch.object(hub._client, "read_gatt_char", return_value=bytearray([77])):
            self.assertEqual(await hub.read_battery_level(), 77)
        with patch.object(hub._client, "read_gatt_char", return_value=bytearray([101])):
            with self.assertRaisesRegex(HubError, "Invalid battery"):
                await hub.read_battery_level()
        with self.assertRaisesRegex(HubError, "not supported"):
            await hub.set_light(0, 0, 0)
        await hub.disconnect()
        with self.assertRaisesRegex(HubError, "disconnected"):
            await hub.read_battery_level()

    async def test_wedo_buttons_current_warning_and_light_restore(self):
        FakeClient.uuids = (p.WEDO_OUTPUT, p.WEDO_INPUT, p.WEDO_PORTS, p.WEDO_VALUES,
                            p.WEDO_BUTTON, p.WEDO_HIGH_CURRENT)
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        self.assertIsNone(await hub.read_battery_level())
        await hub.set_light(1, 2, 3)
        hub._client.notify(p.WEDO_BUTTON, [1])
        self.assertEqual(hub.reading("hub", "hub_button").value, 1)
        hub._client.notify(p.WEDO_VALUES, [0, 3, 0x59, 2])  # 601 mA
        await asyncio.sleep(0.75)
        self.assertEqual(hub.reading("hub", "high_load").value, 1)
        self.assertEqual(hub.reading("hub", "current_ma").value, 601)
        hub._client.notify(p.WEDO_HIGH_CURRENT, [1])
        hub._client.notify(p.WEDO_VALUES, [0, 3, 0xc1, 1])  # 449 mA
        self.assertEqual(hub.reading("hub", "high_load").value, 0)
        await hub.set_light(9, 8, 7)
        hub._client.notify(p.WEDO_HIGH_CURRENT, [0])
        await asyncio.sleep(0.55)
        self.assertEqual(hub.reading("hub", "high_current").value, 0)
        outputs = [data for uuid, data, _ in hub._client.writes if uuid == p.WEDO_OUTPUT]
        self.assertIn(bytes([6, 4, 3, 255, 0, 0]), outputs)
        self.assertEqual(outputs[-1], bytes([6, 4, 3, 9, 8, 7]))
        await hub.disconnect()

    async def test_lwp_stall_and_electrical_alerts_are_independent(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x27), attach(0x32, 0x17)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub.start_motor("A", 5)
        hub._client.notify(p.LWP_CHAR, [10, 0, 0x47, 0, 2, 1, 0, 0, 0, 1])
        hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, 0, 0, 0, 0, 0])
        hub._client.notify(p.LWP_CHAR, [6, 0, 3, 4, 4, 255])
        await asyncio.sleep(1.05)
        self.assertEqual(hub.reading("A", "motor_stall").value, 1)
        self.assertEqual(hub.reading("hub", "over_power").value, 1)
        hub._client.notify(p.LWP_CHAR, [8, 0, 0x45, 0, 3, 0, 0, 0])
        self.assertEqual(hub.reading("A", "motor_stall").value, 0)
        self.assertIn(("hub", "over_power"), hub._warnings)
        hub._client.notify(p.LWP_CHAR, [6, 0, 3, 4, 4, 0])
        self.assertEqual(hub.reading("hub", "over_power").value, 0)
        await hub.stop_motor("A")
        await hub.disconnect()

    async def test_stall_requires_encoder_data_and_stop_cancels_monitoring(self):
        FakeClient.uuids = (p.LWP_CHAR,)
        FakeClient.initial = {p.LWP_CHAR: [attach(0, 0x26)]}
        hub = Hub(device(HubKind.LEGO))
        await hub.connect()
        await hub.start_motor("A", 4)
        with self.assertLogs("motoloom.hub", level="WARNING") as logs:
            await asyncio.sleep(1.05)
        self.assertIn("stall monitoring unavailable", " ".join(logs.output))
        with self.assertRaises(HubError):
            hub.reading("A", "motor_stall")
        await hub.stop_motor("A")
        self.assertNotIn("A", hub._stall_watching)
        await hub.disconnect()
