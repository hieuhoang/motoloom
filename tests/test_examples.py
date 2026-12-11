import asyncio
import contextlib
import importlib
import io
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from motoloom import HubError, RemoteButtonState, SensorReading

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
motor = importlib.import_module("motor")
sensors = importlib.import_module("sensors")
angle_motor = importlib.import_module("angle_motor")
two_hubs = importlib.import_module("two_hubs")
hub_status = importlib.import_module("hub_status")
wait_for_distance = importlib.import_module("wait_for_distance")
group_motors = importlib.import_module("group_motors")
sync_sensor = importlib.import_module("sync_sensor")
sys.path.pop(0)


class ExampleHub:
    def __init__(self, name="hub", *, fail_connect=False):
        self.device = SimpleNamespace(name=name)
        self.fail_connect = fail_connect
        self.connected = False
        self.peripherals = {"A": "motor"}
        self.calls = []

    async def __aenter__(self):
        if self.fail_connect:
            raise HubError("connection failed")
        self.connected = True
        return self

    async def __aexit__(self, *args):
        self.connected = False
        self.calls.append(("disconnect",))

    async def start_motor(self, port, power):
        self.calls.append(("start", port, power))

    async def set_power(self, port, power):
        self.calls.append(("power", port, power))

    async def stop_motor(self, port):
        self.calls.append(("stop", port))

    async def read_battery_level(self):
        return 75

    async def set_light(self, red, green, blue, *, channels=None):
        self.calls.append(("light", red, green, blue, channels))

    def supports_motor_position(self, port):
        return port == "A"

    async def set_motor_zero(self, port):
        self.calls.append(("zero", port))

    async def move_motor_to_angle(self, port, angle, speed):
        self.calls.append(("angle", port, angle, speed))

    async def readings(self):
        yield SensorReading("A", "remote_button", RemoteButtonState.PLUS, 1)
        yield SensorReading("hub", "hub_button", 0, 2)
        yield SensorReading("B", "distance", 4, 3)

    def reading(self, port, kind):
        if kind == "motor_angle":
            return SensorReading(port, kind, 0, 1)
        if kind == "distance":
            raise HubError("Sensor detached")
        return SensorReading(port, kind, 0, 1)


class ExampleTests(unittest.IsolatedAsyncioTestCase):
    async def test_motor_and_angle_examples_command_and_disconnect(self):
        for module, expected in (
            (motor, [("start", "A", 4), ("power", "A", 8), ("stop", "A"),
                     ("start", "A", -4), ("stop", "A"), ("disconnect",)]),
            (angle_motor, [("zero", "A"), ("angle", "A", 90, 30),
                           ("angle", "A", -90, 30), ("angle", "A", 0, 30),
                           ("stop", "A"), ("disconnect",)]),
        ):
            with self.subTest(example=module.__name__):
                hub = ExampleHub()
                with patch.object(sys, "argv", [module.__name__, "--address", "test", "--port", "A"]):
                    with patch.object(module, "discover", new=AsyncMock(return_value=[])):
                        with patch.object(module, "select_hub", return_value=hub):
                            with patch.object(asyncio, "sleep", new=AsyncMock()):
                                with contextlib.redirect_stdout(io.StringIO()):
                                    await module.main()
                self.assertEqual(hub.calls, expected)

    async def test_sensor_example_handles_buttons_and_detached_sensor(self):
        hub = ExampleHub()
        output = io.StringIO()
        with patch.object(sys, "argv", ["sensors", "--address", "test"]):
            with patch.object(sensors, "discover", new=AsyncMock(return_value=[])):
                with patch.object(sensors, "select_hub", return_value=hub):
                    with contextlib.redirect_stdout(output):
                        await sensors.main()
        self.assertIn("remote_button = PLUS", output.getvalue())
        self.assertIn("hub_button = released", output.getvalue())
        self.assertIn("Cached value is no longer available", output.getvalue())
        self.assertFalse(hub.connected)

    async def test_two_hubs_disconnects_first_if_second_connect_fails(self):
        first = ExampleHub("first")
        second = ExampleHub("second", fail_connect=True)
        with patch.object(sys, "argv", ["two_hubs", "--address", "one", "--other-address", "two"]):
            with patch.object(two_hubs, "discover", new=AsyncMock(return_value=[])):
                with patch.object(two_hubs, "select_hub", side_effect=[first, second]):
                    with self.assertRaisesRegex(HubError, "connection failed"):
                        await two_hubs.main()
        self.assertFalse(first.connected)
        self.assertEqual(first.calls, [("disconnect",)])

    async def test_hub_status_reads_battery_sets_light_and_reports_button(self):
        hub = ExampleHub()
        output = io.StringIO()
        with patch.object(sys, "argv", ["hub_status", "--address", "test",
                                        "--rgb", "0", "255", "0", "--channels", "1", "3"]):
            with patch.object(hub_status, "discover", new=AsyncMock(return_value=[])):
                with patch.object(hub_status, "select_hub", return_value=hub):
                    with patch.object(asyncio, "sleep", new=AsyncMock()):
                        with contextlib.redirect_stdout(output):
                            await hub_status.main()
        self.assertIn("Battery percentage: 75", output.getvalue())
        self.assertIn("hub_button = 0", output.getvalue())
        self.assertEqual(hub.calls, [("light", 0, 255, 0, (1, 3)), ("disconnect",)])

    async def test_distance_wait_uses_selected_port_and_threshold(self):
        hub = ExampleHub()
        hub.wait_for_reading = AsyncMock(return_value=SensorReading("C", "distance", 3, 10))
        with patch.object(sys, "argv", ["wait_for_distance", "--address", "test",
                                        "--port", "C", "--threshold", "4", "--near-is", "lower"]):
            with patch.object(wait_for_distance, "discover", return_value=[]):
                with patch.object(wait_for_distance, "select_hub", return_value=hub):
                    with contextlib.redirect_stdout(io.StringIO()) as output:
                        await wait_for_distance.main()
        call = hub.wait_for_reading.await_args
        self.assertEqual(call.args, ("C", "distance"))
        self.assertEqual(call.kwargs["timeout"], 10)
        predicate = call.kwargs["predicate"]
        self.assertTrue(predicate(SensorReading("C", "distance", 4, 1)))
        self.assertFalse(predicate(SensorReading("C", "distance", 5, 1)))
        self.assertIn("C: distance=3", output.getvalue())
        self.assertFalse(hub.connected)

    async def test_group_example_stops_both_if_start_fails(self):
        hub = ExampleHub()
        hub.peripherals = {"A": "motor", "B": "motor"}
        hub.start_motors = AsyncMock(side_effect=HubError("start failed"))
        hub.stop_motors = AsyncMock()
        with patch.object(sys, "argv", ["group_motors", "--address", "test",
                                        "--power-a", "1", "--power-b", "-1"]):
            with patch.object(group_motors, "discover", return_value=[]):
                with patch.object(group_motors, "select_hub", return_value=hub):
                    with self.assertRaisesRegex(HubError, "start failed"):
                        await group_motors.main()
        hub.start_motors.assert_awaited_once_with({"A": 1, "B": -1})
        hub.stop_motors.assert_awaited_once_with(("A", "B"))
        self.assertFalse(hub.connected)

    async def test_group_example_runs_briefly_and_stops_both(self):
        hub = ExampleHub()
        hub.peripherals = {"A": "motor", "B": "motor"}
        hub.start_motors = AsyncMock()
        hub.stop_motors = AsyncMock()
        with patch.object(sys, "argv", ["group_motors", "--address", "test",
                                        "--power-a", "1", "--power-b", "-1"]):
            with patch.object(group_motors, "discover", return_value=[]):
                with patch.object(group_motors, "select_hub", return_value=hub):
                    with patch.object(group_motors.asyncio, "sleep", new=AsyncMock()) as sleep:
                        with contextlib.redirect_stdout(io.StringIO()):
                            await group_motors.main()
        hub.start_motors.assert_awaited_once_with({"A": 1, "B": -1})
        sleep.assert_awaited_once_with(1)
        hub.stop_motors.assert_awaited_once_with(("A", "B"))
        self.assertFalse(hub.connected)

    def test_synchronous_example_uses_session_and_waits_for_selected_sensor(self):
        session = MagicMock()
        hub = session.hub.return_value.__enter__.return_value
        hub.wait_for_reading.return_value = SensorReading("C", "distance", 6, 1)
        device = object()
        with patch.object(sys, "argv", ["sync_sensor", "--address", "test", "--port", "C"]):
            with patch.object(sync_sensor, "SyncSession") as factory:
                factory.return_value.__enter__.return_value = session
                with patch.object(sync_sensor, "select_hub_settings",
                                  return_value=(device, None, False)):
                    with contextlib.redirect_stdout(io.StringIO()) as output:
                        sync_sensor.main()
        session.hub.assert_called_once_with(device, makerzoid_layout=None,
                                            confirm_circuit_cube=False)
        hub.wait_for_reading.assert_called_once_with("C", "distance", timeout=10)
        self.assertIn("C: distance=6", output.getvalue())
        factory.return_value.__exit__.assert_called_once()
