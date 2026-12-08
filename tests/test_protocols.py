import unittest

from motoloom.discovery import classify
from motoloom.models import HubKind
from motoloom import protocols as p


class ProtocolTests(unittest.TestCase):
    def test_discovery_disambiguates_shared_uart(self):
        self.assertEqual(classify("TUDAO_MASTER", {p.UART_SERVICE}, set(), set()),
                         HubKind.MAKERZOID)
        self.assertEqual(classify("Tenka", {p.UART_SERVICE}, set(), set()),
                         HubKind.CIRCUIT_CUBE)
        self.assertEqual(classify("renamed", {p.UART_SERVICE}, set(), set()),
                         HubKind.POSSIBLE_CIRCUIT_CUBE)
        self.assertEqual(classify("", set(), {0x0397}, set()), HubKind.LEGO)
        self.assertIsNone(classify("headphones", set(), set(), set()))

    def test_motor_commands(self):
        self.assertEqual(p.wedo_motor("B", -50), bytes([2, 1, 2, 206]))
        self.assertEqual(p.lwp_motor("C", -50), bytes([8, 0, 0x81, 2, 0x10, 0x51, 0, 206]))
        self.assertEqual(p.cube_motor("A", -50), b"-128a")
        self.assertEqual(p.makerzoid_frame([50, -100, 100]),
                         bytes([255, 254, 9, 1, 2, 9, 242, 14, 0, 0, 0, 0, 253, 252]))

    def test_lwp_motor_position_packets(self):
        self.assertEqual(p.lwp_position_setup("B"), bytes([10, 0, 0x41, 1, 2, 1, 0, 0, 0, 1]))
        self.assertEqual(p.lwp_position_zero("B"), bytes([11, 0, 0x81, 1, 0x11, 0x51, 2, 0, 0, 0, 0]))
        self.assertEqual(p.lwp_position_goto("B", -90, 50, brake=False),
                         bytes([14, 0, 0x81, 1, 0x11, 0x0D, 166, 255, 255, 255, 50, 50, 126, 0]))
        self.assertEqual(p.lwp_position_goto("A", 90, 30, brake=True)[-2], 127)

    def test_lwp_fragmentation_and_combined_packets(self):
        messages = p.LwpMessages()
        self.assertEqual(messages.feed(bytes([8, 0, 0x45, 1, 9])), [])
        self.assertEqual(messages.feed(bytes([4, 0, 0, 5, 0, 4, 1, 0])),
                         [bytes([8, 0, 0x45, 1, 9, 4, 0, 0]),
                          bytes([5, 0, 4, 1, 0])])
        with self.assertRaises(ValueError):
            messages.feed(b"\x01")
