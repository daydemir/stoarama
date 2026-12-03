import struct
import unittest

from repair import parse_mdat


class ParseMdatTest(unittest.TestCase):
    def test_truncated_length_without_nal_header(self):
        # An intact IDR followed by a truncated length-prefixed NAL whose
        # header byte is absent. Two real repair jobs failed at this boundary.
        data = struct.pack(">I4s", 8, b"mdat") + struct.pack(">I", 1) + b"\x65" + struct.pack(">I", 100)
        nals, stop, gaps, gap_idx = parse_mdat(data)
        self.assertEqual(nals, [b"\x65"])
        self.assertEqual(stop, "partial")
        self.assertEqual(gaps, 0)
        self.assertEqual(gap_idx, [])
