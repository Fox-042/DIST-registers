import tempfile
import unittest
from pathlib import Path

from simpy_ds.message import Message
from simpy_ds.schedule import load_delay_schedule


class DelayScheduleTest(unittest.TestCase):
    def test_first_matching_link_and_time_rule_overrides_default(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "delays.trace"
            path.write_text("default 1\n4 p0 p1 3\n")
            delay = load_delay_schedule(path)

        self.assertEqual(delay(Message("p0", "p1", sent_at=4)), 3)
        self.assertEqual(delay(Message("p0", "p2", sent_at=4)), 1)
        self.assertEqual(delay(Message("p0", "p1", sent_at=5)), 1)
