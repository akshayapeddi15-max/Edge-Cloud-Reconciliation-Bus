import os
import tempfile
import unittest

from bus.db import Store
from bus.processor import ROUTES
from bus.schema import validate
from simulator import make_event


class BusTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(os.path.join(self.tmp.name, "t.db"))

    def tearDown(self):
        self.tmp.cleanup()

    def apply(self, event):
        return self.store.apply(event, ROUTES[event["event_type"]], False)

    def event(self, seq, kind="heartbeat"):
        e = make_event("d1", seq)
        payload = {"status": "ok"} if kind == "heartbeat" else {"code": "X", "severity": 1}
        return {**e, "event_type": kind, "payload": payload}

    def test_validation(self):
        self.assertEqual(validate(self.event(1)), [])
        self.assertTrue(validate({**self.event(1), "payload": {}}))
        self.assertTrue(validate({**self.event(1), "schema_version": "9"}))

    def test_duplicate(self):
        e = self.event(1)
        self.assertEqual(self.apply(e), "APPLIED")
        self.assertEqual(self.apply(e), "DUPLICATE")

    def test_out_of_order(self):
        self.apply(self.event(5))
        self.assertEqual(self.apply(self.event(3)), "STALE")

    def test_late_alert_still_counts(self):
        self.apply(self.event(5, "alert"))
        self.assertEqual(self.apply(self.event(3, "alert")), "APPLIED")


if __name__ == "__main__":
    unittest.main()
