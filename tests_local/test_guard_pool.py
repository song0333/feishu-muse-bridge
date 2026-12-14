import os
import sys
import unittest

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "tools_local"))
import guard_pool  # noqa: E402
import latency_probe  # noqa: E402

NOW = 1_000_000_000_000


def row(rid, simple, age_ms=0):
    return {"id": rid, "simple": simple,
            "create_time_ms": NOW - age_ms}


class RouteTest(unittest.TestCase):
    def test_slot1_fast_only_fresh(self):
        rows = [row(1, True), row(2, False)]
        self.assertEqual(
            [r["id"] for r in guard_pool.route_rows(rows, 1, NOW)],
            [1])

    def test_slot1_fallback_old_long(self):
        rows = [row(2, False, age_ms=11_000)]
        self.assertEqual(
            [r["id"] for r in guard_pool.route_rows(rows, 1, NOW)],
            [2])

    def test_slot2_work_first(self):
        rows = [row(1, True), row(2, False)]
        self.assertEqual(
            [r["id"] for r in guard_pool.route_rows(rows, 2, NOW)],
            [2])

    def test_slot2_shares_old_simple(self):
        rows = [row(1, True, age_ms=16_000)]
        self.assertEqual(
            [r["id"] for r in guard_pool.route_rows(rows, 2, NOW)],
            [1])

    def test_unknown_slot_passthrough(self):
        rows = [row(1, True)]
        self.assertEqual(guard_pool.route_rows(rows, 9, NOW), rows)

    def test_pool_status_shape(self):
        st = guard_pool.pool_status(now=1_800_000_000)
        self.assertEqual(len(st["slots"]), 2)
        self.assertEqual(st["slots"][0]["role"], "fast")
        self.assertEqual(st["slots"][1]["role"], "work")

    def test_probe_pool_lines(self):
        done = [
            {"handled_by": "guard:slot1", "create_time_ms": 1000,
             "replied_at": 6000},
            {"handled_by": "guard:slot2", "create_time_ms": 1000,
             "replied_at": 21000},
            {"handled_by": "guard", "create_time_ms": 1000,
             "replied_at": 4000},
        ]
        lines = latency_probe.pool_lines(done)
        text = "\n".join(lines)
        self.assertIn("槽1（快答）：2 轮", text)
        self.assertIn("槽2（干活）：1 轮", text)


if __name__ == "__main__":
    unittest.main()
