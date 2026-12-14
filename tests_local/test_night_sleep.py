"""夜间休眠 23:00-08:00 Asia/Shanghai 离线测试。"""
import os
import sys
import tempfile
import unittest
from datetime import datetime
from unittest import mock

import harness  # noqa: F401
sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))

from feishu_bridge.core import night_sleep as ns  # noqa: E402
from feishu_bridge.core import probe as probe_mod  # noqa: E402
from feishu_bridge.core import queue_api  # noqa: E402
import wait_next  # noqa: E402
import latency_probe  # noqa: E402

TZ = ns.TZ
ON = {"FEISHU_NIGHT_SLEEP": "1"}
OFF = {"FEISHU_NIGHT_SLEEP": "0"}


def dt(y=2026, mo=12, d=14, h=23, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=TZ)


class NightWindowTest(unittest.TestCase):
    def test_window_boundaries(self):
        self.assertFalse(ns.is_night(dt(h=22, mi=59), ON))
        self.assertTrue(ns.is_night(dt(h=23), ON))
        self.assertTrue(ns.is_night(dt(d=15, h=0), ON))
        self.assertTrue(ns.is_night(dt(d=15, h=7, mi=59), ON))
        self.assertFalse(ns.is_night(dt(d=15, h=8), ON))
        self.assertFalse(ns.is_night(dt(h=23), OFF))

    def test_period_and_wake(self):
        self.assertEqual(ns.period_key(dt(h=23, mi=30)), "2026-12-15")
        self.assertEqual(ns.period_key(dt(d=15, h=2)), "2026-12-15")
        self.assertEqual(ns.wake_at(dt(h=23, mi=30)),
                         dt(d=15, h=8))
        self.assertEqual(ns.seconds_until_wake(dt(h=23)), 9 * 3600)

    def test_overlap(self):
        start = int(dt(h=22).timestamp() * 1000)
        end = int(dt(d=15, h=9).timestamp() * 1000)
        self.assertEqual(ns.sleep_overlap_secs(start, end, ON),
                         9 * 3600)
        self.assertEqual(ns.sleep_overlap_secs(start, end, OFF), 0)


class TickTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "state.json")
        env = mock.patch.dict(os.environ, ON)
        env.start()
        self.addCleanup(env.stop)

    def test_sleep_then_morning_greeting_once(self):
        sent = []
        r = ns.tick(dt(h=23, mi=5), path=self.path,
                    count_fn=lambda: 3,
                    send_fn=lambda t: sent.append(t) or True)
        self.assertTrue(r["sleeping"])
        self.assertEqual(r["transition"], "sleep_start")
        r = ns.tick(dt(h=23, mi=6), path=self.path,
                    count_fn=lambda: 3,
                    send_fn=lambda t: sent.append(t) or True)
        self.assertIsNone(r["transition"])  # 幂等
        r = ns.tick(dt(d=15, h=8, mi=1), path=self.path,
                    count_fn=lambda: 3,
                    send_fn=lambda t: sent.append(t) or True)
        self.assertFalse(r["sleeping"])
        self.assertTrue(r["greeted"])
        self.assertEqual(sent, ["晚安。", "早安。夜间积压 3 条消息，我开始处理了。"])
        r = ns.tick(dt(d=15, h=8, mi=2), path=self.path,
                    count_fn=lambda: 3,
                    send_fn=lambda t: sent.append(t) or True)
        self.assertEqual(
            sent, ["晚安。", "早安。夜间积压 3 条消息，我开始处理了。"])

    def test_no_backlog_still_morning_greeting(self):
        sent = []
        ns.tick(dt(h=23, mi=5), path=self.path,
                count_fn=lambda: 0,
                send_fn=lambda t: sent.append(t) or True)
        r = ns.tick(dt(d=15, h=8, mi=1), path=self.path,
                    count_fn=lambda: 0,
                    send_fn=lambda t: sent.append(t) or True)
        self.assertEqual(sent, ["晚安。", "早安。"])
        self.assertEqual(r["transition"], "sleep_end")

    def test_greeting_failure_retries(self):
        ns.tick(dt(h=23, mi=5), path=self.path,
                count_fn=lambda: 1, send_fn=lambda t: True)
        r = ns.tick(dt(d=15, h=8, mi=1), path=self.path,
                    count_fn=lambda: 1,
                    send_fn=lambda t: (_ for _ in ()).throw(
                        RuntimeError("boom")))
        self.assertFalse(r["greeted"])
        r = ns.tick(dt(d=15, h=8, mi=2), path=self.path,
                    count_fn=lambda: 1, send_fn=lambda t: True)
        self.assertTrue(r["greeted"])


class GuardAndQueueTest(unittest.TestCase):
    def test_wait_next_sleeps(self):
        rows, timed_out = wait_next.wait(
            timeout=5, night_fn=lambda: True,
            touch_fn=lambda s: None, clear_fn=lambda: None)
        self.assertEqual(rows, [])
        self.assertTrue(timed_out)

    def test_watchdog_and_retry_silent_at_night(self):
        with mock.patch.dict(os.environ, ON):
            night_ts = int(dt(h=23, mi=30).timestamp())
            self.assertEqual(
                queue_api.watchdog_once(now=night_ts), (0, 0))
            self.assertEqual(
                queue_api.retry_failed_replies(now=night_ts),
                (0, 0, 0))

    def test_probe_events_registered(self):
        for ev in ("sleep_start", "sleep_end", "wake_greeting"):
            self.assertIn(ev, probe_mod.EVENTS)


class ProbeDiagnoseTest(unittest.TestCase):
    def test_night_wait_not_blocking(self):
        create = int(dt(h=23, mi=30).timestamp() * 1000)
        claim = int(dt(d=15, h=8).timestamp() * 1000) + 5000
        row = {"id": 1, "create_time_ms": create,
               "first_claimed_at": claim,
               "reply_started_at": claim + 5000,
               "replied_at": claim + 8000,
               "status": "done", "content": "夜里的问题",
               "reply_text": "答"}
        with mock.patch.dict(os.environ, ON):
            self.assertIsNone(latency_probe.diagnose(row, []))


if __name__ == "__main__":
    unittest.main()
