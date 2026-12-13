"""守窗 heartbeat + wait_next A 批离线测试。"""
import harness  # noqa: F401

import json
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import wait_next  # noqa: E402

from feishu_bridge.core import worker_heartbeat  # noqa: E402


class HeartbeatTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="hb-test-")
        self.path = os.path.join(self.tmp, "worker_heartbeat.json")

    def test_touch_read_fresh(self):
        self.assertTrue(worker_heartbeat.touch(
            state="waiting", pid=111, path=self.path, now=1000))
        data = worker_heartbeat.read(self.path)
        self.assertEqual(data["state"], "waiting")
        self.assertEqual(data["pid"], 111)
        self.assertTrue(worker_heartbeat.is_fresh(
            self.path, now=1019))
        self.assertFalse(worker_heartbeat.is_fresh(
            self.path, now=1021))

    def test_missing_and_corrupt_not_fresh(self):
        self.assertFalse(worker_heartbeat.is_fresh(self.path, now=1))
        with open(self.path, "w") as f:
            f.write("not json")
        self.assertIsNone(worker_heartbeat.read(self.path))
        self.assertFalse(worker_heartbeat.is_fresh(self.path, now=1))

    def test_clear_only_own_pid(self):
        worker_heartbeat.touch(pid=111, path=self.path, now=1000)
        self.assertFalse(worker_heartbeat.clear(pid=222,
                                                path=self.path))
        self.assertTrue(os.path.exists(self.path))
        self.assertTrue(worker_heartbeat.clear(pid=111,
                                               path=self.path))
        self.assertFalse(os.path.exists(self.path))
        # 不存在时 clear 视为成功
        self.assertTrue(worker_heartbeat.clear(pid=111,
                                               path=self.path))

    def test_processing_renewal_extends_freshness(self):
        # 处理期续租：touch processing 刷新 updated_at
        worker_heartbeat.touch(state="processing", pid=111,
                               path=self.path, now=1000)
        worker_heartbeat.touch(state="processing", pid=111,
                               path=self.path, now=1015)
        self.assertTrue(worker_heartbeat.is_fresh(
            self.path, now=1034))
        self.assertEqual(worker_heartbeat.read(self.path)["state"],
                         "processing")


class WaitNextHeartbeatTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wait-test-")
        self.db = os.path.join(self.tmp, "messages.db")
        conn = sqlite3.connect(self.db)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
            "message_type TEXT, content TEXT, source TEXT, "
            "status TEXT)")
        conn.commit()
        conn.close()
        self.hb = os.path.join(self.tmp, "worker_heartbeat.json")

    def test_wait_touches_waiting_then_processing_on_hit(self):
        conn = sqlite3.connect(self.db)
        conn.execute(
            "INSERT INTO messages VALUES (1,'text','hi','wss','new')")
        conn.commit()
        conn.close()
        rows, timed_out = wait_next.wait(
            timeout=1, interval=0.05, path=self.db,
            heartbeat_path=self.hb)
        self.assertFalse(timed_out)
        self.assertEqual(len(rows), 1)
        data = worker_heartbeat.read(self.hb)
        self.assertEqual(data["state"], "processing")
        self.assertTrue(worker_heartbeat.is_fresh(self.hb))

    def test_wait_timeout_clears_heartbeat(self):
        rows, timed_out = wait_next.wait(
            timeout=0.2, interval=0.05, path=self.db,
            heartbeat_path=self.hb)
        self.assertTrue(timed_out)
        self.assertFalse(os.path.exists(self.hb))


if __name__ == "__main__":
    unittest.main()
