"""媒体长任务等待感：media_long 标记 + 双守窗自动开槽。"""
import harness  # noqa: F401

import json
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import wait_next  # noqa: E402

from test_market_weather_shell import ShellBase  # noqa: E402


class TestMediaKind(unittest.TestCase):
    def test_classify(self):
        self.assertEqual(wait_next.media_kind("帮我画一张猫"), "image")
        self.assertEqual(wait_next.media_kind("生成视频看看"), "video")
        self.assertEqual(wait_next.media_kind("用语音讲故事"), "tts")
        self.assertIsNone(wait_next.media_kind("现在几点"))

    def test_pending_rows_flag(self):
        fd, path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        conn = sqlite3.connect(path)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
            "message_type TEXT, content TEXT, source TEXT, "
            "status TEXT, message_id TEXT, create_time_ms INTEGER)")
        conn.executemany(
            "INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
            [(1, "text", "画一张卡皮巴拉", "wss", "new", "om1", 1),
             (2, "text", "在吗", "wss", "new", "om2", 2)])
        conn.commit()
        rows = wait_next.pending_rows(conn)
        conn.close()
        os.unlink(path)
        self.assertTrue(rows[0]["media_long"])
        self.assertEqual(rows[0]["media_kind"], "image")
        self.assertFalse(rows[0]["simple"])
        self.assertFalse(rows[1]["media_long"])


class TestShellMediaPayload(ShellBase):
    SCRIPT = "feishu-new-message.sh"

    def _hb(self, state, age=3):
        self._write(os.path.join(self.bridge, "worker_heartbeat.json"),
                    json.dumps({"pid": 4242, "state": state,
                                "updated_at": self.now - age}))

    def test_media_long_payload(self):
        self.make_db()
        rid = self.insert(content="帮我画一张猫")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"media_long":true', out)
        self.assertIn('"media_kind":"image"', out)
        self.assertIn('"simple":false', out)
        self.assertIn('"guard_slot":1', out)

    def test_parallel_wake_guard_slot2(self):
        self.make_db()
        self.insert(content="帮我生成语音故事", status="processing",
                    claimed_at=self.now - 90)
        rid = self.insert(content="现在几点来着，顺便聊聊")
        self._hb("processing")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"parallel":true', out)
        self.assertIn('"guard_slot":2', out)


class TestPromptMedia(unittest.TestCase):
    def test_media_contract(self):
        with open(os.path.join(
                harness.BRIDGE_DIR, "hooks",
                "feishu-new-message.prompt.marley.md"),
                encoding="utf-8") as f:
            prompt = f.read()
        for needle in ("媒体长任务等待感硬流程", "在画了，好了发你",
                       "在生成视频了，好了发你",
                       "在合成语音了，好了发你",
                       "回执发出前禁止调媒体工具",
                       "send_image", "guard_slot=2",
                       "--slot 2", "双守窗自动开槽"):
            self.assertIn(needle, prompt)


if __name__ == "__main__":
    unittest.main()
