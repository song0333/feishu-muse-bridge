"""速度第六轮：旁聊常驻守窗优化离线测试。"""
import harness  # noqa: F401

import json
import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import guard_state  # noqa: E402
import latency_probe  # noqa: E402
import wait_next  # noqa: E402

from test_market_weather_shell import ShellBase  # noqa: E402


def _db(rows):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
        "message_type TEXT, content TEXT, source TEXT, "
        "status TEXT, message_id TEXT, create_time_ms INTEGER)")
    conn.executemany("INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
                     rows)
    conn.commit()
    conn.close()
    return path


class TestWaitNextClaim(unittest.TestCase):
    def test_simple_flag_and_auto_claim(self):
        path = _db([(1, "text", "在吗", "wss", "new", "om1", 1000),
                    (2, "text", "帮我生成一个视频", "wss", "new",
                     "om2", 2000)])
        rows, timed_out = wait_next.wait(
            timeout=1, interval=0.01, path=path, claim=True,
            claim_fn=lambda rid: f"tok{rid}",
            touch_fn=lambda s: True, clear_fn=lambda: True,
            guard_fn=lambda slot: {"rounds": 1, "rollover": False})
        self.assertFalse(timed_out)
        self.assertTrue(rows[0]["simple"])
        self.assertFalse(rows[1]["simple"])
        self.assertEqual(rows[0]["claim_token"], "tok1")
        self.assertEqual(rows[0]["message_id"], "om1")

    def test_auto_claim_all_stolen_keeps_waiting(self):
        path = _db([(1, "text", "在吗", "wss", "new", "om1", 1000)])
        rows, timed_out = wait_next.wait(
            timeout=0.05, interval=0.01, path=path, claim=True,
            claim_fn=lambda rid: None,
            touch_fn=lambda s: True, clear_fn=lambda: True,
            guard_fn=lambda slot: {"rounds": 1, "rollover": False})
        self.assertTrue(timed_out)
        self.assertEqual(rows, [])

    def test_rollover_flag_on_first_row(self):
        path = _db([(1, "text", "在吗", "wss", "new", "om1", 1000)])
        rows, _ = wait_next.wait(
            timeout=1, interval=0.01, path=path,
            touch_fn=lambda s: True, clear_fn=lambda: True,
            guard_fn=lambda slot: {"rounds": 200, "rollover": True})
        self.assertTrue(rows[0]["rollover"])
        self.assertEqual(rows[0]["guard_rounds"], 200)

    def test_slot_heartbeat_path(self):
        self.assertIsNone(wait_next.heartbeat_path_for(1))
        self.assertTrue(
            wait_next.heartbeat_path_for(2).endswith(
                "worker_heartbeat2.json"))


class TestGuardState(unittest.TestCase):
    def test_rounds_and_rollover(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        os.unlink(path)
        os.environ["FEISHU_GUARD_MAX_ROUNDS"] = "3"
        try:
            self.assertFalse(
                guard_state.record_hit(now=1000, path=path)["rollover"])
            guard_state.record_hit(now=1001, path=path)
            state = guard_state.record_hit(now=1002, path=path)
            self.assertEqual(state["rounds"], 3)
            self.assertTrue(state["rollover"])
        finally:
            os.environ.pop("FEISHU_GUARD_MAX_ROUNDS", None)


class TestProbeGuard(unittest.TestCase):
    def test_guard_classify_and_tier(self):
        row = {"handled_by": "guard", "message_type": "text",
               "status": "done", "create_time_ms": 1_000_000,
               "first_claimed_at": 1_000_500,
               "first_frame_at": 1_003_000,
               "replied_at": 1_006_000}
        self.assertEqual(latency_probe.classify(row), "旁聊守窗")
        lines = "\n".join(latency_probe.tier_lines([row]))
        self.assertIn("⑤ 旁聊守窗首帧<=5s：1/1", lines)
        self.assertIn("认领<=2s：1/1", lines)


class TestShellRevive(ShellBase):
    SCRIPT = "feishu-new-message.sh"

    def test_revive_guard_payload_when_heartbeat_stale(self):
        self.make_db()
        rid = self.insert(content="连发短问题")
        self._write(os.path.join(self.bridge, ".env"),
                    "FEISHU_GUARD_CHAT_ID=chat-guard-1\n")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"revive_guard":true', out)
        self.assertIn('"guard_chat_id":"chat-guard-1"', out)

    def test_slot2_waiting_heartbeat_suppresses(self):
        self.make_db()
        self.insert(content="连发短问题")
        self._write(
            os.path.join(self.bridge, "worker_heartbeat2.json"),
            json.dumps({"pid": 4243, "state": "waiting",
                        "updated_at": self.now - 3}))
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: worker heartbeat fresh", out)
        self.assertNotIn("WAKE:", out)


class TestPromptRound6(unittest.TestCase):
    def test_guard_contract(self):
        with open(os.path.join(
                harness.BRIDGE_DIR, "hooks",
                "feishu-new-message.prompt.marley.md"),
                encoding="utf-8") as f:
            prompt = f.read()
        for needle in ("旁聊常驻守窗（第六轮", "wait_next.py --timeout 900 --claim",
                       "--by guard", "rollover=true", "revive_guard=true"):
            self.assertIn(needle, prompt)


if __name__ == "__main__":
    unittest.main()
