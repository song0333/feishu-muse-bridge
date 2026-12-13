"""速度第七轮：扩大快路径（2026-12-13 机主飞书点选）。

覆盖：中文数字四则、百分比/打折、单位换算、周几日期、
年份信息、随机小工具、桥延迟、新增寒暄；带指代/追问的
整句不命中；wait_next 快路径优先（守窗不抢快路径行）。
"""
import harness  # noqa: F401

import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import wait_next  # noqa: E402

from feishu_bridge.tools import fast_path  # noqa: E402
from feishu_bridge.tools.fast_path import (  # noqa: E402
    execute_command, match_command)


class TestRound7Match(unittest.TestCase):
    def test_new_commands_hit(self):
        cases = {
            "二加二等于几": "cn_calc",
            "一百二十三加七": "cn_calc",
            "三乘四": "cn_calc",
            "十除以二": "cn_calc",
            "100的20%是多少": "percent",
            "20%的100是多少": "percent",
            "200打八折多少钱": "discount",
            "200元打7.5折": "discount",
            "5公里等于多少米": "unit",
            "90分钟等于多少小时": "unit",
            "100摄氏度等于多少华氏度": "unit",
            "下周一几号": "weekday_date",
            "这周六几号": "weekday_date",
            "今年第几天": "year_info",
            "今年还剩多少天": "year_info",
            "距离元旦还有多少天": "year_info",
            "抛硬币": "random",
            "掷骰子": "random",
            "随机数": "random",
            "桥延迟": "latency",
            "吃了吗": "greeting",
            "干嘛呢": "greeting",
            "今天几号星期几": "time",
        }
        for q, cmd in cases.items():
            m = match_command(q)
            self.assertIsNotNone(m, q)
            self.assertEqual(m[0], cmd, q)

    def test_contextual_not_hit(self):
        for q in ("西安呢", "刚才那个方案速度怎么样",
                  "帮我算一下二加二的原理", "下周一有什么安排",
                  "抛硬币决定去不去旅游", "今年还剩多少天假期",
                  "200打八折后和300打七折哪个便宜"):
            self.assertIsNone(match_command(q), q)

    def test_execute_values(self):
        self.assertEqual(
            execute_command(*match_command("二加二等于几")),
            "2 + 2 = 4")
        self.assertEqual(
            execute_command(*match_command("一百二十三加七")),
            "123 + 7 = 130")
        self.assertEqual(
            execute_command(*match_command("100的20%是多少")),
            "100 的 20% = 20")
        self.assertEqual(
            execute_command(*match_command("200打八折多少钱")),
            "200 元打 8 折 = 160 元")
        self.assertEqual(
            execute_command(*match_command("5公里等于多少米")),
            "5公里 = 5000米")
        self.assertEqual(
            execute_command(*match_command("90分钟等于多少小时")),
            "90分钟 = 1.5小时")
        with self.assertRaises(ValueError):
            execute_command(*match_command("5公里等于多少斤"))
        with self.assertRaises(ValueError):
            execute_command(*match_command("五除以零"))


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


class TestWaitNextFastFirst(unittest.TestCase):
    def _wait(self, path, fast_fn, claim_fn=None):
        return wait_next.wait(
            timeout=0.2, interval=0.01, path=path, claim=True,
            claim_fn=claim_fn or (lambda rid: f"tok{rid}"),
            fast_fn=fast_fn,
            touch_fn=lambda s: True, clear_fn=lambda: True,
            guard_fn=lambda slot: {"rounds": 1, "rollover": False})

    def test_fast_row_handled_inline_not_claimed(self):
        # 快路径行被内联处理后继续守窗，不唤醒 agent；
        # 同批普通行照常预认领返回。
        path = _db([(1, "text", "在吗", "wss", "new", "om1", 1000),
                    (2, "text", "帮我写个方案", "wss", "new",
                     "om2", 2000)])
        handled = []
        rows, timed_out = self._wait(
            path, fast_fn=lambda row: handled.append(row["id"])
            or True)
        self.assertFalse(timed_out)
        self.assertEqual(handled, [1])
        self.assertEqual([r["id"] for r in rows], [2])
        self.assertEqual(rows[0]["claim_token"], "tok2")

    def test_fast_fallback_claims_for_agent(self):
        path = _db([(1, "text", "在吗", "wss", "new", "om1", 1000)])
        rows, timed_out = self._wait(
            path, fast_fn=lambda row: False)
        self.assertFalse(timed_out)
        self.assertEqual(rows[0]["claim_token"], "tok1")

    def test_non_fast_row_never_calls_fast(self):
        path = _db([(1, "text", "帮我写个方案", "wss", "new",
                     "om1", 1000)])
        called = []
        rows, _ = self._wait(
            path, fast_fn=lambda row: called.append(row["id"]))
        self.assertEqual(called, [])
        self.assertEqual(rows[0]["id"], 1)

    def test_run_fast_path_restores_env(self):
        # 回归：内联快路径的天气异步/缓存开关不得泄漏到
        # 同进程后续逻辑（曾串扰后续用例并污染真实缓存）
        from unittest import mock
        seen = {}

        def fake_handle(row_id):
            seen["async"] = os.environ.get(
                "FEISHU_FAST_ASYNC_WEATHER")
            seen["cache"] = os.environ.get("FEISHU_FAST_CACHE")
            return 0

        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FEISHU_FAST_ASYNC_WEATHER", None)
            os.environ.pop("FEISHU_FAST_CACHE", None)
            with mock.patch.object(fast_path, "cmd_handle",
                                   fake_handle):
                self.assertTrue(
                    wait_next.run_fast_path({"id": 1}))
            self.assertEqual(seen, {"async": "1", "cache": "1"})
            self.assertNotIn("FEISHU_FAST_ASYNC_WEATHER",
                             os.environ)
            self.assertNotIn("FEISHU_FAST_CACHE", os.environ)
        # 显式关闭（harness 默认 0）不被覆盖
        with mock.patch.object(fast_path, "cmd_handle",
                               fake_handle):
            self.assertTrue(wait_next.run_fast_path({"id": 1}))
        self.assertEqual(seen, {"async": "0", "cache": "0"})

    def test_eligibility(self):
        base = {"id": 1, "message_type": "text", "content": "在吗",
                "source": "wss", "status": "new"}
        self.assertTrue(wait_next.fast_eligible(base))
        self.assertTrue(wait_next.fast_eligible(
            {**base, "content": "/stop"}))
        self.assertTrue(wait_next.fast_eligible(
            {**base, "content": "今日日报"}))
        self.assertFalse(wait_next.fast_eligible(
            {**base, "content": "帮我写个方案"}))
        self.assertFalse(wait_next.fast_eligible(
            {**base, "source": "backfill"}))
        self.assertFalse(wait_next.fast_eligible(
            {**base, "status": "send_failed"}))
        self.assertFalse(wait_next.fast_eligible(
            {**base, "message_type": "card_action",
             "content": "{}"}))


if __name__ == "__main__":
    unittest.main()
