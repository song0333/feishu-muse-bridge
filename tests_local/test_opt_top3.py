"""前三件优化（2026-12-14）：无人接治理 / simple 硬限 /
池路由均衡。边界、异常、回归（夜间不误拉起、豁免不截断）。"""
import os
import sqlite3
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tools_local"))

from feishu_bridge.core import guard_health as gh  # noqa: E402
from feishu_bridge.core import pool_balance as pb  # noqa: E402
from feishu_bridge.core import probe  # noqa: E402
from feishu_bridge.core.reply_length import (  # noqa: E402
    count_sentences, enforce_simple_reply, is_simple_content,
    split_sentences)
import latency_probe  # noqa: E402

NOW = 1_000_000_000_000


def hb(slot, state="waiting", age=5, configured=True):
    return {"slot": slot, "state": state, "age_s": age,
            "configured": configured}


def row(rid, simple, age_ms=0):
    return {"id": rid, "simple": simple,
            "create_time_ms": NOW - age_ms}


class GuardHealthTest(unittest.TestCase):
    def test_waiting_fresh_young_row_none(self):
        d = gh.assess([hb(1), hb(2)], 1, 3)
        self.assertEqual(d["action"], "none")

    def test_waiting_stale_temp_wake(self):
        d = gh.assess([hb(1), hb(2, age=999)], 1, 120)
        self.assertEqual(d["action"], "temp_wake")
        self.assertTrue(d["no_receiver"])
        self.assertEqual(d["revive_slots"], [2])

    def test_waiting_boundary_15(self):
        self.assertEqual(
            gh.assess([hb(1)], 1, 15)["action"], "none")
        self.assertEqual(
            gh.assess([hb(1)], 1, 16)["action"], "temp_wake")

    def test_all_expired_revive_both(self):
        d = gh.assess([hb(1, age=999), hb(2, age=None)], 2, 90)
        self.assertEqual(d["action"], "revive")
        self.assertEqual(d["revive_slots"], [1, 2])
        self.assertTrue(d["no_receiver"])

    def test_unconfigured_slot_not_revived(self):
        d = gh.assess([hb(1, age=999),
                       hb(2, age=999, configured=False)], 1, 90)
        self.assertEqual(d["revive_slots"], [1])

    def test_pool_busy_temp_after_30(self):
        busy = [hb(1, "processing"), hb(2, "processing")]
        self.assertEqual(
            gh.assess(busy, 3, 29, processing_count=2)["action"],
            "none")
        d = gh.assess(busy, 3, 30, processing_count=2)
        self.assertEqual(d["action"], "temp_wake")

    def test_one_expired_revive_no_alarm(self):
        d = gh.assess([hb(1, "processing"), hb(2, age=999)],
                      1, 5, processing_count=1)
        self.assertEqual(d["action"], "revive")
        self.assertFalse(d["no_receiver"])

    def test_night_never_revives(self):
        for age in (0, 9999):
            d = gh.assess([hb(1, age=999)], 5, age, night=True)
            self.assertEqual(d["action"], "none")
            self.assertFalse(d["no_receiver"])
        self.assertFalse(gh.cap_bypass(9999, night=True))
        self.assertFalse(gh.backoff_override(False, 9999,
                                             night=True))

    def test_no_unclaimed_none(self):
        self.assertEqual(
            gh.assess([hb(1, age=999)], 0, 999)["action"], "none")

    def test_future_heartbeat_not_fresh(self):
        d = gh.assess([hb(1, age=-100)], 1, 90)
        self.assertEqual(d["action"], "revive")

    def test_cap_bypass_and_backoff(self):
        self.assertFalse(gh.cap_bypass(59))
        self.assertTrue(gh.cap_bypass(60))
        self.assertFalse(gh.backoff_override(True, 999))
        self.assertFalse(gh.backoff_override(False, 29))
        self.assertTrue(gh.backoff_override(False, 30))

    def test_record_no_receiver_dedupe(self):
        conn = sqlite3.connect(":memory:")
        self.assertTrue(gh.record_no_receiver(conn, 7, "age90s"))
        self.assertFalse(gh.record_no_receiver(conn, 7, "age99s"))
        self.assertTrue(gh.record_no_receiver(conn, 8, "age90s"))
        n = conn.execute(
            "SELECT COUNT(*) FROM probe_events "
            "WHERE event='no_receiver'").fetchone()[0]
        self.assertEqual(n, 2)
        conn.close()

    def test_probe_events_registered(self):
        self.assertIn("no_receiver", probe.EVENTS)
        self.assertIn("simple_trimmed", probe.EVENTS)

    def test_main_record_and_bad_args(self):
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "m.db")
            self.assertEqual(
                gh.main(["record", db, "3", "age90s"]), 0)
            self.assertEqual(
                gh.main(["record", db, "3", "age90s"]), 1)
        self.assertEqual(gh.main([]), 2)
        self.assertEqual(gh.main(["record", "/nonexistent/x.db",
                                   "bad"]), 1)


class ReplyLengthTest(unittest.TestCase):
    def test_simple_detection(self):
        self.assertTrue(is_simple_content("text", "你好"))
        self.assertFalse(is_simple_content("text", "生成图片"))
        self.assertFalse(is_simple_content("image", "你好"))
        self.assertFalse(is_simple_content("text", "长" * 61))
        self.assertFalse(is_simple_content("text", ""))

    def test_sentence_split_decimal_and_newline(self):
        self.assertEqual(
            count_sentences("价格3.14元。好的！\n没问题"), 3)
        self.assertEqual(split_sentences(""), [])
        self.assertEqual(count_sentences("没有句读"), 1)

    def test_within_limit_untouched(self):
        text, trimmed, _ = enforce_simple_reply(
            "text", "你好", "你好。今天不错。")
        self.assertFalse(trimmed)
        self.assertEqual(text, "你好。今天不错。")

    def test_over_sentences_trimmed_to_3(self):
        text, trimmed, reason = enforce_simple_reply(
            "text", "怎么样", "一。二。三。四。五。")
        self.assertTrue(trimmed)
        self.assertEqual(text, "一。二。三。")
        self.assertIn("sents5->3", reason)

    def test_over_chars_sentence_boundary(self):
        long = "甲" * 80 + "。" + "乙" * 80 + "。"
        text, trimmed, _ = enforce_simple_reply(
            "text", "怎么样", long)
        self.assertTrue(trimmed)
        self.assertLessEqual(len(text), 150)
        self.assertTrue(text.endswith("。"))

    def test_single_huge_sentence_hard_cut(self):
        text, trimmed, _ = enforce_simple_reply(
            "text", "怎么样", "甲" * 300)
        self.assertTrue(trimmed)
        self.assertLessEqual(len(text), 150)
        self.assertTrue(text.endswith("…"))

    def test_exempt_markers_and_structure(self):
        for reply in ("结论。展开。细节。更多。\n选项：好|不好",
                      "看这个 https://example.com 。二。三。四。",
                      "- 一\n- 二\n- 三\n- 四",
                      "用 `code` 吧。二。三。四。"):
            text, trimmed, _ = enforce_simple_reply(
                "text", "怎么样", reply)
            self.assertFalse(trimmed, reply)
            self.assertEqual(text, reply)

    def test_huge_reply_exempt_not_destroyed(self):
        text, trimmed, _ = enforce_simple_reply(
            "text", "你好", "长" * 13000)
        self.assertFalse(trimmed)
        self.assertEqual(len(text), 13000)

    def test_non_simple_and_placeholder_untouched(self):
        long = "一。二。三。四。五。"
        for mt, content in (("text", "帮我调研一下这个方案"),
                            ("image", "看图")):
            self.assertFalse(
                enforce_simple_reply(mt, content, long)[1])
        self.assertFalse(enforce_simple_reply(
            "text", "你好", "(已合并回复)")[1])
        self.assertFalse(enforce_simple_reply(
            "text", "你好", "")[1])


class PoolBalanceTest(unittest.TestCase):
    def test_slot1_simple_first_old_first(self):
        rows = [row(1, True, 1000), row(2, True, 9000),
                row(3, False, 20000)]
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 1, NOW)],
            [2, 1, 3])

    def test_slot1_long_fallback_only_old(self):
        rows = [row(1, False, 5000)]
        self.assertEqual(pb.route_rows(rows, 1, NOW), [])
        rows = [row(1, False, 10000)]
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 1, NOW)], [1])

    def test_slot2_work_first_simple_waits(self):
        rows = [row(1, True, 6000), row(2, False, 1000)]
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 2, NOW)], [2])

    def test_slot2_shares_old_simple_15s(self):
        rows = [row(1, True, 15000), row(2, False, 1000)]
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 2, NOW)],
            [2, 1])

    def test_slot2_shares_simple_backlog(self):
        rows = [row(i, True, 1000) for i in (1, 2, 3)]
        self.assertEqual(
            len(pb.route_rows(rows, 2, NOW)), 3)
        rows = [row(i, True, 1000) for i in (1, 2)]
        self.assertEqual(pb.route_rows(rows, 2, NOW), [])

    def test_slot3_temp_all_simple_first(self):
        rows = [row(1, False, 9000), row(2, True, 1000)]
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 3, NOW)],
            [2, 1])

    def test_unknown_slot_and_empty(self):
        rows = [row(1, True)]
        self.assertEqual(pb.route_rows(rows, 9, NOW), rows)
        self.assertEqual(pb.route_rows([], 1, NOW), [])
        self.assertEqual(pb.route_rows(None, 1, NOW), [])

    def test_missing_create_time_age_zero(self):
        rows = [{"id": 1, "simple": False}]
        self.assertEqual(pb.route_rows(rows, 1, NOW), [])
        self.assertEqual(
            [r["id"] for r in pb.route_rows(rows, 2, NOW)], [1])

    def test_balance_metrics_imbalanced(self):
        m = pb.balance_metrics({
            1: [{"simple": True}] * 2,
            2: [{"simple": False}] * 18})
        self.assertEqual(m["total"], 20)
        self.assertTrue(m["imbalanced"])
        self.assertAlmostEqual(m["slots"][1]["share"], 0.1)
        self.assertEqual(m["slots"][1]["simple_share"], 1.0)

    def test_balance_metrics_balanced_and_small(self):
        m = pb.balance_metrics({
            1: [{"simple": True}] * 10,
            2: [{"simple": False}] * 10})
        self.assertFalse(m["imbalanced"])
        m = pb.balance_metrics({1: [], 2: [{"simple": True}]})
        self.assertFalse(m["imbalanced"])  # 样本太小不判
        self.assertEqual(m["slots"][1]["share"], 0.0)


class ProbeIntegrationTest(unittest.TestCase):
    def test_diagnose_no_receiver_cause(self):
        r = {"id": 9, "status": "done",
             "create_time_ms": NOW - 200_000,
             "first_claimed_at": NOW - 1000,
             "replied_at": NOW, "content": "你好",
             "reply_text": "你好。"}
        d = latency_probe.diagnose(
            r, [{"event": "no_receiver", "ts_ms": NOW,
                 "detail": "age90s"}], now_ms=NOW)
        self.assertEqual(d["cause"], "无人接")

    def test_pool_lines_balance(self):
        done = []
        for i in range(2):
            done.append({"handled_by": "guard:slot1",
                         "message_type": "text", "content": "你好",
                         "create_time_ms": 1000,
                         "replied_at": 6000})
        for i in range(18):
            done.append({"handled_by": "guard:slot2",
                         "message_type": "text",
                         "content": "帮我调研一下这个方案的细节",
                         "create_time_ms": 1000,
                         "replied_at": 21000})
        text = "\n".join(latency_probe.pool_lines(done))
        self.assertIn("占比10%", text)
        self.assertIn("不均衡", text)


if __name__ == "__main__":
    unittest.main()
