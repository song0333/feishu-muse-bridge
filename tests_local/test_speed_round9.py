"""速度第九轮：守窗覆盖保障 + 回执覆盖机械化。

auto interim 判定：长任务/媒体/任务型选项自动回执，
simple 短问答与 send_failed 不发；只发批次最新行。
"""
import harness  # noqa: F401

import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "tools_local"))
import guard_coverage  # noqa: E402
import wait_next  # noqa: E402


def row(**kw):
    base = {"id": 1, "message_type": "text", "content": "在吗",
            "status": "new", "simple": True,
            "media_kind": None, "media_long": False,
            "claim_token": "t"}
    base.update(kw)
    return base


class TestAutoInterim(unittest.TestCase):
    def test_simple_no_interim(self):
        self.assertFalse(wait_next.needs_auto_interim(row()))

    def test_task_and_media_interim(self):
        self.assertTrue(wait_next.needs_auto_interim(row(
            content="查一下最新版本", simple=False)))
        self.assertTrue(wait_next.needs_auto_interim(row(
            content="生成四张照片", simple=False,
            media_kind="image", media_long=True)))
        self.assertTrue(wait_next.needs_auto_interim(row(
            message_type="card_action",
            content='{"decision": "做短答气泡优化"}',
            simple=False)))

    def test_send_failed_and_switch(self):
        self.assertFalse(wait_next.needs_auto_interim(row(
            content="查一下", simple=False,
            status="send_failed")))
        with mock.patch.dict(os.environ,
                             {"FEISHU_AUTO_INTERIM": "0"}):
            self.assertFalse(wait_next.needs_auto_interim(row(
                content="查一下", simple=False)))

    def test_send_only_latest_and_marks(self):
        sent = []
        rows = [row(id=1, content="查一下", simple=False),
                row(id=2, content="整理成文档", simple=False)]
        out = wait_next.send_auto_interim(
            rows, lambda i, t, x: sent.append((i, x)) or True)
        self.assertEqual([s[0] for s in sent], [2])
        self.assertTrue(out[-1]["auto_interim"])
        self.assertNotIn("auto_interim", out[0])


class TestGuardCoverage(unittest.TestCase):
    def test_coverage_shape(self):
        cov = guard_coverage.coverage(now=1797144000)
        self.assertIn("slot1", cov)
        self.assertIn("needs_revive", cov)
        self.assertIsInstance(cov["daytime"], bool)


if __name__ == "__main__":
    unittest.main()


class TestAnomalyProbe(unittest.TestCase):
    def test_summary_and_card(self):
        import anomaly_probe
        text, options = anomaly_probe.summarize("auth_expired")
        self.assertIn("过期", text)
        self.assertIn("解决办法", text)
        self.assertEqual(options[0], "重跑授权")
        card = anomaly_probe.reply_with_card("send_failed")
        self.assertIn("选项：重发一次|先不发", card)
