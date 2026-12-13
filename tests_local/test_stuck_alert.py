"""卡住告警误报修复 + interim/阶段说明普通文本气泡。

实测 id88：生成四张照片总 460s、生成段 382s，processing
满 180s 触发「处理卡住了正在重试」误报；且「生成四张照片」
此前三处分类都没命中 media_long。
"""
import harness  # noqa: F401

import json
import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import wait_next  # noqa: E402

from feishu_bridge.core import queue_api  # noqa: E402
from feishu_bridge.core.task_kind import is_long_task, media_kind  # noqa: E402
from feishu_bridge.tools import fast_path  # noqa: E402
from test_queue_fast import QueueBase  # noqa: E402


class TestClassify(unittest.TestCase):
    def test_media_variants(self):
        self.assertEqual(media_kind("生成四张照片发给我"), "image")
        self.assertEqual(media_kind("来几张写真"), "image")
        self.assertEqual(media_kind("做个短片"), "video")
        self.assertEqual(media_kind("生成一段语音"), "tts")
        self.assertIsNone(media_kind("这张照片里是什么"))
        self.assertIsNone(media_kind("现在几点"))
        self.assertTrue(is_long_task("整理一下训练报告存进多维表格"))
        self.assertFalse(is_long_task("在吗"))
        # wait_next 同口径
        self.assertEqual(wait_next.media_kind("生成四张照片"), "image")


class TestStuckDecision(unittest.TestCase):
    NOW = 2_000_000

    def row(self, content, age, status="processing", **kw):
        r = {"content": content, "status": status,
             "first_claimed_at": (self.NOW - age) * 1000,
             "create_time_ms": (self.NOW - age) * 1000,
             "claimed_at": self.NOW - age}
        r.update(kw)
        return r

    def test_id88_media_382s_progress_not_stuck(self):
        action, _ = fast_path._stuck_decision(
            self.row("生成四张照片发给我", 382), self.NOW, False)
        self.assertEqual(action, "progress")

    def test_media_under_progress_silent(self):
        action, _ = fast_path._stuck_decision(
            self.row("生成四张照片", 200), self.NOW, False)
        self.assertEqual(action, "suppress")

    def test_normal_300s_silent_700s_stuck(self):
        self.assertEqual(fast_path._stuck_decision(
            self.row("你好", 300), self.NOW, False)[0], "suppress")
        self.assertEqual(fast_path._stuck_decision(
            self.row("你好", 700), self.NOW, False)[0], "stuck")

    def test_activity_suppresses(self):
        action, _ = fast_path._stuck_decision(
            self.row("生成四张照片", 1200,
                     interim_last_at_ms=(self.NOW - 60) * 1000),
            self.NOW, False)
        self.assertEqual(action, "suppress")

    def test_heartbeat_fresh_suppresses_then_double_stuck(self):
        self.assertEqual(fast_path._stuck_decision(
            self.row("生成四张照片", 1000), self.NOW, True)[0],
            "progress")
        self.assertEqual(fast_path._stuck_decision(
            self.row("生成四张照片", 1900), self.NOW, True)[0],
            "stuck")
        self.assertEqual(fast_path._stuck_decision(
            self.row("你好", 700), self.NOW, True)[0], "suppress")


class TestStuckSend(QueueBase):
    def setUp(self):
        super().setUp()
        from feishu_bridge.core import gateway
        self.gateway = gateway
        self.sent_texts = []
        self._old_send_text = gateway.send_text
        gateway.send_text = lambda chat_id, text, uuid=None: (
            self.sent_texts.append((chat_id, text)) or "om_fp")
        # 心跳文件指向临时路径且不存在 = 不新鲜
        self._old_hb = os.environ.get("FEISHU_HEARTBEAT_PATH")
        os.environ["FEISHU_HEARTBEAT_PATH"] = os.path.join(
            self.tmp, "hb.json")

    def tearDown(self):
        self.gateway.send_text = self._old_send_text
        if self._old_hb is None:
            os.environ.pop("FEISHU_HEARTBEAT_PATH", None)
        else:
            os.environ["FEISHU_HEARTBEAT_PATH"] = self._old_hb
        super().tearDown()

    def test_media_progress_once_no_stuck_wording(self):
        now = int(time.time())
        rid = self.insert(
            content="生成四张照片发给我", status="processing",
            first_claimed_at=(now - 382) * 1000, claimed_at=now - 382)
        self.assertEqual(fast_path.cmd_stuck(rid, now=now), 0)
        self.assertEqual(len(self.sent_texts), 1)
        self.assertIn("还在生成图片中", self.sent_texts[0][1])
        self.assertIn("不是卡住", self.sent_texts[0][1])
        # 5 分钟内不重复进度
        self.assertEqual(fast_path.cmd_stuck(rid, now=now + 60), 0)
        self.assertEqual(len(self.sent_texts), 1)

    def test_true_stuck_once(self):
        now = int(time.time())
        rid = self.insert(
            content="普通问题", status="processing",
            first_claimed_at=(now - 700) * 1000, claimed_at=now - 700)
        self.assertEqual(fast_path.cmd_stuck(rid, now=now), 0)
        self.assertIn("异常长", self.sent_texts[0][1])
        self.assertEqual(fast_path.cmd_stuck(rid, now=now + 60), 0)
        self.assertEqual(len(self.sent_texts), 1)

    def test_progress_stage_plain_bubble(self):
        rid = self.insert(content="长任务")
        conn = queue_api._connect()
        conn.execute(
            "UPDATE messages SET created_at="
            "datetime('now','-120 seconds') WHERE id=?", (rid,))
        conn.commit()
        conn.close()
        with mock.patch(
                "feishu_bridge.core.feishu_api.api_request") as api:
            self.assertEqual(
                fast_path.cmd_progress(rid, "**正在**处理"), 0)
        api.assert_not_called()  # 不建卡
        self.assertEqual(self.sent_texts[0][1], "正在处理")


class TestAutoRenew(QueueBase):
    def test_renew_caps(self):
        now = int(time.time())
        media = self.insert(
            content="生成四张照片", status="processing",
            first_claimed_at=(now - 1000) * 1000, claimed_at=now - 200)
        normal = self.insert(
            content="你好", status="processing",
            first_claimed_at=(now - 1000) * 1000, claimed_at=now - 200)
        zombie = self.insert(
            content="生成四张照片", status="processing",
            first_claimed_at=(now - 1900) * 1000, claimed_at=now - 200)
        renewed = queue_api.auto_renew_once(now=now)
        self.assertEqual(renewed, 1)  # 只有媒体未超 30 分钟上限
        self.assertEqual(self.row(media)["claimed_at"], now)
        self.assertEqual(self.row(normal)["claimed_at"], now - 200)
        self.assertEqual(self.row(zombie)["claimed_at"], now - 200)


if __name__ == "__main__":
    unittest.main()
