"""速度第八轮：短答气泡优化（2026-12-13 机主飞书点选）。

≤150 字短结构化（列表/标题/引用/代码/链接）改走 post
气泡一次发送，不再走流式卡多次 API；纯短句仍普通文本
气泡；带选项/表格/长文判定不变。
"""
import harness  # noqa: F401

import os
import unittest
from unittest import mock

from feishu_bridge.core import post_bubble


class TestShortStructuredPost(unittest.TestCase):
    def setUp(self):
        self._env = mock.patch.dict(
            os.environ, {"FEISHU_POST_BUBBLE": "1"})
        self._env.start()

    def tearDown(self):
        self._env.stop()
    def test_short_structured_hits_post(self):
        for text in ("要点：\n- 第一\n- 第二",
                     "1. 先这样\n2. 再那样",
                     "> 引用一句\n\n说明",
                     "```\ncode\n```"):
            self.assertIsNotNone(
                post_bubble.post_body(text), text)

    def test_plain_short_stays_text(self):
        for text in ("好的，就这样。", "**结论**先行，一句说完。",
                     "在的，没睡。有什么要我做的？"):
            self.assertIsNone(post_bubble.post_body(text), text)

    def test_markers_and_table_still_excluded(self):
        self.assertIsNone(post_bubble.post_body(
            "- 一\n- 二\n选项：甲|乙"))
        self.assertIsNone(post_bubble.post_body(
            "| a | b |\n|---|---|\n| 1 | 2 |"))
        self.assertIsNone(post_bubble.post_body("字" * 1201))

    def test_mid_unchanged(self):
        self.assertIsNotNone(
            post_bubble.post_body("中" * 200))


if __name__ == "__main__":
    unittest.main()
