"""卡片渲染与消息信息优化（2026-12-13）：答案卡选项标蓝、
短答气泡分界、markdown 排版规范化、summary 预览、流式切点。"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness  # noqa: F401,E402

from feishu_bridge.core import streaming_card  # noqa: E402
from feishu_bridge.core.feishu_util import (  # noqa: E402
    card_summary, normalize_card_markdown, strip_markdown)
from feishu_bridge.core.progress_card import (  # noqa: E402
    build_final_answer_card)


def _buttons(card):
    return [e for e in card["body"]["elements"]
            if e.get("tag") == "button"]


class AnswerOptionSelectedTest(unittest.TestCase):
    def test_options_are_answer_action_with_row_id(self):
        card = build_final_answer_card(
            "故事讲完了，想再听一个吗？\n选项：再讲一个|换音色|不用了", 78)
        btns = _buttons(card)
        self.assertEqual(len(btns), 3)
        for b in btns:
            v = b["behaviors"][0]["value"]
            self.assertEqual(v["kind"], "answer_action")
            self.assertEqual(v["action"], "option")
            self.assertEqual(v["row_id"], 78)
            self.assertIn(v["decision"],
                          ("再讲一个", "换音色", "不用了"))
        self.assertIn({"tag": "hr"}, card["body"]["elements"])

    def test_selected_option_blue_others_disabled_body_kept(self):
        card = build_final_answer_card(
            "故事讲完了。\n选项：再讲一个|换音色|不用了", 78,
            selected_option="换音色")
        btns = _buttons(card)
        sel = [b for b in btns
               if b["behaviors"][0]["value"]["decision"] == "换音色"][0]
        self.assertEqual(sel["type"], "primary")
        self.assertTrue(sel["text"]["content"].startswith("✓ "))
        self.assertNotIn("disabled", sel)
        for b in btns:
            if b is not sel:
                self.assertTrue(b.get("disabled"))
                self.assertEqual(b["type"], "default")
        body = card["body"]["elements"][0]["content"]
        self.assertIn("故事讲完了", body)

    def test_followup_selected_still_blue(self):
        card = build_final_answer_card(
            "答案正文。\n追问：为什么|怎么做", 9,
            selected_action="followup:为什么")
        btns = _buttons(card)
        self.assertEqual(btns[0]["type"], "primary")
        self.assertNotIn("disabled", btns[0])
        self.assertTrue(btns[1].get("disabled"))


class BubbleBoundaryTest(unittest.TestCase):
    def test_short_bold_bubble_long_card(self):
        self.assertFalse(streaming_card.wants_streaming_card(
            "已用 **91%**，还剩 9%"))
        self.assertFalse(streaming_card.wants_streaming_card("字" * 150))
        self.assertTrue(streaming_card.wants_streaming_card("字" * 151))
        self.assertTrue(streaming_card.wants_streaming_card(
            "- 一\n- 二"))
        self.assertEqual(strip_markdown("已用 **91%**"),
                         "已用 91%")


class RenderNormalizeTest(unittest.TestCase):
    def test_heading_downgrade_and_spacing(self):
        out = normalize_card_markdown("# 标题\n正文\n\n\n\n## 小节\n- [ ] 待办")
        self.assertIn("## 标题", out)
        self.assertIn("## 小节", out)
        self.assertNotIn("\n\n\n", out)
        self.assertIn("☐ 待办", out)

    def test_unclosed_fence_and_image(self):
        out = normalize_card_markdown("看图 ![封面](https://x.co/a.png)\n```py\nx=1")
        self.assertIn("[封面](https://x.co/a.png)", out)
        self.assertTrue(out.endswith("```"))

    def test_summary_plain_first_sentence(self):
        self.assertEqual(card_summary("**结论**先行，后面展开。"),
                         "结论先行，后面展开。")
        card = streaming_card.build_streaming_card("**首句**结论。")
        self.assertEqual(
            card["config"]["summary"]["content"], "首句结论。")

    def test_prefixes_balanced_bold(self):
        text = ("**" + "结论很长" * 40 + "**。后面。" + "展开。" * 60)
        for p in streaming_card.progressive_prefixes(text)[:-1]:
            self.assertEqual(p.count("**") % 2, 0, p[-30:])


if __name__ == "__main__":
    unittest.main()
