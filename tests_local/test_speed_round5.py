"""速度第五轮 + 选中标蓝修复离线测试。"""
import harness  # noqa: F401
import os
import unittest

from feishu_bridge.core.card_kit import build_choice_card
from feishu_bridge.core.progress_card import build_final_answer_card
from feishu_bridge.tools.fast_path import match_command


class TestSelectedBlue(unittest.TestCase):
    def test_choice_selected_primary_not_disabled(self):
        card = build_choice_card("选一个", ["甲", "乙", "丙"],
                                 selected="乙")
        btns = [e for e in card["body"]["elements"]
                if e.get("tag") == "button"]
        sel = [b for b in btns if "乙" in b["text"]["content"]][0]
        self.assertEqual(sel["type"], "primary")
        self.assertNotIn("disabled", sel)
        self.assertTrue(sel["text"]["content"].startswith("✓"))
        for b in btns:
            if b is not sel:
                self.assertEqual(b["type"], "default")
                self.assertTrue(b["disabled"])

    def test_choice_unselected_none_disabled(self):
        card = build_choice_card("选", ["甲", "乙"])
        for e in card["body"]["elements"]:
            if e.get("tag") == "button":
                self.assertNotIn("disabled", e)

    def test_final_action_selected_not_disabled(self):
        card = build_final_answer_card(
            "答案\n需要动作：expand,save", 1,
            selected_action="expand")
        btns = [e for e in card["body"]["elements"]
                if e.get("tag") == "button"]
        sel = [b for b in btns if b["type"] == "primary"]
        self.assertEqual(len(sel), 1)
        self.assertNotIn("disabled", sel[0])
        others = [b for b in btns if b["type"] != "primary"]
        self.assertTrue(all(b.get("disabled") for b in others))


class TestFastPathRound5(unittest.TestCase):
    def test_variants_hit(self):
        cases = {"今天会下雨吗": "weather", "要带伞吗": "weather",
                 "多少度": "weather", "现在几点啦": "time",
                 "今天几月几号了": "time", "下午好": "greeting",
                 "在干嘛": "greeting", "桥还正常吗": "status",
                 "你还好吗": "status"}
        for q, cmd in cases.items():
            self.assertEqual(match_command(q)[0], cmd, q)

    def test_no_false_positive(self):
        for q in ["为什么天气这么热", "帮我分析一下方案",
                  "明天开会要带伞吗你觉得"]:
            self.assertIsNone(match_command(q), q)


class TestPromptRound5(unittest.TestCase):
    def test_execution_rate_rules(self):
        with open(os.path.join(harness.BRIDGE_DIR, "hooks",
                               "feishu-new-message.prompt.marley.md"),
                  encoding="utf-8") as f:
            prompt = f.read()
        self.assertIn("生成段执行率铁律", prompt)
        self.assertIn("普通文本气泡", prompt)
        self.assertNotIn("interim --card", prompt)


if __name__ == "__main__":
    unittest.main()
