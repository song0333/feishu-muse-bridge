"""语义 reaction 场景映射+轮换测试（2026-12-13 扩展）。"""
import os
import tempfile
import unittest

from feishu_bridge.core import reaction_scenes as rs
from feishu_bridge.core.feishu_api import SEMANTIC_EMOJI_TYPES
from feishu_bridge.tools import react


class TestReactionScenes(unittest.TestCase):
    def setUp(self):
        fd, self.state = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        os.unlink(self.state)

    def tearDown(self):
        if os.path.exists(self.state):
            os.unlink(self.state)

    def test_all_scene_emojis_in_whitelist(self):
        for scene, emojis in rs.REACTION_SCENES.items():
            self.assertGreaterEqual(len(emojis), 3, scene)
            for emoji in emojis:
                self.assertIn(emoji, SEMANTIC_EMOJI_TYPES,
                              f"{scene}:{emoji}")
        # 负面/粗鲁表情不进白名单
        for bad in ("ANGRY", "SLAP", "POOP", "ThumbsDown",
                    "Typing"):
            self.assertNotIn(bad, SEMANTIC_EMOJI_TYPES)

    def test_rotation_avoids_repeats(self):
        picks = [rs.pick_emoji("praise", state_path=self.state)
                 for _ in range(10)]
        for prev, cur in zip(picks, picks[1:]):
            self.assertNotEqual(prev, cur)
        # 10 次至少出 6 种，不单调
        self.assertGreaterEqual(len(set(picks)), 6)

    def test_recent_global_avoidance(self):
        first = rs.pick_emoji("happy", state_path=self.state)
        # happy 与 greeting 共享 SMILE/YEAH，紧接着的 greeting
        # 不应立刻重复刚用过的
        second = rs.pick_emoji("greeting", state_path=self.state)
        self.assertNotEqual(first, second)

    def test_alias_and_unknown(self):
        self.assertEqual(rs.normalize_scene("庆祝"), "celebrate")
        self.assertEqual(rs.normalize_scene("food"), "food")
        with self.assertRaises(ValueError):
            rs.normalize_scene("不存在的场景")

    def test_resolve_emoji_forms(self):
        self.assertEqual(react.resolve_emoji("HEART"), "HEART")
        picked = react.resolve_emoji("scene:laugh",
                                     state_path=self.state)
        self.assertIn(picked, rs.REACTION_SCENES["laugh"])
        picked_cn = react.resolve_emoji("安慰",
                                        state_path=self.state)
        self.assertIn(picked_cn, rs.REACTION_SCENES["comfort"])
        with self.assertRaises(ValueError):
            react.resolve_emoji("scene:nope",
                                state_path=self.state)

    def test_corrupt_state_degrades(self):
        with open(self.state, "w", encoding="utf-8") as fh:
            fh.write("{broken")
        picked = rs.pick_emoji("work", state_path=self.state)
        self.assertIn(picked, rs.REACTION_SCENES["work"])


if __name__ == "__main__":
    unittest.main()
