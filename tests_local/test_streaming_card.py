"""CardKit 流式 markdown 离线测试（2026-12-13）。"""
import harness  # noqa: F401

import json
import os
import sqlite3
import unittest
from unittest import mock

from feishu_bridge.core import progress_card, streaming_card

OWNER, DM = harness.OWNER, harness.DM
LONG = "\n\n".join(
    f"## 小节 {i}\n\n这是第 {i} 段，**重点**内容。" + "填充文字。" * 30
    for i in range(8))


class PrefixTest(unittest.TestCase):
    def test_short_plain_direct(self):
        self.assertEqual(streaming_card.progressive_prefixes("好的"),
                         ["好的"])

    def test_short_structured_steps(self):
        text = "## 标题\n\n- 一\n- 二\n\n结论。"
        ps = streaming_card.progressive_prefixes(text)
        self.assertGreater(len(ps), 1)
        self.assertEqual(ps[-1], text)

    def test_long_prefixes_increasing_capped(self):
        ps = streaming_card.progressive_prefixes(LONG)
        self.assertLessEqual(len(ps), 24)
        self.assertEqual(ps[-1], LONG)
        for a, b in zip(ps, ps[1:]):
            self.assertTrue(b.startswith(a) and len(b) > len(a))

    def test_huge_no_boundary_capped(self):
        text = "字" * 9000
        ps = streaming_card.progressive_prefixes(text)
        self.assertLessEqual(len(ps), 24)
        self.assertEqual(ps[-1], text)

    def test_code_fence_not_split_inside(self):
        text = ("开头段落。" * 40 + "\n\n```python\n"
                + "print(1)\n" * 60 + "```\n\n结尾段落。" * 20)
        ps = streaming_card.progressive_prefixes(text)
        for p in ps[:-1]:
            self.assertEqual(p.count("```") % 2, 0, p[-40:])

    def test_first_prefix_is_first_sentence(self):
        # A 批首推即结论：首步切在首句结尾
        text = "结论先行，一句话说清。" + "展开细节。" * 80
        ps = streaming_card.progressive_prefixes(text)
        self.assertEqual(ps[0], "结论先行，一句话说清。")
        self.assertEqual(ps[-1], text)
        for a, b in zip(ps, ps[1:]):
            self.assertTrue(b.startswith(a))

    def test_short_structured_steps_adaptive(self):
        # 额度放宽后短答 4-6 帧自适应
        text = "## 标题\n\n- 一\n- 二\n\n" + "说明文字。" * 20
        ps = streaming_card.progressive_prefixes(text)
        self.assertGreaterEqual(len(ps), 2)
        self.assertLessEqual(len(ps), 6)

    def test_card_summary_and_streaming_config(self):
        card = streaming_card.build_streaming_card()
        self.assertNotIn("header", card)  # 答案卡无标题栏
        cfg = card["config"]
        self.assertEqual(cfg["summary"]["content"], "Marley 正在回复…")
        sc = cfg["streaming_config"]
        self.assertEqual(sc["print_strategy"], "fast")
        self.assertEqual(sc["print_step"]["default"], 4)
        self.assertEqual(sc["print_frequency_ms"]["default"], 50)
        self.assertEqual(streaming_card.PUSH_INTERVAL_SECS, 0.3)
        self.assertEqual(streaming_card.MAX_PUSH_STEPS, 24)

    def test_wants_streaming_card_routing(self):
        self.assertFalse(streaming_card.wants_streaming_card("好的"))
        self.assertTrue(streaming_card.wants_streaming_card(
            "## 标题\n\n- 一"))
        self.assertTrue(streaming_card.wants_streaming_card("字" * 300))
        self.assertFalse(streaming_card.wants_streaming_card("字" * 9001))
        with mock.patch.dict(os.environ, {"FEISHU_STREAMING": "0"}):
            self.assertFalse(streaming_card.wants_streaming_card(
                "字" * 300))

    def test_table_converted_to_list_no_crop(self):
        from feishu_bridge.core.feishu_util import \
            convert_markdown_tables
        text = ("结论如下。\n\n| 日期 | 积分 | 状态 |\n"
                "|---|---|---|\n| 2026-12-13 | 169 | 正常 |\n"
                "| 2026-12-14 | 200 | 正常 |\n\n```\n|a|b|\n"
                "|---|---|\n```")
        out = convert_markdown_tables(text, mode="list")
        self.assertIn("- **2026-12-13**：积分 169；状态 正常", out)
        self.assertIn("- **2026-12-14**：积分 200；状态 正常", out)
        self.assertIn("|a|b|", out)  # 代码围栏内不动
        # 流式推送内容同样已转列表（无表格行）
        pushes = []
        streaming_card.stream_answer(
            "c", text, push_fn=lambda c, s: pushes.append(c) or 1,
            close_fn=lambda s: 1, sleep_fn=lambda x: None)
        self.assertNotIn("| 日期 |", pushes[-1])
        self.assertIn("- **2026-12-13**", pushes[-1])

    def test_empty(self):
        self.assertEqual(streaming_card.progressive_prefixes(""), [])


class StreamAnswerTest(unittest.TestCase):
    def test_throttle_sequence_and_close(self):
        pushes, closes, sleeps = [], [], []
        stats = streaming_card.stream_answer(
            "card1", LONG, start_sequence=5,
            sleep_fn=sleeps.append,
            push_fn=lambda c, s: pushes.append((c, s)) or 1,
            close_fn=lambda s: closes.append(s) or 1)
        self.assertEqual(stats["steps"], len(pushes))
        self.assertLessEqual(len(pushes), 24)
        self.assertEqual([s for _, s in pushes],
                         list(range(6, 6 + len(pushes))))
        self.assertEqual(closes, [6 + len(pushes)])
        self.assertTrue(all(x >= 0.3 for x in sleeps))
        self.assertEqual(len(sleeps), len(pushes) - 1)
        self.assertEqual(stats["calls"], len(pushes) + 1)

    def test_first_frame_sent_skips_first_push(self):
        pushes, sleeps = [], []
        stats = streaming_card.stream_answer(
            "c", LONG, first_frame_sent=True,
            sleep_fn=sleeps.append,
            push_fn=lambda c, s: pushes.append(c) or 1,
            close_fn=lambda s: 1)
        prefixes = streaming_card.progressive_prefixes(LONG)
        self.assertEqual(stats["steps"], len(prefixes))
        self.assertEqual(pushes, prefixes[1:])
        self.assertEqual(stats["calls"], len(pushes) + 1)
        self.assertTrue(all(x == 0.3 for x in sleeps))

    def test_short_one_push(self):
        pushes = []
        stats = streaming_card.stream_answer(
            "c", "好的", push_fn=lambda c, s: pushes.append(c) or 1,
            close_fn=lambda s: 1, sleep_fn=lambda x: None)
        self.assertEqual(pushes, ["好的"])
        self.assertEqual(stats["calls"], 2)

    def test_push_failure_still_closes(self):
        closes = []

        def boom(c, s):
            raise RuntimeError("push boom")
        with self.assertRaises(RuntimeError) as cm:
            streaming_card.stream_answer(
                "c", LONG, push_fn=boom,
                close_fn=lambda s: closes.append(s) or 1,
                sleep_fn=lambda x: None)
        self.assertEqual(len(closes), 1)
        self.assertIn("last_sequence", cm.exception.stream_stats)

    def test_close_failure_retries_once(self):
        attempts = []

        def flaky_close(s):
            attempts.append(s)
            if len(attempts) == 1:
                raise RuntimeError("close boom")
            return 1
        stats = streaming_card.stream_answer(
            "c", "好的", push_fn=lambda c, s: 1, close_fn=flaky_close,
            sleep_fn=lambda x: None)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(stats["calls"], 2)  # 1 push + 1 close 成功

    def test_close_always_fails_raises(self):
        def bad_close(s):
            raise RuntimeError("close dead")
        with self.assertRaises(RuntimeError):
            streaming_card.stream_answer(
                "c", "好的", push_fn=lambda c, s: 1,
                close_fn=bad_close, sleep_fn=lambda x: None)


class ApiShapeTest(unittest.TestCase):
    def test_create_and_send_endpoints(self):
        calls = []

        def fake_api(method, path, token, action, body=None, **kw):
            calls.append((method, path, body))
            if path == "/cardkit/v1/cards":
                return {"card_id": "7371"}
            return {"message_id": "om_stream"}
        with mock.patch.object(streaming_card, "api_request", fake_api), \
                mock.patch.object(streaming_card,
                                  "get_tenant_access_token",
                                  return_value="tok"):
            mid, cid, n = streaming_card.create_and_send(DM, OWNER)
        self.assertEqual((mid, cid, n), ("om_stream", "7371", 2))
        create_body = calls[0][2]
        self.assertEqual(create_body["type"], "card_json")
        card = json.loads(create_body["data"])
        self.assertTrue(card["config"]["streaming_mode"])
        self.assertEqual(card["body"]["elements"][0]["element_id"],
                         "answer")
        send_content = json.loads(calls[1][2]["content"])
        self.assertEqual(send_content,
                         {"type": "card", "data": {"card_id": "7371"}})

    def test_push_and_close_endpoints(self):
        calls = []

        def fake_api(method, path, token, action, body=None, **kw):
            calls.append((method, path, body))
            return {}
        with mock.patch.object(streaming_card, "api_request", fake_api):
            streaming_card.push_content("7371", "abc", 3, token="t")
            streaming_card.close_streaming("7371", 4, token="t")
        self.assertEqual(calls[0][0], "PUT")
        self.assertEqual(
            calls[0][1],
            "/cardkit/v1/cards/7371/elements/answer/content")
        self.assertEqual(calls[0][2]["sequence"], 3)
        self.assertEqual(calls[1][0], "PATCH")
        self.assertEqual(calls[1][1], "/cardkit/v1/cards/7371/settings")
        settings = json.loads(calls[1][2]["settings"])
        self.assertFalse(settings["config"]["streaming_mode"])

    def test_target_guard_rejects_stranger(self):
        with self.assertRaises(ValueError):
            streaming_card.create_and_send("oc_stranger", "ou_stranger",
                                          token="t")


class IntegrationTest(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
            "chat_id TEXT, open_id TEXT, message_type TEXT, "
            "status TEXT)")
        progress_card.ensure_progress_columns(self.conn)
        self.conn.execute(
            "INSERT INTO messages (id, chat_id, open_id, "
            "message_type, status) VALUES (1, ?, ?, 'text', 'new')",
            (DM, OWNER))
        self.conn.commit()
        self._env = os.environ.get("FEISHU_STREAMING")
        os.environ.pop("FEISHU_STREAMING", None)
        self._pc_env = os.environ.get("FEISHU_PROGRESS_CARD")
        os.environ["FEISHU_PROGRESS_CARD"] = "1"  # 旧形态 attach 测试

    def tearDown(self):
        if self._env is None:
            os.environ.pop("FEISHU_STREAMING", None)
        else:
            os.environ["FEISHU_STREAMING"] = self._env
        if self._pc_env is None:
            os.environ.pop("FEISHU_PROGRESS_CARD", None)
        else:
            os.environ["FEISHU_PROGRESS_CARD"] = self._pc_env
        self.conn.close()

    def test_attach_streaming_and_stream_answer(self):
        with mock.patch.object(
                streaming_card, "create_and_send",
                return_value=("om_s", "entity1", 2)) as create, \
                mock.patch.object(
                    streaming_card, "stream_answer",
                    return_value={"steps": 3, "calls": 4,
                                  "last_sequence": 4,
                                  "durations_ms": [1, 1, 1]}) as stream:
            card_id, action = progress_card.attach_processing_card(
                self.conn, 1)
            self.assertEqual((card_id, action), ("om_s", "sent"))
            create.assert_called_once()
            stats = progress_card.stream_answer_card(
                self.conn, "om_s", LONG)
            self.assertEqual(stats["steps"], 3)
            stream.assert_called_once()
        row = self.conn.execute(
            "SELECT progress_card_entity_id, progress_card_seq "
            "FROM messages WHERE id=1").fetchone()
        self.assertEqual(row, ("entity1", 4))

    def test_attach_streaming_failure_falls_back_patch_card(self):
        with mock.patch.object(
                streaming_card, "create_and_send",
                side_effect=RuntimeError("no cardkit")), \
                mock.patch.object(
                    progress_card, "send_processing_card",
                    return_value="om_plain") as plain:
            card_id, action = progress_card.attach_processing_card(
                self.conn, 1)
        self.assertEqual((card_id, action), ("om_plain", "sent"))
        plain.assert_called_once()
        row = self.conn.execute(
            "SELECT progress_card_entity_id FROM messages WHERE id=1"
        ).fetchone()
        self.assertEqual(row[0], "")

    def test_streaming_switch_off(self):
        os.environ["FEISHU_STREAMING"] = "0"
        self.assertFalse(streaming_card.streaming_enabled())
        with mock.patch.object(
                streaming_card, "create_and_send") as create, \
                mock.patch.object(
                    progress_card, "send_processing_card",
                    return_value="om_plain"):
            progress_card.attach_processing_card(self.conn, 1)
        create.assert_not_called()
        self.assertIsNone(progress_card.stream_answer_card(
            self.conn, "om_plain", LONG))

    def test_stream_answer_no_entity_or_too_long_none(self):
        self.assertIsNone(progress_card.stream_answer_card(
            self.conn, "om_none", LONG))
        self.conn.execute(
            "UPDATE messages SET progress_card_message_id='om_s', "
            "progress_card_entity_id='e1' WHERE id=1")
        self.conn.commit()
        self.assertIsNone(progress_card.stream_answer_card(
            self.conn, "om_s", "字" * 9001))

    def test_update_stage_streaming_seq(self):
        self.conn.execute(
            "UPDATE messages SET progress_card_message_id='om_s', "
            "progress_card_entity_id='e1', progress_card_seq=2 "
            "WHERE id=1")
        self.conn.commit()
        with mock.patch.object(streaming_card, "push_content",
                               return_value=1) as push:
            kind = progress_card.update_stage(self.conn, "om_s", "查资料中")
        self.assertEqual(kind, "stream")
        self.assertEqual(push.call_args[0][2], 3)
        row = self.conn.execute(
            "SELECT progress_card_seq FROM messages WHERE id=1"
        ).fetchone()
        self.assertEqual(row[0], 3)


if __name__ == "__main__":
    unittest.main()
