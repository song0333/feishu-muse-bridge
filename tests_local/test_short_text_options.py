"""普通文本+极简选项卡（2026-12-13 用户补场景）。"""
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness  # noqa: F401,E402

from feishu_bridge.core import progress_card, queue_api  # noqa: E402
from feishu_bridge.tools import fast_path  # noqa: E402

TEXT = "故事讲完了，想再听一个吗？\n选项：再讲一个|换音色|不用了"


def _buttons(card):
    return [e for e in card["body"]["elements"]
            if e.get("tag") == "button"]


class ShortTextOptionsTest(unittest.TestCase):
    def test_classification(self):
        self.assertEqual(
            progress_card.short_text_options(TEXT),
            ("故事讲完了，想再听一个吗？",
             ["再讲一个", "换音色", "不用了"]))
        # 长文/结构化/追问/动作仍走答案卡，不拆成气泡+按钮卡
        self.assertIsNone(progress_card.short_text_options(
            "字" * 151 + "\n选项：A|B"))
        self.assertIsNone(progress_card.short_text_options(
            "- 一\n- 二\n选项：A|B"))
        self.assertIsNone(progress_card.short_text_options(
            "短答\n选项：A|B\n追问：为什么"))
        self.assertIsNone(progress_card.short_text_options(
            "短答\n选项：A|B\n需要动作：save"))
        self.assertIsNone(progress_card.short_text_options("短答"))

    def test_options_only_card_no_body_selected_blue(self):
        card = progress_card.build_options_only_card(
            ["再讲一个", "换音色", "不用了"], 88,
            selected_option="换音色")
        self.assertEqual(
            [e["tag"] for e in card["body"]["elements"]],
            ["button", "button", "button"])
        btns = _buttons(card)
        self.assertEqual([b["type"] for b in btns],
                         ["default", "primary", "default"])
        self.assertTrue(btns[1]["text"]["content"].startswith("✓ "))
        self.assertNotIn("disabled", btns[1])
        self.assertTrue(btns[0]["disabled"] and btns[2]["disabled"])
        value = btns[1]["behaviors"][0]["value"]
        self.assertTrue(value["minimal"])
        self.assertEqual(value["options"],
                         ["再讲一个", "换音色", "不用了"])
        self.assertNotIn("故事讲完了", str(card))

    def test_queue_sends_bubble_then_options_card(self):
        order = []

        def fake_send(chat_id, chunks, start=0, uuid_scope=None,
                      reply_to=""):
            order.append(("text", list(chunks), start))
            return True, len(chunks), ""

        def fake_card(chat_id, open_id, row_id, options, uuid=None):
            order.append(("card", list(options)))
            return "om_options"

        chunks = queue_api._reply_chunks(TEXT, [])
        self.assertEqual(chunks, ["故事讲完了，想再听一个吗？"])
        with mock.patch.object(progress_card,
                               "send_options_only_card", fake_card):
            sent, count, error, card_id = queue_api._send_text_reply(
                88, "oc_dm", "ou_owner", TEXT, chunks,
                send_fn=fake_send)
        self.assertTrue(sent)
        self.assertEqual((count, error, card_id),
                         (1, "", "om_options"))
        self.assertEqual([x[0] for x in order], ["text", "card"])

    def test_options_card_failure_retry_only_card(self):
        calls = []

        def fake_send(chat_id, chunks, start=0, uuid_scope=None,
                      reply_to=""):
            calls.append(start)
            return True, len(chunks), ""

        chunks = queue_api._reply_chunks(TEXT, [])
        with mock.patch.object(
                progress_card, "send_options_only_card",
                side_effect=RuntimeError("card boom")):
            sent, count, error, card_id = queue_api._send_text_reply(
                88, "oc_dm", "ou_owner", TEXT, chunks,
                send_fn=fake_send)
        self.assertFalse(sent)
        self.assertEqual(count, len(chunks))  # 正文已发，重试不重发
        self.assertIn("card boom", error)
        self.assertEqual(card_id, "")
        with mock.patch.object(
                progress_card, "send_options_only_card",
                return_value="om_options"):
            sent, count, error, card_id = queue_api._send_text_reply(
                88, "oc_dm", "ou_owner", TEXT, chunks,
                start=count, send_fn=fake_send)
        self.assertTrue(sent)
        self.assertEqual(calls, [0, len(chunks)])

    def test_click_rebuilds_minimal_card_only(self):
        fd, db = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        conn = sqlite3.connect(db)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
            "message_id TEXT, chat_id TEXT, open_id TEXT, "
            "message_type TEXT, content TEXT, status TEXT, "
            "claim_token TEXT, reply_text TEXT, "
            "create_time_ms INTEGER, source TEXT)")
        conn.execute(
            "CREATE TABLE card_actions (action_key TEXT PRIMARY KEY,"
            " open_message_id TEXT, action_id TEXT, kind TEXT,"
            " operator_open_id TEXT, status TEXT, result TEXT,"
            " created_at_ms INTEGER, updated_at_ms INTEGER,"
            " last_row_id INTEGER)")
        conn.execute(
            "INSERT INTO messages VALUES "
            "(1,'om_card','oc_dm','ou_owner','card_action','{}',"
            "'processing','tok',NULL,0,'card_action')")
        conn.execute(
            "INSERT INTO messages VALUES "
            "(2,'om_q','oc_dm','ou_owner','text','问题','done',"
            "'',?,0,'wss')", (TEXT,))
        conn.commit()
        conn.close()
        captured = {}

        def fake_patch(message_id, card):
            captured["card"] = card
            return True

        row = {"chat_id": "oc_dm", "open_id": "ou_owner"}
        with mock.patch.object(fast_path, "DB_PATH", db), \
                mock.patch.object(fast_path, "_patch_card",
                                  fake_patch), \
                mock.patch.object(fast_path, "_send_via_gateway",
                                  return_value=True):
            rc = fast_path._handle_answer_action(
                1, row,
                {"action": "option", "decision": "换音色",
                 "row_id": 2, "minimal": True,
                 "options": ["再讲一个", "换音色", "不用了"]},
                "om_card:a1", "om_card", "a1", "tok", {},
                lambda: 1)
        self.assertEqual(rc, 0)
        card = captured["card"]
        self.assertEqual(
            [e["tag"] for e in card["body"]["elements"]],
            ["button", "button", "button"])
        self.assertNotIn("故事讲完了", str(card))
        btns = _buttons(card)
        self.assertEqual(btns[1]["type"], "primary")
        conn = sqlite3.connect(db)
        queued = conn.execute(
            "SELECT content FROM messages WHERE id>2").fetchall()
        conn.close()
        self.assertEqual(queued, [("换音色",)])
        os.unlink(db)


if __name__ == "__main__":
    unittest.main()
