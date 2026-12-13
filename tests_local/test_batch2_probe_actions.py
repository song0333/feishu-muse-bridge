"""第二批+延迟探针+动作行修复：快照刷新、语音转写 mock、
表单/chart/table/多图/折叠、菜单别名、镜像、探针分段、
默认无动作行、选项标蓝、answer_action 分发。"""
import harness  # noqa: F401  必须先于生产模块

import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "tools_local"))

from feishu_bridge.core import (card_kit, progress_card,
                                shared_context, voice_transcribe)
from feishu_bridge.tools import fast_path
import export_mirror
import latency_probe


class SnapshotTest(unittest.TestCase):
    def test_refresh_and_secret_skip(self):
        with tempfile.TemporaryDirectory() as home, \
                tempfile.TemporaryDirectory() as bridge:
            os.makedirs(os.path.join(home, "memory"))
            today = time.strftime("%Y-%m-%d")
            with open(os.path.join(home, "memory", today + ".md"),
                      "w") as fh:
                fh.write("- 飞书桥守窗已上线\n"
                         "- FEISHU_APP_SECRET=abc123 密钥行\n")
            snap = os.path.join(bridge, "shared-context.md")
            self.assertTrue(shared_context.needs_refresh(snap, home))
            self.assertTrue(shared_context.ensure_fresh(snap, home))
            text = open(snap).read()
            self.assertIn("守窗已上线", text)
            self.assertNotIn("abc123", text)
            self.assertFalse(shared_context.needs_refresh(snap, home))


class VoiceTest(unittest.TestCase):
    def test_enrich_success_and_fallback(self):
        ok = voice_transcribe.enrich_audio_text(
            "om_1", "file_1",
            download_fn=lambda m, f: "/tmp/x.opus",
            transcribe_fn=lambda p: "你好世界")
        self.assertEqual(ok, "[语音转写] 你好世界")
        bad = voice_transcribe.enrich_audio_text(
            "om_1", "file_1",
            download_fn=lambda m, f: (_ for _ in ()).throw(
                RuntimeError("x")))
        self.assertEqual(bad, "[语音]")
        with mock.patch.dict(os.environ,
                             {"FEISHU_VOICE_TRANSCRIBE": "0"}):
            self.assertEqual(
                voice_transcribe.enrich_audio_text("om", "f"),
                "[语音]")


class CardKitTest(unittest.TestCase):
    def test_form_card(self):
        card = card_kit.build_reminder_form_card()
        form = [e for e in card["body"]["elements"]
                if e["tag"] == "form"][0]
        names = [e.get("name") for e in form["elements"]
                 if e.get("name")]
        self.assertEqual(len(names), len(set(names)))
        submit = [e for e in form["elements"]
                  if e.get("form_action_type") == "submit"][0]
        self.assertEqual(
            submit["behaviors"][0]["value"]["kind"], "form_submit")
        self.assertIn("picker_datetime",
                      [e["tag"] for e in form["elements"]])

    def test_chart_numeric_and_table_limit(self):
        el = card_kit.build_chart_element(
            "积分", [["一", "10"], ["二", 20], ["坏", "x"]], "bar")
        vals = el["chart_spec"]["data"]["values"]
        self.assertEqual([v["y"] for v in vals], [10, 20])
        with self.assertRaises(ValueError):
            card_kit.build_table_card(
                "t", [{"name": str(i)} for i in range(4)], [])
        card = card_kit.build_table_card(
            "t", [{"name": "a"}, {"name": "b"}],
            [{"a": "1", "b": "2"}])
        self.assertEqual(card["body"]["elements"][-1]["tag"],
                         "table")

    def test_images_and_fold(self):
        card = card_kit.build_images_card(["k1", "k2", "k3"])
        el = card["body"]["elements"][0]
        self.assertEqual(el["combination_mode"], "triple")
        visible, folded = card_kit.fold_long_text(
            "首段结论。\n\n" + "长" * 2000)
        self.assertIn("首段结论", visible)
        self.assertTrue(folded)


class ActionPolicyTest(unittest.TestCase):
    def test_default_no_actions(self):
        self.assertFalse(progress_card.final_card_needed("普通回答"))
        card = progress_card.build_final_answer_card("普通回答", 1)
        tags = [e["tag"] for e in card["body"]["elements"]]
        self.assertNotIn("button", tags)
        self.assertNotIn("overflow", tags)

    def test_options_marker_and_highlight(self):
        text = "故事讲完啦，想再听一个，或者换个音色？\n" \
               "选项：再讲一个|换音色|不用了"
        self.assertTrue(progress_card.final_card_needed(text))
        card = progress_card.build_final_answer_card(
            text, 1, selected_option="换音色")
        btns = [e for e in card["body"]["elements"]
                if e["tag"] == "button"]
        self.assertEqual([b["type"] for b in btns],
                         ["default", "primary", "default"])
        # 选中 primary 不 disabled（否则蓝色被灰盖住），其余禁用
        self.assertNotIn("disabled", btns[1])
        self.assertTrue(btns[0]["disabled"] and btns[2]["disabled"])
        self.assertNotIn("选项：", json.dumps(card, ensure_ascii=False)
                         .split("behaviors")[0])

    def test_explicit_actions_only(self):
        card = progress_card.build_final_answer_card(
            "结论\n需要动作：expand,save", 1)
        actions = [e["behaviors"][0]["value"]["action"]
                   for e in card["body"]["elements"]
                   if e["tag"] == "button"]
        self.assertEqual(actions, ["expand", "save"])

    def test_choice_card_selected_blue(self):
        card = card_kit.build_choice_card(
            "选?", ["A", "B"], selected="B")
        btns = [e for e in card["body"]["elements"]
                if e["tag"] == "button"]
        self.assertEqual(btns[1]["type"], "primary")
        self.assertEqual(btns[0]["type"], "default")
        self.assertIn("options",
                      btns[0]["behaviors"][0]["value"])


class MenuAndFormTest(unittest.TestCase):
    def test_menu_texts(self):
        self.assertEqual(fast_path.match_interim("今日日报")[0],
                         "daily")
        self.assertIsNotNone(fast_path.match_command("查天气"))
        self.assertIsNotNone(fast_path.match_command("桥状态"))

    def _db(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db",
                                          delete=False)
        tmp.close()
        conn = sqlite3.connect(tmp.name)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY,"
            " message_id TEXT, chat_id TEXT, open_id TEXT,"
            " message_type TEXT, content TEXT, status TEXT,"
            " reply_text TEXT, claim_token TEXT,"
            " create_time_ms INTEGER, source TEXT,"
            " fast_path_failed_at INTEGER)")
        conn.execute(
            "CREATE TABLE card_actions (action_key TEXT PRIMARY KEY,"
            " open_message_id TEXT, action_id TEXT, kind TEXT,"
            " status TEXT, operator_open_id TEXT, result TEXT,"
            " created_at_ms INTEGER, updated_at_ms INTEGER,"
            " last_row_id INTEGER)")
        conn.commit()
        conn.close()
        return tmp.name

    def test_form_submit_enqueues(self):
        db = self._db()
        conn = sqlite3.connect(db)
        conn.execute(
            "INSERT INTO messages VALUES (1,'m','oc_x','ou_x',"
            "'card_action','{}','processing',NULL,'tok',0,'wss',0)")
        conn.commit(); conn.close()
        row = {"chat_id": "oc_x", "open_id": "ou_x"}
        with mock.patch.object(fast_path, "DB_PATH", db), \
                mock.patch.object(fast_path, "_patch_card",
                                  return_value=True):
            rc = fast_path._handle_form_submit(
                1, row, {"form": "reminder"}, "k", "om", "a",
                "tok", {}, lambda: 0,
                content={"form_value": {
                    "title": "交报告",
                    "remind_at": "2026-12-14 09:00 +0800"}})
        self.assertEqual(rc, 0)
        conn = sqlite3.connect(db)
        rows = conn.execute(
            "SELECT content FROM messages WHERE id>1").fetchall()
        self.assertIn("交报告", rows[0][0])
        conn.close()
        os.unlink(db)


class ProbeMirrorTest(unittest.TestCase):
    def test_probe_segments_and_stuck(self):
        rows = [{"id": 1, "status": "done", "message_type": "text",
                 "content": "hi", "handled_by": "",
                 "create_time_ms": 1000, "last_wake_at": 2,
                 "first_claimed_at": 5000,
                 "worker_first_action_at": 6000,
                 "worker_tool_at": 8000,
                 "worker_gen_done_at": 20000,
                 "reply_started_at": 21000,
                 "first_frame_at": 24000, "replied_at": 30000}]
        vals = latency_probe.segment_values(
            [latency_probe.normalize(r) for r in rows],
            "first_claimed_at", "worker_gen_done_at")
        self.assertEqual(vals, [15.0])
        stuck = latency_probe.stuck_rows(
            [{"id": 9, "status": "processing",
              "message_type": "card_action",
              "first_claimed_at": 1000}], now_ms=400_000)
        self.assertEqual(stuck[0][0], 9)

    def test_mirror_export(self):
        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "m.db")
            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE messages (id INTEGER, message_type"
                " TEXT, content TEXT, reply_text TEXT, status TEXT,"
                " create_time_ms INTEGER, replied_at INTEGER)")
            conn.execute(
                "INSERT INTO messages VALUES (1,'text','你好',"
                "'在的','done',1000,2000)")
            conn.commit(); conn.close()
            paths = export_mirror.export(db, td, 10)
            self.assertEqual(len(paths), 2)
            self.assertIn("你好", open(paths[0]).read())


if __name__ == "__main__":
    unittest.main()
