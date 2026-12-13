"""处理中卡片 + 守窗离线测试（2026-12-13 速度优化）。"""
import harness  # noqa: F401

import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest import mock

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import wait_next  # noqa: E402

from feishu_bridge.core import progress_card, queue_api, streaming_card  # noqa: E402
from feishu_bridge.tools import fast_path  # noqa: E402

OWNER, DM = harness.OWNER, harness.DM


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0),
                                         queue_api.Handler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever,
                                      daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="progress-test-")
        self.db = os.path.join(self.tmp, "messages.db")
        self._old_db = queue_api.DB_PATH
        queue_api.DB_PATH = self.db
        self.sent = []
        self._old_sender = queue_api.send_reply_to_feishu

        def fake_sender(chat_id, chunks, start=0, uuid_scope=None, reply_to=""):
            self.sent.append((chat_id, list(chunks), start))
            return True, len(chunks), ""
        queue_api.send_reply_to_feishu = fake_sender
        self._fp = (fast_path.DB_PATH, fast_path.LOG_PATH,
                    fast_path.PORT, fast_path.API_KEY)
        fast_path.DB_PATH = self.db
        fast_path.LOG_PATH = os.path.join(self.tmp, "logs", "fp.log")
        fast_path.PORT = self.port
        fast_path.API_KEY = queue_api.API_KEY
        conn = queue_api._connect()
        conn.close()
        self._seq = 0
        self._pc_env = os.environ.get("FEISHU_PROGRESS_CARD")
        os.environ["FEISHU_PROGRESS_CARD"] = "1"  # 旧形态用例默认开

    def tearDown(self):
        queue_api.DB_PATH = self._old_db
        queue_api.send_reply_to_feishu = self._old_sender
        (fast_path.DB_PATH, fast_path.LOG_PATH,
         fast_path.PORT, fast_path.API_KEY) = self._fp
        if self._pc_env is None:
            os.environ.pop("FEISHU_PROGRESS_CARD", None)
        else:
            os.environ["FEISHU_PROGRESS_CARD"] = self._pc_env

    def insert(self, content="hello", status="new",
               message_type="text", **cols):
        self._seq += 1
        conn = queue_api._connect()
        try:
            cur = conn.execute(
                "INSERT INTO messages (message_id, chat_id, open_id, "
                "message_type, content, status, source) "
                "VALUES (?,?,?,?,?,?,?)",
                (f"om_p{self._seq}_{id(self)}", DM, OWNER,
                 message_type, content, status, "wss"))
            rid = cur.lastrowid
            for k, v in cols.items():
                conn.execute(f"UPDATE messages SET {k}=? WHERE id=?",
                             (v, rid))
            conn.commit()
            return rid
        finally:
            conn.close()

    def row(self, rid):
        conn = queue_api._connect()
        try:
            conn.row_factory = sqlite3.Row
            return dict(conn.execute(
                "SELECT * FROM messages WHERE id=?", (rid,)).fetchone())
        finally:
            conn.close()

    def api(self, path, body):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method="POST",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json",
                     "X-Api-Key": "test-api-key"})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def claim(self, rid):
        status, body = self.api(f"/queue/{rid}/claim", {})
        assert status == 200, (status, body)
        return body["claim_token"]


class TestAttach(Base):
    def test_send_once_and_exists(self):
        rid = self.insert()
        calls = []

        def fake_send(chat_id, open_id="", stage="", count=1, uuid=None):
            calls.append((chat_id, uuid))
            return "om_card1"
        with mock.patch.object(progress_card, "send_processing_card",
                               fake_send):
            self.assertEqual(fast_path.cmd_progress_card(rid), 0)
            self.assertEqual(fast_path.cmd_progress_card(rid), 0)
        self.assertEqual(len(calls), 1)
        r = self.row(rid)
        self.assertEqual(r["progress_card_message_id"], "om_card1")
        self.assertEqual(r["progress_card_state"], "active")

    def test_burst_reuse_one_card(self):
        r1 = self.insert("one")
        r2 = self.insert("two")
        sends, patches = [], []
        with mock.patch.object(
                progress_card, "send_processing_card",
                lambda *a, **k: sends.append(1) or "om_cardX"), \
                mock.patch.object(
                    progress_card, "patch_card",
                    lambda cid, card: patches.append((cid, card)) or True):
            fast_path.cmd_progress_card(r1)
            fast_path.cmd_progress_card(r2)
        self.assertEqual(len(sends), 1)
        self.assertEqual(self.row(r2)["progress_card_message_id"],
                         "om_cardX")
        # 复用时计数文案 PATCH 一次
        self.assertEqual(len(patches), 1)
        self.assertIn("2 条", json.dumps(patches[0][1],
                                          ensure_ascii=False))

    def test_no_reuse_when_processing(self):
        r1 = self.insert("one", progress_card_message_id="om_old",
                         progress_card_state="active",
                         progress_last_at_ms=int(time.time() * 1000))
        self.claim(r1)
        r2 = self.insert("two")
        with mock.patch.object(progress_card, "send_processing_card",
                               return_value="om_new") as send:
            fast_path.cmd_progress_card(r2)
        send.assert_called_once()
        self.assertEqual(self.row(r2)["progress_card_message_id"],
                         "om_new")

    def test_skip_card_action_and_interim(self):
        r1 = self.insert("{}", message_type="card_action")
        r2 = self.insert("今日简报")
        with mock.patch.object(progress_card, "send_processing_card") as s:
            self.assertEqual(fast_path.cmd_progress_card(r1), 0)
            self.assertEqual(fast_path.cmd_progress_card(r2), 0)
        s.assert_not_called()

    def test_send_failure_best_effort(self):
        rid = self.insert()
        with mock.patch.object(progress_card, "send_processing_card",
                               side_effect=RuntimeError("boom")):
            self.assertEqual(fast_path.cmd_progress_card(rid), 1)
        self.assertEqual(self.row(rid)["status"], "new")


class TestReplyPatch(Base):
    def _active_row(self, **cols):
        return self.insert(
            progress_card_message_id="om_card1",
            progress_card_state="active", **cols)

    def test_reply_patches_same_card(self):
        rid = self._active_row()
        token = self.claim(rid)
        with mock.patch.object(progress_card, "patch_answer",
                               return_value=True) as patch:
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": "**答案**\n\n- 一\n- 二",
                 "claim_token": token})
        self.assertEqual(status, 200)
        self.assertTrue(body["via_card"])
        patch.assert_called_once()
        self.assertEqual(self.sent, [])  # 不另发文本
        r = self.row(rid)
        self.assertEqual(r["status"], "done")
        self.assertEqual(r["progress_card_state"], "done")

    def test_patch_failure_falls_back_text_and_notice(self):
        rid = self._active_row()
        token = self.claim(rid)
        with mock.patch.object(progress_card, "patch_answer",
                               side_effect=RuntimeError("patch boom")), \
                mock.patch.object(progress_card, "patch_done_notice",
                                  return_value=True) as notice:
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": "答案", "claim_token": token})
        self.assertEqual(status, 200)
        self.assertFalse(body["via_card"])
        self.assertEqual(len(self.sent), 1)
        notice.assert_called_once()
        self.assertEqual(self.row(rid)["progress_card_state"],
                         "fallback")

    def test_long_reply_falls_back_text(self):
        rid = self._active_row()
        token = self.claim(rid)
        with mock.patch.object(progress_card, "patch_answer") as patch, \
                mock.patch.object(progress_card, "patch_done_notice",
                                  return_value=True):
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": "长" * 13000, "claim_token": token})
        self.assertEqual(status, 200)
        patch.assert_not_called()
        self.assertTrue(self.sent)

    def test_sharing_unfinished_no_patch(self):
        r1 = self._active_row()
        self._active_row()  # 同卡另一行未完成
        token = self.claim(r1)
        with mock.patch.object(progress_card, "patch_answer") as patch, \
                mock.patch.object(progress_card, "patch_done_notice",
                                  return_value=True):
            # 同会话有未 claim 行先触发发送前复查合并；
            # merge_round=2 表示已合并两轮，直接发送验同卡逻辑。
            status, _ = self.api(
                f"/queue/{r1}/reply",
                {"reply_text": "答案", "claim_token": token,
                 "merge_round": 2})
        self.assertEqual(status, 200)
        patch.assert_not_called()

    def test_merged_silent_then_final_patch(self):
        r1 = self._active_row(content="one")
        r2 = self._active_row(content="two")
        t1, t2 = self.claim(r1), self.claim(r2)
        status, body = self.api(
            f"/queue/{r1}/reply",
            {"reply_text": "(已合并回复)", "claim_token": t1,
             "silent": True})
        self.assertEqual(status, 200)
        self.assertTrue(body["merged"])
        self.assertEqual(self.sent, [])
        with mock.patch.object(progress_card, "patch_answer",
                               return_value=True):
            status, body = self.api(
                f"/queue/{r2}/reply",
                {"reply_text": "合并答案", "claim_token": t2})
        self.assertEqual(status, 200)
        self.assertTrue(body["via_card"])
        self.assertEqual(self.row(r1)["status"], "done")
        self.assertEqual(self.row(r2)["status"], "done")

    def test_retry_patches_card(self):
        rid = self.insert(
            status="send_failed", reply_text="重试答案",
            progress_card_message_id="om_card1",
            progress_card_state="active", retry_at=0,
            send_attempts=0, needs_agent=0)
        with mock.patch.object(progress_card, "patch_answer",
                               return_value=True) as patch:
            attempted, sent_ok, gave_up = \
                queue_api.retry_failed_replies(
                    send_fn=lambda *a, **k: (False, 0, "should not"))
        self.assertEqual((attempted, sent_ok, gave_up), (1, 1, 0))
        patch.assert_called_once()
        self.assertEqual(self.row(rid)["status"], "done")


class TestProgressUpdate(Base):
    def test_progress_plain_bubble_throttled(self):
        # 阶段说明一律普通文本气泡，不 PATCH 卡片。
        rid = self.insert(
            status="processing",
            progress_card_message_id="om_card1",
            progress_card_state="active",
            progress_last_at_ms=0)
        conn = queue_api._connect()
        conn.execute(
            "UPDATE messages SET created_at="
            "datetime('now','-120 seconds') WHERE id=?", (rid,))
        conn.commit()
        conn.close()
        self.sent_texts = []
        from feishu_bridge.core import gateway
        with mock.patch.object(progress_card, "patch_card",
                               return_value=True) as patch, \
                mock.patch.object(
                    gateway, "send_text",
                    lambda chat_id, text, uuid=None: (
                        self.sent_texts.append((chat_id, text))
                        or "om_fp")):
            self.assertEqual(fast_path.cmd_progress(rid, "查资料中"), 0)
            # 60 秒内第二次被节流
            self.assertEqual(fast_path.cmd_progress(rid, "生成中"), 0)
        patch.assert_not_called()
        self.assertEqual(len(self.sent_texts), 1)
        self.assertEqual(self.sent_texts[0][1], "查资料中")


class TestNewForm(Base):
    """新形态：入站不发处理中卡，答案流式直达。"""

    def test_inbound_no_processing_card_by_default(self):
        rid = self.insert()
        with mock.patch.dict(os.environ,
                             {"FEISHU_PROGRESS_CARD": "0"}), \
                mock.patch.object(
                    progress_card, "send_processing_card") as send, \
                mock.patch.object(
                    streaming_card, "create_and_send") as create:
            self.assertEqual(fast_path.cmd_progress_card(rid), 0)
        send.assert_not_called()
        create.assert_not_called()
        self.assertEqual(self.row(rid)["progress_card_message_id"], "")

    def test_progress_card_switch_rollback(self):
        rid = self.insert()
        with mock.patch.dict(os.environ,
                             {"FEISHU_PROGRESS_CARD": "1"}), \
                mock.patch.object(
                    progress_card, "send_processing_card",
                    return_value="om_legacy") as send:
            self.assertEqual(fast_path.cmd_progress_card(rid), 0)
        send.assert_called_once()
        self.assertEqual(self.row(rid)["progress_card_message_id"],
                         "om_legacy")

    def test_reply_structured_new_streaming_card_first_frame(self):
        rid = self.insert()
        token = self.claim(rid)
        text = "结论先行，一句话说清。\n\n## 细节\n\n" + "展开内容。" * 60
        with mock.patch.dict(os.environ,
                             {"FEISHU_PROGRESS_CARD": "0"}), \
                mock.patch.object(
                    streaming_card, "create_and_send",
                    return_value=("om_new", "entity9", 2)) as create, \
                mock.patch.object(
                    streaming_card, "stream_answer",
                    return_value={"steps": 6, "calls": 6,
                                  "last_sequence": 6,
                                  "durations_ms": []}) as stream:
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": text, "claim_token": token})
        self.assertEqual(status, 200)
        self.assertTrue(body["via_card"])
        self.assertEqual(self.sent, [])  # 不另发文本气泡
        # 首帧即首句结论，不是处理中占位
        self.assertEqual(create.call_args.kwargs["initial"],
                         "结论先行，一句话说清。")
        self.assertTrue(stream.call_args.kwargs["first_frame_sent"])
        r = self.row(rid)
        self.assertEqual(r["progress_card_message_id"], "om_new")
        self.assertEqual(r["progress_card_state"], "done")
        self.assertEqual(r["status"], "done")

    def test_reply_short_casual_text_bubble_no_card(self):
        rid = self.insert()
        token = self.claim(rid)
        with mock.patch.dict(os.environ,
                             {"FEISHU_PROGRESS_CARD": "0"}), \
                mock.patch.object(
                    streaming_card, "create_and_send") as create:
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": "好的，明天见。", "claim_token": token})
        self.assertEqual(status, 200)
        self.assertFalse(body["via_card"])
        create.assert_not_called()
        self.assertEqual(len(self.sent), 1)

    def test_reply_stream_create_failure_falls_back_text(self):
        rid = self.insert()
        token = self.claim(rid)
        text = "## 标题\n\n" + "内容。" * 80
        with mock.patch.dict(os.environ,
                             {"FEISHU_PROGRESS_CARD": "0"}), \
                mock.patch.object(
                    streaming_card, "create_and_send",
                    side_effect=RuntimeError("cardkit down")):
            status, body = self.api(
                f"/queue/{rid}/reply",
                {"reply_text": text, "claim_token": token})
        self.assertEqual(status, 200)
        self.assertFalse(body["via_card"])
        self.assertEqual(len(self.sent), 1)  # 答案走文本不丢失
        self.assertEqual(self.row(rid)["status"], "done")

    def test_progress_text_age_gate_and_once(self):
        rid = self.insert(status="processing")
        sent = []
        with mock.patch.object(
                fast_path, "_send_via_gateway",
                lambda *a, **k: sent.append(a) or True):
            # 行龄 <60s：不发阶段文本
            self.assertEqual(fast_path.cmd_progress(rid, "查资料中"), 0)
            self.assertEqual(sent, [])
            conn = queue_api._connect()
            conn.execute(
                "UPDATE messages SET created_at="
                "datetime('now','-120 seconds') WHERE id=?", (rid,))
            conn.commit()
            conn.close()
            self.assertEqual(fast_path.cmd_progress(rid, "查资料中"), 0)
            self.assertEqual(len(sent), 1)
            # 每行至多一句
            self.assertEqual(fast_path.cmd_progress(rid, "生成中"), 0)
            self.assertEqual(len(sent), 1)


class TestWaitNext(Base):
    def test_timeout(self):
        rows, timed_out = wait_next.wait(
            timeout=0.2, interval=0.05, path=self.db)
        self.assertEqual(rows, [])
        self.assertTrue(timed_out)

    def test_finds_new_row(self):
        # 非快路径内容：寒暄类（如 hi）已被守窗内联快路径
        # 处理、不唤醒 agent（第七轮），不能再用来测守窗命中
        rid = self.insert("帮我看看这个方案")
        rows, timed_out = wait_next.wait(
            timeout=1, interval=0.05, path=self.db)
        self.assertFalse(timed_out)
        self.assertEqual([r["id"] for r in rows], [rid])

    def test_exclude_and_relative_db(self):
        # 同上用非快路径内容，否则 exclude 失效也会被内联
        # 快路径吞掉而假通过
        rid = self.insert("帮我看看这个方案")
        rows, timed_out = wait_next.wait(
            timeout=0.2, interval=0.05, path=self.db,
            exclude_ids=[rid])
        self.assertTrue(timed_out)
        with mock.patch.dict(os.environ, {"QUEUE_DB": "messages.db"}):
            self.assertTrue(wait_next.db_path().endswith(
                os.path.join("feishu-muse-bridge", "messages.db")))


class TestCardApi(Base):
    def test_send_and_patch_via_api(self):
        with mock.patch.object(progress_card, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(
                    progress_card, "api_request",
                    return_value={"message_id": "om_sent"}) as api:
            mid = progress_card.send_processing_card(DM, OWNER,
                                                     uuid="u1")
            self.assertEqual(mid, "om_sent")
            self.assertTrue(progress_card.patch_answer("om_sent",
                                                       "**hi**"))
            self.assertTrue(progress_card.patch_done_notice("om_sent"))
        methods = [c.args[0] for c in api.call_args_list]
        self.assertEqual(methods, ["POST", "PATCH", "PATCH"])

    def test_patch_done_notice_failure_false(self):
        with mock.patch.object(progress_card, "patch_card",
                               side_effect=RuntimeError("x")):
            self.assertFalse(progress_card.patch_done_notice("om_1"))

    def test_ensure_columns_old_db_and_mark(self):
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, "
                     "chat_id TEXT, status TEXT)")
        conn.execute("INSERT INTO messages VALUES (1, ?, 'new')", (DM,))
        progress_card.ensure_progress_columns(conn)
        progress_card.ensure_progress_columns(conn)  # 幂等
        cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
        self.assertIn("progress_card_message_id", cols)
        conn.execute(
            "UPDATE messages SET progress_card_message_id='om_c', "
            "progress_card_state='active' WHERE id=1")
        self.assertTrue(progress_card.sharing_unfinished(
            conn, "om_c", exclude_row_id=99))
        progress_card.mark_card_state(conn, "om_c", "done")
        state = conn.execute(
            "SELECT progress_card_state FROM messages WHERE id=1"
        ).fetchone()[0]
        self.assertEqual(state, "done")
        conn.close()

    def test_answer_fits(self):
        self.assertTrue(progress_card.answer_fits_card("hi"))
        self.assertFalse(progress_card.answer_fits_card(""))
        self.assertFalse(progress_card.answer_fits_card("x" * 12001))


class TestCardBuild(unittest.TestCase):
    def test_answer_card_chunks(self):
        card = progress_card.build_answer_card("段落。\n\n" * 900)
        elements = card["body"]["elements"]
        self.assertGreater(len(elements), 1)
        for e in elements:
            self.assertLessEqual(len(e["content"]), 3000)

    def test_processing_card_count(self):
        card = progress_card.build_processing_card(count=3)
        self.assertIn("3 条", json.dumps(card, ensure_ascii=False))


if __name__ == "__main__":
    unittest.main()
