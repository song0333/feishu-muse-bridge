"""markdown 全渲染 + 速度第三轮 + 出站引用离线测试（2026-12-13）。"""
import harness  # noqa: F401

import inspect
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest import mock

sys.path.insert(
    0, os.path.join(os.path.dirname(__file__), "..", "tools_local"))

from feishu_bridge.core import queue_api, streaming_card  # noqa: E402
from feishu_bridge.core.feishu_util import (has_markdown,  # noqa: E402
                                            strip_markdown)
from feishu_bridge.tools import fast_path  # noqa: E402
import make_shared_context  # noqa: E402
import wait_next  # noqa: E402

OWNER, DM = harness.OWNER, harness.DM


class MarkdownRoutingTest(unittest.TestCase):
    def test_short_markers_route_to_card(self):
        # 2026-12-13 用户定版：短答走气泡，少量粗体/行内代码/
        # 斜体/删除线剥离符号不建卡；链接/表格仍结构化走卡。
        for text in ("已用 **91%**，还剩 9%",
                     "跑 `make test` 就行",
                     "这个*很重要*",
                     "~~旧方案~~不用了"):
            self.assertTrue(has_markdown(text), text)
            self.assertFalse(streaming_card.wants_streaming_card(text),
                             text)
        for text in ("看[文档](https://example.com/a)",
                     "| 日期 | 值 |\n|---|---|\n| 13日 | 169 |",
                     "- 一\n- 二", "```py\nx=1\n```"):
            self.assertTrue(streaming_card.wants_streaming_card(text),
                            text)

    def test_plain_and_normal_symbols_stay_bubble(self):
        for text in ("好的", "3*4*5 等于 60", "文件 my_file_name.py",
                     "a|b 选一个", "价格 3 * 4 元"):
            self.assertFalse(has_markdown(text), text)
            self.assertFalse(streaming_card.wants_streaming_card(text),
                             text)

    def test_strip_markdown_for_bubble(self):
        out = strip_markdown(
            "已用 **91%**，跑 `make test`，看[文档](https://x.co/a)，"
            "~~旧~~新，*重点*")
        self.assertEqual(
            out, "已用 91%，跑 make test，看文档 https://x.co/a，旧新，重点")
        self.assertNotIn("**", strip_markdown(
            "| 日期 | 值 |\n|---|---|\n| 13日 | 169 |"))
        self.assertEqual(strip_markdown("3*4*5，my_file_name"),
                         "3*4*5，my_file_name")
        chunks = queue_api.build_reply_chunks("**结论**：好", [])
        self.assertEqual(chunks, ["结论：好"])


class FastPathCalcTest(unittest.TestCase):
    def test_calc_hit_and_safe(self):
        self.assertEqual(fast_path.match_command("1+2*3"),
                         ("calc", {"expr": "1+2*3"}))
        self.assertEqual(fast_path.execute_command(
            "calc", {"expr": "(1+2)*3"}), "(1+2)*3 = 9")
        with self.assertRaises(ValueError):
            fast_path.execute_command("calc", {"expr": "1/0"})
        with self.assertRaises(ValueError):
            fast_path.execute_command("calc", {"expr": "9**99"})

    def test_calc_no_false_hit(self):
        for text in ("帮我算一下房贷", "2026", "你好，1+2"):
            m = fast_path.match_command(text)
            self.assertTrue(m is None or m[0] != "calc", text)
        # 桥状态已有本地数据路径
        self.assertEqual(fast_path.match_command("桥状态"),
                         ("status", {}))


class GuardSnapshotTest(unittest.TestCase):
    def test_long_guard_defaults(self):
        self.assertEqual(
            inspect.signature(wait_next.wait).parameters[
                "timeout"].default, 900)

    def test_snapshot_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, "memory"))
            with open(os.path.join(tmp, "memory", "2026-12-13.md"),
                      "w", encoding="utf-8") as f:
                f.write("- 飞书桥近况一条\n- 无关行\n"
                        "- secret: abc123 飞书\n")
            with open(os.path.join(tmp, "MEMORY.md"), "w",
                      encoding="utf-8") as f:
                f.write("- 飞书通道长期记录\n")
            with mock.patch.object(make_shared_context, "HOME", tmp):
                text = make_shared_context.build("2026-12-13")
        self.assertIn("飞书桥近况一条", text)
        self.assertIn("飞书通道长期记录", text)
        self.assertNotIn("abc123", text)
        self.assertIn("6 小时", text)


class QuoteSendTest(unittest.TestCase):
    def test_streaming_card_reply_and_fallback(self):
        calls = []

        def fake_api(method, path, token, action, body=None, **kw):
            calls.append((method, path, body))
            if path == "/cardkit/v1/cards":
                return {"card_id": "c1"}
            return {"message_id": "om_plain"}

        with mock.patch.object(streaming_card, "api_request", fake_api), \
                mock.patch.object(streaming_card,
                                  "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch.object(streaming_card, "reply_message",
                                  return_value="om_quoted") as rep:
            mid, _, _ = streaming_card.create_and_send(
                DM, OWNER, initial="结论", reply_to="om_orig")
        self.assertEqual(mid, "om_quoted")
        rep.assert_called_once()
        self.assertEqual(rep.call_args[0][1], "om_orig")
        self.assertEqual(rep.call_args[0][2], "interactive")

        with mock.patch.object(streaming_card, "api_request", fake_api), \
                mock.patch.object(streaming_card,
                                  "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch.object(streaming_card, "reply_message",
                                  side_effect=RuntimeError("no")):
            mid, _, _ = streaming_card.create_and_send(
                DM, OWNER, initial="结论", reply_to="om_orig")
        self.assertEqual(mid, "om_plain")  # 回落普通发送

    def test_text_quote_first_chunk_and_fallback(self):
        with mock.patch.object(queue_api, "reply_message",
                               return_value="om_q") as rep, \
                mock.patch.object(queue_api, "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch("feishu_bridge.core.gateway.send_text") as st:
            ok, sent, err = queue_api.send_reply_to_feishu(
                DM, ["第一块", "第二块"], uuid_scope="q1",
                reply_to="om_orig")
        self.assertTrue(ok)
        self.assertEqual(sent, 2)
        rep.assert_called_once()
        st.assert_called_once()  # 第二块普通发送

        with mock.patch.object(queue_api, "reply_message",
                               side_effect=RuntimeError("no")), \
                mock.patch.object(queue_api, "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch("feishu_bridge.core.gateway.send_text") as st:
            ok, sent, err = queue_api.send_reply_to_feishu(
                DM, ["只有一块"], uuid_scope="q2", reply_to="om_orig")
        self.assertTrue(ok)
        st.assert_called_once()  # 引用失败回落普通发送不丢


class MergeRecheckTest(unittest.TestCase):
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
        self.tmp = tempfile.mkdtemp(prefix="merge-test-")
        self._old_db = queue_api.DB_PATH
        queue_api.DB_PATH = os.path.join(self.tmp, "messages.db")
        self.sent = []
        self._old_sender = queue_api.send_reply_to_feishu

        def fake(chat_id, chunks, start=0, uuid_scope=None,
                 reply_to=""):
            self.sent.append((chat_id, list(chunks), reply_to))
            return True, len(chunks), ""
        queue_api.send_reply_to_feishu = fake
        conn = queue_api._connect()
        conn.close()
        self._seq = 0

    def tearDown(self):
        queue_api.DB_PATH = self._old_db
        queue_api.send_reply_to_feishu = self._old_sender

    def insert(self, content):
        self._seq += 1
        conn = queue_api._connect()
        try:
            cur = conn.execute(
                "INSERT INTO messages (message_id, chat_id, open_id,"
                " message_type, content, status, source)"
                " VALUES (?,?,?,?,?,?,?)",
                (f"om_m{self._seq}_{id(self)}", DM, OWNER, "text",
                 content, "new", "wss"))
            conn.commit()
            return cur.lastrowid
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

    def test_reply_merge_pending_then_round2_sends(self):
        rid = self.insert("第一问")
        _, body = self.api(f"/queue/{rid}/claim", {})
        token = body["claim_token"]
        nid = self.insert("补充一句")
        status, body = self.api(
            f"/queue/{rid}/reply",
            {"reply_text": "答案", "claim_token": token})
        self.assertEqual(status, 409)
        self.assertEqual(body["error"], "merge_pending")
        self.assertEqual([p["id"] for p in body["pending"]], [nid])
        self.assertEqual(self.sent, [])
        # 合并 2 轮后直接发送（引用批次最后一条由 worker
        # 对最新行 reply 实现；此处验证上限放行不丢）
        status, body = self.api(
            f"/queue/{rid}/reply",
            {"reply_text": "合并答案", "claim_token": token,
             "merge_round": 2})
        self.assertEqual(status, 200)
        self.assertTrue(body["sent_to_feishu"])
        self.assertEqual(len(self.sent), 1)


if __name__ == "__main__":
    unittest.main()


class TokenCacheTest(unittest.TestCase):
    def test_cache_and_invalidate(self):
        from feishu_bridge.core import feishu_api
        feishu_api.clear_token_cache()
        calls = []

        class Resp:
            def json(self):
                return {"code": 0, "tenant_access_token": "tok1",
                        "expire": 7200}
        with mock.patch.object(feishu_api.requests, "post",
                               side_effect=lambda *a, **k:
                               calls.append(1) or Resp()), \
                mock.patch.dict(os.environ,
                                {"FEISHU_APP_ID": "a",
                                 "FEISHU_APP_SECRET": "b"}):
            self.assertEqual(feishu_api.get_tenant_access_token(),
                             "tok1")
            self.assertEqual(feishu_api.get_tenant_access_token(),
                             "tok1")
            self.assertEqual(len(calls), 1)  # 第二次走缓存
            feishu_api.clear_token_cache("other")
            self.assertEqual(feishu_api.get_tenant_access_token(),
                             "tok1")
            self.assertEqual(len(calls), 1)
            feishu_api.clear_token_cache("tok1")
            feishu_api.get_tenant_access_token()
            self.assertEqual(len(calls), 2)  # 失效重取
        feishu_api.clear_token_cache()


class HookSlimTest(unittest.TestCase):
    def test_hook_script_slimmed(self):
        path = os.path.join(os.path.dirname(__file__), "..",
                            "hooks", "feishu-new-message.sh")
        with open(path, encoding="utf-8") as f:
            s = f.read()
        self.assertNotIn("intent_classifier", s)
        self.assertNotIn('fast_path interim', s)
        self.assertIn("PROGRESS_CARD_ON", s)
        self.assertIn("FEISHU_FAST_ASYNC_WEATHER=1", s)
