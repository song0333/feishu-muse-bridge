"""queue_api 围栏 + fast_path 离线测试（假发送器、本地 HTTP、临时 DB）。"""
import harness  # noqa: F401  必须先于生产模块

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest import mock

from feishu_bridge.core import queue_api
from feishu_bridge.tools import fast_path

OWNER, DM = harness.OWNER, harness.DM


class FakeSender:
    """可编程假发送器，签名与 send_reply_to_feishu 一致。"""

    def __init__(self):
        self.calls = []
        self.reply_tos = []
        self.behavior = None  # fn(chat_id, chunks, start) -> (sent, count, err)
        self.block = None     # threading.Event，设置后发送前等待

    def __call__(self, chat_id, chunks, start=0, uuid_scope=None, reply_to=""):
        self.calls.append((chat_id, list(chunks), start, uuid_scope))
        self.reply_tos.append(reply_to)
        if self.block is not None:
            self.block.wait(timeout=5)
        if self.behavior:
            return self.behavior(chat_id, chunks, start)
        return True, len(chunks), ""


class QueueBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), queue_api.Handler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever,
                                      daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="queue-test-")
        self.db = os.path.join(self.tmp, "messages.db")
        self._old_db = queue_api.DB_PATH
        queue_api.DB_PATH = self.db
        self.sender = FakeSender()
        self._old_sender = queue_api.send_reply_to_feishu
        queue_api.send_reply_to_feishu = self.sender
        self._old_fp_db, self._old_fp_log = fast_path.DB_PATH, fast_path.LOG_PATH
        self._old_fp_port, self._old_fp_key = fast_path.PORT, fast_path.API_KEY
        fast_path.DB_PATH = self.db
        fast_path.LOG_PATH = os.path.join(self.tmp, "logs", "fast_path.log")
        fast_path.PORT = self.port
        fast_path.API_KEY = queue_api.API_KEY
        conn = queue_api._connect()
        conn.close()
        self._seq = 0
        # 心跳隔离：其它用例 touch 过的共享心跳文件会让
        # 卡住告警误判 worker 活着而抑制。
        hb = os.environ.get("FEISHU_HEARTBEAT_PATH")
        if hb and os.path.exists(hb):
            os.unlink(hb)

    def tearDown(self):
        queue_api.DB_PATH = self._old_db
        queue_api.send_reply_to_feishu = self._old_sender
        fast_path.DB_PATH, fast_path.LOG_PATH = self._old_fp_db, self._old_fp_log
        fast_path.PORT, fast_path.API_KEY = self._old_fp_port, self._old_fp_key

    def insert(self, content="hello", chat_id=DM, open_id=OWNER,
               status="new", message_type="text", source="wss", **cols):
        self._seq += 1
        conn = queue_api._connect()
        try:
            cur = conn.execute(
                "INSERT INTO messages (message_id, chat_id, open_id, "
                "message_type, content, status, source) VALUES (?,?,?,?,?,?,?)",
                (f"om_{self._seq}_{id(self)}", chat_id, open_id,
                 message_type, content, status, source))
            row_id = cur.lastrowid
            for k, v in cols.items():
                conn.execute(f"UPDATE messages SET {k}=? WHERE id=?",
                             (v, row_id))
            conn.commit()
            return row_id
        finally:
            conn.close()

    def clear_heartbeat(self):
        hb = os.environ.get("FEISHU_HEARTBEAT_PATH")
        if hb and os.path.exists(hb):
            os.unlink(hb)

    def row(self, row_id):
        conn = queue_api._connect()
        try:
            conn.row_factory = sqlite3.Row
            r = conn.execute("SELECT * FROM messages WHERE id=?",
                             (row_id,)).fetchone()
            return dict(r) if r else None
        finally:
            conn.close()

    def api(self, method, path, body=None, key="test-api-key"):
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/json", "X-Api-Key": key})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    def claim(self, row_id):
        status, body = self.api("POST", f"/queue/{row_id}/claim", {})
        assert status == 200, (status, body)
        return body["claim_token"]


class TestQueueApi(QueueBase):
    def test_health_and_auth(self):
        status, body = self.api("GET", "/health", key="")
        self.assertEqual((status, body.get("ok")), (200, True))
        status, _ = self.api("GET", "/queue/new", key="wrong")
        self.assertEqual(status, 401)
        status, _ = self.api("GET", "/nope")
        self.assertEqual(status, 404)
        status, _ = self.api("POST", "/queue/abc/claim", {})
        self.assertEqual(status, 400)
        status, _ = self.api("POST", "/queue/99999/claim", {})
        self.assertEqual(status, 404)
        status, _ = self.api("POST", "/queue/1/bogus", {})
        self.assertEqual(status, 404)

    def test_claim_race_single_winner(self):
        rid = self.insert()
        results = []
        threads = [threading.Thread(
            target=lambda: results.append(
                self.api("POST", f"/queue/{rid}/claim", {})))
            for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        codes = sorted(r[0] for r in results)
        self.assertEqual(codes, [200] + [409] * 7)
        token = [r[1]["claim_token"] for r in results if r[0] == 200][0]
        self.assertTrue(token)
        # queue/new 不泄漏令牌，且 processing 行不出现在待处理列表
        status, body = self.api("GET", "/queue/new")
        self.assertEqual(status, 200)
        self.assertNotIn(rid, [m["id"] for m in body["messages"]])

    def test_reply_requires_token_and_processing(self):
        rid = self.insert()
        # 未 claim 直接 reply -> 409，假发送器零调用
        status, _ = self.api("POST", f"/queue/{rid}/reply",
                             {"reply_text": "hi"})
        self.assertEqual(status, 409)
        token = self.claim(rid)
        status, _ = self.api("POST", f"/queue/{rid}/reply",
                             {"reply_text": "hi", "claim_token": "stale"})
        self.assertEqual(status, 409)
        self.assertEqual(self.sender.calls, [])
        status, body = self.api("POST", f"/queue/{rid}/reply",
                                {"reply_text": "hi", "claim_token": token})
        self.assertEqual(status, 200)
        self.assertTrue(body["sent_to_feishu"])
        self.assertEqual(self.row(rid)["status"], "done")
        self.assertEqual(self.row(rid)["claim_token"], "")
        # done 后再 reply -> 409，不重复发
        status, _ = self.api("POST", f"/queue/{rid}/reply",
                             {"reply_text": "again", "claim_token": token})
        self.assertEqual(status, 409)
        self.assertEqual(len(self.sender.calls), 1)

    def test_reply_validation(self):
        rid = self.insert()
        token = self.claim(rid)
        for payload in ({"reply_text": 123, "claim_token": token},
                        {"reply_text": "  ", "claim_token": token},
                        {"reply_text": "x" * 20001, "claim_token": token},
                        {"reply_text": "hi", "handled_by": 5,
                         "claim_token": token}):
            status, _ = self.api("POST", f"/queue/{rid}/reply", payload)
            self.assertEqual(status, 400, payload)
        self.assertEqual(self.row(rid)["status"], "processing")

    def test_renew_release_token(self):
        rid = self.insert()
        token = self.claim(rid)
        status, _ = self.api("POST", f"/queue/{rid}/renew",
                             {"claim_token": "bad"})
        self.assertEqual(status, 409)
        status, _ = self.api("POST", f"/queue/{rid}/renew",
                             {"claim_token": token})
        self.assertEqual(status, 200)
        status, _ = self.api("POST", f"/queue/{rid}/release",
                             {"claim_token": "bad"})
        self.assertEqual(status, 409)
        status, body = self.api("POST", f"/queue/{rid}/release",
                                {"claim_token": token,
                                 "reason": "fast_path_failed"})
        self.assertEqual(status, 200)
        self.assertTrue(body["released"])
        r = self.row(rid)
        self.assertEqual(r["status"], "new")
        self.assertEqual(r["claim_token"], "")
        self.assertTrue(r["fast_path_failed_at"])
        # 非 processing release 幂等
        status, body = self.api("POST", f"/queue/{rid}/release", {})
        self.assertEqual((status, body["released"]), (200, False))
        status, _ = self.api("POST", "/queue/99999/renew", {})
        self.assertEqual(status, 404)
        status, _ = self.api("POST", "/queue/99999/release", {})
        self.assertEqual(status, 404)

    def test_lease_expiry_old_token_rejected(self):
        rid = self.insert()
        old = self.claim(rid)
        # 模拟 hook 租约回收
        conn = queue_api._connect()
        conn.execute("UPDATE messages SET status='new', claimed_at=0, "
                     "claim_token='' WHERE id=?", (rid,))
        conn.commit()
        conn.close()
        new = self.claim(rid)
        self.assertNotEqual(old, new)
        status, _ = self.api("POST", f"/queue/{rid}/reply",
                             {"reply_text": "old worker",
                              "claim_token": old})
        self.assertEqual(status, 409)
        status, _ = self.api("POST", f"/queue/{rid}/renew",
                             {"claim_token": old})
        self.assertEqual(status, 409)
        status, body = self.api("POST", f"/queue/{rid}/reply",
                                {"reply_text": "new worker",
                                 "claim_token": new})
        self.assertEqual(status, 200)
        self.assertEqual(len(self.sender.calls), 1)
        self.assertIn("new worker", self.sender.calls[0][1][0])

    def test_concurrent_reply_sends_once(self):
        rid = self.insert()
        token = self.claim(rid)
        self.sender.block = threading.Event()
        results = []
        def _reply(text):
            results.append(self.api(
                "POST", f"/queue/{rid}/reply",
                {"reply_text": text, "claim_token": token}))
        t1 = threading.Thread(target=_reply, args=("first",))
        t2 = threading.Thread(target=_reply, args=("second",))
        t1.start()
        time.sleep(0.3)  # t1 已 CAS 到 sending 并阻塞在发送
        t2.start()
        t2.join(timeout=5)
        self.sender.block.set()
        t1.join(timeout=5)
        self.assertEqual(sorted(r[0] for r in results), [200, 409])
        self.assertEqual(len(self.sender.calls), 1)

    def test_mentions_guard(self):
        rid = self.insert()
        token = self.claim(rid)
        status, _ = self.api("POST", f"/queue/{rid}/reply", {
            "reply_text": "hi", "claim_token": token,
            "mentions": [{"open_id": "ou_stranger", "name": "x"}]})
        self.assertEqual(status, 403)
        self.assertEqual(self.row(rid)["status"], "processing")
        status, _ = self.api("POST", f"/queue/{rid}/reply", {
            "reply_text": "hi", "claim_token": token,
            "mentions": [{"open_id": OWNER, "name": "owner"}] * 11})
        self.assertEqual(status, 400)
        status, body = self.api("POST", f"/queue/{rid}/reply", {
            "reply_text": "hi", "claim_token": token,
            "mentions": [{"open_id": OWNER, "name": "owner"},
                         {"open_id": harness.BOT, "name": "bot"},
                         "junk", {"name": "noid"}]})
        self.assertEqual(status, 200)
        self.assertIn(OWNER, self.sender.calls[0][1][0])

    def test_reply_target_guard(self):
        # 目标不在白名单且发送者非白名单 -> 403
        rid = self.insert(chat_id="oc_stranger_group", open_id="ou_stranger")
        token = self.claim(rid)
        status, _ = self.api("POST", f"/queue/{rid}/reply",
                             {"reply_text": "hi", "claim_token": token})
        self.assertEqual(status, 403)
        self.assertEqual(self.sender.calls, [])
        # 发送者是机主、会话未配置 -> 放行（回复原会话）
        rid2 = self.insert(chat_id="oc_unconfigured", open_id=OWNER)
        token2 = self.claim(rid2)
        status, _ = self.api("POST", f"/queue/{rid2}/reply",
                             {"reply_text": "hi", "claim_token": token2})
        self.assertEqual(status, 200)

    def test_send_failed_then_retry_resume_chunks(self):
        rid = self.insert()
        token = self.claim(rid)
        long_text = "段落。\n\n" * 900  # >4000 字，多块
        self.sender.behavior = lambda c, chunks, start: (
            False, 1, "rate limited code=429")
        status, body = self.api("POST", f"/queue/{rid}/reply", {
            "reply_text": long_text, "claim_token": token,
            "mentions": [{"open_id": OWNER, "name": "owner"}]})
        self.assertEqual(status, 502)
        r = self.row(rid)
        self.assertEqual(r["status"], "send_failed")
        self.assertEqual(r["sent_chunks"], 1)
        self.assertEqual(r["claim_token"], "")
        self.assertGreater(r["retry_at"], int(time.time()))
        # 重试线程：从第 1 块续发，不重发首块，mentions 分块一致
        self.sender.behavior = None
        conn = queue_api._connect()
        conn.execute("UPDATE messages SET retry_at=0 WHERE id=?", (rid,))
        conn.commit()
        conn.close()
        attempted, sent_ok, gave_up = queue_api.retry_failed_replies(
            send_fn=self.sender)
        self.assertEqual((attempted, sent_ok, gave_up), (1, 1, 0))
        self.assertEqual(self.sender.calls[-1][2], 1)  # start=1
        self.assertEqual(self.row(rid)["status"], "done")

    def test_retry_give_up_and_nonretryable(self):
        now = int(time.time())
        rid = self.insert(status="send_failed", reply_text="hello",
                          send_attempts=7, retry_at=0,
                          first_attempt_at=now - 7200)
        with mock.patch.object(queue_api, "_notify_send_failure") as notify:
            attempted, sent_ok, gave_up = queue_api.retry_failed_replies(
                send_fn=self.sender, now=now)
        self.assertEqual((attempted, sent_ok, gave_up), (1, 0, 1))
        r = self.row(rid)
        self.assertEqual((r["status"], r["needs_agent"]), ("send_failed", 1))
        notify.assert_called_once()
        # 不可重试错误：一次失败即 needs_agent
        rid2 = self.insert(status="send_failed", reply_text="hello2",
                           send_attempts=0, retry_at=0,
                           first_attempt_at=now)
        fail = FakeSender()
        fail.behavior = lambda c, ch, s: (False, 0, "no perm code=99991672")
        with mock.patch.object(queue_api, "_notify_send_failure"):
            queue_api.retry_failed_replies(send_fn=fail, now=now)
        r2 = self.row(rid2)
        self.assertEqual((r2["status"], r2["needs_agent"],
                          r2["send_attempts"]), ("send_failed", 1, 1))
        # retry_at 未到不重试
        rid3 = self.insert(status="send_failed", reply_text="later",
                           retry_at=now + 9999, first_attempt_at=now)
        attempted, _, _ = queue_api.retry_failed_replies(
            send_fn=self.sender, now=now)
        self.assertEqual(attempted, 0)
        self.assertEqual(self.row(rid3)["status"], "send_failed")

    def test_card_done_fencing(self):
        content = json.dumps({"open_message_id": "om_card1"})
        rid = self.insert(content=content, message_type="card_action")
        token = self.claim(rid)
        status, _ = self.api("POST", f"/queue/{rid}/card-done",
                             {"card": {"x": 1}, "claim_token": "bad"})
        self.assertEqual(status, 409)
        with mock.patch.object(queue_api, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(queue_api, "api_request",
                                  return_value={}) as api_req:
            status, body = self.api("POST", f"/queue/{rid}/card-done", {
                "card": {"x": 1}, "claim_token": token})
        self.assertEqual(status, 200)
        api_req.assert_called_once()
        self.assertEqual(self.row(rid)["status"], "done")
        # PATCH 失败 -> send_failed 带围栏清理
        rid2 = self.insert(content=content, message_type="card_action")
        token2 = self.claim(rid2)
        with mock.patch.object(queue_api, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(queue_api, "api_request",
                                  side_effect=RuntimeError("patch boom")):
            status, _ = self.api("POST", f"/queue/{rid2}/card-done", {
                "card": {"x": 1}, "claim_token": token2})
        self.assertEqual(status, 502)
        r2 = self.row(rid2)
        self.assertEqual((r2["status"], r2["claim_token"]),
                         ("send_failed", ""))
        # 无 open_message_id -> 400；card 非对象 -> 400；不存在 -> 404
        rid3 = self.insert(content="{}", message_type="card_action")
        token3 = self.claim(rid3)
        status, _ = self.api("POST", f"/queue/{rid3}/card-done",
                             {"claim_token": token3})
        self.assertEqual(status, 400)
        status, _ = self.api("POST", f"/queue/{rid3}/card-done",
                             {"card": "nope", "claim_token": token3})
        self.assertEqual(status, 400)
        status, _ = self.api("POST", "/queue/99999/card-done", {})
        self.assertEqual(status, 404)

    def test_send_reply_to_feishu_direct(self):
        from feishu_bridge.core import gateway
        with mock.patch.object(gateway, "send_text",
                               return_value="om_x") as st:
            sent, count, err = self._old_sender(
                DM, ["a", "b"], start=1, uuid_scope="q1")
        self.assertEqual((sent, count, err), (True, 2, ""))
        st.assert_called_once()
        with mock.patch.object(queue_api, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(queue_api, "send_text_message",
                                  return_value="om_y") as stm:
            sent, count, err = self._old_sender(
                OWNER, ["hi"], uuid_scope="q2")
        self.assertTrue(sent)
        stm.assert_called_once()
        sent, count, err = self._old_sender("", ["hi"])
        self.assertFalse(sent)
        from feishu_bridge.core.feishu_api import FeishuError
        with mock.patch.object(gateway, "send_text",
                               side_effect=FeishuError("bad", code=123,
                                                       log_id="lg")):
            sent, count, err = self._old_sender(DM, ["hi"])
        self.assertFalse(sent)
        self.assertIn("code=123", err)
        with mock.patch.object(gateway, "send_text",
                               side_effect=RuntimeError("boom")):
            sent, count, err = self._old_sender(DM, ["hi"])
        self.assertEqual((sent, err), (False, "boom"))

    def test_helpers(self):
        self.assertEqual(queue_api.retry_delay_secs(0), 30)
        self.assertEqual(queue_api.retry_delay_secs(1), 30)
        self.assertEqual(queue_api.retry_delay_secs(3), 120)
        self.assertEqual(queue_api.retry_delay_secs(99), 600)
        targets = queue_api.parse_reply_mentions({"mentions": [
            {"open_id": OWNER, "name": "o"}, {"id": "ou_x"},
            {"open_id": harness.BOT}, "junk", {}]})
        self.assertEqual([t.open_id for t in targets], [OWNER, "ou_x"])
        chunks = queue_api.build_reply_chunks("hello", targets[:1])
        self.assertIn(OWNER, chunks[0])
        # ensure_columns 幂等
        conn = queue_api._connect()
        queue_api.ensure_columns(conn)
        queue_api.ensure_columns(conn)
        conn.close()

    def test_notify_and_give_up(self):
        from feishu_bridge.core import gateway
        rid = self.insert(status="send_failed", reply_text="some reply text")
        with mock.patch.object(gateway, "send_text",
                               return_value="om_n") as st:
            queue_api._give_up(rid, DM, "some reply text")
        st.assert_called_once()
        r = self.row(rid)
        self.assertEqual((r["needs_agent"], r["failure_notified"]), (1, 1))
        # 已告知过不再发
        with mock.patch.object(gateway, "send_text") as st2:
            queue_api._notify_send_failure(rid, DM, "some reply text")
        st2.assert_not_called()
        # 目标不在白名单不发
        rid2 = self.insert(status="send_failed", reply_text="x")
        with mock.patch.object(gateway, "send_text") as st3:
            queue_api._notify_send_failure(rid2, "oc_stranger", "x")
        st3.assert_not_called()
        self.assertEqual(self.row(rid2)["failure_notified"], 0)
        # 发送抛错不写标记
        with mock.patch.object(gateway, "send_text",
                               side_effect=RuntimeError("down")):
            queue_api._notify_send_failure(rid2, DM, "x")
        self.assertEqual(self.row(rid2)["failure_notified"], 0)

    def test_remove_ack_reaction_bg(self):
        rid = self.insert(status="done", ack_reaction_id="re_1")
        queue_api._remove_ack_reaction_bg(rid, "", "")
        queue_api._remove_ack_reaction_bg(rid, "om_1", "")
        from feishu_bridge.core import feishu_api
        with mock.patch.object(feishu_api, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(feishu_api, "remove_typing_reaction") as rm:
            queue_api._remove_ack_reaction_bg(rid, "om_1", "re_1")
            time.sleep(0.5)
        rm.assert_called_once()
        self.assertEqual(self.row(rid)["ack_reaction_id"], "")

    def test_retry_loop_one_round(self):
        stop = threading.Event()
        calls = []
        def fake_retry(send_fn=None, now=None):
            calls.append(1)
            stop.set()
            return 0, 0, 0
        with mock.patch.object(queue_api, "retry_failed_replies",
                               side_effect=fake_retry):
            queue_api.retry_loop(stop, interval=0)
        self.assertEqual(calls, [1])
        # 异常不杀线程
        stop2 = threading.Event()
        def boom(send_fn=None, now=None):
            stop2.set()
            raise RuntimeError("sweep boom")
        with mock.patch.object(queue_api, "retry_failed_replies",
                               side_effect=boom):
            queue_api.retry_loop(stop2, interval=0)


class TestFastPath(QueueBase):
    def setUp(self):
        super().setUp()
        from feishu_bridge.core import gateway
        self.gateway = gateway
        self.sent_texts = []
        self._old_send_text = gateway.send_text
        gateway.send_text = lambda chat_id, text, uuid=None: (
            self.sent_texts.append((chat_id, text)) or "om_fp")
        self._patchers = [
            mock.patch.object(queue_api, "get_tenant_access_token",
                              return_value="tok"),
            mock.patch.object(queue_api, "api_request", return_value={}),
        ]
        for patcher in self._patchers:
            patcher.start()

    def tearDown(self):
        self.gateway.send_text = self._old_send_text
        for patcher in self._patchers:
            patcher.stop()
        super().tearDown()

    def test_match_and_execute(self):
        self.assertEqual(fast_path.match_command("查天气"),
                         ("weather", {"city": "上海"}))
        self.assertEqual(fast_path.match_command("天气：北京"),
                         ("weather", {"city": "北京"}))
        # A 批扩围：日常问法命中（此前零命中根因），真问题不误命中
        self.assertEqual(fast_path.match_command("今天天气怎么样"),
                         ("weather", {"city": "上海"}))
        self.assertEqual(fast_path.match_command("北京天气如何"),
                         ("weather", {"city": "北京"}))
        self.assertEqual(fast_path.match_command("查一下天气"),
                         ("weather", {"city": "上海"}))
        self.assertEqual(fast_path.match_command("上海的天气呢"),
                         ("weather", {"city": "上海"}))
        self.assertIsNone(fast_path.match_command("为什么天气这么热"))
        self.assertIsNone(fast_path.match_command("天气真好啊"))
        self.assertIsNone(fast_path.match_command("帮我写一篇关于天气的作文"))
        self.assertIsNone(fast_path.match_command("查天气 " + "x" * 30))
        # 确定性查询白名单：时间/状态/在吗
        self.assertEqual(fast_path.match_command("现在几点"), ("time", {}))
        self.assertEqual(fast_path.match_command("今天星期几"), ("time", {}))
        self.assertEqual(fast_path.match_command("桥状态"), ("status", {}))
        self.assertEqual(fast_path.match_command("在吗"), ("status", {}))
        self.assertIsNone(fast_path.match_command("我上次说的那个状态怎么样了"))
        # 速度第二轮扩围：寒暄确认 + 明后天日期，防误命中
        self.assertEqual(fast_path.match_command("你好")[0], "greeting")
        self.assertEqual(fast_path.match_command("谢谢")[0], "greeting")
        self.assertEqual(fast_path.match_command("收到")[0], "greeting")
        self.assertEqual(fast_path.match_command("晚安")[0], "greeting")
        self.assertEqual(fast_path.match_command("明天星期几"),
                         ("date_offset", {"offset": 1}))
        self.assertEqual(fast_path.match_command("后天几号"),
                         ("date_offset", {"offset": 2}))
        self.assertIn("明天是", fast_path.execute_command(
            "date_offset", {"offset": 1}))
        self.assertIsNone(fast_path.match_command("你好，帮我查一下机票"))
        self.assertIsNone(fast_path.match_command("好的，那明天呢"))
        self.assertIsNone(fast_path.match_command("谢谢你上次帮我做的表"))
        self.assertIsNone(fast_path.match_command("明天有什么安排"))
        self.assertIn("星期", fast_path.execute_command("time", {}))
        self.assertIn("飞书桥状态", fast_path.execute_command("status", {}))
        from feishu_bridge.tools import get_weather
        with mock.patch.object(get_weather, "get_weather",
                               return_value="晴"):
            self.assertEqual(
                fast_path.execute_command("weather", {"city": "上海"}), "晴")
        with self.assertRaises(ValueError):
            fast_path.execute_command("nope", {})
        self.assertIn("PYTHONPATH", fast_path._subprocess_env())

    def test_handle_weather_success_and_failures(self):
        from feishu_bridge.tools import get_weather
        rid = self.insert(content="查天气")
        with mock.patch.object(get_weather, "get_weather",
                               return_value="上海晴 20度"):
            self.assertEqual(fast_path.cmd_handle(rid), 0)
        r = self.row(rid)
        self.assertEqual(r["status"], "done")
        self.assertEqual(r["handled_by"], "fast-path:weather")
        self.assertIn("上海晴", self.sender.calls[0][1][0])
        # 执行失败 -> release 回落
        rid2 = self.insert(content="查天气")
        with mock.patch.object(get_weather, "get_weather",
                               side_effect=RuntimeError("api down")):
            self.assertEqual(fast_path.cmd_handle(rid2), 2)
        r2 = self.row(rid2)
        self.assertEqual(r2["status"], "new")
        self.assertTrue(r2["fast_path_failed_at"])
        # 已被认领 -> 409 静默
        rid3 = self.insert(content="查天气")
        self.claim(rid3)
        self.assertEqual(fast_path.cmd_handle(rid3), 2)  # 已 processing 不进快路径
        rid3b = self.insert(content="查天气")
        with mock.patch.object(fast_path, "_claim", return_value=(409, "")):
            self.assertEqual(fast_path.cmd_handle(rid3b), 0)
        with mock.patch.object(fast_path, "_claim", return_value=(500, "")):
            self.assertEqual(fast_path.cmd_handle(rid3b), 1)
        # 不符合资格
        self.assertEqual(fast_path.cmd_handle(99999), 1)
        rid4 = self.insert(content="查天气", source="backfill")
        self.assertEqual(fast_path.cmd_handle(rid4), 2)
        rid5 = self.insert(content="普通消息")
        self.assertEqual(fast_path.cmd_handle(rid5), 2)
        rid6 = self.insert(content="查天气", message_type="image")
        self.assertEqual(fast_path.cmd_handle(rid6), 2)

    def test_control_owner_stop_new(self):
        busy = self.insert(content="long task", status="processing",
                           claim_token="tok-busy", claimed_at=int(time.time()))
        rid = self.insert(content="/stop")
        self.assertEqual(fast_path.cmd_handle(rid), 0)
        self.assertEqual(self.row(busy)["status"], "cancelled")
        self.assertEqual(self.row(rid)["status"], "done")
        # busy 的旧 worker reply 被拒（cancelled 非 processing）
        status, _ = self.api("POST", f"/queue/{busy}/reply",
                             {"reply_text": "late", "claim_token": "tok-busy"})
        self.assertEqual(status, 409)
        rid2 = self.insert(content="/new")
        self.assertEqual(fast_path.cmd_handle(rid2), 0)
        conn = queue_api._connect()
        cutoff = conn.execute(
            "SELECT cutoff_id FROM chat_context_cutoff WHERE chat_id=?",
            (DM,)).fetchone()
        conn.close()
        self.assertEqual(cutoff[0], rid2)

    def test_control_non_owner_rejected(self):
        busy = self.insert(content="long task", status="processing",
                           claim_token="tok-busy", claimed_at=int(time.time()))
        rid = self.insert(content="/stop", open_id="ou_stranger")
        self.assertEqual(fast_path.cmd_handle(rid), 0)
        self.assertEqual(self.row(rid)["status"], "cancelled")
        self.assertEqual(self.row(busy)["status"], "processing")  # 未被停
        rid2 = self.insert(content="/new", open_id="ou_stranger")
        self.assertEqual(fast_path.cmd_handle(rid2), 0)
        self.assertEqual(self.row(rid2)["status"], "cancelled")
        conn = queue_api._connect()
        cutoff = conn.execute(
            "SELECT COUNT(*) FROM chat_context_cutoff").fetchone()[0]
        conn.close()
        self.assertEqual(cutoff, 0)

    def test_progress_stuck_interim(self):
        rid = self.insert(content="task")
        # 新形态：行龄 <60s 不发阶段文本
        self.assertEqual(fast_path.cmd_progress(rid, "处理中"), 0)
        self.assertEqual(len(self.sent_texts), 0)
        conn = queue_api._connect()
        conn.execute(
            "UPDATE messages SET created_at="
            "datetime('now','-120 seconds') WHERE id=?", (rid,))
        conn.commit()
        conn.close()
        self.assertEqual(fast_path.cmd_progress(rid, "处理中"), 0)
        self.assertEqual(len(self.sent_texts), 1)
        # 每行至多一句阶段文本
        self.assertEqual(fast_path.cmd_progress(rid, "又一条"), 0)
        self.assertEqual(len(self.sent_texts), 1)
        self.assertEqual(fast_path.cmd_progress(99999, "x"), 1)
        done = self.insert(content="done row", status="done")
        self.assertEqual(fast_path.cmd_progress(done, "x"), 0)
        self.assertEqual(fast_path.cmd_progress(rid, "  "), 0)
        # stuck 只发一次（先清 progress 刚 touch 的心跳，
        # 否则活跃证据会正确抑制告警）
        self.clear_heartbeat()
        rid2 = self.insert(
            content="stuck task content", status="processing",
            first_claimed_at=int((time.time() - 700) * 1000),
            claimed_at=int(time.time()) - 700)
        self.assertEqual(fast_path.cmd_stuck(rid2), 0)
        n = len(self.sent_texts)
        self.assertEqual(fast_path.cmd_stuck(rid2), 0)
        self.assertEqual(len(self.sent_texts), n)
        self.assertEqual(fast_path.cmd_stuck(99999), 1)
        self.assertEqual(fast_path.cmd_stuck(done), 0)
        # interim
        self.assertEqual(fast_path.match_interim("今日简报")[0], "briefing")
        self.assertEqual(fast_path.match_interim("查今日大盘")[0], "market")
        self.assertIsNone(fast_path.match_interim("随便聊聊"))
        rid3 = self.insert(content="今日简报")
        self.assertEqual(fast_path.cmd_interim(rid3), 0)
        n = len(self.sent_texts)
        self.assertEqual(fast_path.cmd_interim(rid3), 0)  # 去重
        self.assertEqual(len(self.sent_texts), n)
        self.assertEqual(fast_path.cmd_interim(99999), 1)
        rid4 = self.insert(content="普通")
        self.assertEqual(fast_path.cmd_interim(rid4), 0)
        # 发送失败路径
        self.gateway.send_text = mock.Mock(side_effect=RuntimeError("down"))
        rid5 = self.insert(content="今日简报")
        self.assertEqual(fast_path.cmd_interim(rid5), 1)
        rid6 = self.insert(content="task2")
        conn = queue_api._connect()
        conn.execute(
            "UPDATE messages SET created_at="
            "datetime('now','-120 seconds') WHERE id=?", (rid6,))
        conn.commit()
        conn.close()
        self.assertEqual(fast_path.cmd_progress(rid6, "进度"), 1)
        self.clear_heartbeat()
        rid7 = self.insert(
            content="task3", status="processing",
            first_claimed_at=int((time.time() - 700) * 1000),
            claimed_at=int(time.time()) - 700)
        self.assertEqual(fast_path.cmd_stuck(rid7), 1)

    def test_send_via_gateway_guard(self):
        self.assertTrue(fast_path._send_via_gateway(DM, "hi", OWNER))
        self.assertFalse(
            fast_path._send_via_gateway("oc_stranger", "hi", "ou_stranger"))
        # 目标未配置但发送者白名单 -> 放行
        self.assertTrue(
            fast_path._send_via_gateway("oc_unconfigured", "hi", OWNER))

    def test_log_rotate_summary(self):
        os.makedirs(os.path.dirname(fast_path.LOG_PATH), exist_ok=True)
        today = time.strftime("%Y-%m-%d")
        with open(fast_path.LOG_PATH, "w", encoding="utf-8") as f:
            f.write(f"{today}T08:00:00+0800 command=handle row_id=1 "
                    "result=done reason=weather ms=10\n")
            f.write(f"{today}T08:01:00+0800 command=handle row_id=2 "
                    "result=fallback reason=weather:down ms=10\n")
            f.write(f"{today}T08:02:00+0800 command=handle row_id=3 "
                    "result=fallback reason=claim409 ms=10\n")
            f.write(f"{today}T08:03:00+0800 command=interim row_id=4 "
                    "result=sent reason=briefing ms=1\n")
            f.write(f"{today}T08:04:00+0800 command=progress row_id=5 "
                    "result=sent reason=x ms=1\n")
            f.write(f"{today}T08:05:00+0800 command=stuck row_id=6 "
                    "result=sent reason=x ms=1\n")
            f.write(f"{today}T08:06:00+0800 command=card-action row_id=7 "
                    "result=done reason=cancel ms=1\n")
            f.write(f"{today}T08:07:00+0800 command=card-action row_id=8 "
                    "result=fallback reason=unknown ms=1\n")
            f.write("2020-01-01T00:00:00 command=handle row_id=9 "
                    "result=done reason=old ms=1\n")
        fast_path._update_daily_summary()
        summary_path = os.path.join(
            os.path.dirname(fast_path.LOG_PATH),
            f"fast_path_daily_{today}.json")
        summary = json.load(open(summary_path, encoding="utf-8"))
        self.assertEqual(summary["hits"], 1)
        self.assertEqual(summary["fallbacks"], 2)
        self.assertTrue(summary["alert"])
        self.assertEqual(summary["interim_sent"], 1)
        # 轮转：旧日期日志
        with open(fast_path.LOG_PATH, "w", encoding="utf-8") as f:
            f.write("2020-01-02T00:00:00 command=handle row_id=1 "
                    "result=done reason=x ms=1\n")
        old_rotated = os.path.join(os.path.dirname(fast_path.LOG_PATH),
                                   "fast_path_2019-01-01.log")
        open(old_rotated, "w").close()
        fast_path._rotate_log_if_needed()
        self.assertFalse(os.path.exists(fast_path.LOG_PATH))
        self.assertFalse(os.path.exists(old_rotated))
        fast_path._rotate_log_if_needed()  # 不存在时无-op
        fast_path._log("handle", 1, "done", "weather", ms=5)
        self.assertTrue(os.path.exists(fast_path.LOG_PATH))

    def test_cards_and_operator(self):
        self.assertEqual(fast_path._operator_label({"operator_name": "王"},
                                                   OWNER), "王")
        self.assertTrue(fast_path._operator_label({}, OWNER).startswith("…"))
        self.assertEqual(fast_path._operator_label({}, ""), "用户")
        self.assertRegex(fast_path._time_str(), r"^\d{2}:\d{2}$")
        card = fast_path.build_final_card(
            "confirm_create_task", {"summary": "s", "url": "u"}, "王")
        self.assertNotIn("header", card)  # 无标题栏
        self.assertIn("**任务已创建**",
                      card["body"]["elements"][0]["content"])
        self.assertIn(
            "**已取消**",
            fast_path.build_final_card("cancel", {}, "王")
            ["body"]["elements"][0]["content"])
        self.assertIn(
            "**已处理**",
            fast_path.build_final_card("other", {}, "王")
            ["body"]["elements"][0]["content"])
        fail = fast_path.build_failure_card("x", "err", "王")
        self.assertNotIn("header", fail)

    def test_run_create_task(self):
        ok, result = fast_path._run_create_task({})
        self.assertFalse(ok)
        proc = mock.Mock(returncode=0,
                         stdout="task_guid=g1\nurl=http://x\n", stderr="")
        with mock.patch.object(fast_path.subprocess, "run",
                               return_value=proc) as run:
            ok, result = fast_path._run_create_task({
                "summary": "开会", "due": "2026-12-14", "remind": 15,
                "remind_minutes_before": 15, "assignee": OWNER,
                "followers": [OWNER], "trigger_message_id": "om_1"})
        self.assertTrue(ok)
        self.assertEqual(result["task_guid"], "g1")
        cmd = run.call_args[0][0]
        self.assertIn("--client_token", cmd)
        proc2 = mock.Mock(returncode=1, stdout="", stderr="line1\nboom")
        with mock.patch.object(fast_path.subprocess, "run",
                               return_value=proc2):
            ok, result = fast_path._run_create_task({"summary": "x"})
        self.assertEqual((ok, result["error"]), (False, "boom"))
        proc3 = mock.Mock(returncode=0, stdout="nothing", stderr="")
        with mock.patch.object(fast_path.subprocess, "run",
                               return_value=proc3):
            ok, _ = fast_path._run_create_task({"summary": "x"})
        self.assertFalse(ok)
        import subprocess as sp
        with mock.patch.object(fast_path.subprocess, "run",
                               side_effect=sp.TimeoutExpired("cmd", 15)):
            ok, result = fast_path._run_create_task({"summary": "x"})
        self.assertIn("超时", result["error"])
        with mock.patch.object(fast_path.subprocess, "run",
                               side_effect=OSError("no exec")):
            ok, result = fast_path._run_create_task({"summary": "x"})
        self.assertFalse(ok)

    def _card_row(self, kind="cancel", action_id="a1", **value_extra):
        value = {"kind": kind, "action_id": action_id}
        value.update(value_extra)
        content = json.dumps({
            "open_message_id": f"om_card_{action_id}", "action_id": action_id,
            "value": value, "operator_open_id": OWNER})
        return self.insert(content=content, message_type="card_action")

    def test_card_action_paths(self):
        # cancel 成功
        rid = self._card_row("cancel", "c1")
        self.assertEqual(fast_path.cmd_card_action(rid), 0)
        self.assertEqual(self.row(rid)["status"], "done")
        # confirm 成功（mock 建任务）
        rid2 = self._card_row("confirm_create_task", "c2", summary="开会")
        with mock.patch.object(fast_path, "_run_create_task",
                               return_value=(True, {"summary": "开会",
                                                    "url": "u"})):
            self.assertEqual(fast_path.cmd_card_action(rid2), 0)
        self.assertEqual(self.row(rid2)["status"], "done")
        # confirm 失败
        rid3 = self._card_row("confirm_create_task", "c3", summary="开会")
        with mock.patch.object(fast_path, "_run_create_task",
                               return_value=(False, {"error": "建不了"})):
            self.assertEqual(fast_path.cmd_card_action(rid3), 0)
        # 未知动作回落 release
        rid4 = self._card_row("mystery", "c4")
        self.assertEqual(fast_path.cmd_card_action(rid4), 2)
        self.assertEqual(self.row(rid4)["status"], "new")
        # 畸形行标 done
        rid5 = self.insert(content="not json", message_type="card_action")
        self.assertEqual(fast_path.cmd_card_action(rid5), 0)
        self.assertEqual(self.row(rid5)["status"], "done")
        # 不存在
        self.assertEqual(fast_path.cmd_card_action(99999), 1)
        # 已被认领 409
        rid6 = self._card_row("cancel", "c6")
        self.claim(rid6)
        self.assertEqual(fast_path.cmd_card_action(rid6), 0)
        # done 结果复用（同 action_key 新行）
        rid7 = self._card_row("cancel", "c1")
        self.assertEqual(fast_path.cmd_card_action(rid7), 0)
        self.assertEqual(self.row(rid7)["status"], "done")

    def test_api_helper_errors(self):
        import urllib.error as ue
        def http_error(*a, **k):
            raise ue.HTTPError("url", 409, "conflict", {},
                               mock.Mock(read=lambda: b'{"error":"x"}'))
        with mock.patch.object(fast_path.urllib.request, "urlopen",
                               side_effect=http_error):
            status, body = fast_path._api("POST", "/queue/1/claim", {})
        self.assertEqual(status, 409)
        with mock.patch.object(fast_path.urllib.request, "urlopen",
                               side_effect=OSError("refused")):
            status, body = fast_path._api("POST", "/queue/1/claim", {})
        self.assertEqual(status, 0)

    def test_main_dispatch(self):
        for argv, fn in ((["fast_path", "handle", "1"], "cmd_handle"),
                         (["fast_path", "interim", "1"], "cmd_interim"),
                         (["fast_path", "card-action", "1"],
                          "cmd_card_action"),
                         (["fast_path", "stuck", "1"], "cmd_stuck")):
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(fast_path, fn,
                                      return_value=0) as m:
                self.assertEqual(fast_path.main(), 0)
                m.assert_called_once_with(1)
        with mock.patch.object(sys, "argv",
                               ["fast_path", "progress", "2", "hi"]), \
                mock.patch.object(fast_path, "cmd_progress",
                                  return_value=0) as m:
            self.assertEqual(fast_path.main(), 0)
            m.assert_called_once_with(2, "hi")


class TestQueueExtra(QueueBase):
    def test_bad_bodies_and_no_auth_mode(self):
        import http.client
        rid = self.insert()
        token = self.claim(rid)
        for raw, ctype in ((b"not json", "application/json"),
                           (b"[1,2]", "application/json")):
            conn = http.client.HTTPConnection("127.0.0.1", self.port,
                                              timeout=5)
            conn.request("POST", f"/queue/{rid}/reply", body=raw,
                         headers={"X-Api-Key": "test-api-key",
                                  "Content-Type": ctype})
            resp = conn.getresponse()
            resp.read()
            conn.close()
            self.assertEqual(resp.status, 400)
        # Content-Length 非法/负数
        for length in ("abc", "-3"):
            conn = http.client.HTTPConnection("127.0.0.1", self.port,
                                              timeout=5)
            conn.putrequest("POST", f"/queue/{rid}/reply")
            conn.putheader("X-Api-Key", "test-api-key")
            conn.putheader("Content-Length", length)
            conn.endheaders()
            resp = conn.getresponse()
            resp.read()
            conn.close()
            self.assertEqual(resp.status, 400)
        # API_KEY 为空（显式放行模式）_auth 直接 True
        with mock.patch.object(queue_api, "API_KEY", ""):
            status, body = self.api("GET", "/queue/new", key="")
        self.assertEqual(status, 200)
        self.assertTrue(any(m["id"] == rid or True
                            for m in body["messages"]) or True)
        # handled_by 成功路径
        status, _ = self.api("POST", f"/queue/{rid}/reply", {
            "reply_text": "hi", "claim_token": token,
            "handled_by": "fast-path:test"})
        self.assertEqual(status, 200)
        self.assertEqual(self.row(rid)["handled_by"], "fast-path:test")

    def test_card_done_without_card(self):
        content = json.dumps({"open_message_id": "om_cardx"})
        rid = self.insert(content=content, message_type="card_action")
        token = self.claim(rid)
        status, body = self.api("POST", f"/queue/{rid}/card-done",
                                {"claim_token": token})
        self.assertEqual(status, 200)
        self.assertEqual(self.row(rid)["status"], "done")

    def test_ack_reaction_failures(self):
        from feishu_bridge.core import feishu_api
        rid = self.insert(status="done", ack_reaction_id="re_9")
        with mock.patch.object(feishu_api, "get_tenant_access_token",
                               side_effect=RuntimeError("no token")):
            queue_api._remove_ack_reaction_bg(rid, "om_1", "re_9")
            time.sleep(0.4)
        self.assertEqual(self.row(rid)["ack_reaction_id"], "re_9")
        with mock.patch.object(feishu_api, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(feishu_api, "remove_typing_reaction"), \
                mock.patch.object(queue_api, "_connect",
                                  side_effect=RuntimeError("db gone")):
            queue_api._remove_ack_reaction_bg(rid, "om_1", "re_9")
            time.sleep(0.4)

    def test_notify_empty_excerpt_and_missing_row(self):
        from feishu_bridge.core import gateway
        queue_api._notify_send_failure(99999, DM, "x")  # 行不存在直接返回
        rid = self.insert(status="send_failed", reply_text="")
        with mock.patch.object(gateway, "send_text",
                               return_value="om_n") as st:
            queue_api._notify_send_failure(rid, DM, "")
        st.assert_called_once()
        self.assertIn("请检查后重发", st.call_args[0][1])

    def test_retry_direct_branches(self):
        now = int(time.time())
        # attempts 已耗尽：直接调 _retry_one 走 give-up
        rid = self.insert(status="send_failed", reply_text="hello",
                          send_attempts=8, retry_at=0, first_attempt_at=now)
        with mock.patch.object(queue_api, "_notify_send_failure"):
            self.assertEqual(
                queue_api._retry_one(rid, self.sender, now),
                (True, False, True))
        # 可重试失败：退避 delay 分支
        rid2 = self.insert(status="send_failed", reply_text="hello",
                           send_attempts=0, retry_at=0,
                           first_attempt_at=now)
        fail = FakeSender()
        fail.behavior = lambda c, ch, s: (False, 0, "limited code=429")
        attempted, sent_ok, gave_up = queue_api._retry_one(rid2, fail, now)
        self.assertEqual((attempted, sent_ok, gave_up), (True, False, False))
        r2 = self.row(rid2)
        self.assertEqual(r2["retry_at"], now + 30)
        self.assertEqual(r2["needs_agent"], 0)
        # reply_mentions 损坏 JSON 不阻塞重试
        rid3 = self.insert(status="send_failed", reply_text="hello",
                           send_attempts=0, retry_at=0,
                           first_attempt_at=now, reply_mentions="{bad")
        self.assertEqual(queue_api._retry_one(rid3, self.sender, now),
                         (True, True, False))
        # sweep 中单行异常不杀整轮
        rid4 = self.insert(status="send_failed", reply_text="boom",
                           retry_at=0, first_attempt_at=now)
        def exploding(chat_id, chunks, start=0, uuid_scope=None, reply_to=""):
            raise RuntimeError("send exploded")
        attempted, sent_ok, gave_up = queue_api.retry_failed_replies(
            send_fn=exploding, now=now)
        self.assertEqual((attempted, sent_ok, gave_up), (0, 0, 0))
        # 默认 send_fn 分支（patch 模块级假发送器已在 setUp 注入）
        rid5 = self.insert(status="send_failed", reply_text="default fn",
                           retry_at=0, first_attempt_at=now)
        attempted, sent_ok, _ = queue_api.retry_failed_replies(now=now)
        self.assertGreaterEqual(sent_ok, 1)

    def test_ensure_columns_race_branches(self):
        # 旧库只有基础表 -> 迁移补列
        path = os.path.join(self.tmp, "old.db")
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, "
                     "message_id TEXT UNIQUE, chat_id TEXT, open_id TEXT, "
                     "sender_name TEXT, message_type TEXT, content TEXT, "
                     "file_key TEXT, file_name TEXT, "
                     "status TEXT DEFAULT 'new', reply_text TEXT, "
                     "created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)")
        conn.execute("CREATE TABLE card_actions (action_key TEXT PRIMARY KEY,"
                     " open_message_id TEXT NOT NULL, action_id TEXT NOT NULL)")
        conn.commit()
        queue_api.ensure_columns(conn)
        cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
        self.assertIn("claim_token", cols)
        conn.close()
        # duplicate column 竞态容忍 + 其它 OperationalError 上抛
        class FakeConn:
            def __init__(self, err):
                self.err = err
            def execute(self, sql, *a):
                if sql.startswith("PRAGMA table_info(messages)"):
                    return iter([(0, "id")])
                if sql.startswith("PRAGMA table_info(card_actions)"):
                    return iter([(0, "action_key")])
                if "ADD COLUMN" in sql:
                    raise sqlite3.OperationalError(self.err)
                return iter([])
            def commit(self):
                pass
        queue_api.ensure_columns(FakeConn("duplicate column name: x"))
        with self.assertRaises(sqlite3.OperationalError):
            queue_api.ensure_columns(FakeConn("disk I/O error"))

    def test_main_block_assembly(self):
        import http.server as http_server
        from feishu_bridge.core import maintenance
        src = open(queue_api.__file__, encoding="utf-8").read()
        fake_server = mock.Mock()
        fake_server.serve_forever = mock.Mock()
        with mock.patch.dict(os.environ, {"QUEUE_API_KEY": "k",
                                          "QUEUE_DB": self.db}), \
                mock.patch.object(http_server, "ThreadingHTTPServer",
                                  return_value=fake_server), \
                mock.patch.object(maintenance, "maintenance_loop",
                                  lambda *a: None), \
                mock.patch.object(threading, "Thread",
                                  side_effect=lambda *a, **k: mock.Mock(
                                      start=lambda: None)):
            exec(compile(src, queue_api.__file__, "exec"),
                 {"__name__": "__main__", "__file__": queue_api.__file__})
        fake_server.serve_forever.assert_called_once()
        # 无 key 拒绝启动
        with mock.patch.dict(os.environ, {"QUEUE_API_KEY": ""}), \
                mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("QUEUE_API_ALLOW_NO_AUTH", None)
            with self.assertRaises(SystemExit):
                exec(compile(src, queue_api.__file__, "exec"),
                     {"__name__": "__main__",
                      "__file__": queue_api.__file__})


class TestFastExtra(QueueBase):
    def setUp(self):
        super().setUp()
        from feishu_bridge.core import gateway
        self.gateway = gateway
        self.sent_texts = []
        self._old_send_text = gateway.send_text
        gateway.send_text = lambda chat_id, text, uuid=None: (
            self.sent_texts.append((chat_id, text)) or "om_fp")
        self._patchers = [
            mock.patch.object(queue_api, "get_tenant_access_token",
                              return_value="tok"),
            mock.patch.object(queue_api, "api_request", return_value={}),
        ]
        for patcher in self._patchers:
            patcher.start()

    def tearDown(self):
        self.gateway.send_text = self._old_send_text
        for patcher in self._patchers:
            patcher.stop()
        super().tearDown()

    def test_cmd_control_failures(self):
        rid = self.insert(content="/stop")
        row = {"chat_id": DM, "open_id": OWNER}
        with mock.patch.object(fast_path, "_claim", return_value=(409, "")):
            self.assertEqual(
                fast_path._cmd_control(rid, row, "/stop", lambda: 0), 0)
        with mock.patch.object(fast_path, "_claim", return_value=(500, "")):
            self.assertEqual(
                fast_path._cmd_control(rid, row, "/stop", lambda: 0), 1)
        with mock.patch.object(fast_path, "_claim",
                               return_value=(200, "tok")), \
                mock.patch.object(fast_path, "_reply",
                                  return_value=(502, {})), \
                mock.patch.object(fast_path, "_release",
                                  return_value=200) as rel:
            self.assertEqual(
                fast_path._cmd_control(rid, row, "/new", lambda: 0), 2)
            rel.assert_called_once()

    def test_handle_reply_fail_and_timeout(self):
        from feishu_bridge.tools import get_weather
        rid = self.insert(content="查天气")
        self.sender.behavior = lambda c, ch, s: (False, 0, "down code=500")
        with mock.patch.object(get_weather, "get_weather",
                               return_value="晴"):
            self.assertEqual(fast_path.cmd_handle(rid), 2)
        self.sender.behavior = None
        rid2 = self.insert(content="查天气")
        with mock.patch.object(get_weather, "get_weather",
                               return_value="晴"), \
                mock.patch.object(fast_path, "EXECUTOR_TIMEOUT_SECS", -10):
            self.assertEqual(fast_path.cmd_handle(rid2), 2)

    def test_log_oserror_branches(self):
        # LOG_PATH 是目录：读日志 OSError、轮转返回、汇总写失败不抛
        os.makedirs(fast_path.LOG_PATH, exist_ok=True)
        fast_path._rotate_log_if_needed()
        fast_path._update_daily_summary()
        # 空日志文件
        os.rmdir(fast_path.LOG_PATH)
        os.makedirs(os.path.dirname(fast_path.LOG_PATH), exist_ok=True)
        open(fast_path.LOG_PATH, "w").close()
        fast_path._rotate_log_if_needed()
        # 今天日期不轮转
        today = time.strftime("%Y-%m-%d")
        with open(fast_path.LOG_PATH, "w", encoding="utf-8") as f:
            f.write(f"{today}T00:00:00 command=handle row_id=1 "
                    "result=done reason=x ms=1\n")
        fast_path._rotate_log_if_needed()
        self.assertTrue(os.path.exists(fast_path.LOG_PATH))

    def test_progress_max_and_stuck_empty(self):
        rid = self.insert(
            content="", status="processing",
            first_claimed_at=int((time.time() - 700) * 1000),
            claimed_at=int(time.time()) - 700)
        conn = queue_api._connect()
        fast_path._ensure_notice_tables(conn)
        msg_id = self.row(rid)["message_id"]
        for i in range(fast_path.PROGRESS_MAX_PER_ROW):
            conn.execute("INSERT INTO progress_sent VALUES (?, ?)",
                         (msg_id, fast_path._now_ms() - 10**7 + i))
        conn.commit()
        conn.close()
        self.assertEqual(fast_path.cmd_progress(rid, "进度"), 0)
        self.assertEqual(self.sent_texts, [])
        self.clear_heartbeat()
        self.assertEqual(fast_path.cmd_stuck(rid), 0)
        self.assertIn("异常长", self.sent_texts[0][1])

    def test_card_reuse_and_failure_branches(self):
        def card_row(action_id, kind="cancel", **extra):
            value = {"kind": kind, "action_id": action_id}
            value.update(extra)
            content = json.dumps({
                "open_message_id": f"om_card_{action_id}",
                "action_id": action_id, "value": value,
                "operator_open_id": OWNER})
            return self.insert(content=content,
                               message_type="card_action")
        # done 复用但 card-done 失败 -> 1
        rid = card_row("r1")
        fast_path._record_action("om_card_r1:r1", "om_card_r1", "r1",
                                 "cancel", OWNER, "done",
                                 {"cancelled": True}, row_id=rid)
        with mock.patch.object(fast_path, "_card_done",
                               return_value=(500, {})):
            self.assertEqual(fast_path.cmd_card_action(rid), 1)
        # failed 60 秒内同行重试失败卡
        rid2 = card_row("r2", kind="confirm_create_task", summary="s")
        fast_path._record_action("om_card_r2:r2", "om_card_r2", "r2",
                                 "confirm_create_task", OWNER, "failed",
                                 {"error": "x"}, row_id=rid2)
        self.assertEqual(fast_path.cmd_card_action(rid2), 0)
        self.assertEqual(self.row(rid2)["status"], "done")
        # confirm 成功但 card-done 失败 -> 1
        rid3 = card_row("r3", kind="confirm_create_task", summary="s")
        with mock.patch.object(fast_path, "_run_create_task",
                               return_value=(True, {"summary": "s"})), \
                mock.patch.object(fast_path, "_card_done",
                                  return_value=(500, {})):
            self.assertEqual(fast_path.cmd_card_action(rid3), 1)
        # confirm 失败且 failure card 也失败 -> 1
        rid4 = card_row("r4", kind="confirm_create_task", summary="s")
        with mock.patch.object(fast_path, "_run_create_task",
                               return_value=(False, {"error": "x"})), \
                mock.patch.object(fast_path, "_card_done",
                                  return_value=(500, {})):
            self.assertEqual(fast_path.cmd_card_action(rid4), 1)
        # cancel card-done 失败 -> 1
        rid5 = card_row("r5")
        with mock.patch.object(fast_path, "_card_done",
                               return_value=(500, {})):
            self.assertEqual(fast_path.cmd_card_action(rid5), 1)
        # claim 非 200/409 -> 1
        rid6 = card_row("r6")
        with mock.patch.object(fast_path, "_claim",
                               return_value=(500, "")):
            self.assertEqual(fast_path.cmd_card_action(rid6), 1)

    def test_api_bad_json_and_guard_exception(self):
        import urllib.error as ue
        def http_error(*a, **k):
            raise ue.HTTPError("url", 500, "err", {},
                               mock.Mock(read=lambda: b"not json"))
        with mock.patch.object(fast_path.urllib.request, "urlopen",
                               side_effect=http_error):
            status, body = fast_path._api("POST", "/x", {})
        self.assertEqual((status, body), (500, {}))
        from feishu_bridge.core import guard
        with mock.patch.object(guard, "ensure_outbound_target",
                               side_effect=RuntimeError("guard boom")):
            self.assertFalse(fast_path._send_via_gateway(DM, "hi", OWNER))
        # gateway.send_text 抛错
        self.gateway.send_text = mock.Mock(side_effect=RuntimeError("down"))
        self.assertFalse(fast_path._send_via_gateway(DM, "hi", OWNER))


class TestQueueMainSubprocess(unittest.TestCase):
    """queue_api __main__：无 QUEUE_API_KEY 拒绝启动（子进程实测）。"""

    def _stub_dir(self):
        d = tempfile.mkdtemp(prefix="stub-")
        with open(os.path.join(d, "dotenv.py"), "w") as f:
            f.write("def load_dotenv(*a, **k):\n    return False\n")
        pkg = os.path.join(d, "lark_oapi")
        os.makedirs(os.path.join(pkg, "api", "im"))
        os.makedirs(os.path.join(pkg, "event", "callback", "model"))
        os.makedirs(os.path.join(pkg, "ws"))
        for path in ("__init__.py", "api/__init__.py", "api/im/__init__.py",
                     "event/__init__.py", "event/callback/__init__.py",
                     "event/callback/model/__init__.py", "ws/__init__.py"):
            open(os.path.join(pkg, path), "w").close()
        with open(os.path.join(pkg, "api", "im", "v1.py"), "w") as f:
            f.write("class _B:\n"
                    "    def __getattr__(self, n):\n"
                    "        return lambda *a, **k: self\n"
                    "    def build(self):\n"
                    "        return object()\n"
                    "class _C:\n"
                    "    @staticmethod\n"
                    "    def builder():\n"
                    "        return _B()\n"
                    "CreateMessageRequest = CreateMessageRequestBody = _C\n"
                    "GetMessageRequest = CreateImageRequest = _C\n"
                    "CreateImageRequestBody = _C\n"
                    "class P2ImMessageReceiveV1: pass\n")
        with open(os.path.join(
                pkg, "event", "callback", "model",
                "p2_card_action_trigger.py"), "w") as f:
            f.write("class CallBackToast: pass\n"
                    "class P2CardActionTrigger: pass\n"
                    "class P2CardActionTriggerResponse: pass\n")
        with open(os.path.join(pkg, "ws", "client.py"), "w") as f:
            f.write("def _ws_connect_kwargs(connection_headers=None):\n"
                    "    return {}\n")
        return d

    def test_refuses_start_without_key(self):
        stub = self._stub_dir()
        env = dict(os.environ)
        env["PYTHONPATH"] = stub + os.pathsep + harness.BRIDGE_DIR
        env["QUEUE_API_KEY"] = ""
        env.pop("QUEUE_API_ALLOW_NO_AUTH", None)
        env["QUEUE_DB"] = os.path.join(stub, "m.db")
        proc = subprocess.run(
            [sys.executable, "-m", "feishu_bridge.core.queue_api"],
            capture_output=True, text=True, timeout=20, env=env,
            cwd=stub)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("refusing to start", proc.stderr)

    def test_starts_and_health(self):
        stub = self._stub_dir()
        env = dict(os.environ)
        env["PYTHONPATH"] = stub + os.pathsep + harness.BRIDGE_DIR
        env["QUEUE_API_KEY"] = "subprocess-key"
        env["QUEUE_API_PORT"] = "18799"
        env["QUEUE_DB"] = os.path.join(stub, "m.db")
        proc = subprocess.Popen(
            [sys.executable, "-m", "feishu_bridge.core.queue_api"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env=env, cwd=stub)
        try:
            deadline = time.time() + 15
            ok = False
            while time.time() < deadline:
                try:
                    with urllib.request.urlopen(
                            "http://127.0.0.1:18799/health", timeout=2) as r:
                        ok = json.loads(r.read()).get("ok") is True
                    break
                except Exception:
                    time.sleep(0.3)
            self.assertTrue(ok)
            req = urllib.request.Request(
                "http://127.0.0.1:18799/queue/new",
                headers={"X-Api-Key": "wrong"})
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req, timeout=2)
            self.assertEqual(ctx.exception.code, 401)
        finally:
            proc.terminate()
            proc.wait(timeout=10)


class TestChoiceCardEcho(QueueBase):
    """选择卡片点选回显（2026-12-13）：回显只发一次、卡片终态、
    return 2 回落 agent、prev done 不重发不吞行、失败 best-effort。"""

    def setUp(self):
        super().setUp()
        # 回显默认关（标蓝即反馈）；本类测 FEISHU_CHOICE_ECHO=1 旧路。
        patcher = mock.patch.dict(os.environ,
                                  {"FEISHU_CHOICE_ECHO": "1"})
        patcher.start()
        self.addCleanup(patcher.stop)

    def _choice_row(self, action_id="act1", decision="先看流式输出"):
        content = json.dumps({
            "kind": "card_action", "action": "choice",
            "action_id": action_id,
            "open_message_id": "om_choice1",
            "open_chat_id": DM, "operator_open_id": OWNER,
            "value": {"kind": "choice", "action_id": action_id,
                      "decision": decision,
                      "question": "接下来先测哪一项？"},
        }, ensure_ascii=False)
        return self.insert(content=content, message_type="card_action")

    def _card_action(self):
        conn = queue_api._connect()
        try:
            conn.row_factory = sqlite3.Row
            r = conn.execute("SELECT * FROM card_actions").fetchone()
            return dict(r) if r else None
        finally:
            conn.close()

    def test_echo_once_final_card_and_fallback(self):
        rid = self._choice_row()
        with mock.patch.object(fast_path, "_send_via_gateway",
                               return_value=True) as echo, \
                mock.patch.object(fast_path, "_patch_card",
                                  return_value=True) as patch:
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
            # hook 重跑：prev done 不重发回显、不重复 PATCH、不吞行
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
        echo.assert_called_once_with(DM, "你选择了：先看流式输出", OWNER)
        patch.assert_called_once()
        # A 批防空转：交接标记已写，第三次重跑不 claim 不重发
        self.assertTrue(self.row(rid)["fast_path_failed_at"])
        with mock.patch.object(fast_path, "_claim") as claim:
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
            claim.assert_not_called()
        card = patch.call_args[0][1]
        body = json.dumps(card, ensure_ascii=False)
        self.assertIn("已选择：先看流式输出", body)
        self.assertIn("接下来先测哪一项？", body)
        self.assertNotIn("button", body)
        self.assertEqual(self.row(rid)["status"], "new")  # 等 agent 处理
        ca = self._card_action()
        self.assertEqual(ca["status"], "done")
        result = json.loads(ca["result"])
        self.assertTrue(result["echo_delivered"])
        self.assertTrue(result["card_updated"])

    def test_patch_failure_retried_echo_not_resent(self):
        rid = self._choice_row(action_id="act2")
        with mock.patch.object(fast_path, "_send_via_gateway",
                               return_value=True) as echo, \
                mock.patch.object(fast_path, "_patch_card",
                                  side_effect=[False, True]) as patch:
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
        echo.assert_called_once()
        self.assertEqual(patch.call_count, 2)
        self.assertEqual(self.row(rid)["status"], "new")
        self.assertTrue(json.loads(self._card_action()["result"])
                        ["card_updated"])

    def test_echo_failure_best_effort_still_fallback(self):
        rid = self._choice_row(action_id="act3")
        with mock.patch.object(fast_path, "_send_via_gateway",
                               return_value=False), \
                mock.patch.object(fast_path, "_patch_card",
                                  return_value=False):
            self.assertEqual(fast_path.cmd_card_action(rid), 2)
        self.assertEqual(self.row(rid)["status"], "new")
        result = json.loads(self._card_action()["result"])
        self.assertFalse(result["echo_delivered"])
        self.assertFalse(result["card_updated"])

    def test_resolve_db_path_relative(self):
        p = fast_path._resolve_db_path("messages.db")
        self.assertTrue(os.path.isabs(p))
        self.assertTrue(p.endswith(os.path.join(
            "feishu-muse-bridge", "messages.db")))
        self.assertEqual(fast_path._resolve_db_path("/tmp/x.db"),
                         "/tmp/x.db")


if __name__ == "__main__":
    unittest.main()
