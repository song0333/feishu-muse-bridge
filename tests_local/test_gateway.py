"""gateway.py 离线单元测试：假 SDK（harness）+ 临时 SQLite，零网络。"""
import json
import os
import queue
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock

import harness
from harness import BOT, DM, OWNER

from feishu_bridge.core import gateway
from feishu_bridge.core import feishu_api as fapi

NOW_MS = lambda: int(time.time() * 1000)  # noqa: E731


def mention(oid):
    return types.SimpleNamespace(id=types.SimpleNamespace(open_id=oid))


def resp(code=0, msg="ok", **data):
    return types.SimpleNamespace(
        code=code, msg=msg, success=lambda: code == 0,
        data=types.SimpleNamespace(**data) if data is not None else None)


def msg_item(mid="om_b1", ct=None, text="hi", sender_type="user",
             open_id=OWNER, msg_type="text", mentions=None, deleted=False,
             parent_id=None, content=None):
    if ct is None:
        ct = NOW_MS() - 60_000
    if content is None:
        content = json.dumps({"text": text})
    return {"message_id": mid, "create_time": ct, "msg_type": msg_type,
            "body": {"content": content}, "deleted": deleted,
            "mentions": mentions or [], "parent_id": parent_id,
            "sender": {"sender_type": sender_type, "id": {"open_id": open_id}}}


class FakeStop:
    """可编程 stop_event：wait() 时执行回调（推进状态/置位）。"""

    def __init__(self, on_wait=None):
        self._set = False
        self.on_wait = on_wait
        self.waits = 0

    def is_set(self):
        return self._set

    def set(self):
        self._set = True

    def wait(self, timeout=None):
        self.waits += 1
        if self.on_wait:
            self.on_wait(self)
        return self._set


class GatewayBase(unittest.TestCase):
    def setUp(self):
        harness.reset_lark()
        self.tmp = tempfile.mkdtemp(prefix="gw-test-")
        self.db_path = os.path.join(self.tmp, "messages.db")
        self.conn = gateway.init_db(self.db_path)
        self._orig = {
            "DB": gateway.DB, "WSS_STATUS": gateway.WSS_STATUS,
            "BOT_OPEN_ID_ENV": gateway.BOT_OPEN_ID_ENV,
            "__file__": gateway.__file__,
            "db_path": gateway.CONFIG.db_path,
            "download_dir": gateway.CONFIG.download_dir,
            "dm_chat_id": gateway.CONFIG.dm_chat_id,
            "allowed": gateway.CONFIG.allowed_open_ids,
            "app_id": gateway.CONFIG.app_id,
            "app_secret": gateway.CONFIG.app_secret,
            "coalesce_db": gateway.FORWARD_COALESCE._db,
            "window_s": gateway.FORWARD_COALESCE.window_s,
            "idle": gateway._CHAT_WORKER_IDLE_TIMEOUT,
        }
        gateway.DB = self.conn
        gateway.CONFIG.db_path = self.db_path
        gateway.CONFIG.download_dir = os.path.join(self.tmp, "downloads")
        gateway.CONFIG.dm_chat_id = DM
        gateway.CONFIG.allowed_open_ids = {OWNER}
        gateway.CONFIG.app_id = "cli_fake"
        gateway.CONFIG.app_secret = "fake-secret"
        gateway.WSS_STATUS = gateway.WssStatus(
            os.path.join(self.tmp, "wss_status.json"))
        gateway.FORWARD_COALESCE.reset()
        gateway.FORWARD_COALESCE._db = self.conn
        gateway.FORWARD_COALESCE.window_s = 60.0  # 定时器不自动 flush
        self._reset_shunt()
        self.real_ack = gateway._add_ack_reaction_bg
        self.ack = mock.Mock()
        p = mock.patch.object(gateway, "_add_ack_reaction_bg", self.ack)
        p.start()
        self.addCleanup(p.stop)

    def _reset_shunt(self):
        s = gateway.SHUNT
        s.bot_open_id = None
        s.degraded = False
        s.degraded_since_ms = 0
        s._degrade_notice_sent = False
        s._recover_notice_sent = False

    def tearDown(self):
        gateway.FORWARD_COALESCE.reset()
        gateway.FORWARD_COALESCE._db = self._orig["coalesce_db"]
        gateway.FORWARD_COALESCE.window_s = self._orig["window_s"]
        gateway.DB = self._orig["DB"]
        gateway.WSS_STATUS = self._orig["WSS_STATUS"]
        gateway.BOT_OPEN_ID_ENV = self._orig["BOT_OPEN_ID_ENV"]
        gateway.__file__ = self._orig["__file__"]
        gateway._CHAT_WORKER_IDLE_TIMEOUT = self._orig["idle"]
        c = gateway.CONFIG
        c.db_path = self._orig["db_path"]
        c.download_dir = self._orig["download_dir"]
        c.dm_chat_id = self._orig["dm_chat_id"]
        c.allowed_open_ids = self._orig["allowed"]
        c.app_id = self._orig["app_id"]
        c.app_secret = self._orig["app_secret"]
        self._reset_shunt()
        harness.reset_lark()
        try:
            self.conn.close()
        except Exception:
            pass

    def rows(self, sql="SELECT message_id, chat_id, content, status, source "
                       "FROM messages ORDER BY id"):
        return self.conn.execute(sql).fetchall()

    def insert(self, mid, chat=DM, content="x", status="new",
               created_at=None, create_ms=0):
        if created_at is None:
            self.conn.execute(
                "INSERT INTO messages (message_id,chat_id,open_id,message_type,"
                "content,status,create_time_ms) VALUES (?,?,?,?,?,?,?)",
                (mid, chat, OWNER, "text", content, status, create_ms))
        else:
            self.conn.execute(
                "INSERT INTO messages (message_id,chat_id,open_id,message_type,"
                "content,status,create_time_ms,created_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (mid, chat, OWNER, "text", content, status, create_ms,
                 created_at))
        self.conn.commit()

    def fake_gateway_file(self):
        """把 gateway.__file__ 指到 tmp 下同构路径，logs/lock 落 tmp。"""
        core = os.path.join(self.tmp, "feishu_bridge", "core")
        os.makedirs(core, exist_ok=True)
        gateway.__file__ = os.path.join(core, "gateway.py")
        return self.tmp


class TestConfigAndProxy(GatewayBase):
    def test_config_allowed_from_env(self):
        with mock.patch.dict(os.environ,
                             {"ALLOWED_OPEN_IDS": " ou_a , ou_b,,"}):
            self.assertEqual(gateway.Config().allowed_open_ids,
                             {"ou_a", "ou_b"})
        with mock.patch.dict(os.environ, {"ALLOWED_OPEN_IDS": ""}):
            self.assertEqual(gateway.Config().allowed_open_ids, set())

    def test_ws_kwargs_proxy(self):
        with mock.patch.dict(os.environ, {"HTTPS_PROXY": "http://p:1"}):
            self.assertEqual(gateway._ws_kwargs_with_proxy(),
                             {"proxy": "http://p:1"})
            self.assertEqual(
                gateway._ws_kwargs_with_proxy({"a": 1}), {"proxy": "http://p:1"})
        env = {k: v for k, v in os.environ.items()
               if k not in ("HTTPS_PROXY", "https_proxy")}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(gateway._ws_kwargs_with_proxy(), {})


class TestInitDb(GatewayBase):
    def test_fresh_schema_and_reopen(self):
        cols = [r[1] for r in self.conn.execute("PRAGMA table_info(messages)")]
        for c in ("create_time_ms", "send_error", "claim_token", "source",
                  "ack_reaction_id", "failure_notified"):
            self.assertIn(c, cols)
        tables = {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"messages", "backfill_watermarks",
                         "chat_context_cutoff", "forwarded_flushed",
                         "card_actions", "interim_sent",
                         "nonwhitelist_notice"} <= tables)
        idx = {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertIn("idx_messages_status_id", idx)
        conn2 = gateway.init_db(self.db_path)  # 幂等重开
        conn2.close()

    def test_migration_old_schema(self):
        path = os.path.join(self.tmp, "old.db")
        old = sqlite3.connect(path)
        old.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, "
                    "message_id TEXT UNIQUE, chat_id TEXT, open_id TEXT, "
                    "sender_name TEXT, message_type TEXT, content TEXT, "
                    "file_key TEXT, file_name TEXT, status TEXT DEFAULT 'new', "
                    "reply_text TEXT, created_at TIMESTAMP)")
        old.execute("CREATE TABLE card_actions (action_key TEXT PRIMARY KEY, "
                    "open_message_id TEXT, action_id TEXT)")
        old.execute("INSERT INTO messages (message_id,content) VALUES ('m','x')")
        old.commit()
        old.close()
        conn = gateway.init_db(path)
        cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
        self.assertIn("create_time_ms", cols)
        self.assertIn("claim_token", cols)
        ccols = [r[1] for r in conn.execute("PRAGMA table_info(card_actions)")]
        self.assertIn("last_row_id", ccols)
        self.assertEqual(conn.execute(
            "SELECT create_time_ms FROM messages").fetchone()[0], 0)
        conn.close()

    def _wrapped_init(self, alter_error=None):
        real = sqlite3.connect(self.db_path, check_same_thread=False)
        all_cols = [r[1] for r in real.execute("PRAGMA table_info(messages)")]

        class Wrap:
            def execute(self, sql, params=()):
                if "table_info(messages)" in sql:
                    return [(i, c) for i, c in enumerate(all_cols)
                            if c != "send_error"]
                if alter_error and "ADD COLUMN send_error" in sql:
                    raise alter_error
                return real.execute(sql, params)

            def commit(self):
                real.commit()

        with mock.patch.object(gateway.sqlite3, "connect",
                               return_value=Wrap()):
            return gateway.init_db(self.db_path)

    def test_migration_duplicate_column_tolerated(self):
        # cols 快照缺 send_error 但表里已有 -> ALTER 抛 duplicate，被容忍
        self._wrapped_init()
        self.conn.execute("SELECT send_error FROM messages LIMIT 1")

    def test_migration_other_operational_error_reraised(self):
        with self.assertRaises(sqlite3.OperationalError):
            self._wrapped_init(sqlite3.OperationalError("readonly database"))

    def test_prune_old_messages(self):
        self.insert("old-done", status="done",
                    created_at="2020-01-01 00:00:00")
        self.insert("new-done", status="done")
        self.insert("old-new", status="new",
                    created_at="2020-01-01 00:00:00")
        self.insert("old-int-done", status="done",
                    created_at=int(time.time()) - 40 * 86400)
        self.insert("new-int-done", status="done",
                    created_at=int(time.time()))
        self.insert("null-done", status="done", created_at=None)
        # insert() 的 created_at=None 走默认分支，手动改成 NULL
        self.conn.execute("UPDATE messages SET created_at=NULL "
                          "WHERE message_id='null-done'")
        self.conn.commit()
        self.assertEqual(gateway.prune_old_messages(self.conn), 2)
        left = {r[0] for r in self.rows()}
        self.assertEqual(left, {"new-done", "old-new", "new-int-done",
                                "null-done"})
        self.conn.execute(
            "UPDATE messages SET created_at=datetime('now','-1 day') "
            "WHERE message_id IN ('new-done','new-int-done')")
        self.conn.commit()
        self.assertEqual(gateway.prune_old_messages(self.conn, days=0), 2)


class TestWssStatus(GatewayBase):
    def test_lifecycle_and_file(self):
        st = gateway.WSS_STATUS
        st.heartbeat()  # 未连接不写心跳
        self.assertEqual(st.data["last_heartbeat_at"], 0)
        st.mark_connected("conn-1")
        self.assertTrue(st.data["connected"])
        self.assertGreater(st.data["last_heartbeat_at"], 0)
        with open(st.path, encoding="utf-8") as f:
            self.assertEqual(json.load(f)["conn_id"], "conn-1")
        st.data["last_heartbeat_at"] = 1
        st.heartbeat()
        self.assertGreater(st.data["last_heartbeat_at"], 1)
        st.mark_event()
        self.assertGreater(st.data["last_event_at"], 0)
        st.set_backfill({"found": 3})
        self.assertEqual(st.data["last_backfill"], {"found": 3})
        st.update(connected=False)
        st.mark_disconnected()
        self.assertFalse(st.data["connected"])
        st.mark_connected()  # conn_id 缺省
        self.assertEqual(st.data["conn_id"], "")

    def test_write_failure_swallowed(self):
        st = gateway.WssStatus(os.path.join(self.tmp, "no-dir", "s.json"))
        st.mark_connected("c")  # 不抛错
        self.assertTrue(st.data["connected"])

    def test_is_wss_stale(self):
        now = 1_000_000
        cases = [(None, True), ("x", True), ({}, True),
                 ({"connected": False, "last_heartbeat_at": now}, True),
                 ({"connected": True, "last_heartbeat_at": "bad"}, True),
                 ({"connected": True, "last_heartbeat_at": None}, True),
                 ({"connected": True, "last_heartbeat_at": now - 1000}, False),
                 ({"connected": True,
                   "last_heartbeat_at": now - 180_001}, True),
                 ({"connected": True,
                   "last_heartbeat_at": str(now - 10)}, False)]
        for data, want in cases:
            with self.subTest(data=data):
                self.assertIs(gateway.is_wss_stale(data, now), want)
        self.assertFalse(gateway.is_wss_stale(
            {"connected": True, "last_heartbeat_at": now - 5000}, now,
            stale_ms=10_000))

    def test_monitor_loop_connect_disconnect_reconnect(self):
        ws = types.SimpleNamespace(_conn_id="")
        st = gateway.WssStatus(os.path.join(self.tmp, "m.json"))
        seq = ["conn-1", "conn-1", "", "conn-2"]

        def on_wait(stop):
            if seq:
                ws._conn_id = seq.pop(0)
            else:
                stop.set()

        gateway._wss_monitor_loop(ws, st, FakeStop(on_wait))
        self.assertTrue(st.data["connected"])
        self.assertEqual(st.data["conn_id"], "conn-2")

    def test_monitor_loop_conn_id_raises(self):
        class Bad:
            @property
            def _conn_id(self):
                raise RuntimeError("boom")

        st = gateway.WssStatus(os.path.join(self.tmp, "m2.json"))
        stop = FakeStop(lambda s: s.set())
        gateway._wss_monitor_loop(Bad(), st, stop)
        self.assertFalse(st.data["connected"])

    def test_monitor_loop_already_stopped(self):
        stop = FakeStop()
        stop.set()
        gateway._wss_monitor_loop(types.SimpleNamespace(_conn_id="x"),
                                  gateway.WSS_STATUS, stop)
        self.assertEqual(stop.waits, 0)

    def test_heartbeat_loop(self):
        st = gateway.WSS_STATUS
        st.mark_connected("c")
        st.data["last_heartbeat_at"] = 1
        calls = []

        def on_wait(stop):
            calls.append(1)
            if len(calls) >= 2:
                stop.set()

        gateway._wss_heartbeat_loop(st, FakeStop(on_wait))
        self.assertGreater(st.data["last_heartbeat_at"], 1)
        self.assertEqual(len(calls), 2)


class TestSerialPerChat(GatewayBase):
    def test_order_and_exception_isolation(self):
        order = []
        evs = [gateway.run_serial_per_chat(
            "oc_a", lambda i=i: order.append(i)) for i in range(5)]

        def boom():
            raise RuntimeError("task boom")

        ev_bad = gateway.run_serial_per_chat("oc_a", boom)
        ev_after = gateway.run_serial_per_chat(
            "oc_a", lambda: order.append(99))
        for e in evs + [ev_bad, ev_after]:
            self.assertTrue(e.wait(5))
        self.assertEqual(order, [0, 1, 2, 3, 4, 99])

    def test_different_chats_concurrent(self):
        gate = threading.Event()
        done_b = []

        def slow():
            gate.wait(5)

        ev_a = gateway.run_serial_per_chat("oc_slow", slow)
        ev_b = gateway.run_serial_per_chat(
            "oc_fast", lambda: done_b.append(1))
        self.assertTrue(ev_b.wait(5))  # 不被 oc_slow 阻塞
        self.assertFalse(ev_a.is_set())
        gate.set()
        self.assertTrue(ev_a.wait(5))

    def test_worker_idle_exit_and_rebuild(self):
        gateway._CHAT_WORKER_IDLE_TIMEOUT = 0.05
        ev = gateway.run_serial_per_chat("oc_idle", lambda: None)
        self.assertTrue(ev.wait(5))
        deadline = time.time() + 5
        while "oc_idle" in gateway._CHAT_QUEUES and time.time() < deadline:
            time.sleep(0.02)
        self.assertNotIn("oc_idle", gateway._CHAT_QUEUES)
        ev2 = gateway.run_serial_per_chat("oc_idle", lambda: None)
        self.assertTrue(ev2.wait(5))

    def test_worker_continue_when_not_registered(self):
        gateway._CHAT_WORKER_IDLE_TIMEOUT = 0.05
        q = queue.Queue()
        t = threading.Thread(target=gateway._chat_worker,
                             args=("oc_orphan", q), daemon=True)
        t.start()
        time.sleep(0.15)  # 未注册 -> continue 循环，不退出
        self.assertTrue(t.is_alive())
        with gateway._CHAT_QUEUES_LOCK:
            gateway._CHAT_QUEUES["oc_orphan"] = q
        t.join(5)
        self.assertFalse(t.is_alive())
        self.assertNotIn("oc_orphan", gateway._CHAT_QUEUES)


class TestReplyAndFetch(GatewayBase):
    def test_attach_reply_context(self):
        self.assertEqual(gateway.attach_reply_context("hi", ""), "hi")
        self.assertEqual(gateway.attach_reply_context("hi", "  "), "hi")
        self.assertEqual(gateway.attach_reply_context("hi", None), "hi")
        self.assertEqual(gateway.attach_reply_context("q hi", "q"), "q hi")
        self.assertEqual(gateway.attach_reply_context("hi", " quoted "),
                         '[Replying to: "quoted"]\nhi')
        long_q = "x" * 400
        out = gateway.attach_reply_context("hi", long_q)
        self.assertIn("x" * 300 + "…", out)

    def test_fetch_parent_text_injected(self):
        self.assertEqual(gateway.fetch_parent_text(""), "")
        self.assertEqual(gateway.fetch_parent_text(None), "")
        got = gateway.fetch_parent_text(
            "om_p", lambda pid: ("text", '{"text": "a\\n b  c"}'))
        self.assertEqual(got, "a b c")

        def boom(pid):
            raise RuntimeError("nope")

        self.assertEqual(gateway.fetch_parent_text("om_p", boom), "")

    def test_fetch_parent_card_v2(self):
        card = {"schema": "2.0", "body": {"elements": [
            {"tag": "markdown", "content": "**额度** 已用 169 次"},
            {"tag": "column_set", "columns": [
                {"tag": "column", "elements": [
                    {"tag": "div", "text": {"tag": "plain_text",
                                            "content": "总量 1000000"}}]},
                {"tag": "column", "elements": [
                    {"tag": "collapsible_panel", "elements": [
                        {"tag": "markdown", "content": "细节一"}]}]},
            ]},
        ]}}
        got = gateway.fetch_parent_text(
            "om_c", lambda pid: ("interactive", json.dumps(card)))
        self.assertIn("额度 已用 169 次", got)
        self.assertIn("总量 1000000", got)
        self.assertIn("细节一", got)
        self.assertNotIn("**", got)

    def test_fetch_parent_card_legacy(self):
        card = {"header": {"title": {"tag": "plain_text",
                                      "content": "天气"}},
                "elements": [
                    {"tag": "div", "text": {"tag": "lark_md",
                                            "content": "西安 2°C 小雪"}},
                    {"tag": "action", "actions": [
                        {"tag": "button",
                         "text": {"tag": "plain_text", "content": "查看"}}]},
                ]}
        got = gateway.fetch_parent_text(
            "om_c", lambda pid: ("interactive", json.dumps(card)))
        self.assertIn("天气", got)
        self.assertIn("西安 2°C 小雪", got)
        self.assertIn("查看", got)

    def test_fetch_parent_card_entity_and_fallback(self):
        raw = json.dumps({"type": "card", "data": {"card_id": "ck_1"}})
        got = gateway.fetch_parent_text(
            "om_c", lambda pid: ("interactive", raw),
            card_fn=lambda cid: "实体正文 42" if cid == "ck_1" else "")
        self.assertEqual(got, "实体正文 42")
        # 实体取不到 / 解析失败回落 [interactive] 不阻塞
        self.assertEqual(gateway.fetch_parent_text(
            "om_c", lambda pid: ("interactive", raw),
            card_fn=lambda cid: ""), "[interactive]")
        self.assertEqual(gateway.fetch_parent_text(
            "om_c", lambda pid: ("interactive", "not json")),
            "[interactive]")
        self.assertEqual(gateway.extract_card_text("not json"), "")
        self.assertEqual(gateway.extract_card_text(None), "")

    def test_fetch_parent_local_cache_first(self):
        def boom(pid):
            raise AssertionError("cache hit must not call API")
        got = gateway.fetch_parent_text(
            "om_c", boom, cache_fn=lambda pid: "**缓存正文** 169")
        self.assertEqual(got, "**缓存正文** 169")

    def test_sent_cache_roundtrip(self):
        import os, sqlite3, tempfile
        fd, path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        try:
            gateway.cache_sent_message("om_card", "**答案** 169 次",
                                       db_path=path)
            self.assertEqual(
                gateway._lookup_sent_cache("om_card", db_path=path),
                "答案 169 次")
            # 队列行 progress_card_message_id -> reply_text 兜底
            conn = sqlite3.connect(path)
            conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY,"
                         " message_id TEXT, content TEXT, reply_text TEXT,"
                         " progress_card_message_id TEXT)")
            conn.execute("INSERT INTO messages VALUES (1,'om_in','你好',"
                         "'流式答案正文','om_stream')")
            conn.commit(); conn.close()
            self.assertEqual(
                gateway._lookup_sent_cache("om_stream", db_path=path),
                "流式答案正文")
            self.assertEqual(
                gateway._lookup_sent_cache("om_in", db_path=path), "你好")
            self.assertEqual(
                gateway._lookup_sent_cache("om_none", db_path=path), "")
        finally:
            os.unlink(path)

    def test_fetch_parent_via_sdk(self):
        harness.LARK_STATE["message_get"] = resp(items=[types.SimpleNamespace(
            msg_type="text",
            body=types.SimpleNamespace(content='{"text": "parent"}'))])
        self.assertEqual(gateway._fetch_parent_via_sdk("om_p"),
                         ("text", '{"text": "parent"}'))
        self.assertEqual(gateway.fetch_parent_text("om_p"), "parent")
        # body 缺失
        harness.LARK_STATE["message_get"] = resp(items=[types.SimpleNamespace(
            msg_type=None, body=None)])
        self.assertEqual(gateway._fetch_parent_via_sdk("om_p"), ("", ""))
        # 失败码 / 无 items / data 为 None
        harness.LARK_STATE["message_get"] = resp(code=999, msg="bad")
        with self.assertRaises(RuntimeError):
            gateway._fetch_parent_via_sdk("om_p")
        harness.LARK_STATE["message_get"] = resp(items=[])
        with self.assertRaises(RuntimeError):
            gateway._fetch_parent_via_sdk("om_p")
        harness.LARK_STATE["message_get"] = types.SimpleNamespace(
            code=0, msg="ok", success=lambda: True, data=None)
        with self.assertRaises(RuntimeError):
            gateway._fetch_parent_via_sdk("om_p")
        harness.LARK_STATE["message_get"] = RuntimeError("sdk down")
        self.assertEqual(gateway.fetch_parent_text("om_p"), "")

    def test_is_stale(self):
        now = NOW_MS()
        self.assertFalse(gateway.is_stale(None, now))
        self.assertFalse(gateway.is_stale(0, now))
        self.assertFalse(gateway.is_stale("bad", now))
        self.assertFalse(gateway.is_stale(now, now))
        self.assertFalse(gateway.is_stale(now - 300_000, now))
        self.assertTrue(gateway.is_stale(now - 300_001, now))
        self.assertTrue(gateway.is_stale((now - 400_000) // 1000, now))
        self.assertFalse(gateway.is_stale(now + 60_000, now))  # 未来不丢


class TestShunt(GatewayBase):
    def test_mention_open_ids_forms(self):
        ms = [mention("ou_1"),
              types.SimpleNamespace(id="ou_2"),
              types.SimpleNamespace(id={"open_id": "ou_3"}),
              {"id": "ou_4"}, {"id": {"open_id": "ou_5"}},
              {"id": None}, types.SimpleNamespace(id=None),
              types.SimpleNamespace(id=types.SimpleNamespace(open_id="")),
              {"other": 1}]
        self.assertEqual(gateway._mention_open_ids(ms),
                         ["ou_1", "ou_2", "ou_3", "ou_4", "ou_5"])
        self.assertEqual(gateway._mention_open_ids(None), [])
        self.assertEqual(gateway._mention_open_ids([]), [])

    def test_should_shunt_matrix(self):
        bot_m, other_m, all_m = [mention(BOT)], [mention("ou_x")], \
            [mention("all")]
        s = gateway.should_shunt
        self.assertFalse(s(DM, "p2p", [], BOT, DM))          # 私聊不拦
        self.assertFalse(s("oc_g", "group", [], None, DM))   # 未初始化不拦
        self.assertTrue(s("oc_g", "group", [], BOT, DM))
        self.assertTrue(s("oc_g", "group", other_m, BOT, DM))
        self.assertFalse(s("oc_g", "group", bot_m, BOT, DM))
        self.assertTrue(s("oc_g", "group", [], "", DM))      # 降级
        self.assertTrue(s("oc_g", "group", all_m, "", DM))   # 降级 @所有人
        self.assertFalse(s("oc_g", "group", other_m, "", DM))  # 降级放行
        self.assertFalse(s(DM, None, [], BOT, DM))           # 无类型按 DM 判
        self.assertTrue(s("oc_g", "", [], BOT, DM))
        self.assertTrue(s("oc_g", " group ", [], BOT, DM))

    def test_mentions_bot(self):
        self.assertTrue(gateway.mentions_bot([mention(BOT)], BOT))
        self.assertFalse(gateway.mentions_bot([mention("ou_x")], BOT))
        self.assertFalse(gateway.mentions_bot([mention(BOT)], ""))
        self.assertFalse(gateway.mentions_bot(None, BOT))

    def test_fetch_bot_open_id_from_api(self):
        import requests
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(requests, "get") as get:
            get.return_value = harness.FakeResponse(
                json_data={"bot": {"open_id": " ou_bot "}, "code": 0})
            self.assertEqual(gateway._fetch_bot_open_id_from_api(), BOT)
            get.return_value = harness.FakeResponse(json_data={"code": 0})
            self.assertEqual(gateway._fetch_bot_open_id_from_api(), "")
            get.return_value = harness.FakeResponse(
                json_data={"bot": {"open_id": None}})
            self.assertEqual(gateway._fetch_bot_open_id_from_api(), "")
            get.side_effect = RuntimeError("net down")
            self.assertEqual(gateway._fetch_bot_open_id_from_api(), "")

    def test_resolve_bot_open_id(self):
        gateway.BOT_OPEN_ID_ENV = BOT
        self.assertEqual(gateway.resolve_bot_open_id(), BOT)
        gateway.BOT_OPEN_ID_ENV = ""
        with mock.patch.object(gateway, "_fetch_bot_open_id_from_api",
                               return_value="ou_from_api"):
            self.assertEqual(gateway.resolve_bot_open_id(), "ou_from_api")

    def _shunt(self):
        self.fake_gateway_file()
        return gateway.ShuntState()

    def test_shunt_enter_exit_degraded_with_notice(self):
        st = self._shunt()
        with mock.patch.object(st, "_send_dm_notice",
                               return_value=True) as send:
            st.enter_degraded()
            self.assertTrue(st.is_degraded())
            st.enter_degraded()  # 重复进入 no-op
            self.assertEqual(send.call_count, 1)
            st.exit_degraded(BOT)
            self.assertFalse(st.is_degraded())
            self.assertEqual(st.get_bot_open_id(), BOT)
            self.assertEqual(send.call_count, 2)
        logs = os.path.join(self.tmp, "logs")
        files = os.listdir(logs)
        self.assertEqual(len(files), 1)
        with open(os.path.join(logs, files[0]), encoding="utf-8") as f:
            data = json.load(f)
        self.assertFalse(data["alert"])
        self.assertEqual([e["event"] for e in data["events"]],
                         ["degraded_start", "degraded_recovered"])

    def test_shunt_notice_failure_and_no_dm(self):
        st = self._shunt()
        with mock.patch.object(st, "_send_dm_notice", return_value=False):
            st.enter_degraded()
            self.assertFalse(st._degrade_notice_sent)  # 失败下次可重试
            st.exit_degraded(BOT)
            self.assertFalse(st._recover_notice_sent)
        st2 = self._shunt()
        gateway.CONFIG.dm_chat_id = ""
        with mock.patch.object(st2, "_send_dm_notice") as send:
            st2.enter_degraded()
            st2.exit_degraded(BOT)
            send.assert_not_called()

    def test_shunt_exit_when_not_degraded(self):
        st = self._shunt()
        with mock.patch.object(st, "_send_dm_notice") as send:
            st.exit_degraded(BOT)
            send.assert_not_called()
        self.assertEqual(st.get_bot_open_id(), BOT)

    def test_write_daily_alert_corrupt_and_failure(self):
        st = self._shunt()
        logs = os.path.join(self.tmp, "logs")
        os.makedirs(logs)
        date = time.strftime("%Y-%m-%d")
        path = os.path.join(logs, f"shunt_daily_{date}.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write("{corrupt")
        st._write_daily_alert(True, "degraded_start")  # 损坏文件被覆盖
        with open(path, encoding="utf-8") as f:
            self.assertTrue(json.load(f)["alert"])
        # logs 是文件 -> makedirs 失败被吞
        os.remove(path)
        os.rmdir(logs)
        with open(logs, "w", encoding="utf-8") as f:
            f.write("x")
        st._write_daily_alert(True, "degraded_start")

    def test_send_dm_notice(self):
        st = gateway.ShuntState()
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(fapi, "send_text_message") as send:
            self.assertTrue(st._send_dm_notice("hello"))
            send.assert_called_once_with("tok", DM, "hello",
                                         receive_id_type="chat_id")
        with mock.patch.object(fapi, "get_tenant_access_token",
                               side_effect=RuntimeError("no token")):
            self.assertFalse(st._send_dm_notice("hello"))

    def test_shunt_initialize(self):
        st = self._shunt()
        with mock.patch.object(gateway, "resolve_bot_open_id",
                               return_value=BOT):
            st.initialize()
        self.assertEqual(st.get_bot_open_id(), BOT)
        self.assertFalse(st.is_degraded())
        st2 = self._shunt()
        with mock.patch.object(gateway, "resolve_bot_open_id",
                               return_value=""), \
                mock.patch.object(st2, "_send_dm_notice", return_value=True):
            st2.initialize()
        self.assertTrue(st2.is_degraded())
        self.assertEqual(st2.get_bot_open_id(), "")

    def test_shunt_retry_loop(self):
        st = self._shunt()
        st.retry_loop(FakeStop())  # 未降级直接返回
        # 降级中被 stop
        st.degraded = True
        stop = FakeStop(lambda s: s.set())
        st.retry_loop(stop)
        self.assertTrue(st.is_degraded())
        # 重试成功退出降级
        with mock.patch.object(gateway, "resolve_bot_open_id",
                               return_value=BOT), \
                mock.patch.object(st, "_send_dm_notice", return_value=True):
            st.retry_loop(FakeStop())
        self.assertFalse(st.is_degraded())
        # 重试失败后下一轮 stop
        st.degraded = True
        waits = []

        def on_wait(s):
            waits.append(1)
            if len(waits) >= 2:
                s.set()

        with mock.patch.object(gateway, "resolve_bot_open_id",
                               return_value=""):
            st.retry_loop(FakeStop(on_wait))
        self.assertTrue(st.is_degraded())


class TestAckAndEnqueue(GatewayBase):
    def test_ack_enabled_matrix(self):
        e = gateway._ack_reaction_enabled
        with mock.patch.dict(os.environ, {"ACK_REACTION_ENABLED": "0"}):
            self.assertFalse(e(DM, "p2p"))
        with mock.patch.dict(os.environ, {"ACK_REACTION_ENABLED": "1",
                                          "ACK_REACTION_GROUPS": "0"}):
            self.assertTrue(e(DM, "p2p"))
            self.assertFalse(e("oc_g", "group"))
            self.assertTrue(e(DM, ""))       # 无类型按 dm 比对
            self.assertFalse(e("oc_g", ""))
        gateway.CONFIG.dm_chat_id = ""
        with mock.patch.dict(os.environ, {"ACK_REACTION_GROUPS": "0"}):
            self.assertTrue(e("oc_g", ""))   # 无 dm 配置不当群聊

    def test_add_ack_reaction_bg_success(self):
        self.insert("om_ack")
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(fapi, "add_typing_reaction",
                                  return_value="rea_1"):
            self.real_ack("om_ack", DM, "p2p")
            deadline = time.time() + 5
            val = ""
            while time.time() < deadline:
                val = self.conn.execute(
                    "SELECT ack_reaction_id FROM messages "
                    "WHERE message_id='om_ack'").fetchone()[0]
                if val:
                    break
                time.sleep(0.02)
        self.assertEqual(val, "rea_1")

    def test_add_ack_reaction_bg_disabled_and_failure(self):
        with mock.patch.dict(os.environ, {"ACK_REACTION_ENABLED": "0"}), \
                mock.patch.object(fapi, "add_typing_reaction") as add:
            self.real_ack("om_x", DM, "p2p")
            add.assert_not_called()
        done = threading.Event()

        def fail_token():
            done.set()
            raise RuntimeError("no token")

        with mock.patch.object(fapi, "get_tenant_access_token",
                               side_effect=fail_token):
            self.real_ack("om_x", DM, "p2p")
            self.assertTrue(done.wait(5))
            time.sleep(0.05)  # 让线程走完 except 分支

    def test_enqueue_insert_dup_and_ack_rules(self):
        self.assertTrue(gateway.enqueue("m1", DM, OWNER, "text", "hi",
                                        create_time_ms=123))
        self.ack.assert_called_once_with("m1", DM, "")
        self.assertFalse(gateway.enqueue("m1", DM, OWNER, "text", "hi2"))
        self.assertEqual(self.ack.call_count, 1)  # dup 不加表情
        self.assertTrue(gateway.enqueue("m2", DM, OWNER, "card_action", "{}"))
        self.assertEqual(self.ack.call_count, 1)  # 卡片行不加
        self.assertTrue(gateway.enqueue("m3", DM, OWNER, "text", "bf",
                                        source="backfill"))
        self.assertEqual(self.ack.call_count, 2)  # 回补也加
        self.assertTrue(gateway.enqueue("m4", DM, OWNER, "text", "other",
                                        source="manual"))
        self.assertEqual(self.ack.call_count, 2)
        row = self.conn.execute(
            "SELECT content, create_time_ms, source FROM messages "
            "WHERE message_id='m1'").fetchone()
        self.assertEqual(row, ("hi", 123, "wss"))

    def test_enqueue_operational_error_retry_then_success(self):
        real = self.conn
        state = {"fails": 2}

        class Flaky:
            def execute(self, sql, params=()):
                if state["fails"]:
                    state["fails"] -= 1
                    raise sqlite3.OperationalError("database is locked")
                return real.execute(sql, params)

            def commit(self):
                real.commit()

            def rollback(self):
                raise sqlite3.Error("rollback boom")

        gateway.DB = Flaky()
        with mock.patch.object(gateway.time, "sleep") as sleep:
            self.assertTrue(gateway.enqueue("m_retry", DM, OWNER,
                                            "text", "hi"))
        # time.sleep 是全局的，后台线程也会调；只数重试退避值
        delays = [c.args[0] for c in sleep.call_args_list
                  if c.args and c.args[0] in (0.1, 0.2, 0.4)]
        self.assertEqual(delays, [0.1, 0.2])

    def test_enqueue_operational_error_exhausted(self):
        class Always:
            def execute(self, sql, params=()):
                raise sqlite3.OperationalError("database is locked")

            def commit(self):
                pass

            def rollback(self):
                pass

        gateway.DB = Always()
        with mock.patch.object(gateway.time, "sleep"):
            with self.assertRaises(sqlite3.OperationalError):
                gateway.enqueue("m_fail", DM, OWNER, "text", "hi")


class TestParseContent(GatewayBase):
    def test_basic_types(self):
        p = gateway.parse_content
        self.assertEqual(p("text", '{"text": "hi"}'), ("hi", "", ""))
        self.assertEqual(p("text", "{}"), ("", "", ""))
        self.assertEqual(p("image", '{"image_key": "ik"}'),
                         ("[图片]", "ik", ""))
        self.assertEqual(p("file", '{"file_key": "fk", "file_name": "a.pdf"}'),
                         ("[文件] a.pdf", "fk", "a.pdf"))
        self.assertEqual(p("audio", '{"file_key": "fk"}'),
                         ("[语音]", "fk", ""))
        self.assertEqual(p("video", '{"file_key": "fk", "file_name": "v"}'),
                         ("[视频]", "fk", "v"))
        self.assertEqual(p("sticker", "{}"), ("[sticker]", "", ""))
        self.assertEqual(p("text", "not json"), ("not json", "", ""))
        self.assertEqual(p("text", ""), ("", "", ""))
        self.assertEqual(p("text", None), ("", "", ""))

    def test_forwarded_fallback(self):
        p = gateway.parse_content
        self.assertEqual(p("forwarded", '{"text": " fwd "}'),
                         ("fwd", "", ""))
        self.assertEqual(p("merge_forward", '{"text": "  "}'),
                         ("[转发消息]", "", ""))
        post = json.dumps({"content": [[{"tag": "text", "text": "body"}]]})
        self.assertEqual(p("merged_forwarded", post), ("body", "", ""))
        self.assertEqual(p("forwarded", "{}"), ("[转发消息]", "", ""))

    def test_parse_post_full(self):
        data = {"title": "标题", "content": [
            [{"tag": "text", "text": "正文"},
             {"tag": "a", "text": "链接", "href": "https://x"},
             {"tag": "a", "text": "无链"}],
            [{"tag": "at", "user_id": "ou_1"},
             {"tag": "at", "name": "小明"},
             {"tag": "img", "image_key": "ik1"},
             {"tag": "img", "image_key": ""},
             {"tag": "media", "file_key": "mk1"},
             {"tag": "video", "image_key": "vk1"},
             {"tag": "hr"}, {"tag": ""}, {"tag": "text", "text": ""},
             "not-dict"],
            "not-row",
        ]}
        text, fk, fn = gateway._parse_post(data)
        self.assertEqual(fk, "ik1")
        self.assertEqual(fn, "")
        for frag in ("标题", "正文", "链接 (https://x)", "无链", "@ou_1",
                     "@小明", "[图片]", "[视频]", "[hr]"):
            self.assertIn(frag, text)

    def test_parse_post_locales_and_empty(self):
        zh = {"zh_cn": {"title": "题", "content": [
            [{"tag": "text", "text": "文"}]]}}
        self.assertEqual(gateway._parse_post(zh), ("题 文", "", ""))
        en = {"en_us": {"content": [[{"tag": "text", "text": "hi"}]]}}
        self.assertEqual(gateway._parse_post(en), ("hi", "", ""))
        self.assertEqual(gateway._parse_post({}), ("[富文本消息]", "", ""))
        self.assertEqual(gateway._parse_post({"title": "只有标题"}),
                         ("只有标题", "", ""))
        img_only = {"content": [[{"tag": "img", "image_key": "ik"}]]}
        self.assertEqual(gateway._parse_post(img_only), ("[图片]", "ik", ""))
        media_only = {"content": [[{"tag": "media", "file_key": "mk"}]]}
        text, fk, _ = gateway._parse_post(media_only)
        self.assertEqual(fk, "mk")
        self.assertIn("[图片]", text)  # 有 file_key 时补图片标记
        via_parse = gateway.parse_content("post", json.dumps(zh))
        self.assertEqual(via_parse, ("题 文", "", ""))


class TestForwarded(GatewayBase):
    def test_type_and_merge(self):
        for t in ("forwarded", "merged_forwarded", "merge_forward"):
            self.assertTrue(gateway.is_forwarded_message_type(t))
        self.assertFalse(gateway.is_forwarded_message_type("text"))
        self.assertFalse(gateway.is_forwarded_message_type(None))
        m = gateway.merge_forwarded_content
        self.assertEqual(m("base", ""), "base")
        self.assertEqual(m("", "add"), "add")
        self.assertEqual(m("base add", "add"), "base add")
        self.assertEqual(m("add", "base add"), "base add")
        self.assertEqual(m("base", "add"), "base\n\n---\n\nadd")
        self.assertEqual(m(None, None), "")

    def test_fetch_forwarded_injected(self):
        self.assertEqual(gateway.fetch_forwarded_text(""), ("", "", ""))
        self.assertEqual(
            gateway.fetch_forwarded_text("om_f",
                                         lambda mid: ("t", "fk", "fn")),
            ("t", "fk", "fn"))

        def boom(mid):
            raise RuntimeError("down")

        self.assertEqual(gateway.fetch_forwarded_text("om_f", boom),
                         ("", "", ""))

    def _sdk_item(self, msg_type, content):
        return types.SimpleNamespace(
            msg_type=msg_type,
            body=types.SimpleNamespace(content=content))

    def test_fetch_forwarded_via_sdk_single(self):
        harness.LARK_STATE["message_get"] = resp(items=[
            self._sdk_item("text", '{"text": "one"}')])
        self.assertEqual(gateway._fetch_forwarded_via_sdk("om_f"),
                         ("one", "", ""))
        harness.LARK_STATE["message_get"] = resp(items=[
            types.SimpleNamespace(msg_type=None, body=None)])
        self.assertEqual(gateway._fetch_forwarded_via_sdk("om_f"),
                         ("[]", "", ""))

    def test_fetch_forwarded_via_sdk_merge(self):
        harness.LARK_STATE["message_get"] = resp(items=[
            self._sdk_item("merge_forward", "{}"),
            self._sdk_item("text", '{"text": "a"}'),
            self._sdk_item("file", '{"file_key": "fk", "file_name": "f"}'),
            self._sdk_item("text", '{"text": ""}'),
            types.SimpleNamespace(msg_type="image", body=None),
        ])
        text, fk, fn = gateway._fetch_forwarded_via_sdk("om_f")
        self.assertEqual(fk, "fk")
        self.assertEqual(fn, "f")
        self.assertIn("a\n\n---\n\n[文件] f", text)

    def test_fetch_forwarded_via_sdk_errors(self):
        harness.LARK_STATE["message_get"] = resp(code=1, msg="bad")
        with self.assertRaises(RuntimeError):
            gateway._fetch_forwarded_via_sdk("om_f")
        harness.LARK_STATE["message_get"] = resp(items=[])
        with self.assertRaises(RuntimeError):
            gateway._fetch_forwarded_via_sdk("om_f")
        harness.LARK_STATE["message_get"] = types.SimpleNamespace(
            code=0, msg="ok", success=lambda: True, data=None)
        with self.assertRaises(RuntimeError):
            gateway._fetch_forwarded_via_sdk("om_f")
        # 多条但首条不是 merge_forward -> 只解析首条
        harness.LARK_STATE["message_get"] = resp(items=[
            self._sdk_item("text", '{"text": "first"}'),
            self._sdk_item("text", '{"text": "second"}')])
        self.assertEqual(gateway._fetch_forwarded_via_sdk("om_f")[0], "first")


class TestCoalescer(GatewayBase):
    def make(self, **kw):
        kw.setdefault("window_ms", 60_000)
        enqueue_result = kw.pop("enqueue_result", True)
        if not hasattr(self, "enqueued"):
            self.enqueued = []
            self.submitted = []

        def enqueue_fn(*args):
            self.enqueued.append(args)
            return enqueue_result

        def submit(chat_id, fn):
            self.submitted.append((chat_id, fn))

        return gateway.ForwardedCoalescer(
            enqueue_fn=enqueue_fn, submit_serial=submit, **kw)

    def flush_pending(self, coal, chat=DM, fid="om_f"):
        entry = coal._pending[(chat, fid)]
        coal._flush((chat, fid), entry["token"])

    def test_register_and_flush(self):
        coal = self.make(db_conn=self.conn)
        coal.register(DM, "om_f", OWNER, "fwd body", "fk", "fn")
        self.flush_pending(coal)
        self.assertEqual(len(self.submitted), 1)
        chat_id, fn = self.submitted[0]
        self.assertEqual(chat_id, DM)
        fn()
        sid, chat, oid, mtype, content, fk, fn_ = self.enqueued[0]
        self.assertTrue(sid.startswith("om_f:forwarded-flush:"))
        self.assertEqual((chat, oid, mtype, content, fk, fn_),
                         (DM, OWNER, "text", "fwd body", "fk", "fn"))
        row = self.conn.execute(
            "SELECT chat_id, forwarded_id FROM forwarded_flushed").fetchall()
        self.assertEqual(row, [(DM, "om_f")])

    def test_flush_dup_in_ttl_memory_and_db(self):
        coal = self.make(db_conn=self.conn)
        coal.register(DM, "om_f", OWNER, "body")
        self.flush_pending(coal)
        coal.register(DM, "om_f", OWNER, "body again")
        self.flush_pending(coal)  # 内存 TTL 内跳过
        self.assertEqual(len(self.submitted), 1)
        # 新实例（模拟重启）：内存空，靠 DB 去重
        coal2 = self.make(db_conn=self.conn)
        coal2.register(DM, "om_f", OWNER, "body again")
        self.flush_pending(coal2)
        self.assertEqual(len(self.submitted), 1)
        # TTL 过期后可再 flush（DB 行也过期被清）
        coal3 = self.make(db_conn=self.conn, flushed_ttl_ms=-1)
        coal3.register(DM, "om_f", OWNER, "much later")
        self.flush_pending(coal3)
        self.assertEqual(len(self.submitted), 2)

    def test_flush_token_mismatch_and_missing(self):
        coal = self.make()
        coal._flush((DM, "nope"), "tok")  # 无 pending
        coal.register(DM, "om_f", OWNER, "body")
        coal._flush((DM, "om_f"), "wrong-token")
        self.assertEqual(self.submitted, [])
        self.assertIn((DM, "om_f"), coal._pending)
        coal.reset()

    def test_register_replaces_old_timer(self):
        coal = self.make()
        coal.register(DM, "om_f", OWNER, "v1")
        old_timer = coal._pending[(DM, "om_f")]["timer"]
        coal.register(DM, "om_f", OWNER, "v2")
        self.assertFalse(old_timer.is_alive())
        self.assertEqual(coal._pending[(DM, "om_f")]["content"], "v2")
        coal.reset()
        self.assertEqual(coal._pending, {})

    def test_timer_actually_fires(self):
        coal = self.make(window_ms=30)
        coal.register(DM, "om_f", OWNER, "body")
        deadline = time.time() + 5
        while not self.submitted and time.time() < deadline:
            time.sleep(0.01)
        self.assertEqual(len(self.submitted), 1)

    def test_companion_mark_consume_expire(self):
        coal = self.make()
        coal.mark_companion(DM, "")
        self.assertEqual(coal._companions, {})
        coal.mark_companion(DM, "om_f")
        self.assertTrue(coal.consume_companion(DM, "om_f"))
        self.assertFalse(coal.consume_companion(DM, "om_f"))  # 只消费一次
        coal._companions[(DM, "om_old")] = NOW_MS() - 1
        self.assertFalse(coal.consume_companion(DM, "om_old"))
        coal._companions[(DM, "om_old2")] = NOW_MS() - 1
        coal.mark_companion(DM, "om_new")  # mark 时顺手 prune
        self.assertNotIn((DM, "om_old2"), coal._companions)

    def test_try_merge_companion(self):
        coal = self.make()
        self.assertIsNone(coal.try_merge_companion(DM, "om_f", "follow"))
        coal.register(DM, "om_f", OWNER, "fwd body")
        merged = coal.try_merge_companion(DM, "om_f", "my comment")
        self.assertEqual(merged, "fwd body\n\n---\n\nmy comment")
        self.assertEqual(coal._pending, {})

    def test_db_already_flushed_none_and_failure(self):
        coal = self.make()  # db_conn=None
        self.assertFalse(coal._db_already_flushed((DM, "om_f"), NOW_MS()))

        class BadDb:
            def execute(self, *a):
                raise sqlite3.Error("db down")

            def rollback(self):
                raise sqlite3.Error("rollback down")

        coal2 = self.make(db_conn=BadDb())
        self.assertFalse(coal2._db_already_flushed((DM, "om_f"), NOW_MS()))
        # DB 失败时 flush 仍走内存路径完成
        coal2.register(DM, "om_f", OWNER, "body")
        self.flush_pending(coal2)
        self.assertEqual(len(self.submitted), 1)

    def test_flush_enqueue_dup_prints(self):
        coal = self.make(enqueue_result=False)
        coal.register(DM, "om_f", OWNER, "body")
        self.flush_pending(coal)
        self.submitted[0][1]()  # inserted=False 分支

    def test_prune_flushed(self):
        coal = self.make()
        coal._flushed[(DM, "old")] = NOW_MS() - 1
        coal._flushed[(DM, "new")] = NOW_MS() + 100_000
        coal._prune_flushed(NOW_MS())
        self.assertEqual(list(coal._flushed), [(DM, "new")])


class TestBackfillHelpers(GatewayBase):
    def test_watermark_roundtrip(self):
        self.assertEqual(gateway.get_watermark(self.conn, DM), (0, ""))
        gateway.set_watermark(self.conn, DM, 12345, "om_9")
        self.assertEqual(gateway.get_watermark(self.conn, DM), (12345, "om_9"))
        gateway.set_watermark(self.conn, DM, None, None)
        self.assertEqual(gateway.get_watermark(self.conn, DM), (0, ""))

    def test_watermark_missing_table(self):
        bare = sqlite3.connect(":memory:")
        self.assertEqual(gateway.get_watermark(bare, DM), (0, ""))
        bare.close()

    def test_init_dm_watermark(self):
        gateway.init_dm_watermark(self.conn, DM)
        self.assertEqual(gateway.get_watermark(self.conn, DM), (0, ""))
        self.insert("m1", create_ms=777)
        gateway.init_dm_watermark(self.conn, DM)  # 已有行不动
        self.assertEqual(gateway.get_watermark(self.conn, DM), (0, ""))
        self.conn.execute("DELETE FROM backfill_watermarks")
        self.conn.commit()
        gateway.init_dm_watermark(self.conn, DM)
        self.assertEqual(gateway.get_watermark(self.conn, DM), (777, ""))

    def test_has_same_text_recently(self):
        self.insert("m1", content="same text")
        self.insert("m2", chat="oc_other", content="same text")
        self.assertTrue(gateway._has_same_text_recently(
            self.conn, "same text", DM))
        self.assertTrue(gateway._has_same_text_recently(
            self.conn, "same text"))
        self.assertFalse(gateway._has_same_text_recently(
            self.conn, "other", DM))
        self.assertFalse(gateway._has_same_text_recently(self.conn, "  ", DM))
        self.assertFalse(gateway._has_same_text_recently(self.conn, "", DM))
        bare = sqlite3.connect(":memory:")
        self.assertFalse(gateway._has_same_text_recently(bare, "x", DM))
        bare.close()

    def test_sender_open_id_and_item_create_ms(self):
        s = gateway._sender_open_id
        self.assertEqual(s({"id": {"open_id": OWNER}}), OWNER)
        self.assertEqual(s({"id": OWNER}), OWNER)
        self.assertEqual(s({"id": "cli_app"}), "")
        self.assertEqual(s({"id": 123}), "")
        self.assertEqual(s({}), "")
        self.assertEqual(s(None), "")
        c = gateway._item_create_ms
        self.assertEqual(c({"create_time": 1_700_000_000_000}),
                         1_700_000_000_000)
        self.assertEqual(c({"create_time": 1_700_000_000}),
                         1_700_000_000_000)
        self.assertEqual(c({"create_time": "bad"}), 0)
        self.assertEqual(c({}), 0)

    def test_filter_backfill_items(self):
        now = NOW_MS()
        start, end = now - 3600_000, now
        items = [
            msg_item("om_ok", now - 1000, "ok"),
            msg_item("om_app", now - 1000, "x", sender_type="app"),
            msg_item("om_stranger", now - 1000, "x", open_id="ou_stranger"),
            msg_item("om_deleted", now - 1000, "x", deleted=True),
            msg_item("om_old", start - 1, "x"),
            msg_item("om_future", end + 1, "x"),
            msg_item("om_noct", 0, "x"),
            msg_item("om_wm_eq", now - 5000, "x"),
            msg_item("om_wm_gt", now - 5000, "x"),
            msg_item("om_before_wm", now - 6000, "x"),
        ]
        kept = gateway.filter_backfill_items(
            items, now - 5000, "om_wm_eq", start, end, {OWNER})
        self.assertEqual([i["message_id"] for i in kept],
                         ["om_wm_gt", "om_ok"])  # 升序、水位同毫秒比 id
        # 群聊只留 @ 机器人
        gitems = [msg_item("om_g1", now - 1000, "x",
                           mentions=[{"id": BOT}]),
                  msg_item("om_g2", now - 1000, "x",
                           mentions=[{"id": "ou_x"}]),
                  msg_item("om_g3", now - 1000, "x")]
        kept = gateway.filter_backfill_items(
            gitems, 0, "", start, end, {OWNER}, is_group=True, bot_open_id=BOT)
        self.assertEqual([i["message_id"] for i in kept], ["om_g1"])
        # 白名单为空 fail-closed；ALLOW_ALL=1 放行
        self.assertEqual(gateway.filter_backfill_items(
            items, 0, "", start, end, set()), [])
        with mock.patch.dict(os.environ, {"ALLOW_ALL": "1"}):
            kept = gateway.filter_backfill_items(
                [msg_item("om_any", now - 1, "x", open_id="ou_any")],
                0, "", start, end, set())
            self.assertEqual(len(kept), 1)
        self.assertEqual(gateway.filter_backfill_items(
            None, 0, "", start, end, {OWNER}), [])

    def test_backfill_item_to_parts(self):
        item = msg_item("om_t", text="hello", parent_id="om_p")
        self.assertEqual(gateway._backfill_item_to_parts(item),
                         ("text", "hello", "", "", "om_p"))
        fwd = msg_item("om_f", msg_type="merge_forward",
                       content='{"text": "fallback"}')
        parts = gateway._backfill_item_to_parts(
            fwd, fetch_forwarded=lambda mid: ("full", "fk", "fn"))
        self.assertEqual(parts, ("merge_forward", "full", "fk", "fn", ""))
        parts = gateway._backfill_item_to_parts(
            fwd, fetch_forwarded=lambda mid: ("", "", ""))
        self.assertEqual(parts[1], "fallback")
        empty = {}
        self.assertEqual(gateway._backfill_item_to_parts(empty),
                         ("", "[]", "", "", ""))


class TestBackfillSession(GatewayBase):
    def run_session(self, items_pages, chat=DM, now=None, **kw):
        now = now or NOW_MS()
        pages = list(items_pages)

        def list_fn(token):
            if pages:
                items, has_more, nxt = pages.pop(0)
                return items, has_more, nxt
            return [], False, ""

        kw.setdefault("allowed_open_ids", {OWNER})
        return gateway.run_backfill_session(
            self.conn, chat, list_fn, now, **kw), now

    def test_no_chat_id(self):
        s = gateway.run_backfill_session(
            self.conn, "", lambda t: ([], False, ""), NOW_MS())
        self.assertEqual(s["error"], "no chat_id")

    def test_basic_enqueue_and_watermark(self):
        now = NOW_MS()
        items = [msg_item("om_1", now - 3000, "first"),
                 msg_item("om_2", now - 2000, "second")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s["found"], s["enqueued"], s["error"]), (2, 2, None))
        self.assertEqual([r[0] for r in self.rows()], ["om_1", "om_2"])
        self.assertTrue(all(r[4] == "backfill" for r in self.rows()))
        self.assertEqual(gateway.get_watermark(self.conn, DM),
                         (now - 2000, "om_2"))
        # 第二轮同批：水位已过，found=0
        s2, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s2["found"], s2["enqueued"]), (0, 0))

    def test_paging(self):
        now = NOW_MS()
        p1 = ([msg_item("om_1", now - 3000, "a")], True, "tok2")
        p2 = ([msg_item("om_2", now - 2000, "b")], False, "")
        s, _ = self.run_session([p1, p2], now=now)
        self.assertEqual(s["enqueued"], 2)

    def test_list_fn_failure(self):
        def boom(token):
            raise RuntimeError("api down")

        s = gateway.run_backfill_session(
            self.conn, DM, boom, NOW_MS(), allowed_open_ids={OWNER})
        self.assertEqual(s["error"], "api down")
        self.assertEqual(s["enqueued"], 0)

    def test_truncated_before_listing(self):
        s = gateway.run_backfill_session(
            self.conn, DM, lambda t: ([], False, ""), NOW_MS(),
            allowed_open_ids={OWNER},
            deadline_ms=time.monotonic() - 1)
        self.assertTrue(s["truncated"])
        self.assertEqual(s["found"], 0)

    def test_truncated_during_enqueue(self):
        now = NOW_MS()
        items = [msg_item("om_1", now - 1000, "a")]
        with mock.patch.object(gateway.time, "monotonic",
                               side_effect=[0.0, 999.0]):
            s = gateway.run_backfill_session(
                self.conn, DM, lambda t: (items, False, ""), now,
                allowed_open_ids={OWNER}, deadline_ms=10.0)
        self.assertTrue(s["truncated"])
        self.assertEqual(s["enqueued"], 0)

    def test_batch_dedup_keeps_latest(self):
        now = NOW_MS()
        items = [msg_item("om_1", now - 3000, "same"),
                 msg_item("om_2", now - 2000, "same"),
                 msg_item("om_3", now - 1000, "diff")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s["found"], s["enqueued"],
                          s["skipped_dup_text"]), (3, 2, 1))
        self.assertEqual([r[0] for r in self.rows()], ["om_2", "om_3"])

    def test_empty_text_items_not_deduped(self):
        now = NOW_MS()
        items = [msg_item("om_1", now - 2000, ""),
                 msg_item("om_2", now - 1000, "")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual(s["enqueued"], 2)

    def test_overflow_cap_five(self):
        now = NOW_MS()
        items = [msg_item(f"om_{i}", now - (10 - i) * 1000, f"t{i}")
                 for i in range(8)]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s["found"], s["enqueued"],
                          s["skipped_overflow"]), (8, 5, 3))
        self.assertEqual([r[0] for r in self.rows()],
                         [f"om_{i}" for i in range(3, 8)])
        # 水位仍推进到末端，被丢弃的不再重扫
        self.assertEqual(gateway.get_watermark(self.conn, DM)[1], "om_7")

    def test_existing_ids_not_counted_as_overflow(self):
        # 重启静默回归：上次重启以来实时已入库 6 条 + 真新 2 条，
        # 已入库的不能被 5 条上限误计 overflow（看门狗据此误推通知）。
        now = NOW_MS()
        for i in range(6):
            self.insert(f"om_old{i}", content=f"old{i}")
        items = [msg_item(f"om_old{i}", now - (10 - i) * 1000, f"old{i}")
                 for i in range(6)]
        items += [msg_item("om_new1", now - 2000, "new1"),
                  msg_item("om_new2", now - 1000, "new2")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s["found"], s["enqueued"],
                          s["skipped_overflow"], s["skipped_dup_id"]),
                         (8, 2, 0, 6))

    def test_dup_text_in_db_and_dup_id(self):
        now = NOW_MS()
        self.insert("om_existing", content="already here")
        self.insert("om_dup", content="different stored")
        items = [msg_item("om_new", now - 2000, "already here"),
                 msg_item("om_dup", now - 1000, "fresh text")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual(s["skipped_dup_text"], 1)
        self.assertEqual(s["skipped_dup_id"], 1)
        self.assertEqual(s["enqueued"], 0)

    def test_parent_context_attached(self):
        now = NOW_MS()
        items = [msg_item("om_1", now - 1000, "reply", parent_id="om_p"),
                 msg_item("om_2", now - 500, "self parent",
                          parent_id="om_2")]
        s, _ = self.run_session(
            [(items, False, "")], now=now,
            fetch_parent=lambda pid: ("text", '{"text": "quoted"}'))
        self.assertEqual(s["enqueued"], 2)
        contents = [r[2] for r in self.rows()]
        self.assertIn('[Replying to: "quoted"]', contents[0])
        self.assertEqual(contents[1], "self parent")

    def test_group_session_mentions_only(self):
        now = NOW_MS()
        items = [msg_item("om_g1", now - 2000, "at bot",
                          mentions=[{"id": BOT}]),
                 msg_item("om_g2", now - 1000, "no at")]
        s, _ = self.run_session([(items, False, "")], chat="oc_group",
                                now=now, is_group=True, bot_open_id=BOT)
        self.assertEqual((s["found"], s["enqueued"]), (1, 1))

    def test_max_pages(self):
        now = NOW_MS()
        calls = []

        def list_fn(token):
            calls.append(token)
            i = len(calls)
            return ([msg_item(f"om_p{i}", now - 100_000 + i * 1000,
                              f"page{i}")], True, f"tok{i}")

        s = gateway.run_backfill_session(
            self.conn, DM, list_fn, now, allowed_open_ids={OWNER})
        self.assertEqual(len(calls), gateway.BACKFILL_MAX_PAGES)
        self.assertEqual(s["found"], gateway.BACKFILL_MAX_PAGES)
        self.assertEqual(s["enqueued"], 5)  # 上限截断

    def test_window_excludes_old(self):
        now = NOW_MS()
        items = [msg_item("om_old", now - 25 * 3600_000, "too old"),
                 msg_item("om_new", now - 1000, "fresh")]
        s, _ = self.run_session([(items, False, "")], now=now)
        self.assertEqual((s["found"], s["enqueued"]), (1, 1))


class TestBackfillAll(GatewayBase):
    def test_discover_chats(self):
        self.insert("m1", chat="oc_from_db")
        self.insert("m2", chat=DM)
        self.insert("m3", chat="")
        groups, names, err = gateway.discover_backfill_chats(
            self.conn, DM,
            list_chats_fn=lambda: [
                {"chat_id": "oc_api", "chat_type": "group", "name": "群A"},
                {"chat_id": "oc_p2p", "chat_type": "p2p", "name": "私"},
                {"chat_id": "", "chat_type": "group"},
                {"chat_id": "oc_from_db", "chat_type": "group",
                 "name": "库里也有"}])
        self.assertEqual(groups, ["oc_api", "oc_from_db"])
        self.assertEqual(names["oc_api"], "群A")
        self.assertIsNone(err)

    def test_discover_chats_errors(self):
        def boom():
            raise RuntimeError("list chats down")

        groups, names, err = gateway.discover_backfill_chats(
            self.conn, DM, list_chats_fn=boom)
        self.assertEqual(err, "list chats down")
        self.assertEqual(groups, [])
        bare = sqlite3.connect(":memory:")  # 无 messages 表
        groups, names, err = gateway.discover_backfill_chats(bare, DM)
        self.assertEqual((groups, err), ([], None))
        bare.close()

    def test_production_list_chats_fn(self):
        pages = [{"items": [{"chat_id": "oc_1"}], "has_more": True,
                  "page_token": "t2"},
                 {"items": [{"chat_id": "oc_2"}], "has_more": False,
                  "page_token": ""}]
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(fapi, "api_request",
                                  side_effect=pages) as api:
            items = gateway._production_list_chats_fn()
        self.assertEqual([i["chat_id"] for i in items], ["oc_1", "oc_2"])
        self.assertEqual(api.call_count, 2)
        self.assertEqual(api.call_args_list[1].kwargs["params"]["page_token"],
                         "t2")
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(fapi, "api_request",
                                  return_value={"items": None}):
            self.assertEqual(gateway._production_list_chats_fn(), [])

    def test_production_backfill_list_fn(self):
        with mock.patch.object(fapi, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(fapi, "api_request",
                                  return_value={"items": [1],
                                                "has_more": True,
                                                "page_token": "nx"}) as api:
            list_fn = gateway._production_backfill_list_fn("oc_g", 100, 200)
            self.assertEqual(list_fn(""), ([1], True, "nx"))
            self.assertNotIn("page_token",
                             api.call_args.kwargs["params"])
            list_fn("tok")
            self.assertEqual(api.call_args.kwargs["params"]["page_token"],
                             "tok")
            self.assertEqual(api.call_args.kwargs["params"]["start_time"],
                             "100")

    def test_run_backfill_all_dm_and_groups(self):
        now = NOW_MS()
        data = {DM: [msg_item("om_dm", now - 1000, "dm msg")],
                "oc_group": [msg_item("om_g", now - 1000, "group msg",
                                      mentions=[{"id": BOT}]),
                             msg_item("om_g2", now - 500, "no at")]}

        def factory(chat_id, start_s, end_s):
            return lambda token: (data.get(chat_id, []), False, "")

        s = gateway.run_backfill_all(
            self.conn, DM, now, allowed_open_ids={OWNER}, bot_open_id=BOT,
            list_chats_fn=lambda: [{"chat_id": "oc_group",
                                    "chat_type": "group", "name": "群"}],
            list_fn_factory=factory)
        self.assertEqual(s["total_enqueued"], 2)
        self.assertEqual(len(s["chats"]), 2)
        self.assertEqual(s["chats"][0]["chat_name"], "私聊")
        self.assertFalse(s["truncated"])
        self.assertIsNone(s["discovery_error"])
        self.assertGreaterEqual(s["duration_ms"], 0)

    def test_run_backfill_all_no_dm_and_discovery_error(self):
        now = NOW_MS()

        def boom():
            raise RuntimeError("discover down")

        s = gateway.run_backfill_all(
            self.conn, "", now, allowed_open_ids={OWNER},
            list_chats_fn=boom,
            list_fn_factory=lambda c, a, b: (lambda t: ([], False, "")))
        self.assertEqual(s["chats"], [])
        self.assertEqual(s["discovery_error"], "discover down")

    def test_run_backfill_all_truncated_budget(self):
        s = gateway.run_backfill_all(
            self.conn, DM, NOW_MS(), allowed_open_ids={OWNER},
            list_fn_factory=lambda c, a, b: (lambda t: ([], False, "")),
            time_budget_s=-1)
        self.assertTrue(s["truncated"])
        self.assertEqual(s["chats"], [])

    def test_run_backfill_all_session_truncated_and_production_fn(self):
        now = NOW_MS()
        fake_list = lambda token: ([msg_item("om_1", now - 1000, "x")],  # noqa: E731
                                   False, "")
        with mock.patch.object(gateway, "_production_backfill_list_fn",
                               return_value=fake_list) as prod, \
                mock.patch.object(gateway, "run_backfill_session",
                                  return_value={"enqueued": 1,
                                                "truncated": True}):
            s = gateway.run_backfill_all(self.conn, DM, now,
                                         allowed_open_ids={OWNER})
        prod.assert_called_once()
        self.assertTrue(s["truncated"])
        self.assertEqual(s["total_enqueued"], 1)


class TestSendText(GatewayBase):
    def test_send_success_and_uuid(self):
        harness.LARK_STATE["message_create"] = [
            {"code": 0, "msg": "ok", "message_id": "om_sent"}]
        self.assertEqual(gateway.send_text(DM, "hello", uuid="u-1"),
                         "om_sent")
        kind, req = harness.LARK_STATE["calls"][0]
        self.assertEqual(kind, "message.create")
        self.assertEqual(req.receive_id_type, "chat_id")
        self.assertEqual(req.request_body.receive_id, DM)
        self.assertEqual(req.request_body.uuid, "u-1")
        self.assertEqual(json.loads(req.request_body.content),
                         {"text": "hello"})
        # 无 uuid、无 message_id 返回
        harness.LARK_STATE["message_create"] = [{"code": 0, "msg": "ok"}]
        self.assertEqual(gateway.send_text(DM, "hi"), "")

    def test_send_failure_raises(self):
        harness.LARK_STATE["message_create"] = [
            {"code": 230002, "msg": "bot not in chat"}]
        with self.assertRaises(RuntimeError):
            gateway.send_text("oc_g", "hi")
        harness.LARK_STATE["message_create"] = [RuntimeError("sdk down")]
        with self.assertRaises(RuntimeError):
            gateway.send_text(DM, "hi")


class TestNonwhitelistNotice(GatewayBase):
    def test_empty_open_id(self):
        with mock.patch.object(gateway, "send_text") as send:
            gateway._maybe_notify_nonwhitelist("", DM)
            send.assert_not_called()

    def test_once_per_day(self):
        with mock.patch.object(gateway, "send_text") as send:
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            self.assertEqual(send.call_count, 1)
            gateway._maybe_notify_nonwhitelist("ou_other", DM)
            self.assertEqual(send.call_count, 2)

    def test_send_failure_swallowed_but_marked(self):
        with mock.patch.object(gateway, "send_text",
                               side_effect=RuntimeError("send down")) as send:
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            self.assertEqual(send.call_count, 1)  # 已标记，当天不再试

    def test_db_open_failure(self):
        gateway.CONFIG.db_path = os.path.join(self.tmp, "no-dir", "x.db")
        with mock.patch.object(gateway, "send_text") as send:
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            send.assert_not_called()

    def test_db_execute_failure(self):
        path = os.path.join(self.tmp, "bad.db")
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE nonwhitelist_notice (x TEXT)")
        conn.commit()
        conn.close()
        gateway.CONFIG.db_path = path
        with mock.patch.object(gateway, "send_text") as send:
            gateway._maybe_notify_nonwhitelist("ou_stranger", DM)
            send.assert_not_called()


class TestProcessMessage(GatewayBase):
    def process(self, event, **kw):
        gateway._process_message(event, **kw)

    def test_normal_enqueue_and_dup(self):
        self.process(harness.make_event("om_1"))
        self.process(harness.make_event("om_1"))
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2], "hello")

    def test_nonwhitelist_dm_notified(self):
        with mock.patch.object(gateway,
                               "_maybe_notify_nonwhitelist") as notify:
            self.process(harness.make_event("om_1", open_id="ou_stranger"))
            notify.assert_called_once_with("ou_stranger", DM)
        self.assertEqual(self.rows(), [])

    def test_nonwhitelist_group_silent_unless_at_bot(self):
        gateway.SHUNT.bot_open_id = BOT
        with mock.patch.object(gateway,
                               "_maybe_notify_nonwhitelist") as notify:
            self.process(harness.make_event(
                "om_1", chat_id="oc_g", chat_type="group",
                open_id="ou_stranger"))
            notify.assert_not_called()  # 群里没 @ 静默
            self.process(harness.make_event(
                "om_2", chat_id="oc_g", chat_type="group",
                open_id="ou_stranger", mentions=[mention(BOT)]))
            notify.assert_called_once_with("ou_stranger", "oc_g")
        self.assertEqual(self.rows(), [])

    def test_empty_allowlist_fail_closed_and_allow_all(self):
        gateway.CONFIG.allowed_open_ids = set()
        with mock.patch.object(gateway, "_maybe_notify_nonwhitelist"):
            self.process(harness.make_event("om_1"))
        self.assertEqual(self.rows(), [])
        with mock.patch.dict(os.environ, {"ALLOW_ALL": "1"}):
            self.process(harness.make_event("om_2", open_id="ou_anyone"))
        self.assertEqual(len(self.rows()), 1)

    def test_app_sender_skipped(self):
        self.process(harness.make_event("om_1", sender_type="app"))
        self.assertEqual(self.rows(), [])

    def test_sender_missing(self):
        ev = harness.make_event("om_1")
        ev.event.sender = None
        with mock.patch.object(gateway,
                               "_maybe_notify_nonwhitelist") as notify:
            self.process(ev)
            notify.assert_called_once_with("", DM)
        self.assertEqual(self.rows(), [])

    def test_stale_dropped(self):
        old = NOW_MS() - 400_000
        self.process(harness.make_event("om_1", create_time=old))
        self.assertEqual(self.rows(), [])

    def test_shunt_group_non_at(self):
        gateway.SHUNT.bot_open_id = BOT
        self.process(harness.make_event("om_1", chat_id="oc_g",
                                        chat_type="group"))
        self.assertEqual(self.rows(), [])
        self.process(harness.make_event("om_2", chat_id="oc_g",
                                        chat_type="group",
                                        mentions=[mention(BOT)]))
        self.assertEqual(len(self.rows()), 1)

    def test_forwarded_registered_not_enqueued(self):
        self.process(
            harness.make_event("om_f", message_type="merge_forward",
                               content='{"text": "fallback"}'),
            fetch_forwarded=lambda mid: ("full fwd", "", ""))
        self.assertEqual(self.rows(), [])
        entry = gateway.FORWARD_COALESCE._pending[(DM, "om_f")]
        self.assertEqual(entry["content"], "full fwd")

    def test_forwarded_fetch_empty_falls_back(self):
        self.process(
            harness.make_event("om_f", message_type="forwarded",
                               content='{"text": "event body"}'),
            fetch_forwarded=lambda mid: ("", "", ""))
        entry = gateway.FORWARD_COALESCE._pending[(DM, "om_f")]
        self.assertEqual(entry["content"], "event body")

    def test_forwarded_covered_by_companion(self):
        gateway.FORWARD_COALESCE.mark_companion(DM, "om_f")
        self.process(harness.make_event("om_f", message_type="forwarded",
                                        content='{"text": "x"}'),
                     fetch_forwarded=lambda mid: ("full", "", ""))
        self.assertEqual(gateway.FORWARD_COALESCE._pending, {})
        self.assertEqual(self.rows(), [])

    def test_companion_merge_into_followup(self):
        gateway.FORWARD_COALESCE.register(DM, "om_f", OWNER, "fwd body")
        self.process(harness.make_event(
            "om_2", content='{"text": "my take"}', parent_id="om_f"))
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][2], "fwd body\n\n---\n\nmy take")
        self.assertEqual(gateway.FORWARD_COALESCE._pending, {})

    def test_reply_quote_and_companion_mark(self):
        self.process(
            harness.make_event("om_2", content='{"text": "reply"}',
                               parent_id="om_p"),
            fetch_parent=lambda pid: ("text", '{"text": "quoted"}'))
        self.assertIn('[Replying to: "quoted"]', self.rows()[0][2])
        self.assertIn((DM, "om_p"), gateway.FORWARD_COALESCE._companions)

    def test_parent_is_self_ignored(self):
        self.process(harness.make_event("om_1", parent_id="om_1"))
        self.assertEqual(self.rows()[0][2], "hello")

    def test_create_time_seconds_and_invalid(self):
        now_s = int(time.time())
        self.process(harness.make_event("om_s", create_time=now_s))
        row = self.conn.execute(
            "SELECT create_time_ms FROM messages WHERE message_id='om_s'"
        ).fetchone()
        self.assertEqual(row[0], now_s * 1000)
        self.process(harness.make_event("om_bad", create_time="bad"))
        row = self.conn.execute(
            "SELECT create_time_ms FROM messages WHERE message_id='om_bad'"
        ).fetchone()
        self.assertEqual(row[0], 0)

    def test_on_message_serial_submit(self):
        captured = {}
        with mock.patch.object(gateway, "run_serial_per_chat",
                               side_effect=lambda c, fn:
                               captured.update(chat=c, fn=fn)):
            gateway.on_message(harness.make_event("om_1"))
            self.assertEqual(captured["chat"], DM)
            captured["fn"]()
            ev = harness.make_event("om_2")
            ev.event.message.chat_id = ""
            gateway.on_message(ev)
            self.assertEqual(captured["chat"], "default")
        self.assertEqual(len(self.rows()), 1)
        self.assertGreater(gateway.WSS_STATUS.data["last_event_at"], 0)


class TestCardAction(GatewayBase):
    def test_success_and_dup_processing_done(self):
        r1 = gateway.on_card_action(harness.make_card_event())
        self.assertEqual(r1.toast.content, "已收到，正在处理")
        self.assertEqual(r1.toast.type, "info")
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        content = json.loads(rows[0][2])
        self.assertEqual(content["kind"], "card_action")
        self.assertEqual(content["action_id"], "act1")
        self.assertEqual(content["callback_token"], "cb-token")
        r2 = gateway._process_card_action(harness.make_card_event())
        self.assertEqual(r2.toast.content, "已在处理中")
        self.conn.execute("UPDATE card_actions SET status='done'")
        self.conn.commit()
        r3 = gateway._process_card_action(harness.make_card_event())
        self.assertEqual(r3.toast.content, "已处理过")
        self.assertEqual(len(self.rows()), 1)

    def test_failed_allows_reclick(self):
        gateway._process_card_action(harness.make_card_event())
        self.conn.execute("UPDATE card_actions SET status='failed'")
        self.conn.commit()
        ev = harness.make_card_event()
        ev.event_id = "ev-retry"
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "已收到，正在处理")
        self.assertEqual(len(self.rows()), 2)
        status = self.conn.execute(
            "SELECT status FROM card_actions").fetchone()[0]
        self.assertEqual(status, "processing")

    def test_nonwhitelist_operator(self):
        r = gateway._process_card_action(
            harness.make_card_event(operator="ou_stranger"))
        self.assertEqual(r.toast.content, "你没有权限操作这张卡片")
        self.assertEqual(self.rows(), [])

    def test_missing_ids(self):
        r = gateway._process_card_action(
            harness.make_card_event(open_message_id=""))
        self.assertEqual(r.toast.content, "这张卡片无法操作")
        r = gateway._process_card_action(
            harness.make_card_event(action_id=""))
        self.assertEqual(r.toast.content, "这张卡片无法操作")

    def test_malformed_events(self):
        # event 为 None
        r = gateway._process_card_action(
            types.SimpleNamespace(event=None, event_id="e1"))
        self.assertEqual(r.toast.content, "你没有权限操作这张卡片")
        # value 非 dict
        ev = harness.make_card_event()
        ev.event.action.value = "not-dict"
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "这张卡片无法操作")
        # context 缺失
        ev = harness.make_card_event()
        ev.event.context = None
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "这张卡片无法操作")
        # operator 缺失
        ev = harness.make_card_event()
        ev.event.operator = None
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "你没有权限操作这张卡片")
        # action 缺失
        ev = harness.make_card_event()
        ev.event.action = None
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "这张卡片无法操作")

    def test_no_event_id_uses_synthetic(self):
        ev = harness.make_card_event()
        ev.event_id = ""
        r = gateway._process_card_action(ev)
        self.assertEqual(r.toast.content, "已收到，正在处理")
        self.assertTrue(self.rows()[0][0].startswith("card-om_card:act1-"))

    def test_enqueue_dup_still_toast_success(self):
        self.insert("ev-act1", content="pre-existing")
        r = gateway._process_card_action(harness.make_card_event())
        self.assertEqual(r.toast.content, "已收到，正在处理")
        self.assertEqual(len(self.rows()), 1)

    def test_toast_response(self):
        r = gateway._toast_response("hi")
        self.assertEqual((r.toast.type, r.toast.content), ("info", "hi"))


class TestLockAndMain(GatewayBase):
    def test_single_instance_lock(self):
        path = os.path.join(self.tmp, "gateway.lock")
        f = gateway._acquire_single_instance_lock(path)
        self.assertIsNotNone(f)
        with self.assertRaises(RuntimeError):
            gateway._acquire_single_instance_lock(path)
        f.close()
        f2 = gateway._acquire_single_instance_lock(path)
        f2.close()

    def test_lock_fcntl_unavailable(self):
        with mock.patch.dict(sys.modules, {"fcntl": None}):
            self.assertIsNone(gateway._acquire_single_instance_lock(
                os.path.join(self.tmp, "x.lock")))

    def _main_mocks(self, prune=2, frames=(1, 100), backfill=None,
                    backfill_exc=None):
        self.fake_gateway_file()
        gateway.SHUNT.bot_open_id = BOT
        patches = [
            mock.patch.object(gateway.SHUNT, "initialize"),
            mock.patch.object(gateway, "prune_old_messages",
                              return_value=prune),
            mock.patch.object(gateway, "prune_old_frames",
                              return_value=frames),
            mock.patch.object(
                gateway, "run_backfill_all",
                side_effect=backfill_exc,
                return_value=backfill or {"total_enqueued": 0}),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        return patches

    def test_main_assembly_to_ws_start(self):
        self._main_mocks()
        gateway.main()
        self.assertEqual(len(harness.LARK.ws.Client.instances), 1)
        ws = harness.LARK.ws.Client.instances[0]
        self.assertTrue(ws.started)
        self.assertEqual(ws.app_id, "cli_fake")
        self.assertIsNotNone(ws.event_handler)
        ws.on_reconnecting()
        self.assertFalse(gateway.WSS_STATUS.data["connected"])
        ws.on_reconnected()
        self.assertTrue(gateway.WSS_STATUS.data["connected"])
        self.assertEqual(gateway.WSS_STATUS.data["conn_id"], "conn-fake")
        self.assertEqual(gateway.WSS_STATUS.data["last_backfill"],
                         {"total_enqueued": 0})
        self.assertTrue(os.path.isdir(gateway.CONFIG.download_dir))
        self.assertTrue(os.path.exists(os.path.join(self.tmp,
                                                    "gateway.lock")))

    def test_main_prune_and_backfill_failures_swallowed(self):
        self._main_mocks(prune=0, frames=(0, 0),
                         backfill_exc=RuntimeError("backfill down"))
        with mock.patch.object(gateway, "prune_old_messages",
                               side_effect=RuntimeError("prune down")), \
                mock.patch.object(gateway, "prune_old_frames",
                                  side_effect=RuntimeError("frames down")):
            gateway.main()
        self.assertTrue(harness.LARK.ws.Client.instances[0].started)

    def test_main_empty_allowlist_refuses(self):
        with mock.patch.dict(os.environ, {"ALLOWED_OPEN_IDS": "",
                                          "ALLOW_ALL": ""}):
            with self.assertRaises(SystemExit):
                gateway.main()
        self.assertEqual(harness.LARK.ws.Client.instances, [])

    def test_main_allow_all_starts(self):
        self._main_mocks()
        with mock.patch.dict(os.environ, {"ALLOWED_OPEN_IDS": "",
                                          "ALLOW_ALL": "1"}):
            gateway.main()
        self.assertTrue(harness.LARK.ws.Client.instances[0].started)

    def test_main_missing_credentials(self):
        self.fake_gateway_file()
        gateway.CONFIG.app_id = ""
        with self.assertRaises(SystemExit):
            gateway.main()
        gateway.CONFIG.app_id = "cli_fake"
        gateway.CONFIG.app_secret = ""
        with self.assertRaises(SystemExit):
            gateway.main()


if __name__ == "__main__":
    unittest.main()
