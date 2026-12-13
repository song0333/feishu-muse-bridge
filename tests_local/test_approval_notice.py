import harness  # noqa: F401
import os, sqlite3, sys, tempfile, time, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from feishu_bridge.core import queue_api
from feishu_bridge.core.card_kit import build_approval_notice_card


class ApprovalNoticeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = os.path.join(self.tmp, "m.db")
        queue_api.DB_PATH = self.db
        conn = sqlite3.connect(self.db)
        conn.execute("""CREATE TABLE messages (id INTEGER PRIMARY KEY,
          chat_id TEXT, open_id TEXT, content TEXT, message_type TEXT,
          status TEXT, claim_token TEXT, first_claimed_at INTEGER,
          interim_count INTEGER, first_frame_at INTEGER,
          watchdog_progress_at_ms INTEGER DEFAULT 0,
          watchdog_alert_at_ms INTEGER DEFAULT 0, claimed_at INTEGER)""")
        self.now = int(time.time())
        conn.execute(
            "INSERT INTO messages VALUES (1,'oc_dm','ou_owner','hi','text',"
            "'processing','tok',?,0,0,0,0,?)",
            ((self.now - 130) * 1000, self.now))
        conn.commit(); conn.close()
        # ensure_columns 补审批列（与生产迁移同路）
        queue_api._connect().close()
        self.sent = []

    def fake_send(self, chat_id, open_id, subject, impact, state,
                  wait_secs, scope):
        self.sent.append((subject, impact, state, wait_secs))
        return True

    def test_wait_dedupe_resolved_wait_secs_and_probe(self):
        st, body = queue_api.record_approval(
            1, "tok", "wait", subject="删除私仓", impact="不可恢复",
            send_card=self.fake_send, now=self.now)
        self.assertEqual(st, 200)
        self.assertTrue(body["sent_to_feishu"])
        st, body = queue_api.record_approval(
            1, "tok", "wait", subject="删除私仓",
            send_card=self.fake_send, now=self.now + 5)
        self.assertTrue(body["deduped"])
        self.assertEqual(len(self.sent), 1)  # 去重不重发
        st, body = queue_api.record_approval(
            1, "tok", "resolved", result="已批准，正在执行",
            send_card=self.fake_send, now=self.now + 95)
        self.assertEqual(st, 200)
        self.assertEqual(body["wait_secs"], 95)
        self.assertEqual(self.sent[-1][2], "resolved")
        conn = sqlite3.connect(self.db)
        events = [r[0] for r in conn.execute(
            "SELECT event FROM probe_events WHERE row_id=1 "
            "ORDER BY id")]
        conn.close()
        self.assertEqual(events, ["approval_wait", "approval_resolved"])

    def test_bad_token_and_state(self):
        st, _ = queue_api.record_approval(
            1, "wrong", "wait", subject="x", send_card=self.fake_send)
        self.assertEqual(st, 409)
        st, _ = queue_api.record_approval(
            1, "tok", "approve", send_card=self.fake_send)
        self.assertEqual(st, 400)  # 飞书不能批准，只通知

    def test_card_text_says_app_only(self):
        card = build_approval_notice_card("花钱下单", "扣款")
        text = card["body"]["elements"][0]["content"]
        self.assertIn("Muse App", text)
        self.assertIn("飞书这边点不了", text)
        self.assertIn("花钱下单", text)

    def test_watchdog_alert_carries_approval_hint(self):
        queue_api.record_approval(
            1, "tok", "wait", subject="删除私仓",
            send_card=self.fake_send, now=self.now - 100)
        texts = []
        prog, alert = queue_api.watchdog_once(
            self.now,
            send_text=lambda c, t, s: texts.append(t) or True,
            send_options=lambda c, o, r, opts: True)
        self.assertEqual(alert, 1)
        self.assertIn("等你批准", texts[0])
        self.assertIn("Muse App", texts[0])

    def test_probe_diagnose_approval_cause(self):
        sys.path.insert(0, os.path.join(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))), "tools_local"))
        import latency_probe
        row = {"id": 1, "status": "done", "create_time_ms": 1000,
               "first_claimed_at": 2000, "reply_started_at": 200000,
               "replied_at": 201000, "content": "x",
               "approval_wait_at_ms": 3000,
               "approval_resolved_at_ms": 183000}
        d = latency_probe.diagnose(row, [], now_ms=201000)
        self.assertEqual(d["cause"], "审批等待")
        self.assertEqual(d["segments"]["审批等待"], 180.0)


if __name__ == "__main__":
    unittest.main()
