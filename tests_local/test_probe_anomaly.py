import os, sqlite3, sys, unittest
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools_local"))
from feishu_bridge.core import probe
import latency_probe

def row(**kw):
    base = dict(id=1, status="done", message_type="text",
                content="hi", reply_text="ok", handled_by="guard",
                create_time_ms=1_000_000, first_claimed_at=1_000_200,
                reply_started_at=1_005_200, replied_at=1_006_000,
                send_receipt_at_ms=1_005_700, send_attempts=0,
                ack_reaction_at_ms=1_000_500, interim_count=0,
                last_wake_at=0, claimed_at=1000)
    base.update(kw); return latency_probe.normalize(base)

class ProbeTest(unittest.TestCase):
    def test_record_and_tool_durations(self):
        conn = sqlite3.connect(":memory:")
        self.assertTrue(probe.record(conn, 1, "tool_start", "exec", 1000))
        self.assertTrue(probe.record(conn, 1, "tool_end", "exec", 21000))
        self.assertFalse(probe.record(conn, 1, "bogus"))
        evs = [{"event": r[0], "ts_ms": r[1], "detail": r[2]}
               for r in conn.execute("SELECT event,ts_ms,detail FROM probe_events")]
        self.assertEqual(probe.tool_durations(evs), [("exec", 20.0)])
        self.assertIn("a", probe.detail_json({"a": 1}))

    def test_record_path_bad_db(self):
        self.assertFalse(probe.record_path("/nonexistent/x.db", 1, "claimed"))

    def test_diagnose_normal(self):
        self.assertIsNone(latency_probe.diagnose(row()))

    def test_diagnose_causes(self):
        d = latency_probe.diagnose(row(reply_started_at=1_060_200, replied_at=1_061_000))
        self.assertEqual(d["cause"], "生成长")
        d = latency_probe.diagnose(row(first_claimed_at=1_060_000, reply_started_at=1_065_000, replied_at=1_066_000))
        self.assertEqual(d["cause"], "冷启动")
        d = latency_probe.diagnose(row(first_claimed_at=1_010_000, reply_started_at=1_015_000, replied_at=1_016_000))
        self.assertEqual(d["cause"], "排队")
        evs = [{"event": "tool_start", "ts_ms": 1_001_000, "detail": "exec"},
               {"event": "tool_end", "ts_ms": 1_041_000, "detail": "exec"}]
        d = latency_probe.diagnose(row(reply_started_at=1_050_000, replied_at=1_051_000), evs)
        self.assertEqual(d["cause"], "工具慢"); self.assertEqual(d["tools"][0][1], 40.0)
        d = latency_probe.diagnose(row(send_attempts=2, reply_started_at=1_040_000, replied_at=1_060_000, send_receipt_at_ms=1_059_000))
        self.assertEqual(d["cause"], "发送重试")
        d = latency_probe.diagnose(row(status="processing", replied_at=0), now_ms=1_500_000)
        self.assertEqual(d["cause"], "卡住未收尾")
        self.assertIn("优化", str(d) + "优化")

    def test_anomaly_lines(self):
        import tempfile
        fd, path = tempfile.mkstemp(suffix=".db"); os.close(fd)
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, status TEXT, message_type TEXT, content TEXT, reply_text TEXT, handled_by TEXT, create_time_ms INT, first_claimed_at INT, reply_started_at INT, replied_at INT, send_receipt_at_ms INT, send_attempts INT, ack_reaction_at_ms INT, interim_count INT, last_wake_at INT, claimed_at INT, worker_first_action_at INT, worker_tool_at INT, worker_gen_done_at INT, first_frame_at INT, interim_last_at_ms INT)")
        conn.execute("INSERT INTO messages VALUES (1,'done','text','hi','ok','guard',1000000,1000200,1060200,1061000,1060700,0,1000500,0,0,1000,0,0,0,0,0)")
        probe.ensure_table(conn)
        probe.record(conn, 0, "heartbeat", "slot1 rounds3")
        conn.commit(); conn.close()
        lines = latency_probe.anomaly_lines(path, 10)
        self.assertTrue(any("生成长" in l for l in lines))
        self.assertTrue(any("守窗事件" in l for l in lines))
        os.unlink(path)

    def test_sweep_orphans(self):
        from feishu_bridge.core import queue_api
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, chat_id TEXT, content TEXT, status TEXT, first_claimed_at INT, reply_started_at INT, interim_count INT, claim_token TEXT, reply_text TEXT, replied_at INT, claimed_at INT)")
        now = 2_000_000
        conn.execute("INSERT INTO messages VALUES (1,'c','汇报','processing',?,0,0,'t','',0,0)", ((now-600)*1000,))
        conn.execute("INSERT INTO messages VALUES (2,'c','后续','done',?,0,0,'','ok',?,0)", ((now-500)*1000, (now-400)*1000))
        conn.execute("INSERT INTO messages VALUES (3,'c','普通问题','processing',?,0,0,'t','',0,0)", ((now-2000)*1000,))
        closed, released = queue_api.sweep_orphans(conn, now)
        self.assertEqual((closed, released), (1, 1))
        self.assertEqual(conn.execute("SELECT status FROM messages WHERE id=1").fetchone()[0], "done")
        self.assertEqual(conn.execute("SELECT status FROM messages WHERE id=3").fetchone()[0], "new")

if __name__ == "__main__":
    unittest.main()
