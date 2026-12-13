import os, sqlite3, sys, tempfile, time, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from feishu_bridge.core import queue_api

class GuardWatchdogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = os.path.join(self.tmp, "m.db")
        queue_api.DB_PATH = self.db
        conn = sqlite3.connect(self.db)
        conn.execute("""CREATE TABLE messages (id INTEGER PRIMARY KEY,
          chat_id TEXT, open_id TEXT, content TEXT, message_type TEXT,
          status TEXT, first_claimed_at INTEGER, interim_count INTEGER,
          first_frame_at INTEGER, watchdog_progress_at_ms INTEGER DEFAULT 0,
          watchdog_alert_at_ms INTEGER DEFAULT 0, claimed_at INTEGER)""")
        now = int(time.time())
        self.now = now
        for i, age, interim in ((1, 70, 0), (2, 130, 0), (3, 30, 0), (4, 130, 1)):
            conn.execute("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (i, "oc_x", "ou_x", "hi", "text", "processing",
                 (now-age)*1000, interim, 0, 0, 0, now))
        conn.commit(); conn.close()
        self.texts, self.opts = [], []
    def run_wd(self):
        return queue_api.watchdog_once(
            self.now,
            send_text=lambda c, t, s: self.texts.append(t) or True,
            send_options=lambda c, o, r, opts: self.opts.append(opts) or True)
    def test_progress_60_alert_120_dedupe(self):
        prog, alert = self.run_wd()
        self.assertEqual((prog, alert), (1, 2))  # id1进度, id2/id4异常
        self.assertEqual(len(self.opts), 2)
        prog2, alert2 = self.run_wd()
        self.assertEqual((prog2, alert2), (0, 0))  # 去重
    def test_probe_guard_blocked_cause(self):
        sys.path.insert(0, os.path.join(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))), "tools_local"))
        import latency_probe
        row = {"id": 9, "status": "done", "create_time_ms": 1000,
               "first_claimed_at": 91000, "reply_started_at": 101000,
               "replied_at": 111000, "content": "x"}
        d = latency_probe.diagnose(row, [], now_ms=111000)
        self.assertEqual(d["cause"], "守窗阻塞")
if __name__ == "__main__":
    unittest.main()
