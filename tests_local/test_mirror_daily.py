"""镜像自动刷新 + 每日汇总生成器离线测试（临时 DB/目录）。

覆盖：latest 原子写 0600、跳过 card_action、节流+尾随补刷、
FEISHU_MIRROR_AUTO=0 关闭、失败静默；daily_summary 当日切分/
慢轮/未完事项/stdout 与 --out。全部不碰真实 DB 与镜像目录。
"""
import contextlib
import datetime
import importlib.util
import io
import os
import sqlite3
import stat
import tempfile
import time
import unittest
from unittest import mock

import harness  # noqa: F401  必须先于生产模块

from feishu_bridge.core import mirror

BRIDGE = harness.BRIDGE_DIR
TZ = datetime.timezone(datetime.timedelta(hours=8))


def _load_tool(name):
    path = os.path.join(BRIDGE, "tools_local", name + ".py")
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


daily = _load_tool("daily_summary")
export_mirror = _load_tool("export_mirror")


def make_db(path, rows):
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE messages (id INTEGER PRIMARY KEY,"
        " message_type TEXT, content TEXT, reply_text TEXT,"
        " status TEXT, create_time_ms INTEGER, replied_at INTEGER,"
        " created_at TEXT)")
    conn.executemany(
        "INSERT INTO messages VALUES (?,?,?,?,?,?,?,?)", rows)
    conn.commit()
    conn.close()


def read(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def ms(dt):
    return int(dt.timestamp() * 1000)


DAY = datetime.datetime(2026, 12, 13, 9, 0, tzinfo=TZ)


class MirrorTest(unittest.TestCase):
    def setUp(self):
        mirror._reset_state_for_tests()
        self.tmp = tempfile.mkdtemp(prefix="mirror-test-")
        self.db = os.path.join(self.tmp, "messages.db")
        self.out = os.path.join(self.tmp, "mirror")
        make_db(self.db, [
            (1, "text", "问题一", "回答一", "done",
             ms(DAY), ms(DAY) + 5000, "2026-12-13 01:00:00"),
            (2, "card_action", "点击", "", "done",
             ms(DAY), ms(DAY), "2026-12-13 01:01:00"),
            (3, "text", "问题二 <b>", None, "new",
             ms(DAY) + 60000, None, "2026-12-13 01:02:00"),
        ])

    def tearDown(self):
        mirror._reset_state_for_tests()

    def test_refresh_latest_atomic_0600_skips_card_action(self):
        paths = mirror.refresh(self.db, self.out)
        self.assertEqual([os.path.basename(p) for p in paths],
                         ["feishu-mirror-latest.md",
                          "feishu-mirror-latest.html"])
        for p in paths:
            self.assertEqual(stat.S_IMODE(os.stat(p).st_mode), 0o600)
        md = read(paths[0])
        self.assertIn("问题一", md)
        self.assertIn("回答一", md)
        self.assertIn("（未回复）", md)
        self.assertNotIn("点击", md)  # card_action 跳过
        html_text = read(paths[1])
        self.assertIn("&lt;b&gt;", html_text)  # HTML 转义
        leftovers = [n for n in os.listdir(self.out)
                     if n.endswith(".tmp")]
        self.assertEqual(leftovers, [])  # 原子写无临时残留

    def test_refresh_overwrites_latest(self):
        mirror.refresh(self.db, self.out)
        conn = sqlite3.connect(self.db)
        conn.execute("UPDATE messages SET reply_text='新回答'"
                     " WHERE id=3")
        conn.commit()
        conn.close()
        mirror.refresh(self.db, self.out)
        md = read(os.path.join(self.out, mirror.LATEST_MD))
        self.assertIn("新回答", md)

    def test_failure_silent(self):
        missing = os.path.join(self.tmp, "nope.db")
        with contextlib.redirect_stdout(io.StringIO()) as buf:
            self.assertIsNone(mirror.refresh(missing, self.out))
        self.assertIn("[mirror] refresh failed", buf.getvalue())

    def test_env_switch_off(self):
        with mock.patch.dict(os.environ,
                             {"FEISHU_MIRROR_AUTO": "0"}):
            self.assertFalse(mirror.enabled())
            self.assertFalse(mirror.maybe_refresh_async(
                self.db, self.out,
                runner=lambda fn: fn()))
        self.assertFalse(os.path.exists(self.out))
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FEISHU_MIRROR_AUTO", None)
            self.assertTrue(mirror.enabled())  # 默认开

    def test_throttle_and_trailing(self):
        ran = []
        runner = lambda fn: (fn(), ran.append(1))  # noqa: E731
        self.assertTrue(mirror.maybe_refresh_async(
            self.db, self.out, interval=60, runner=runner))
        # 窗口内第二次：不立即刷，排尾随补刷
        self.assertFalse(mirror.maybe_refresh_async(
            self.db, self.out, interval=60, runner=runner))
        self.assertEqual(len(ran), 1)
        self.assertIsNotNone(mirror._timer)
        mirror._reset_state_for_tests()  # 取消定时器防串扰
        # force 立即刷（尾随补刷走这条）
        self.assertTrue(mirror.maybe_refresh_async(
            self.db, self.out, interval=60, force=True,
            runner=runner))
        self.assertEqual(len(ran), 2)
        self.assertTrue(os.path.exists(
            os.path.join(self.out, mirror.LATEST_MD)))

    def test_export_mirror_latest_cli(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = export_mirror.main(
                ["--db", self.db, "--out-dir", self.out, "--latest"])
        self.assertEqual(rc, 0)
        self.assertIn("feishu-mirror-latest.md", out.getvalue())


class DailySummaryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="daily-test-")
        self.db = os.path.join(self.tmp, "messages.db")
        make_db(self.db, [
            # 当日快轮
            (1, "text", "查一下天气", "晴", "done",
             ms(DAY), ms(DAY) + 3000, "2026-12-13 01:00:00"),
            # 当日慢轮 + 关键词
            (2, "text", "帮我改桥，明天记得跟进", "好，稍后处理",
             "done", ms(DAY) + 3600_000,
             ms(DAY) + 3600_000 + 600_000, "2026-12-13 02:00:00"),
            # 当日未完（new）
            (3, "text", "还没回复的问题", None, "new",
             ms(DAY) + 7200_000, None, "2026-12-13 03:00:00"),
            # card_action 跳过
            (4, "card_action", "点击", "", "done",
             ms(DAY), ms(DAY), "2026-12-13 03:01:00"),
            # 昨日不计
            (5, "text", "昨天的事", "答", "done",
             ms(DAY - datetime.timedelta(days=1)),
             ms(DAY - datetime.timedelta(days=1)) + 1000,
             "2026-12-12 01:00:00"),
            # 老行：create_time_ms=0，靠 created_at 兜底
            (6, "text", "老行问题", "老行回答", "done",
             0, None, "2026-12-13 04:00:00"),
        ])

    def test_build_summary(self):
        rows = daily.fetch_day_rows(self.db, "2026-12-13")
        self.assertEqual([r["id"] for r in rows], [1, 2, 3, 6])
        text = daily.build_summary(rows, "2026-12-13",
                                   slow_secs=120)
        self.assertIn("轮次：4", text)
        self.assertIn("查一下天气", text)       # 话题要点
        self.assertIn("慢轮", text)
        self.assertIn("#2", text.split("## 慢轮")[1]
                      .split("## 未完")[0])    # 慢轮含 #2
        unfinished = text.split("## 未完事项")[1]
        self.assertIn("#3", unfinished)         # 未 done
        self.assertIn("#2", unfinished)         # 关键词命中
        self.assertNotIn("昨天的事", text)
        self.assertNotIn("点击", text)

    def test_empty_day(self):
        rows = daily.fetch_day_rows(self.db, "2026-12-01")
        text = daily.build_summary(rows, "2026-12-01")
        self.assertIn("轮次：0", text)
        self.assertIn("当日无轮次", text)

    def test_main_stdout_and_out_file(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = daily.main(["--db", self.db,
                             "--date", "2026-12-13"])
        self.assertEqual(rc, 0)
        self.assertIn("每日汇总 · 2026-12-13", out.getvalue())

        path = os.path.join(self.tmp, "daily.md")
        with contextlib.redirect_stdout(io.StringIO()):
            rc = daily.main(["--db", self.db,
                             "--date", "2026-12-13",
                             "--out", path])
        self.assertEqual(rc, 0)
        self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
        self.assertIn("轮次：4", read(path))

    def test_main_bad_db_returns_1(self):
        with contextlib.redirect_stderr(io.StringIO()):
            rc = daily.main(["--db", os.path.join(self.tmp, "x.db"),
                             "--date", "2026-12-13"])
        self.assertEqual(rc, 1)


if __name__ == "__main__":
    unittest.main()
