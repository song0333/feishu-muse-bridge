"""延迟探针事件表（2026-12-13 异常可定位升级）。

messages 表只有单点时间戳列，答不了「哪一步慢、工具跑了
多久、发送重试几次」。probe_events 逐事件落一行：
enqueued/typing_ack/claimed/first_action/tool_start/tool_end/
gen_done/reply_started/first_frame/finalized/send_receipt/
send_retry/heartbeat/rollover/orphan_closed/released_stale。
detail 只记短标签（工具名/次数），不记正文与凭证。
"""
import json
import sqlite3
import time

EVENTS = (
    "enqueued", "typing_ack", "claimed", "first_action",
    "tool_start", "tool_end", "gen_done", "reply_started",
    "first_frame", "finalized", "send_receipt", "send_retry",
    "heartbeat", "rollover", "orphan_closed", "released_stale",
    "interim", "guard_blocked", "watchdog_progress",
    "approval_wait", "approval_resolved",
    "sleep_start", "sleep_end", "wake_greeting",
    "no_receiver", "simple_trimmed", "context_usage",
)

DDL = """
CREATE TABLE IF NOT EXISTS probe_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    row_id INTEGER NOT NULL DEFAULT 0,
    event TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
)
"""


def ensure_table(conn):
    conn.execute(DDL)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_probe_row "
        "ON probe_events(row_id, ts_ms)")


def record(conn, row_id, event, detail="", ts_ms=None):
    """记一事件（不 commit，调用方事务内）。未知事件忽略。"""
    if event not in EVENTS:
        return False
    ensure_table(conn)
    conn.execute(
        "INSERT INTO probe_events(row_id,event,ts_ms,detail) "
        "VALUES(?,?,?,?)",
        (int(row_id or 0), event,
         int(ts_ms if ts_ms is not None else time.time() * 1000),
         str(detail or "")[:120]))
    return True


def record_path(db_path, row_id, event, detail="", ts_ms=None):
    """独立连接记一事件并 commit；失败静默（探针不阻塞主流程）。"""
    try:
        conn = sqlite3.connect(db_path, timeout=5)
        try:
            ok = record(conn, row_id, event, detail, ts_ms)
            conn.commit()
            return ok
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def tool_durations(events):
    """tool_start/tool_end 按 detail(工具名) 配对，返回
    [(工具名, 秒)]；未闭合的 start 以最后事件时间为终点标 *。"""
    open_starts = {}
    out = []
    last_ts = 0
    for ev in events:
        ts = int(ev.get("ts_ms") or 0)
        last_ts = max(last_ts, ts)
        name = ev.get("detail") or "tool"
        if ev.get("event") == "tool_start":
            open_starts.setdefault(name, []).append(ts)
        elif ev.get("event") == "tool_end":
            starts = open_starts.get(name) or []
            if starts:
                out.append((name, (ts - starts.pop(0)) / 1000))
    for name, starts in open_starts.items():
        for ts in starts:
            if last_ts > ts:
                out.append((name + "*", (last_ts - ts) / 1000))
    return sorted(out, key=lambda x: -x[1])


def detail_json(obj):
    return json.dumps(obj, ensure_ascii=False)[:120]
