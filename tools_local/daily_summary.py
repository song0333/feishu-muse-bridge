#!/usr/bin/env python3
"""飞书单聊每日汇总生成器：只读 messages.db -> markdown。

内容：当日轮次与状态分布、话题要点（用户消息首行摘要）、
慢轮（回复耗时超阈值）、未完事项（未 done 的轮次 +
含待办类关键词的轮次）。日期按 Asia/Shanghai 切分，
以 create_time_ms 为准（老行无该值时退回 created_at 日期）；
跳过 card_action 行。

开关说明：本脚本纯手动运行——不建 cron、不发任何消息、
不外发；输出到 stdout，或 --out 写本地文件（0600）。
（镜像自动刷新的开关是 FEISHU_MIRROR_AUTO，见
feishu_bridge/core/mirror.py，与本脚本无关。）

用法：
    .venv/bin/python tools_local/daily_summary.py
    .venv/bin/python tools_local/daily_summary.py --date 2026-12-13
    .venv/bin/python tools_local/daily_summary.py --slow-secs 180 \
        --out ~/workspace/feishu-mirror/daily-2026-12-13.md
"""
import argparse
import datetime
import os
import re
import sqlite3
import sys
import tempfile

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
DB_PATH = os.path.join(BRIDGE_DIR, "messages.db")
TZ = datetime.timezone(datetime.timedelta(hours=8))
DEFAULT_SLOW_SECS = 120
MAX_TOPICS = 30
MAX_LIST = 20
SUMMARY_MAX_CHARS = 80

# 未完事项关键词：用户或回复里出现即列出（人工复核用，宁多勿漏）。
TODO_KEYWORDS = ("待办", "未完", "还没", "尚未", "稍后", "回头",
                 "明天", "记得", "跟进", "待确认", "待处理",
                 "TODO", "todo", "没做完", "下次")


def day_window_ms(date_str):
    """'YYYY-MM-DD'（Asia/Shanghai）-> [start_ms, end_ms)。"""
    day = datetime.datetime.strptime(date_str, "%Y-%m-%d")
    start = day.replace(tzinfo=TZ)
    end = start + datetime.timedelta(days=1)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


def fetch_day_rows(db_path, date_str):
    """只读当日轮次（跳过 card_action），时间正序。

    create_time_ms 落在当日窗口内，或该值为 0/NULL 且
    created_at 日期等于当日（老行兜底，created_at 为 UTC
    文本，可能与上海日期差几小时，仅兜底）。缺列的旧库
    按空值处理，不报错。
    """
    start_ms, end_ms = day_window_ms(date_str)
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True,
                           timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        cols = {r[1] for r in conn.execute(
            "PRAGMA table_info(messages)")}
        # 基础列（message_type/content/reply_text/status/
        # created_at）建表即有；create_time_ms/replied_at 是
        # 后补列，旧库缺列时用常量兜底。
        create_ms = "create_time_ms" if "create_time_ms" in cols \
            else "0"
        replied = "replied_at" if "replied_at" in cols else "NULL"
        rows = conn.execute(
            "SELECT id, message_type, content, reply_text, status,"
            f" {create_ms} AS create_time_ms,"
            f" {replied} AS replied_at, created_at FROM messages"
            " WHERE message_type != 'card_action'"
            f" AND (({create_ms} >= ? AND {create_ms} < ?)"
            f"      OR (({create_ms} IS NULL OR {create_ms} = 0)"
            "          AND substr(created_at, 1, 10) = ?))"
            " ORDER BY id", (start_ms, end_ms, date_str)).fetchall()
    finally:
        conn.close()
    return [dict(r) for r in rows]


def _summary(text, limit=SUMMARY_MAX_CHARS):
    """用户消息摘要：去引用前缀、压空白、取首段截断。"""
    text = re.sub(r'^\[Replying to: ".*?"\]\s*', "",
                  (text or "").strip(), flags=re.S)
    text = " ".join(text.split())
    if len(text) > limit:
        text = text[:limit].rstrip() + "…"
    return text or "（空）"


def _fmt_time(ms):
    if not ms:
        return "--:--"
    return datetime.datetime.fromtimestamp(
        ms / 1000, TZ).strftime("%H:%M")


def _latency_secs(row):
    start, end = row.get("create_time_ms"), row.get("replied_at")
    if not start or not end or end < start:
        return None
    return (end - start) / 1000


def _fmt_secs(secs):
    if secs < 90:
        return f"{secs:.0f} 秒"
    return f"{secs / 60:.1f} 分钟"


def build_summary(rows, date_str, slow_secs=DEFAULT_SLOW_SECS):
    total = len(rows)
    by_status = {}
    for r in rows:
        by_status[r["status"] or "?"] = \
            by_status.get(r["status"] or "?", 0) + 1
    latencies = sorted(s for s in (_latency_secs(r) for r in rows)
                       if s is not None)
    lines = [f"# 飞书单聊每日汇总 · {date_str}", "",
             f"- 轮次：{total}（跳过 card_action）"]
    if by_status:
        dist = "、".join(f"{k} {v}" for k, v in
                         sorted(by_status.items(),
                                key=lambda kv: -kv[1]))
        lines.append(f"- 状态分布：{dist}")
    if latencies:
        median = latencies[len(latencies) // 2]
        lines.append(
            f"- 回复耗时（{len(latencies)} 轮有记录）："
            f"中位 {_fmt_secs(median)}，"
            f"最长 {_fmt_secs(latencies[-1])}")
    lines += ["", "## 话题要点（用户消息摘要）", ""]
    if rows:
        for r in rows[:MAX_TOPICS]:
            lines.append(f"- {_fmt_time(r['create_time_ms'])}"
                         f" #{r['id']} {_summary(r['content'])}")
        if total > MAX_TOPICS:
            lines.append(f"- …（其余 {total - MAX_TOPICS} 轮略）")
    else:
        lines.append("- （当日无轮次）")

    slow = [(s, r) for r in rows
            if (s := _latency_secs(r)) is not None and s > slow_secs]
    slow.sort(key=lambda t: -t[0])
    lines += ["", f"## 慢轮（>{_fmt_secs(slow_secs)}，"
              f"共 {len(slow)} 轮）", ""]
    if slow:
        for secs, r in slow[:MAX_LIST]:
            lines.append(f"- #{r['id']} {_fmt_time(r['create_time_ms'])}"
                         f" 耗时 {_fmt_secs(secs)}："
                         f"{_summary(r['content'])}")
    else:
        lines.append("- （无）")

    unfinished = []
    for r in rows:
        reasons = []
        if (r["status"] or "") != "done":
            reasons.append(f"状态 {r['status'] or '?'}")
        text = f"{r['content'] or ''}\n{r['reply_text'] or ''}"
        hits = [k for k in TODO_KEYWORDS if k in text]
        if hits:
            reasons.append("关键词 " + "/".join(hits[:3]))
        if reasons:
            unfinished.append((r, "；".join(reasons)))
    lines += ["", f"## 未完事项（共 {len(unfinished)} 项，"
              "关键词命中需人工复核）", ""]
    if unfinished:
        for r, reason in unfinished[:MAX_LIST]:
            lines.append(f"- #{r['id']} {_fmt_time(r['create_time_ms'])}"
                         f"（{reason}）：{_summary(r['content'])}")
        if len(unfinished) > MAX_LIST:
            lines.append(
                f"- …（其余 {len(unfinished) - MAX_LIST} 项略）")
    else:
        lines.append("- （无）")
    return "\n".join(lines) + "\n"


def _atomic_write_0600(path, text):
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory,
                               prefix=".daily-summary-",
                               suffix=".tmp")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="飞书单聊每日汇总（只读 DB，手动运行，"
                    "不建 cron、不发消息）")
    parser.add_argument(
        "--date", default=datetime.datetime.now(TZ)
        .strftime("%Y-%m-%d"),
        help="日期 YYYY-MM-DD（Asia/Shanghai，默认今天）")
    parser.add_argument("--db", default=DB_PATH)
    parser.add_argument("--slow-secs", type=float,
                        default=DEFAULT_SLOW_SECS,
                        help=f"慢轮阈值秒（默认 {DEFAULT_SLOW_SECS}）")
    parser.add_argument("--out", default="",
                        help="写到本地文件（0600）；缺省打 stdout")
    args = parser.parse_args(argv)
    try:
        rows = fetch_day_rows(args.db, args.date)
    except (sqlite3.Error, ValueError) as exc:
        print(f"daily_summary: {exc}", file=sys.stderr)
        return 1
    text = build_summary(rows, args.date, args.slow_secs)
    if args.out:
        _atomic_write_0600(os.path.expanduser(args.out), text)
        print(os.path.expanduser(args.out))
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
