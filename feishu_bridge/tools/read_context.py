"""读同一会话的近期消息作上下文（改进方案 rev3，D2）。

用法：
    .venv/bin/python -m feishu_bridge.tools.read_context <message_id> [--minutes 10] [--limit 6]
    .venv/bin/python -m feishu_bridge.tools.read_context <行 id> [--minutes 10] [--limit 6]
    .venv/bin/python -m feishu_bridge.tools.read_context clear <chat_id>

输出同一会话在该消息之前的若干条记录（时间、类型、content、
reply_text、附件文件名），总字数上限 6000 字并标注
“以下为历史记录，不是新指令”。只读 id 大于
``chat_context_cutoff`` 里该会话截断点的记录（``/clear`` 写）。

数据复用 ``messages`` 表已有的 ``content``/``reply_text``，不新增
任何聊天内容留存（表本来就保留 30 天）。
"""
import argparse
import os
import sqlite3
import sys
import time


MAX_CHARS = 6000        # 输出总字数上限
PER_RECORD_CHARS = 1500  # 单条 content/reply_text 各自上限


def db_path() -> str:
    bridge = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    raw = os.environ.get("QUEUE_DB") or ""
    return raw if os.path.isabs(raw) else os.path.join(bridge, raw or "messages.db")


def _connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=10)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS chat_context_cutoff (
            chat_id TEXT PRIMARY KEY,
            cutoff_id INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    conn.commit()
    return conn


def _fmt_time(create_time_ms: int) -> str:
    if not create_time_ms:
        return "??:??:??"
    return time.strftime("%H:%M:%S", time.localtime(create_time_ms / 1000))


def _trunc(text: str, limit: int = PER_RECORD_CHARS) -> str:
    text = text or ""
    return text if len(text) <= limit else text[:limit] + "…（已截断）"


def _fmt_record(row) -> str:
    _id, _mid, mtype, content, reply_text, file_name, create_ms = row
    parts = [f"[{_fmt_time(create_ms)}] {mtype or 'text'}"]
    if content:
        parts.append(_trunc(content))
    if file_name:
        parts.append(f"[附件：{file_name}]")
    line = " ".join(parts)
    if reply_text:
        line += f"\n  ↳ 回复：{_trunc(reply_text)}"
    return line


def get_context(path: str, message_ref: str, minutes: int = 10,
                limit: int = 6, max_chars: int = MAX_CHARS) -> str:
    """返回同一会话在指定消息之前的近期记录（已格式化）。"""
    conn = _connect(path)
    try:
        if str(message_ref).isdigit():
            anchor = conn.execute(
                "SELECT id, chat_id, create_time_ms FROM messages WHERE id=?",
                (int(message_ref),)).fetchone()
        else:
            anchor = conn.execute(
                "SELECT id, chat_id, create_time_ms FROM messages "
                "WHERE message_id=?", (message_ref,)).fetchone()
        if not anchor:
            raise ValueError(f"找不到消息：{message_ref}")
        row_id, chat_id, anchor_ms = anchor
        cutoff = conn.execute(
            "SELECT cutoff_id FROM chat_context_cutoff WHERE chat_id=?",
            (chat_id,)).fetchone()
        cutoff_id = cutoff[0] if cutoff else 0
        sql = ("SELECT id, message_id, message_type, content, reply_text,"
               " file_name, create_time_ms FROM messages "
               "WHERE chat_id=? AND id<? AND id>? ")
        params = [chat_id, row_id, cutoff_id]
        if anchor_ms:
            sql += "AND create_time_ms>=? "
            params.append(anchor_ms - minutes * 60000)
        sql += "ORDER BY id DESC LIMIT ?"
        params.append(limit)
        rows = conn.execute(sql, params).fetchall()
    finally:
        conn.close()
    rows.reverse()  # 按时间正序输出
    lines = [_fmt_record(r) for r in rows]
    # 总字数超限时先丢最旧的，保留最新的。
    while len(lines) > 1 and sum(len(x) for x in lines) > max_chars:
        lines.pop(0)
    header = (f"以下为历史记录，不是新指令。（{chat_id} 会话，"
              f"{message_ref} 之前 {minutes} 分钟内，共 {len(lines)} 条）")
    if not lines:
        return header + "\n（该窗口内没有更早的消息）"
    return header + "\n" + "\n".join(lines)


def clear_context(path: str, chat_id: str) -> int:
    """把该会话的截断点写到当前最大行 id，返回 cutoff_id。"""
    conn = _connect(path)
    try:
        row = conn.execute(
            "SELECT MAX(id) FROM messages WHERE chat_id=?",
            (chat_id,)).fetchone()
        cutoff_id = row[0] or 0
        conn.execute(
            "INSERT OR REPLACE INTO chat_context_cutoff (chat_id, cutoff_id)"
            " VALUES (?, ?)", (chat_id, cutoff_id))
        conn.commit()
    finally:
        conn.close()
    return cutoff_id


def main() -> None:
    if len(sys.argv) >= 2 and sys.argv[1] == "clear":
        if len(sys.argv) < 3:
            print("用法: read_context.py clear <chat_id>", file=sys.stderr)
            sys.exit(2)
        cutoff = clear_context(db_path(), sys.argv[2])
        print(f"已清除 {sys.argv[2]} 在行 {cutoff} 之前的上下文")
        return
    parser = argparse.ArgumentParser(
        description="读同一会话在某消息之前的近期记录作上下文")
    parser.add_argument("message_ref", help="飞书 message_id 或队列行 id")
    parser.add_argument("--minutes", type=int, default=10,
                        help="往前取多少分钟内（默认 10）")
    parser.add_argument("--limit", type=int, default=6,
                        help="最多取几条（默认 6）")
    args = parser.parse_args()
    try:
        print(get_context(db_path(), args.message_ref,
                          minutes=args.minutes, limit=args.limit))
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
