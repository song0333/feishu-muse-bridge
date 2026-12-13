#!/usr/bin/env python3
"""语义 reaction 工具（2026-12-13）：worker 像朋友一样给机主
消息点表情。

用法：
    PYTHONPATH=~/workspace/feishu-muse-bridge \\
      .venv/bin/python -m feishu_bridge.tools.react <row_id> <EMOJI>
    ... react <message_id> <EMOJI>

目标只认队列里机主的入站行（row_id 或其 message_id）：行必须
存在、发送者是机主（guard.is_owner），防对任意消息乱点。
emoji_type 只接受 feishu_api.SEMANTIC_EMOJI_TYPES 白名单
（飞书官方表情文案说明枚举子集，大小写逐字一致；Typing
归 ack 指示专用不在内，与语义表情共存、回复后只删 Typing）。
权限 im:message.reactions:write_only 已开通，不新增权限。
失败打印原因退出 1，不阻塞回复主流程（worker best-effort）。
"""
import os
import sqlite3
import sys

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(
            os.path.abspath(__file__)))), ".env"))
except ImportError:
    pass

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))


def _db_path():
    raw = os.environ.get("QUEUE_DB", "")
    if raw and os.path.isabs(raw):
        return raw
    return os.path.join(BRIDGE_DIR, raw or "messages.db")


def resolve_target(target, db_path=None):
    """row_id 或 message_id -> (message_id, open_id)；找不到
    或非机主行抛 ValueError。"""
    conn = sqlite3.connect(db_path or _db_path(), timeout=5)
    try:
        if str(target).isdigit():
            row = conn.execute(
                "SELECT message_id, open_id FROM messages WHERE id=?",
                (int(target),)).fetchone()
        else:
            row = conn.execute(
                "SELECT message_id, open_id FROM messages "
                "WHERE message_id=?", (str(target),)).fetchone()
    finally:
        conn.close()
    if not row or not row[0]:
        raise ValueError("target row not found in queue")
    from feishu_bridge.core.guard import is_owner
    if not is_owner(row[1] or ""):
        raise ValueError("target is not an owner inbound message")
    return row[0], row[1]


def react(target, emoji_type, db_path=None, add_fn=None,
          token_fn=None):
    """校验并加表情，返回 reaction_id。"""
    from feishu_bridge.core.feishu_api import (
        SEMANTIC_EMOJI_TYPES, add_reaction, get_tenant_access_token)
    if emoji_type not in SEMANTIC_EMOJI_TYPES:
        raise ValueError(
            f"emoji_type not allowed: {emoji_type!r} "
            f"(allowed: {' '.join(sorted(SEMANTIC_EMOJI_TYPES))})")
    message_id, _open_id = resolve_target(target, db_path=db_path)
    token = (token_fn or get_tenant_access_token)()
    return (add_fn or add_reaction)(token, message_id, emoji_type)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    target, emoji_type = argv
    try:
        reaction_id = react(target, emoji_type)
    except Exception as exc:  # noqa: BLE001（best-effort 如实报）
        print(f"react failed: {type(exc).__name__}: {exc}",
              file=sys.stderr)
        return 1
    print(f"react ok emoji={emoji_type} reaction_id={reaction_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
