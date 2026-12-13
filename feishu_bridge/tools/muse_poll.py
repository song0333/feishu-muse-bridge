"""
轮询演示：Muse 定时任务应该做的事的本机版。

    python3 -m feishu_bridge.tools.muse_poll

它只读队列、打印待处理消息，不会真的调 Muse——
因为 Muse 没有“外部程序把消息推给它”的 inbound API。
生产流程是：Muse 的定时任务在 Muse 里每 3-5 分钟跑一次，
调 queue_api.py 的 GET /queue/new，生成回复，
再调 POST /queue/<id>/reply。
"""

import json
import os
import sqlite3

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))
except ImportError:
    pass

_BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_raw_db = os.environ.get("QUEUE_DB", "")
DB_PATH = _raw_db if os.path.isabs(_raw_db) else os.path.join(_BRIDGE_DIR, _raw_db or "messages.db")


def main():
    if not os.path.exists(DB_PATH):
        print(f"队列还不存在：{DB_PATH}，先跑 gateway.py 并在飞书里发一条消息。")
        return
    conn = sqlite3.connect(DB_PATH, timeout=10)  # #11：与网关同款 timeout
    rows = conn.execute(
        "SELECT id, message_id, chat_id, open_id, message_type, content, created_at "
        "FROM messages WHERE status='new' ORDER BY id ASC"
    ).fetchall()
    if not rows:
        print("队列里没有新消息。")
        return
    for row in rows:
        print(json.dumps(dict(zip(
            ["id", "message_id", "chat_id", "open_id", "message_type", "content", "created_at"],
            row)), ensure_ascii=False))


if __name__ == "__main__":
    main()
