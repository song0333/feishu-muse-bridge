"""
队列 HTTP API（标准库，无额外依赖），供 Muse 定时任务调用。

    python3 -m feishu_bridge.core.queue_api
    curl -H "X-Api-Key: $QUEUE_API_KEY" http://127.0.0.1:8765/queue/new
    curl -X POST -H "X-Api-Key: $QUEUE_API_KEY" -H "Content-Type: application/json" \
         -d '{"reply_text":"收到，正在处理"}' http://127.0.0.1:8765/queue/1/reply

注意：本机测试用 127.0.0.1 即可。Muse 云端要调到它，必须放到公网 HTTPS
后面并加鉴权，不要把无鉴权的接口暴露到公网。
reply 接口先把回复发回飞书，全部成功后才把消息标记 done；
发送失败时标 send_failed 并记原因，返回 502（可重试，见 #2）。
发之前先认领：POST /queue/<id>/claim（#3，重复认领返回 409）。
回复接口按顺序校验输入（L6）：Content-Length/JSON 解析失败、
reply_text 非字符串/空/超 20000 字符、id 非纯数字都返回 400。

回复发送前统一处理（提取报告第 15、23 节）：
- Markdown 链接规范化（feishu_util.normalize_markdown_links）；
- 按 4000 字 fallback、newline 模式分块，多块依次发送；
- payload 可带 ``mentions``（[{"open_id": ..., "name": ...}]），
  @ 只挂首块，机器人自身会被过滤掉；
- 目标解析：DB 里的 chat_id 按 ``oc_`` → chat_id、``ou_`` → open_id
  归一化；chat_id 目标仍走 gateway.send_text，其余目标走
  feishu_api.send_text_message（gateway.send_text 只支持 chat_id）。

改动 queue_api.py 后需重启本服务才生效（见回报）。
"""

import hmac
import json
import secrets
import os
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))
except ImportError:
    pass


from feishu_bridge.core.feishu_api import (FeishuError, api_request, get_tenant_access_token,
                        is_retryable_send_error, reply_message, send_text_message)
from feishu_bridge.core.feishu_util import (DEFAULT_TEXT_CHUNK_LIMIT, chunk_text,
                         is_short_link_share, make_uuid,
                         normalize_text_link_share, parse_target,
                         strip_markdown)
from feishu_bridge.core import night_sleep as _night
from feishu_bridge.core import probe as _probe
from feishu_bridge.core import guard_health as _gh
from feishu_bridge.core.reply_length import enforce_simple_reply
from feishu_bridge.core.guard import (ensure_mentions_allowed,
                                    ensure_outbound_target, sender_allowed,
                                    tighten_permissions)
from feishu_bridge.tools.mention import (BOT_OPEN_ID, MentionTarget,
                     attach_mentions_first_chunk_only)

_BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_raw_db = os.environ.get("QUEUE_DB", "")
DB_PATH = _raw_db if os.path.isabs(_raw_db) else os.path.join(_BRIDGE_DIR, _raw_db or "messages.db")
HOST = os.environ.get("QUEUE_API_HOST", "127.0.0.1")
PORT = int(os.environ.get("QUEUE_API_PORT", "8765"))
API_KEY = os.environ.get("QUEUE_API_KEY", "")

# 回复最长 20000 字符（L6）；认领超过 5 分钟未完成视为 worker 已崩溃，
# 由 hook 脚本放回 new（#3）；观测最长正常处理 237 秒，300 秒有余量，
# 更长的任务由 worker 调 POST /queue/<id>/renew 续认领。
MAX_REPLY_CHARS = 20000
CLAIM_TIMEOUT_SECS = 300


_MIGRATE_LOCK = threading.Lock()


def ensure_columns(conn):
    """#2/#3 新增列的迁移：gateway.init_db 也做同样检查，这里是
    queue_api 直连旧库时的兜底，否则 UPDATE 新列会报错。
    锁 + duplicate-column 容忍：多线程并发请求时两个连接可能同时
    看到列缺失、同时 ALTER（实测会报 duplicate column）。"""
    with _MIGRATE_LOCK:
        # 启动时直连全新库（messages 表尚不存在）时先建表，否则下面的
        # ALTER 会报 no such table；老库不受影响（IF NOT EXISTS）。
        # 列定义与 gateway.init_db 的建表语句同款。
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id TEXT UNIQUE,
                chat_id TEXT,
                open_id TEXT,
                sender_name TEXT,
                message_type TEXT,
                content TEXT,
                file_key TEXT,
                file_name TEXT,
                status TEXT DEFAULT 'new',
                reply_text TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cols = [row[1] for row in conn.execute("PRAGMA table_info(messages)")]
        for col, ddl in (
            ("send_error", "ALTER TABLE messages ADD COLUMN send_error TEXT"),
            ("sent_chunks", "ALTER TABLE messages ADD COLUMN sent_chunks INTEGER DEFAULT 0"),
            ("claimed_at", "ALTER TABLE messages ADD COLUMN claimed_at INTEGER DEFAULT 0"),
            # P0（phase 2，D-F3-06）：埋点列，与 gateway.init_db 同款。
            ("handled_by", "ALTER TABLE messages ADD COLUMN handled_by TEXT DEFAULT ''"),
            ("replied_at", "ALTER TABLE messages ADD COLUMN replied_at INTEGER"),
            ("intent", "ALTER TABLE messages ADD COLUMN intent TEXT DEFAULT ''"),
            # P1（phase 2，R-F3-01）：来源列，与 gateway.init_db 同款。
            ("source", "ALTER TABLE messages ADD COLUMN source TEXT DEFAULT 'wss'"),
            # P3b（phase 2，§4.5）：快路径失败标记，与 gateway.init_db 同款。
            ("fast_path_failed_at", "ALTER TABLE messages ADD COLUMN fast_path_failed_at INTEGER"),
            # 改进方案 D1：网关加的 Typing 表情 id，与 gateway.init_db 同款。
            ("ack_reaction_id", "ALTER TABLE messages ADD COLUMN ack_reaction_id TEXT DEFAULT ''"),
            # 改进方案 A3：自动重试计数与退避、交 agent 标记，与 gateway.init_db 同款。
            ("send_attempts", "ALTER TABLE messages ADD COLUMN send_attempts INTEGER DEFAULT 0"),
            ("retry_at", "ALTER TABLE messages ADD COLUMN retry_at INTEGER DEFAULT 0"),
            ("first_attempt_at", "ALTER TABLE messages ADD COLUMN first_attempt_at INTEGER DEFAULT 0"),
            ("needs_agent", "ALTER TABLE messages ADD COLUMN needs_agent INTEGER DEFAULT 0"),
            # 每行唤醒退避（2026-12-09 审计）：hook 按行记上次唤醒时间与
            # 次数（last_wake_at / wake_attempts），与 gateway.init_db 同款。
            ("last_wake_at", "ALTER TABLE messages ADD COLUMN last_wake_at INTEGER DEFAULT 0"),
            ("wake_attempts", "ALTER TABLE messages ADD COLUMN wake_attempts INTEGER DEFAULT 0"),
            # 重试耗尽失败告知已发送标记，与
            # gateway.init_db 同款。
            ("failure_notified", "ALTER TABLE messages ADD COLUMN failure_notified INTEGER DEFAULT 0"),
            # Marley P0-3：claim 围栏令牌 + 回复 mentions 存档（重试续发同分块）。
            ("claim_token", "ALTER TABLE messages ADD COLUMN claim_token TEXT DEFAULT ''"),
            ("reply_mentions", "ALTER TABLE messages ADD COLUMN reply_mentions TEXT DEFAULT ''"),
            # 处理中卡片（2026-12-13）：卡片 id/状态/进度节流，
            # 与 gateway.init_db、core.progress_card 同款。
            ("progress_card_message_id", "ALTER TABLE messages ADD COLUMN progress_card_message_id TEXT DEFAULT ''"),
            ("progress_card_state", "ALTER TABLE messages ADD COLUMN progress_card_state TEXT DEFAULT ''"),
            ("progress_updates", "ALTER TABLE messages ADD COLUMN progress_updates INTEGER DEFAULT 0"),
            ("progress_last_at_ms", "ALTER TABLE messages ADD COLUMN progress_last_at_ms INTEGER DEFAULT 0"),
            # CardKit 流式卡实体 id + sequence，与 gateway/core.progress_card 同款。
            ("progress_card_entity_id", "ALTER TABLE messages ADD COLUMN progress_card_entity_id TEXT DEFAULT ''"),
            ("progress_card_seq", "ALTER TABLE messages ADD COLUMN progress_card_seq INTEGER DEFAULT 0"),
            # 延迟埋点（2026-12-13）：首次认领/开始回复/首帧上屏
            # 毫秒时间戳，claimed_at 会被续租覆盖故另设 first_*。
            ("first_claimed_at", "ALTER TABLE messages ADD COLUMN first_claimed_at INTEGER DEFAULT 0"),
            ("reply_started_at", "ALTER TABLE messages ADD COLUMN reply_started_at INTEGER DEFAULT 0"),
            ("first_frame_at", "ALTER TABLE messages ADD COLUMN first_frame_at INTEGER DEFAULT 0"),
            ("worker_first_action_at", "ALTER TABLE messages ADD COLUMN worker_first_action_at INTEGER DEFAULT 0"),
            ("worker_tool_at", "ALTER TABLE messages ADD COLUMN worker_tool_at INTEGER DEFAULT 0"),
            ("worker_gen_done_at", "ALTER TABLE messages ADD COLUMN worker_gen_done_at INTEGER DEFAULT 0"),
            ("ack_reaction_at_ms", "ALTER TABLE messages ADD COLUMN ack_reaction_at_ms INTEGER DEFAULT 0"),
            ("interim_count", "ALTER TABLE messages ADD COLUMN interim_count INTEGER DEFAULT 0"),
            ("interim_last_at_ms", "ALTER TABLE messages ADD COLUMN interim_last_at_ms INTEGER DEFAULT 0"),
            ("interim_text", "ALTER TABLE messages ADD COLUMN interim_text TEXT DEFAULT ''"),
            ("send_receipt_at_ms", "ALTER TABLE messages ADD COLUMN send_receipt_at_ms INTEGER DEFAULT 0"),
            ("watchdog_progress_at_ms", "ALTER TABLE messages ADD COLUMN watchdog_progress_at_ms INTEGER DEFAULT 0"),
            ("watchdog_alert_at_ms", "ALTER TABLE messages ADD COLUMN watchdog_alert_at_ms INTEGER DEFAULT 0"),
            ("approval_wait_at_ms", "ALTER TABLE messages ADD COLUMN approval_wait_at_ms INTEGER DEFAULT 0"),
            ("approval_subject", "ALTER TABLE messages ADD COLUMN approval_subject TEXT DEFAULT ''"),
            ("approval_resolved_at_ms", "ALTER TABLE messages ADD COLUMN approval_resolved_at_ms INTEGER DEFAULT 0"),
        ):
            if col not in cols:
                try:
                    conn.execute(ddl)
                except sqlite3.OperationalError as e:
                    if "duplicate column" not in str(e):
                        raise
        # P3b（phase 2，§4.3/§4.6）：卡片去重表与 interim 去重表，
        # 与 gateway.init_db 同款（CREATE TABLE IF NOT EXISTS，幂等）。
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS card_actions (
                action_key TEXT PRIMARY KEY,
                open_message_id TEXT NOT NULL,
                action_id TEXT NOT NULL,
                kind TEXT,
                status TEXT DEFAULT 'processing',
                operator_open_id TEXT,
                result TEXT,
                created_at_ms INTEGER,
                updated_at_ms INTEGER,
                last_row_id INTEGER
            )
            """
        )
        # P5：card_actions 是 P3b 建的表；已存在的表用 ALTER 补 last_row_id。
        _ca_cols = [row[1] for row in conn.execute(
            "PRAGMA table_info(card_actions)")]
        if "last_row_id" not in _ca_cols:
            try:
                conn.execute(
                    "ALTER TABLE card_actions ADD COLUMN last_row_id INTEGER")
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e):
                    raise
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS interim_sent (
                message_id TEXT PRIMARY KEY,
                sent_at_ms INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        # 改进方案 D2：/clear 的上下文截断点，与 gateway.init_db 同款。
        # 引用还原本地缓存（2026-12-13），与 gateway.init_db 同款。
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sent_message_cache (
                message_id TEXT PRIMARY KEY,
                text TEXT NOT NULL DEFAULT '',
                created_at_ms INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS chat_context_cutoff (
                chat_id TEXT PRIMARY KEY,
                cutoff_id INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        _probe.ensure_table(conn)
        conn.commit()


def _connect():
    # #11：与 gateway.init_db 同款 timeout=10（WAL 是库级持久属性，
    # 任一连接设置一次即生效；这里只补 timeout，journal_mode 由网关设）。
    conn = sqlite3.connect(DB_PATH, timeout=10)
    ensure_columns(conn)
    return conn


def rows_to_dicts(cur):
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def parse_reply_mentions(payload) -> list:
    """解析 reply payload 里的 mentions，过滤机器人自身。"""
    targets = []
    for m in payload.get("mentions") or []:
        if not isinstance(m, dict):
            continue
        open_id = (m.get("open_id") or m.get("id") or "").strip()
        if not open_id:
            continue
        targets.append(MentionTarget(open_id=open_id,
                                     name=(m.get("name") or "").strip()))
    # 过滤机器人自身（mention.extract_mention_targets 同款规则）
    return [t for t in targets if t.open_id != BOT_OPEN_ID]


def build_reply_chunks(reply_text: str, mentions) -> list:
    """纯文本气泡分块：先剥离 markdown 符号（回落气泡绝不
    露 **/`/链接语法，快路径回复同走此路）→ 分块 → @ 首块。"""
    # 短说明+链接：普通 text、裸 URL 独占一行（原生预览），
    # 不走 post/markdown，防蓝色标题展开（2026-12-13 截图）。
    if is_short_link_share(reply_text or ""):
        normalized = normalize_text_link_share(reply_text or "")
    else:
        normalized = strip_markdown(reply_text or "")
    chunks = chunk_text(normalized, limit=DEFAULT_TEXT_CHUNK_LIMIT,
                        mode="newline")
    return attach_mentions_first_chunk_only(chunks, mentions, card=False)


def _reply_chunks(reply_text, mentions):
    """短正文+选项时气泡只发正文，选项标记不进气泡。"""
    from feishu_bridge.core import progress_card
    short = progress_card.short_text_options(reply_text)
    return build_reply_chunks(short[0] if short else reply_text,
                              mentions)


def _remove_ack_reaction_bg(row_id: int, message_id: str,
                            reaction_id: str) -> None:
    """D1：/reply 成功后在后台线程删 Typing 表情并清空列。

    无 reaction_id 时直接返回（快路径/卡片动作行本来就不加）。
    先调删除接口，成功才清空列；删除失败留待 maintenance 的兜底清理。
    """
    if not message_id or not reaction_id:
        return

    def _run():
        try:
            from feishu_bridge.core.feishu_api import get_tenant_access_token, remove_typing_reaction
            token = get_tenant_access_token()
            remove_typing_reaction(token, message_id, reaction_id)
        except Exception as exc:  # noqa: BLE001 - 删除失败留待兜底清理
            print(f"[api] remove ack reaction failed id={row_id}: {exc}")
            return
        try:
            conn = _connect()
            try:
                conn.execute(
                    "UPDATE messages SET ack_reaction_id='' "
                    "WHERE id=? AND ack_reaction_id=?",
                    (row_id, reaction_id))
                conn.commit()
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 - 清列失败留待兜底清理
            print(f"[api] clear ack reaction failed id={row_id}: {exc}")

    threading.Thread(target=_run, daemon=True,
                     name="ack-reaction-remove").start()


def _cache_sent_card(card_message_id, reply_text):
    """答案卡发出后落本地缓存，引用该卡时 gateway 先查本地
    还原正文（实体 content 只有 card_id）。失败静默。"""
    if not card_message_id:
        return
    try:
        from feishu_bridge.core.gateway import cache_sent_message
        cache_sent_message(card_message_id, reply_text or "",
                           db_path=DB_PATH)
    except Exception:  # noqa: BLE001 - 缓存失败不阻塞回复
        pass


def _patch_final_best_effort(card_message_id, reply_text, row_id):
    """流式定稿后 PATCH 终卡（动作行/追问/折叠）；失败不丢
    答案（流式正文已在卡上），只记日志。"""
    try:
        from feishu_bridge.core import progress_card
        progress_card.patch_final_answer(
            card_message_id, reply_text, row_id)
    except Exception as exc:  # noqa: BLE001
        print(f"[api] final card patch failed id={row_id}: "
              f"{type(exc).__name__} code={getattr(exc, 'code', '')}")


def _try_send_post_bubble(row_id, chat_id, open_id, reply_text,
                          mentions, start, card_state="",
                          reply_to=""):
    """中长结构化回复先试 post 富文本气泡。返回 (sent, msg_id)。

    不合判定/带 mentions/已发分块/已有 active 卡时不试；
    发送失败回落答案卡/文本，不丢答案。uuid 按行+正文稳定
    生成，重试不双发。
    """
    if mentions or start or card_state == "active":
        return False, ""
    from feishu_bridge.core import post_bubble
    body = post_bubble.post_body(reply_text)
    if body is None:
        return False, ""
    try:
        msg_id = post_bubble.send_post_bubble(
            chat_id, open_id or "", reply_text, reply_to=reply_to,
            uuid=make_uuid(f"q{row_id}", 0, body))
    except Exception as exc:  # noqa: BLE001（回落卡片/文本）
        print(f"[api] post bubble failed id={row_id}: "
              f"{type(exc).__name__} code={getattr(exc, 'code', '')}")
        return False, ""
    if not msg_id:
        return False, ""
    _cache_sent_card(msg_id, reply_text)
    print(f"[api] post bubble id={row_id} chars={len(body)}")
    return True, msg_id


def _try_patch_answer_card(row_id, card_message_id, card_state,
                           reply_text, mentions, start,
                           chat_id="", open_id="", reply_to=""):
    """答案卡片终态（2026-12-13 形态调整）。返回 (via_card, card_id)。

    新形态：无处理中卡时，结构化/长回复回复时才新建流式卡
    （首帧即首句结论）；短闲聊走文本气泡。旧形态兼容：已有
    active 卡仍同卡流式/PATCH 收尾。回落文本的情形：带
    mentions、已有文本分块发出（start>0）、超卡片上限、共用
    旧卡还有未完成行、建卡/推送/PATCH 失败（card_id 带回供
    收尾改「已回复」，答案走文本不丢失）。"""
    if mentions or start:
        return False, card_message_id
    from feishu_bridge.core import progress_card, streaming_card
    display_text, _f, _t = progress_card.extract_answer_markers(
        reply_text or "")
    # 短说明+链接优先普通 text（裸 URL 独占一行+原生预览），
    # 不进 post/答案卡；带选项等终卡标记时仍走卡。
    if is_short_link_share(display_text) \
            and not progress_card.final_card_needed(reply_text):
        return False, card_message_id
    if not progress_card.answer_fits_card(display_text):
        return False, card_message_id
    if card_message_id and card_state == "active":
        conn = _connect()
        try:
            if progress_card.sharing_unfinished(
                    conn, card_message_id, row_id):
                return False, card_message_id
            try:
                stats = progress_card.stream_answer_card(
                    conn, card_message_id, display_text)
                if stats is not None:
                    print(f"[api] stream answer id={row_id} "
                          f"steps={stats['steps']} "
                          f"calls={stats['calls']}")
                    _cache_sent_card(card_message_id, reply_text)
                    _patch_final_best_effort(
                        card_message_id, reply_text, row_id)
                    return True, card_message_id
            except Exception as exc:  # noqa: BLE001（回落 PATCH）
                print(f"[api] stream answer failed id={row_id}: "
                      f"{type(exc).__name__} "
                      f"code={getattr(exc, 'code', '')}")
        finally:
            conn.close()
        try:
            progress_card.patch_answer(card_message_id, display_text)
            _cache_sent_card(card_message_id, reply_text)
            _patch_final_best_effort(card_message_id, reply_text,
                                     row_id)
            return True, card_message_id
        except Exception as exc:  # noqa: BLE001（回落文本）
            print(f"[api] progress card PATCH failed id={row_id}: {exc}")
            return False, card_message_id
    # 普通文本+极简选项卡：短正文不进答案卡，交回文本路径
    # 先发气泡、再跟按钮卡（见 _send_text_reply）。
    if progress_card.short_text_options(reply_text):
        return False, card_message_id
    # 新形态：回复时新建流式卡（短闲聊不建卡走气泡）。
    if not streaming_card.wants_streaming_card(display_text) \
            and not progress_card.final_card_needed(reply_text):
        return False, card_message_id
    conn = _connect()
    try:
        stats = progress_card.stream_new_answer_card(
            conn, row_id, chat_id, open_id, display_text,
            reply_to=reply_to)
        print(f"[api] stream new card id={row_id} "
              f"steps={stats['steps']} calls={stats['calls']}")
        _cache_sent_card(stats["card_message_id"], reply_text)
        _patch_final_best_effort(stats["card_message_id"],
                                 reply_text, row_id)
        return True, stats["card_message_id"]
    except Exception as exc:  # noqa: BLE001（回落文本，不丢答案）
        print(f"[api] stream new card failed id={row_id}: "
              f"{type(exc).__name__} "
              f"code={getattr(exc, 'code', '')}")
        return False, getattr(exc, "card_message_id",
                              card_message_id)
    finally:
        conn.close()


def _send_text_reply(row_id, chat_id, open_id, reply_text, chunks,
                     start=0, reply_to="", send_fn=None):
    """文本路径发送；短正文+选项时正文气泡后跟极简选项卡。

    返回 (sent, sent_count, error, options_card_id)。选项卡
    发送失败时 sent=False 且 sent_count=len(chunks)，重试只
    补发选项卡（uuid 幂等），不重复正文。send_fn 供重试
    路径注入替身，签名同 send_reply_to_feishu。"""
    send = send_fn or send_reply_to_feishu
    sent, sent_count, error = send(
        chat_id, chunks, start=start, uuid_scope=f"q{row_id}",
        reply_to=reply_to)
    if not sent:
        return sent, sent_count, error, ""
    from feishu_bridge.core import progress_card
    short = progress_card.short_text_options(reply_text)
    if not short:
        return True, sent_count, "", ""
    _body, options = short
    try:
        card_id = progress_card.send_options_only_card(
            chat_id, open_id or "", row_id, options,
            uuid=make_uuid(f"options{row_id}", 0, chat_id or ""))
    except Exception as exc:  # noqa: BLE001（正文已发，只重试卡）
        print(f"[api] options card failed id={row_id}: "
              f"{type(exc).__name__} code={getattr(exc, 'code', '')}")
        return False, len(chunks), str(exc), ""
    _cache_sent_card(card_id, reply_text)
    return True, len(chunks), "", card_id


def _finish_progress_card(card_message_id, via_card):
    """回复已发出后收尾处理中卡：PATCH 成功标 done；文本回落
    则 best-effort 把卡改成「已回复」提示并标 fallback。"""
    if not card_message_id:
        return
    from feishu_bridge.core import progress_card
    if not via_card:
        progress_card.patch_done_notice(card_message_id)
    conn = _connect()
    try:
        progress_card.mark_card_state(
            conn, card_message_id, "done" if via_card else "fallback")
    finally:
        conn.close()


def send_reply_to_feishu(chat_id: str, chunks, start: int = 0,
                         uuid_scope: str | None = None,
                         reply_to: str = "") -> tuple:
    """从第 start 块起依次发出各分块（断点续发，#2）。

    返回 (sent_all, sent_count, error_text)，其中 sent_count 是绝对
    块数（start + 本次实际发出的块数），失败时调用方把它写库，
    下次重试从该下标继续，而不是全文重发。
    chat_id 目标走 gateway.send_text（失败抛异常）；ou_/user_id 目标走
    feishu_api.send_text_message。

    ``uuid_scope``（A2）：传了则每块带稳定幂等键
    ``make_uuid(uuid_scope, 绝对块序号, 块内容)``，同一块在任何重试
    里生成相同 ``uuid``；不传则不带，不改变默认行为。
    """
    receive_id_type, receive_id = parse_target(chat_id)
    if not receive_id:
        return False, start, f"无效的目标 id：{chat_id!r}"
    sent = start
    # 出站引用：首块走 reply 接口引用原消息（连发合并时
    # reply_to 为批次最后一条的 message_id）；失败回落普通
    # 发送同块（uuid 幂等防双发），不丢答案。续发 start>0
    # 时首块已发过，不再引用。
    if reply_to and start == 0 and chunks:
        uuid = (make_uuid(uuid_scope, 0, chunks[0])
                if uuid_scope else None)
        try:
            reply_message(
                get_tenant_access_token(), reply_to, "text",
                json.dumps({"text": chunks[0]}, ensure_ascii=False),
                uuid=uuid)
            sent = 1
            start = 1
        except Exception as exc:  # noqa: BLE001（回落普通发送）
            print(f"[api] reply quote failed, fallback send: "
                  f"{type(exc).__name__} "
                  f"code={getattr(exc, 'code', '')}")
    try:
        if receive_id_type == "chat_id":
            from feishu_bridge.core.gateway import send_text
            for i, chunk in enumerate(chunks[start:]):
                uuid = (make_uuid(uuid_scope, start + i, chunk)
                        if uuid_scope else None)
                send_text(receive_id, chunk, uuid=uuid)
                sent += 1
        else:
            token = get_tenant_access_token()
            for i, chunk in enumerate(chunks[start:]):
                uuid = (make_uuid(uuid_scope, start + i, chunk)
                        if uuid_scope else None)
                send_text_message(token, receive_id, chunk, receive_id_type,
                                  uuid=uuid)
                sent += 1
    except FeishuError as e:
        return False, sent, f"{e.msg} code={e.code} log_id={e.log_id}"
    except Exception as exc:  # noqa: BLE001 - 发消息失败要如实返回
        return False, sent, str(exc)
    return True, sent, ""


# A3（改进方案 rev3）：发送失败由 queue_api 自动退避重试。
RETRY_INTERVAL_SECS = 15
RETRY_MAX_ATTEMPTS = 8
RETRY_WINDOW_SECS = 3600  # 从第一次发送尝试起超过 1 小时不再自动重试
RETRY_BASE_DELAY_SECS = 30
RETRY_MAX_DELAY_SECS = 600


def retry_delay_secs(failures: int) -> int:
    """第 failures 次失败后、下次重试前的等待秒数（failures 从 1 数）。
    30、60、120、240、480、600、600、600……8 次累计约 45 分钟。"""
    if failures < 1:
        failures = 1
    return min(RETRY_BASE_DELAY_SECS * (2 ** (failures - 1)),
               RETRY_MAX_DELAY_SECS)


def _mark_needs_agent(row_id: int) -> None:
    conn = _connect()
    try:
        conn.execute("UPDATE messages SET needs_agent=1 WHERE id=?",
                     (row_id,))
        conn.commit()
    finally:
        conn.close()


def _notify_send_failure(row_id: int, chat_id: str, reply_text: str) -> None:
    """重试耗尽后确定性地发一条失败告知（每行只发一次）。

    发给原消息所在的会话，带回复正文前 40 字，方便用户认出是哪条。
    发送失败不抛错（只记日志），标记不写——hook 会唤醒 worker，
    worker 按提示词向用户说明发送失败。成功才写 failure_notified=1。
    """
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT failure_notified FROM messages WHERE id=?", (row_id,)
        ).fetchone()
        if not row or row[0]:
            return
    finally:
        conn.close()
    excerpt = (reply_text or "").strip().replace("\n", " ")[:40]
    text = "这条回复发送失败，已重试多次仍未成功，请检查后重发一次。"
    if excerpt:
        text = (f"这条回复发送失败，已重试多次仍未成功：{excerpt}……"
                "请检查后重发一次。")
    try:
        # Marley P1-2：失败告知也过出站目标白名单；目标不在名单内时
        # 不发（行本身来自白名单发送者时 DM 应已配置，配错宁可不发）。
        ensure_outbound_target(chat_id)
        from feishu_bridge.core.gateway import send_text
        send_text(chat_id, text)
    except Exception as exc:  # noqa: BLE001（发送失败留给 worker 汇报）
        print(f"[retry] failure notice send failed id={row_id}: {exc}")
        return
    conn = _connect()
    try:
        conn.execute(
            "UPDATE messages SET failure_notified=1 WHERE id=?", (row_id,))
        conn.commit()
    finally:
        conn.close()


def _give_up(row_id: int, chat_id: str, reply_text: str) -> None:
    """重试耗尽：交 agent + 发失败告知（每行只发一次）。"""
    _mark_needs_agent(row_id)
    _notify_send_failure(row_id, chat_id, reply_text)


def _retry_one(row_id: int, send_fn, now: int):
    """重试一行 send_failed。返回 (attempted, done, gave_up)。

    Marley P0-3：重试发送同样走围栏——先 CAS send_failed->sending
    并写入本次 retry token，worker 此时 claim 拿 409、旧 token 的
    reply 被拒；终态 UPDATE 全部带 status='sending' AND
    claim_token=token 条件，杜绝与 worker 并发双发/状态回打。
    """
    token = secrets.token_hex(16)
    conn = _connect()
    try:
        cur = conn.execute(
            "UPDATE messages SET status='sending', claim_token=?, "
            "claimed_at=?, retry_at=?, "
            "first_attempt_at=CASE WHEN first_attempt_at IS NULL "
            "OR first_attempt_at=0 THEN ? ELSE first_attempt_at END "
            "WHERE id=? AND status='send_failed' AND retry_at<=?",
            (token, now, now + 60, now, row_id, now),
        )
        conn.commit()
        if cur.rowcount != 1:
            return False, False, False
        row = conn.execute(
            "SELECT status, chat_id, reply_text, sent_chunks, "
            "send_attempts, first_attempt_at, message_id, "
            "ack_reaction_id, reply_mentions, "
            "progress_card_message_id, progress_card_state, open_id "
            "FROM messages WHERE id=?",
            (row_id,),
        ).fetchone()
    finally:
        conn.close()
    if not row or row[0] != "sending":
        return False, False, False
    (_status, chat_id, reply_text, sent_chunks, attempts,
     first_attempt_at, message_id, ack_reaction_id, reply_mentions,
     progress_card_id, progress_card_state, row_open_id) = row

    def _finish(sql, params):
        conn = _connect()
        try:
            cur = conn.execute(sql, params)
            conn.commit()
            return cur.rowcount
        finally:
            conn.close()

    # 超过 1 小时 / 次数耗尽：回 send_failed + needs_agent，交 agent。
    if ((first_attempt_at and now - first_attempt_at > RETRY_WINDOW_SECS)
            or (attempts or 0) >= RETRY_MAX_ATTEMPTS):
        _finish(
            "UPDATE messages SET status='send_failed', claim_token='', "
            "needs_agent=1 WHERE id=? AND status='sending' "
            "AND claim_token=?", (row_id, token))
        _notify_send_failure(row_id, chat_id, reply_text)
        return True, False, True
    # 用存档 mentions 重建分块，保证与首次发送分块边界一致（P1-12）。
    try:
        saved = json.loads(reply_mentions or "[]")
    except (ValueError, TypeError):
        saved = []
    mentions = [MentionTarget(open_id=m.get("open_id", ""),
                              name=m.get("name", ""))
                for m in saved if isinstance(m, dict) and m.get("open_id")]
    chunks = _reply_chunks(reply_text, mentions)
    # 中长结构化先试 post 气泡，失败回落卡片/文本续发。
    via_post, _post_id = _try_send_post_bubble(
        row_id, chat_id, row_open_id or "", reply_text, mentions,
        sent_chunks or 0, card_state=progress_card_state or "",
        reply_to=message_id or "")
    via_card = False
    if not via_post:
        via_card, progress_card_id = _try_patch_answer_card(
            row_id, progress_card_id or "", progress_card_state or "",
            reply_text, mentions, sent_chunks or 0,
            chat_id=chat_id, open_id=row_open_id or "",
            reply_to=message_id or "")
    if via_post or via_card:
        sent, sent_count, error = True, len(chunks), ""
    else:
        sent, sent_count, error, options_card_id = _send_text_reply(
            row_id, chat_id, row_open_id or "", reply_text, chunks,
            start=sent_chunks or 0, reply_to=message_id or "",
            send_fn=send_fn)
        if options_card_id:
            progress_card_id, via_card = options_card_id, True
    if sent:
        changed = _finish(
            "UPDATE messages SET status='done', send_error='', "
            "claim_token='', sent_chunks=?, reply_text=?, replied_at=? "
            "WHERE id=? AND status='sending' AND claim_token=?",
            (len(chunks), reply_text, int(time.time() * 1000),
             row_id, token))
        if changed == 1:
            _remove_ack_reaction_bg(row_id, message_id or "",
                                    ack_reaction_id or "")
            _finish_progress_card(progress_card_id or "", via_card)
        else:
            print(f"[retry] row {row_id} fence lost after send")
        _probe.record_path(DB_PATH, row_id, "send_receipt", "retry")
        _probe.record_path(DB_PATH, row_id, "finalized", "retry")
        return True, True, False
    new_attempts = (attempts or 0) + 1
    if not is_retryable_send_error(error):
        needs_agent, delay = 1, 0
    elif new_attempts >= RETRY_MAX_ATTEMPTS:
        needs_agent, delay = 1, 0
    else:
        needs_agent, delay = 0, retry_delay_secs(new_attempts)
    _finish(
        "UPDATE messages SET status='send_failed', claim_token='', "
        "send_error=?, sent_chunks=?, send_attempts=?, retry_at=?, "
        "needs_agent=? WHERE id=? AND status='sending' "
        "AND claim_token=?",
        (error, sent_count, new_attempts, now + delay,
         needs_agent, row_id, token))
    _probe.record_path(DB_PATH, row_id, "send_retry",
                       f"attempt{new_attempts}")
    if needs_agent:
        _notify_send_failure(row_id, chat_id, reply_text)
    return True, False, bool(needs_agent)


def retry_failed_replies(send_fn=None, now=None):
    """A3：扫一轮 send_failed 行，能重试的发一次。

    返回 (attempted, sent_ok, given_up)。
    send_fn 缺省用 send_reply_to_feishu；单测注入替身，签名一致：
    (chat_id, chunks, start, uuid_scope) -> (sent, sent_count, error)。
    只扫 reply_text 非空、可重试、未交 agent 的行；卡片动作行
    （reply_text 为空）由 hook 第 1 段的执行器处理，不进这里。
    """
    now = int(now if now is not None else time.time())
    if _night.is_night(now):
        return 0, 0, 0  # 夜间休眠：失败重试主动推送延到 08:00
    if send_fn is None:
        send_fn = send_reply_to_feishu
    attempted = sent_ok = given_up = 0
    conn = _connect()
    try:
        rows = conn.execute(
            "SELECT id FROM messages WHERE status='send_failed' "
            "AND reply_text IS NOT NULL AND reply_text<>'' "
            "AND retry_at<=? AND send_attempts<? AND needs_agent=0 "
            "ORDER BY id ASC",
            (now, RETRY_MAX_ATTEMPTS),
        ).fetchall()
    finally:
        conn.close()
    for (row_id,) in rows:
        try:
            did, done, gave_up = _retry_one(row_id, send_fn, now)
        except Exception as exc:  # noqa: BLE001 - 单行失败不杀整轮
            print(f"[retry] row {row_id} failed: {exc}")
            continue
        attempted += 1 if did else 0
        sent_ok += 1 if done else 0
        given_up += 1 if gave_up else 0
    return attempted, sent_ok, given_up


# 自动续租（2026-12-13 卡住误报修复）：长任务生成中 worker
# 阻塞在工具调用里，没法自觉每 2 分钟 renew，租约 300 秒
# 过期会被 hook 回收回 new、可能双处理。queue_api 后台每
# 60 秒给 processing 行续 claimed_at，不靠 worker 自觉；
# 上限封顶防僵尸行永久占位：媒体/长任务 30 分钟、普通
# 15 分钟，超上限停续，hook 按租约过期回收。
AUTO_RENEW_INTERVAL_SECS = 60
AUTO_RENEW_LONG_CAP_SECS = 1800
AUTO_RENEW_NORMAL_CAP_SECS = 900


def sweep_orphans(conn, now):
    """卡住未收尾清扫（id113/119 教训）：processing 超 300s
    无 reply_started/interim，且同会话已有更新的 done 行
    （后续轮次已答）→ 判孤儿合并行，标 done 不再占位；
    超续租上限且无后续 done → 放回 new 等 hook 重唤醒。
    返回 (orphan_closed, released)。"""
    from feishu_bridge.core.task_kind import is_long_task
    closed = released = 0
    rows = conn.execute(
        "SELECT id, chat_id, content, first_claimed_at, "
        "reply_started_at, interim_count, claimed_at FROM messages "
        "WHERE status='processing'").fetchall()
    for (row_id, chat_id, content, first_ms, reply_ms, interim,
         claimed_at) in rows:
        if not first_ms:
            continue
        age = now - first_ms / 1000
        newer_done = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE chat_id=? "
            "AND id>? AND status='done'",
            (chat_id, row_id)).fetchone()[0]
        if (newer_done and not reply_ms
                and (age > 600 or (age > 300 and not interim))):
            cur = conn.execute(
                "UPDATE messages SET status='done', claim_token='', "
                "reply_text='(已合并回复)', replied_at=? "
                "WHERE id=? AND status='processing'",
                (int(now * 1000), row_id))
            if cur.rowcount:
                _probe.record(conn, row_id, "orphan_closed",
                              f"age{int(age)}s newer_done{newer_done}")
                closed += 1
            continue
        cap = (AUTO_RENEW_LONG_CAP_SECS if is_long_task(content)
               else AUTO_RENEW_NORMAL_CAP_SECS)
        if (age > cap and not newer_done
                and now - (claimed_at or 0) > 300):
            cur = conn.execute(
                "UPDATE messages SET status='new', claim_token='', "
                "claimed_at=0, first_claimed_at=0 "
                "WHERE id=? AND status='processing'", (row_id,))
            if cur.rowcount:
                _probe.record(conn, row_id, "released_stale",
                              f"age{int(age)}s")
                released += 1
    return closed, released


def approval_notice_text(subject, impact="", state="wait",
                         wait_secs=None):
    subject = str(subject or "待批准操作")[:200]
    if state == "resolved":
        text = f"审批已有结果：{subject}。"
        if impact:
            text += f"结果：{str(impact)[:300]}。"
        if wait_secs is not None:
            text += f"等待约 {max(0, int(wait_secs))} 秒。"
        return text
    text = f"有操作在等你批准：{subject}。"
    if impact:
        text += f"预计影响：{str(impact)[:300]}。"
    return text + "请去 Muse App 点审批卡；飞书这边点不了，批准/拒绝后结果会推回这里。"


def _send_approval_card(chat_id, open_id, subject, impact, state,
                        wait_secs, uuid_scope):
    """发审批通知卡，失败回落普通文本。返回是否送达。"""
    try:
        from feishu_bridge.core import progress_card
        from feishu_bridge.core.card_kit import (
            build_approval_notice_card)
        from feishu_bridge.core.feishu_api import api_request
        rtype, rid = progress_card._check_target(chat_id, open_id)
        token = get_tenant_access_token()
        body = {"receive_id": rid, "msg_type": "interactive",
                "content": json.dumps(build_approval_notice_card(
                    subject, impact, state, wait_secs),
                    ensure_ascii=False),
                "uuid": make_uuid(uuid_scope, 0, subject)}
        api_request("POST",
                    f"/im/v1/messages?receive_id_type={rtype}",
                    token, "send approval notice card", body=body)
        return True
    except Exception as exc:  # noqa: BLE001（回落文本不丢通知）
        print(f"[approval] card failed, fallback text: {exc}")
        sent, _n, _e = send_reply_to_feishu(
            chat_id,
            [approval_notice_text(subject, impact, state, wait_secs)],
            uuid_scope=uuid_scope)
        return bool(sent)


def record_approval(row_id, given_token, state, subject="",
                    impact="", result="", send_card=None, now=None):
    """审批等待/结果通知。返回 (http_status, body)。

    wait：落 approval_wait_at_ms+subject、探针 approval_wait、
    发通知卡（同事项重复 wait 去重不重发）。
    resolved：算等待时长、探针 approval_resolved、结果推回飞书。
    系统审批卡本身不能在飞书批准，这里只通知。
    """
    if state not in ("wait", "resolved"):
        return 400, {"error": "state must be wait|resolved"}
    subject = str(subject or "")[:200]
    now_ms = int((now if now is not None else time.time()) * 1000)
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT chat_id, open_id, status, claim_token, "
            "approval_wait_at_ms, approval_subject, "
            "approval_resolved_at_ms FROM messages WHERE id=?",
            (row_id,)).fetchone()
        if not row:
            return 404, {"error": "message not found"}
        (chat_id, open_id, status, stored_token, wait_ms,
         old_subject, resolved_ms) = row
        if status != "processing" or not (
                given_token and stored_token and hmac.compare_digest(
                    str(given_token), str(stored_token))):
            return 409, {"error": "not claimed by this worker"}
        try:
            ensure_outbound_target(chat_id)
        except ValueError:
            if not sender_allowed(open_id):
                return 403, {"error": "reply target not in allowlist"}
        if state == "wait":
            if wait_ms and not resolved_ms and \
                    (not subject or subject == old_subject):
                return 200, {"ok": True, "deduped": True,
                             "approval_wait_at_ms": wait_ms}
            subject = subject or old_subject or "待批准操作"
            conn.execute(
                "UPDATE messages SET approval_wait_at_ms=?, "
                "approval_subject=?, approval_resolved_at_ms=0 "
                "WHERE id=?", (now_ms, subject, row_id))
            _probe.record(conn, row_id, "approval_wait", subject)
            conn.commit()
            send = send_card or _send_approval_card
            sent = send(chat_id, open_id, subject, impact, "wait",
                        None, f"q{row_id}-approval-{now_ms}")
            return 200, {"ok": True, "deduped": False,
                         "sent_to_feishu": bool(sent),
                         "approval_wait_at_ms": now_ms}
        subject = subject or old_subject or "待批准操作"
        wait_secs = ((now_ms - wait_ms) / 1000 if wait_ms else None)
        conn.execute(
            "UPDATE messages SET approval_resolved_at_ms=? WHERE id=?",
            (now_ms, row_id))
        _probe.record(conn, row_id, "approval_resolved",
                      f"{result or 'resolved'} wait{int(wait_secs or 0)}s")
        conn.commit()
        send = send_card or _send_approval_card
        sent = send(chat_id, open_id, subject, result or impact,
                    "resolved", wait_secs,
                    f"q{row_id}-approval-done-{now_ms}")
        return 200, {"ok": True, "sent_to_feishu": bool(sent),
                     "wait_secs": wait_secs}
    finally:
        conn.close()


# 处理看门狗（2026-12-13 守窗阻塞复盘 3/4 条，机制层不靠自觉）：
# processing 满 60s 无 interim/首帧 → 自动一句进度回执；
# 满 120s 仍无进展 → 异常总结文本 + 选项卡（继续等/停止）。
# 由 auto_renew 每 60s 扫一轮触发，去重列防重复发。
WATCHDOG_PROGRESS_SECS = 60
WATCHDOG_ALERT_SECS = 120


def watchdog_once(now=None, send_text=None, send_options=None):
    """扫 processing 行发进度/异常，返回 (progress_sent, alert_sent)。"""
    now = int(now if now is not None else time.time())
    if _night.is_night(now):
        return 0, 0  # 夜间休眠：进度/异常主动推送静默
    send_text = send_text or (
        lambda chat_id, text, scope: send_reply_to_feishu(
            chat_id, [text], uuid_scope=scope)[0])
    if send_options is None:
        def send_options(chat_id, open_id, row_id, options):
            from feishu_bridge.core import progress_card
            progress_card.send_options_only_card(
                chat_id, open_id or "", row_id, options,
                uuid=make_uuid(f"watchdog{row_id}", 0, chat_id or ""))
            return True
    conn = _connect()
    progress_sent = alert_sent = 0
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)")}
        if "watchdog_progress_at_ms" not in cols:
            return 0, 0
        # 无人接探针：new 行积压超 60s 记 no_receiver（去重），
        # hook 负责拉起/临时唤醒，这里只留可观测证据。
        if "create_time_ms" in cols:
            for (nid, cms) in conn.execute(
                    "SELECT id, create_time_ms FROM messages "
                    "WHERE status='new' AND create_time_ms>0 "
                    "AND create_time_ms<?",
                    ((now - 60) * 1000,)).fetchall():
                _gh.record_no_receiver(
                    conn, nid,
                    f"unclaimed age{now - cms // 1000}s")
            conn.commit()
        rows = conn.execute(
            "SELECT id, chat_id, open_id, content, first_claimed_at, "
            "interim_count, first_frame_at, watchdog_progress_at_ms, "
            "watchdog_alert_at_ms, "
            + ("approval_wait_at_ms, approval_subject, "
               "approval_resolved_at_ms" if "approval_wait_at_ms" in cols
               else "0, '', 0")
            + " FROM messages "
            "WHERE status='processing' AND message_type!='card_action'"
        ).fetchall()
        for (row_id, chat_id, open_id, content, first_ms, interim,
             first_frame, wd_prog, wd_alert, ap_wait, ap_subject,
             ap_resolved) in rows:
            if not first_ms or not chat_id:
                continue
            age = now - first_ms / 1000
            has_progress = bool(interim) or bool(first_frame)
            if age >= WATCHDOG_ALERT_SECS:
                if wd_alert:
                    continue
                mins = max(1, round(age / 60))
                text = (f"这条处理了约 {mins} 分钟还没完成"
                        + ("，已发过进度但仍无新进展" if has_progress
                           else "，且没有任何进度回执")
                        + "。可能是长工具/等授权堵住了守窗。"
                        "你可以继续等，或停止这条。")
                if ap_wait and not ap_resolved:
                    text += (f"\n另：有操作在等你批准"
                             f"（{ap_subject or '待批准操作'}），"
                             "请去 Muse App 点审批卡，"
                             "飞书这边点不了。")
                cur = conn.execute(
                    "UPDATE messages SET watchdog_alert_at_ms=? "
                    "WHERE id=? AND COALESCE(watchdog_alert_at_ms,0)=0",
                    (now * 1000, row_id))
                conn.commit()
                if cur.rowcount and send_text(
                        chat_id, text, f"q{row_id}-watchdog"):
                    try:
                        send_options(chat_id, open_id, row_id,
                                     ["继续等", "停止这条"])
                    except Exception as exc:  # noqa: BLE001
                        print(f"[watchdog] options failed id={row_id}: {exc}")
                    _probe.record(conn, row_id, "guard_blocked",
                                  f"alert age{int(age)}s")
                    conn.commit()
                    alert_sent += 1
                continue
            if (age >= WATCHDOG_PROGRESS_SECS and not has_progress
                    and not wd_prog):
                cur = conn.execute(
                    "UPDATE messages SET watchdog_progress_at_ms=? "
                    "WHERE id=? AND COALESCE(watchdog_progress_at_ms,0)=0",
                    (now * 1000, row_id))
                conn.commit()
                if cur.rowcount and send_text(
                        chat_id, "还在处理中，好了马上发你。",
                        f"q{row_id}-wdprogress"):
                    _probe.record(conn, row_id, "watchdog_progress",
                                  f"age{int(age)}s")
                    conn.commit()
                    progress_sent += 1
    finally:
        conn.close()
    return progress_sent, alert_sent


def auto_renew_once(now=None):
    """扫一轮 processing 行自动续租，返回续租行数。"""
    from feishu_bridge.core.task_kind import is_long_task
    now = int(now if now is not None else time.time())
    conn = _connect()
    renewed = 0
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)")}
        if "first_claimed_at" not in cols:
            return 0
        sweep_orphans(conn, now)
        conn.commit()
        conn.close()
        try:
            watchdog_once(now)
        except Exception as exc:  # noqa: BLE001
            print(f"[watchdog] sweep failed: {exc}")
        conn = _connect()
        rows = conn.execute(
            "SELECT id, content, first_claimed_at, claimed_at "
            "FROM messages WHERE status='processing'").fetchall()
        for row_id, content, first_ms, claimed_at in rows:
            start = (first_ms / 1000) if first_ms else (claimed_at or now)
            cap = (AUTO_RENEW_LONG_CAP_SECS if is_long_task(content)
                   else AUTO_RENEW_NORMAL_CAP_SECS)
            if now - start > cap:
                continue
            cur = conn.execute(
                "UPDATE messages SET claimed_at=? "
                "WHERE id=? AND status='processing'", (now, row_id))
            renewed += cur.rowcount
        conn.commit()
    finally:
        conn.close()
    return renewed


def auto_renew_loop(stop_event, interval=AUTO_RENEW_INTERVAL_SECS):
    """daemon 线程：每 interval 秒自动续租一轮，异常不杀线程。"""
    while not stop_event.is_set():
        try:
            auto_renew_once()
        except Exception as exc:  # noqa: BLE001
            print(f"[auto-renew] sweep failed: {exc}")
        stop_event.wait(interval)


def retry_loop(stop_event, send_fn=None,
               interval: int = RETRY_INTERVAL_SECS) -> None:
    """A3：15 秒一轮扫 send_failed 行重试。daemon 线程用；单轮异常不杀线程。"""
    while not stop_event.is_set():
        try:
            retry_failed_replies(send_fn=send_fn)
        except Exception as exc:  # noqa: BLE001 - 单轮失败不杀线程
            print(f"[retry] sweep failed: {exc}")
        stop_event.wait(interval)


class Handler(BaseHTTPRequestHandler):
    def _auth(self):
        # L1：空 key 时启动即拒绝（见 __main__），这里只在显式放行
        # QUEUE_API_ALLOW_NO_AUTH=1 时才返回 True；比较用
        # hmac.compare_digest（常量时间比较）。
        if not API_KEY:
            return True
        return hmac.compare_digest(
            self.headers.get("X-Api-Key") or "", API_KEY)

    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            return self._json(200, {"ok": True})
        if not self._auth():
            return self._json(401, {"error": "unauthorized"})
        conn = _connect()
        try:
            if path == "/queue/new":
                # 待处理 = 未回复 + 发送失败待重试的（#2 的重试入口在 hook；
                # 这里列出 send_failed 是为了让 worker 能看到失败行）。
                cur = conn.execute(
                    "SELECT * FROM messages WHERE status IN ('new', 'send_failed') "
                    "ORDER BY id ASC LIMIT 50"
                )
                msgs = rows_to_dicts(cur)
                for _m in msgs:
                    _m.pop("claim_token", None)  # 围栏令牌不外泄给其它 worker
                return self._json(200, {"messages": msgs})
            return self._json(404, {"error": "not found"})
        finally:
            conn.close()

    def _read_json_body(self):
        """读并解析 POST body。失败返回 (None, error_obj)；成功返回
        (payload, None)。L6：Content-Length 与 JSON 解析都包 try。"""
        try:
            length = int(self.headers.get("Content-Length", 0))
        except (TypeError, ValueError):
            return None, {"error": "invalid Content-Length"}
        if length < 0:
            return None, {"error": "invalid Content-Length"}
        try:
            raw = self.rfile.read(length) if length else b"{}"
            payload = json.loads(raw or b"{}")
        except (ValueError, OSError):
            return None, {"error": "invalid JSON"}
        if not isinstance(payload, dict):
            return None, {"error": "JSON body must be an object"}
        return payload, None

    @staticmethod
    def _token_ok(given, stored) -> bool:
        return bool(given) and bool(stored) and hmac.compare_digest(
            str(given), str(stored))

    def do_POST(self):
        if not self._auth():
            return self._json(401, {"error": "unauthorized"})
        parts = urlparse(self.path).path.strip("/").split("/")
        if len(parts) != 3 or parts[0] != "queue":
            return self._json(404, {"error": "not found"})
        if not parts[1].isdigit():
            return self._json(400, {"error": "invalid id"})
        row_id = int(parts[1])
        action = parts[2]

        # POST /queue/<id>/claim：原子认领 + 发围栏令牌（Marley P0-3）。
        # 令牌只在本次响应里给认领者，renew/release/reply/card-done
        # 必须带回同一令牌；租约过期被回收后旧令牌自动失效。
        if action == "claim":
            token = secrets.token_hex(16)
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT id FROM messages WHERE id=?", (row_id,)
                ).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                # 里程碑自动推导（速度第四轮）：first_action 不再靠
                # prompt 打点（实测样本为 0），claim 成功即记；
                # gen_done 在 /reply CAS 时记，prompt 只需工具前
                # 打一次 tool。
                _now_ms = int(time.time() * 1000)
                cur = conn.execute(
                    "UPDATE messages SET status='processing', "
                    "claimed_at=?, first_claimed_at=CASE WHEN "
                    "COALESCE(first_claimed_at,0)=0 THEN ? ELSE "
                    "first_claimed_at END, "
                    "worker_first_action_at=CASE WHEN "
                    "COALESCE(worker_first_action_at,0)=0 THEN ? ELSE "
                    "worker_first_action_at END, claim_token=? WHERE id=? "
                    "AND status IN ('new', 'send_failed')",
                    (int(time.time()), _now_ms, _now_ms, token, row_id),
                )
                if cur.rowcount:
                    _probe.record(conn, row_id, "claimed")
                    _probe.record(conn, row_id, "first_action")
                conn.commit()
                if cur.rowcount == 0:
                    return self._json(409, {"error": "already claimed or replied"})
                return self._json(200, {"ok": True, "id": parts[1],
                                        "status": "processing",
                                        "claim_token": token})
            finally:
                conn.close()

        payload, err = self._read_json_body()
        if err is not None:
            return self._json(400, err)
        given_token = payload.get("claim_token", "")

        # POST /queue/<id>/milestone：worker 内部分段埋点
        # （first_action/tool/gen_done），带令牌、只记首次。
        if action == "milestone":
            _mname = str(payload.get("name") or "")
            col = {"first_action": "worker_first_action_at",
                   "tool": "worker_tool_at",
                   "tool_start": "worker_tool_at",
                   "gen_done": "worker_gen_done_at"}.get(_mname)
            if _mname == "tool_end":
                col = "worker_tool_at"
            if not col:
                return self._json(400, {"error": "unknown milestone"})
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT status, claim_token FROM messages WHERE id=?",
                    (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                if row[0] != "processing" or not self._token_ok(given_token, row[1]):
                    return self._json(409, {"error": "not processing or stale claim_token"})
                conn.execute(
                    f"UPDATE messages SET {col}=CASE WHEN "
                    f"COALESCE({col},0)=0 THEN ? ELSE {col} END "
                    "WHERE id=? AND status='processing' AND claim_token=?",
                    (int(time.time() * 1000), row_id, row[1]))
                _ev = {"tool": "tool_start"}.get(_mname, _mname)
                if _ev in _probe.EVENTS:
                    _probe.record(conn, row_id, _ev,
                                  str(payload.get("detail") or "tool"))
                conn.commit()
                return self._json(200, {"ok": True, "id": parts[1],
                                        "milestone": payload.get("name")})
            finally:
                conn.close()

        # POST /queue/<id>/renew：带令牌续租。
        if action == "renew":
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT status, claim_token FROM messages WHERE id=?",
                    (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                if row[0] != "processing" or not self._token_ok(given_token, row[1]):
                    return self._json(409, {"error": "not processing or stale claim_token"})
                conn.execute(
                    "UPDATE messages SET claimed_at=? WHERE id=? "
                    "AND status='processing' AND claim_token=?",
                    (int(time.time()), row_id, row[1]))
                conn.commit()
                return self._json(200, {"ok": True, "id": parts[1],
                                        "status": "processing"})
            finally:
                conn.close()

        # POST /queue/<id>/release：带令牌放回 new；非 processing 幂等 ok。
        if action == "release":
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT status, claim_token FROM messages WHERE id=?",
                    (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                if row[0] == "processing":
                    if not self._token_ok(given_token, row[1]):
                        return self._json(409, {"error": "stale claim_token"})
                    if payload.get("reason") == "fast_path_failed":
                        conn.execute(
                            "UPDATE messages SET status='new', claimed_at=NULL,"
                            " claim_token='', fast_path_failed_at=? WHERE id=? "
                            "AND status='processing' AND claim_token=?",
                            (int(time.time() * 1000), row_id, row[1]))
                    else:
                        conn.execute(
                            "UPDATE messages SET status='new', claimed_at=NULL,"
                            " claim_token='' WHERE id=? "
                            "AND status='processing' AND claim_token=?",
                            (row_id, row[1]))
                    conn.commit()
                return self._json(
                    200, {"ok": True, "id": parts[1],
                          "released": row[0] == "processing"})
            finally:
                conn.close()

        # POST /queue/<id>/reply：令牌 + processing + CAS 到 sending 后才发。
        if action == "reply":
            reply_text = payload.get("reply_text", "")
            if not isinstance(reply_text, str):
                return self._json(400, {"error": "reply_text must be a string"})
            if not reply_text.strip():
                return self._json(400, {"error": "reply_text must not be empty"})
            if len(reply_text) > MAX_REPLY_CHARS:
                return self._json(400, {"error": "reply_text too long"})
            handled_by = payload.get("handled_by", "")
            if not isinstance(handled_by, str):
                return self._json(400, {"error": "handled_by must be a string"})
            mentions = parse_reply_mentions(payload)
            if len(mentions) > 10:
                return self._json(400, {"error": "too many mentions"})
            try:
                ensure_mentions_allowed([t.open_id for t in mentions])
            except ValueError as e:
                return self._json(403, {"error": str(e)})
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT chat_id, status, sent_chunks, reply_text, "
                    "message_id, ack_reaction_id, open_id, claim_token, "
                    "progress_card_message_id, progress_card_state, "
                    "content, message_type "
                    "FROM messages WHERE id=?", (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                (chat_id, status, sent_chunks, stored_reply, message_id,
                 ack_reaction_id, row_open_id, stored_token,
                 progress_card_id, progress_card_state,
                 row_content, row_msg_type) = row
                # simple 硬限 3 句/150 字机制层（豁免结构/标记）；
                # silent 合并行不截（占位文本）。
                if not payload.get("silent"):
                    reply_text, _trimmed, _treason = \
                        enforce_simple_reply(
                            row_msg_type, row_content, reply_text)
                    if _trimmed:
                        _probe.record(conn, row_id,
                                      "simple_trimmed", _treason)
                        conn.commit()
                if status != "processing" or not self._token_ok(given_token, stored_token):
                    return self._json(409, {"error": "not claimed by this worker (stale or missing claim_token)"})
                # silent：连发合并时被合并行只标 done 不发送
                # （合并回复由另一行发出，处理中卡也由那行收尾）。
                if payload.get("silent"):
                    cur = conn.execute(
                        "UPDATE messages SET status='done', send_error='', "
                        "claim_token='', reply_text=?, replied_at=?, "
                        "worker_gen_done_at=CASE WHEN "
                        "COALESCE(worker_gen_done_at,0)=0 THEN ? ELSE "
                        "worker_gen_done_at END "
                        "WHERE id=? AND status='processing' "
                        "AND claim_token=?",
                        (reply_text, int(time.time() * 1000),
                         int(time.time() * 1000),
                         row_id, stored_token))
                    conn.commit()
                    if cur.rowcount == 0:
                        return self._json(409, {"error": "claim lost before silent done"})
                    _remove_ack_reaction_bg(row_id, message_id or "",
                                            ack_reaction_id or "")
                    return self._json(
                        200, {"ok": True, "id": parts[1],
                              "sent_to_feishu": False, "merged": True,
                              "queued_reply": reply_text})
                # 发送前复查合并（速度第三轮，借微信桥）：生成期间
                # 同会话有未 claim 新行且本轮未合并过（merge_round
                # <2）时不发送，返回 pending 提示 worker claim 后
                # 合并重组再 reply（带 merge_round+1）；流式卡尚未
                # 发出，不丢消息不双发。快路径/控制命令不合并。
                merge_round = payload.get("merge_round") or 0
                if not str(handled_by).startswith("fast-path") and \
                        not (isinstance(merge_round, int)
                             and merge_round >= 2):
                    pending = conn.execute(
                        "SELECT id, content FROM messages "
                        "WHERE chat_id=? AND id!=? AND status='new' "
                        "AND message_type='text' ORDER BY id ASC "
                        "LIMIT 10", (chat_id, row_id)).fetchall()
                    if pending:
                        return self._json(409, {
                            "ok": False, "error": "merge_pending",
                            "sent_to_feishu": False,
                            "merge_round": merge_round
                            if isinstance(merge_round, int) else 0,
                            "pending": [{"id": r[0],
                                         "content": r[1]}
                                        for r in pending]})
                # 出站目标门：目标在白名单内，或本行来自白名单发送者
                # （回复其所在会话）才放行。
                try:
                    ensure_outbound_target(chat_id)
                except ValueError:
                    if not sender_allowed(row_open_id):
                        return self._json(403, {"error": "reply target not in allowlist"})
                chunks = _reply_chunks(reply_text, mentions)
                start = 0
                if stored_reply == reply_text:
                    start = min(sent_chunks or 0, len(chunks))
                # CAS：processing -> sending，存回复与 mentions 供重试续发。
                cur = conn.execute(
                    "UPDATE messages SET status='sending', claimed_at=?, "
                    "reply_started_at=?, "
                    "worker_gen_done_at=CASE WHEN "
                    "COALESCE(worker_gen_done_at,0)=0 THEN ? ELSE "
                    "worker_gen_done_at END, "
                    "reply_text=?, reply_mentions=? WHERE id=? "
                    "AND status='processing' AND claim_token=?",
                    (int(time.time()), int(time.time() * 1000),
                     int(time.time() * 1000),
                     reply_text,
                     json.dumps([{"open_id": t.open_id, "name": t.name}
                                 for t in mentions], ensure_ascii=False),
                     row_id, stored_token))
                if cur.rowcount:
                    _probe.record(conn, row_id, "gen_done")
                    _probe.record(conn, row_id, "reply_started")
                conn.commit()
                if cur.rowcount == 0:
                    return self._json(409, {"error": "claim lost before send"})
            finally:
                conn.close()
            # 答案形态：中长结构化先试 post 气泡；长文/选项
            # 新建流式卡首帧即结论（旧 active 卡同卡收尾），
            # 短闲聊/失败回落文本。
            via_post, _post_id = _try_send_post_bubble(
                row_id, chat_id, row_open_id or "", reply_text,
                mentions, start,
                card_state=progress_card_state or "",
                reply_to=message_id or "")
            via_card = False
            if not via_post:
                via_card, progress_card_id = _try_patch_answer_card(
                    row_id, progress_card_id or "",
                    progress_card_state or "", reply_text, mentions,
                    start, chat_id=chat_id,
                    open_id=row_open_id or "",
                    reply_to=message_id or "")
            if via_post or via_card:
                sent, sent_count, error = True, len(chunks), ""
            else:
                sent, sent_count, error, options_card_id = \
                    _send_text_reply(
                        row_id, chat_id, row_open_id or "",
                        reply_text, chunks, start=start,
                        reply_to=message_id or "")
                if options_card_id:
                    progress_card_id, via_card = options_card_id, True
            conn = _connect()
            try:
                if not sent:
                    print(f"[api] send to Feishu failed id={row_id}: {error}")
                    retryable = is_retryable_send_error(error)
                    needs_agent = 0 if retryable else 1
                    new_text = stored_reply != reply_text
                    now = int(time.time())
                    # 失败分支带围栏条件：绝不把已 done 的行打回。
                    conn.execute(
                        "UPDATE messages SET status='send_failed', "
                        "claim_token='', send_error=?, sent_chunks=?, "
                        "reply_text=?, needs_agent=?, "
                        "send_attempts=CASE WHEN ? THEN 0 ELSE send_attempts END, "
                        "failure_notified=CASE WHEN ? THEN 0 ELSE failure_notified END, "
                        "first_attempt_at=CASE WHEN ? OR first_attempt_at IS NULL "
                        "OR first_attempt_at=0 THEN ? ELSE first_attempt_at END, "
                        "retry_at=? "
                        "WHERE id=? AND status='sending' AND claim_token=?",
                        (error, sent_count, reply_text, needs_agent,
                         1 if new_text else 0, 1 if new_text else 0,
                         1 if new_text else 0, now,
                         now + (retry_delay_secs(1) if retryable else 0),
                         row_id, stored_token))
                    _probe.record(conn, row_id, "send_retry",
                                  "first_send_failed")
                    conn.commit()
                    return self._json(
                        502, {"ok": False, "id": parts[1],
                              "sent_to_feishu": False,
                              "chunks": len(chunks), "sent_chunks": sent_count,
                              "send_error": error,
                              "queued_reply": reply_text})
                if handled_by:
                    cur = conn.execute(
                        "UPDATE messages SET status='done', send_error='', "
                        "claim_token='', sent_chunks=?, reply_text=?, "
                        "replied_at=?, handled_by=? WHERE id=? "
                        "AND status='sending' AND claim_token=?",
                        (len(chunks), reply_text, int(time.time() * 1000),
                         handled_by, row_id, stored_token))
                else:
                    cur = conn.execute(
                        "UPDATE messages SET status='done', send_error='', "
                        "claim_token='', sent_chunks=?, reply_text=?, "
                        "replied_at=? WHERE id=? "
                        "AND status='sending' AND claim_token=?",
                        (len(chunks), reply_text, int(time.time() * 1000),
                         row_id, stored_token))
                conn.commit()
                if cur.rowcount == 0:
                    print(f"[api] reply id={row_id} fence lost after send")
                    return self._json(
                        409, {"ok": False, "id": parts[1],
                              "sent_to_feishu": True,
                              "chunks": len(chunks), "sent_chunks": sent_count,
                              "send_error": "claim lost after send",
                              "queued_reply": reply_text})
                _now_ms = int(time.time() * 1000)
                conn.execute(
                    "UPDATE messages SET first_frame_at=CASE WHEN "
                    "COALESCE(first_frame_at,0)=0 THEN ? ELSE "
                    "first_frame_at END, send_receipt_at_ms=? "
                    "WHERE id=?", (_now_ms, _now_ms, row_id))
                _probe.record(conn, row_id, "first_frame")
                _probe.record(conn, row_id, "send_receipt")
                _probe.record(conn, row_id, "finalized")
                conn.commit()
                _remove_ack_reaction_bg(row_id, message_id or "",
                                        ack_reaction_id or "")
                _finish_progress_card(progress_card_id or "", via_card)
                # 本地镜像自动刷新：回复落库后节流触发后台刷，
                # 不阻塞响应；FEISHU_MIRROR_AUTO=0 可关。
                try:
                    from feishu_bridge.core import mirror
                    mirror.maybe_refresh_async(db_path=DB_PATH)
                except Exception:
                    pass
                return self._json(
                    200, {"ok": True, "id": parts[1], "sent_to_feishu": True,
                          "via_card": via_card, "via_post": via_post,
                          "chunks": len(chunks), "sent_chunks": sent_count,
                          "send_error": "", "queued_reply": reply_text})
            finally:
                conn.close()

        # POST /queue/<id>/interim：长工具先回执（速度第四轮机制化）。
        # 普通文本气泡发一句回执（2026-12-13 用户截图反馈：
        # 回执卡片带引用框不如直接文本；card 参数已废弃忽略，
        # 不建卡、不引用原消息），行保持 processing、claim 围栏
        # 不变，终答仍走 /reply 定稿。防双发：原子占槽（同文案
        # 重复调用直接 deduped、每行至多 3 条、间隔 >=15 秒），
        # uuid 幂等键按占槽序号生成；发送失败回滚占槽可重试。
        if action == "interim":
            reply_text = payload.get("reply_text", "")
            if not isinstance(reply_text, str) or not reply_text.strip():
                return self._json(400, {"error": "reply_text must be non-empty string"})
            if len(reply_text) > 1000:
                return self._json(400, {"error": "interim reply_text too long"})
            reply_text = reply_text.strip()
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT chat_id, status, message_id, open_id, "
                    "claim_token, interim_count, interim_text "
                    "FROM messages WHERE id=?", (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                (chat_id, status, message_id, row_open_id,
                 stored_token, interim_count, interim_text) = row
                if status != "processing" or not self._token_ok(given_token, stored_token):
                    return self._json(409, {"error": "not claimed by this worker (stale or missing claim_token)"})
                if (interim_count or 0) > 0 and interim_text == reply_text:
                    return self._json(200, {"ok": True, "id": parts[1],
                                            "sent_to_feishu": True,
                                            "deduped": True,
                                            "interim_count": interim_count})
                try:
                    ensure_outbound_target(chat_id)
                except ValueError:
                    if not sender_allowed(row_open_id):
                        return self._json(403, {"error": "reply target not in allowlist"})
                now_ms = int(time.time() * 1000)
                cur = conn.execute(
                    "UPDATE messages SET interim_count=interim_count+1, "
                    "interim_last_at_ms=?, interim_text=? WHERE id=? "
                    "AND status='processing' AND claim_token=? "
                    "AND COALESCE(interim_count,0) < 3 "
                    "AND COALESCE(interim_last_at_ms,0) <= ? "
                    "AND COALESCE(interim_text,'') != ?",
                    (now_ms, reply_text, row_id, stored_token,
                     now_ms - 15000, reply_text))
                conn.commit()
                if cur.rowcount == 0:
                    return self._json(409, {
                        "ok": False, "error": "interim throttled or claim lost",
                        "sent_to_feishu": False})
                slot = (interim_count or 0) + 1
            finally:
                conn.close()
            # 回执一律普通文本气泡：剥 markdown 符号、不引用、
            # 不建卡（card 参数兼容保留但忽略）。
            chunks = build_reply_chunks(strip_markdown(reply_text), [])
            sent, _n, error = send_reply_to_feishu(
                chat_id, chunks, start=0,
                uuid_scope=f"q{row_id}-interim{slot}",
                reply_to="")
            if not sent:
                conn = _connect()
                try:
                    conn.execute(
                        "UPDATE messages SET interim_count=interim_count-1, "
                        "interim_last_at_ms=0, interim_text='' WHERE id=? "
                        "AND status='processing' AND claim_token=? "
                        "AND interim_count=? AND interim_text=?",
                        (row_id, stored_token, slot, reply_text))
                    conn.commit()
                finally:
                    conn.close()
                return self._json(502, {"ok": False, "id": parts[1],
                                        "sent_to_feishu": False,
                                        "send_error": error})
            _probe.record_path(DB_PATH, row_id, "interim",
                               f"slot{slot}")
            return self._json(200, {"ok": True, "id": parts[1],
                                    "sent_to_feishu": True,
                                    "deduped": False,
                                    "interim_count": slot,
                                    "status": "processing"})

        # POST /queue/<id>/approval：审批等待/结果飞书通知
        # （只通知，系统审批卡只能在 Muse App 批准）。
        if action == "approval":
            status, body = record_approval(
                row_id, given_token,
                str(payload.get("state") or ""),
                subject=str(payload.get("subject") or ""),
                impact=str(payload.get("impact") or ""),
                result=str(payload.get("result") or ""))
            return self._json(status, body)


        # POST /queue/<id>/card-done：同样带令牌 + CAS。
        if action == "card-done":
            card = payload.get("card")
            if card is not None and not isinstance(card, dict):
                return self._json(400, {"error": "card must be an object"})
            conn = _connect()
            try:
                row = conn.execute(
                    "SELECT content, status, claim_token FROM messages "
                    "WHERE id=?", (row_id,)).fetchone()
                if not row:
                    return self._json(404, {"error": "message not found"})
                content, status, stored_token = row
                if status != "processing" or not self._token_ok(given_token, stored_token):
                    return self._json(409, {"error": "not claimed by this worker (stale or missing claim_token)"})
                try:
                    data = json.loads(content or "{}")
                    open_message_id = data.get("open_message_id", "")
                except (ValueError, TypeError):
                    open_message_id = ""
                if not open_message_id:
                    return self._json(
                        400, {"error": "row content has no open_message_id"})
                cur = conn.execute(
                    "UPDATE messages SET status='sending', claimed_at=? "
                    "WHERE id=? AND status='processing' AND claim_token=?",
                    (int(time.time()), row_id, stored_token))
                conn.commit()
                if cur.rowcount == 0:
                    return self._json(409, {"error": "claim lost before send"})
            finally:
                conn.close()
            if card:
                try:
                    token = get_tenant_access_token()
                    api_request(
                        "PATCH", f"/im/v1/messages/{open_message_id}", token,
                        "update card",
                        body={"content": json.dumps(card, ensure_ascii=False)},
                    )
                except Exception as e:  # noqa: BLE001
                    print(f"[api] card-done PATCH failed id={row_id}: {e}")
                    conn = _connect()
                    try:
                        conn.execute(
                            "UPDATE messages SET status='send_failed', "
                            "claim_token='', send_error=? WHERE id=? "
                            "AND status='sending' AND claim_token=?",
                            (str(e), row_id, stored_token))
                        conn.commit()
                    finally:
                        conn.close()
                    return self._json(
                        502, {"ok": False, "id": parts[1],
                              "send_error": str(e)})
            conn = _connect()
            try:
                cur = conn.execute(
                    "UPDATE messages SET status='done', send_error='', "
                    "claim_token='', replied_at=? WHERE id=? "
                    "AND status='sending' AND claim_token=?",
                    (int(time.time() * 1000), row_id, stored_token))
                conn.commit()
                if cur.rowcount == 0:
                    return self._json(
                        409, {"ok": False, "id": parts[1],
                              "send_error": "claim lost after send"})
                return self._json(200, {"ok": True, "id": parts[1]})
            finally:
                conn.close()
        return self._json(404, {"error": "not found"})

    def log_message(self, fmt, *args):
        print("[api]", fmt % args)


if __name__ == "__main__":
    # L1：QUEUE_API_KEY 为空时拒绝启动，防配置漂移（.env 丢了该行）后
    # 接口变无鉴权；本机无鉴权调试须显式设 QUEUE_API_ALLOW_NO_AUTH=1。
    if not API_KEY and os.environ.get("QUEUE_API_ALLOW_NO_AUTH") != "1":
        print("[api] refusing to start: QUEUE_API_KEY is empty "
              "(set it in .env, or QUEUE_API_ALLOW_NO_AUTH=1 for local "
              "loopback-only testing)", file=sys.stderr)
        sys.exit(1)
    for _act in tighten_permissions(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))):
        print(f"[perms] {_act}")
    print(f"[api] listening on http://{HOST}:{PORT}  db={DB_PATH}")
    # 先建一次连接跑 ensure_columns（含 ack_reaction_id 迁移），再起维护
    # 线程：否则维护线程首轮 sweep 可能抢在建列之前，误报一条
    # "no such column"（下一轮自愈，但日志里多一条假错误）。
    _init_conn = _connect()
    _init_conn.close()
    # 改进方案 D1+B2(b)：后台维护线程（60 秒周期）：兜底清理残留 Typing
    # 表情 + 日志轮转。daemon 线程，进程退出即停。
    from feishu_bridge.core.maintenance import maintenance_loop
    _stop = threading.Event()
    threading.Thread(
        target=maintenance_loop,
        args=(DB_PATH,
              os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "logs"),
              _stop),
        daemon=True, name="maintenance").start()
    # A3：发送失败自动退避重试（15 秒一轮），与 maintenance 线程共用停止事件。
    threading.Thread(
        target=retry_loop,
        args=(_stop,),
        daemon=True, name="send-retry").start()
    # 自动续租：长任务生成中租约不靠 worker 自觉 renew。
    threading.Thread(
        target=auto_renew_loop,
        args=(_stop,),
        daemon=True, name="auto-renew").start()
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
