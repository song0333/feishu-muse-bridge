"""
飞书 × Muse 中间网关：飞书长连接收消息 -> SQLite 队列。

按腾讯云文章《OpenClaw 接入飞书十步法》改编：
https://cloud.tencent.com/developer/article/2649054
文章里 OpenClaw 的飞书插件做的是同一件事：wss 长连接收
im.message.receive_v1，再把消息交给本地 Agent。
这里 Agent 换成 Muse，但 Muse 没有 inbound 聊天 API，
所以本文件只负责“收进来、存队列、发回去”，
回复由 Muse 的定时任务通过 queue_api.py 生成。

用法：
    pip install -r requirements.txt
    cp .env.example .env   # 填 FEISHU_APP_ID / FEISHU_APP_SECRET
    python3 -m feishu_bridge.core.gateway

注意：
- 长连接客户端 (lark.ws.Client) 只能接收事件，不能发消息；
  发消息要用普通的 lark.Client（REST）。
- 飞书事件 3 秒超时会重试：回调里只做入队、立即返回，
  不要在回调里同步调大模型 / 等回复，并用 message_id 去重。
"""

import json
import os
import queue
import sqlite3
import subprocess
import sys
import threading
import time
from dataclasses import dataclass

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    CreateMessageRequest,
    CreateMessageRequestBody,
    GetMessageRequest,
    P2ImMessageReceiveV1,
)
from lark_oapi.event.callback.model.p2_card_action_trigger import (
    CallBackToast,
    P2CardActionTrigger,
    P2CardActionTriggerResponse,
)

from feishu_bridge.core import probe as _probe
from feishu_bridge.core.guard import (redact_body, require_allowlist_or_exit,
                                    sender_allowed, tighten_permissions)
from feishu_bridge.tools.prune_old_frames import prune_old_frames

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))
except ImportError:
    pass  # 没有 python-dotenv 时直接读环境变量


@dataclass
class Config:
    app_id: str = os.environ.get("FEISHU_APP_ID", "")
    app_secret: str = os.environ.get("FEISHU_APP_SECRET", "")
    db_path: str = os.environ.get("QUEUE_DB", os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "messages.db"))
    download_dir: str = os.environ.get("DOWNLOAD_DIR", os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "downloads"))
    dm_chat_id: str = os.environ.get("FEISHU_DM_CHAT_ID", "")
    allowed_open_ids: set = None

    def __post_init__(self):
        # QUEUE_DB 相对路径按桥目录解析，不按 cwd（hook cwd 不在桥目录）
        if not os.path.isabs(self.db_path):
            bridge = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            self.db_path = os.path.join(bridge, self.db_path)
        raw = os.environ.get("ALLOWED_OPEN_IDS", "").strip()
        self.allowed_open_ids = {x.strip() for x in raw.split(",") if x.strip()}


CONFIG = Config()

# 这台机器（Muse VM）出站必须走环境里的 HTTPS 代理，直连飞书 wss 会
# 报 SSL WRONG_VERSION_NUMBER。lark-oapi 1.9.0 的 ws 客户端会把
# proxy 强制设成 None，所以这里打补丁，改回走代理。实测：直连失败，
# proxy=HTTPS_PROXY 时 wss://msg-frontier.feishu.cn 能连上。
# 在你自己的电脑/服务器上跑时，有代理就走代理，没有就直连，不影响。
try:
    import lark_oapi.ws.client as _ws_client_mod

    _orig_ws_kwargs = _ws_client_mod._ws_connect_kwargs

    def _ws_kwargs_with_proxy(connection_headers=None):
        kwargs = _orig_ws_kwargs(connection_headers)
        proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
        if proxy:
            kwargs["proxy"] = proxy
        return kwargs

    _ws_client_mod._ws_connect_kwargs = _ws_kwargs_with_proxy
except Exception as _exc:  # noqa: BLE001 - 补丁失败时让 SDK 按原样跑
    print(f"[gateway] ws proxy patch skipped: {_exc}")


def init_db(path: str) -> sqlite3.Connection:
    # #11：WAL + busy_timeout + connect timeout=10，让两进程并发写
    # （网关入队 vs queue_api 回复标记）不再 5 秒就报 database is locked。
    # WAL 是库级持久属性，任一连接设置一次即生效；每处都设防新库漏配。
    # 注意：WAL 会产生 -wal/-shm 附加文件，备份 messages.db 时须先
    # checkpoint（PRAGMA wal_checkpoint(TRUNCATE)）或连同附加文件一起拷。
    conn = sqlite3.connect(path, check_same_thread=False, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=10000")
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
    # 回补用：飞书消息的 create_time（毫秒）。老库没有该列时补上，
    # 旧行默认 0；enqueue() 写入新消息时一并存。
    cols = [row[1] for row in conn.execute("PRAGMA table_info(messages)")]
    if "create_time_ms" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN create_time_ms INTEGER DEFAULT 0")
    # 队列可靠性（#2/#3）：老库没有这几列时补上。send_error 记录最近一次
    # 发送失败原因；sent_chunks 记录已发出的分块数（断点续发用）；
    # claimed_at 是认领时间的 epoch 秒（0 = 未认领）。
    # duplicate-column 容忍：网关与 queue_api 可能同时迁移同一库。
    for col, ddl in (
        ("send_error", "ALTER TABLE messages ADD COLUMN send_error TEXT"),
        ("sent_chunks", "ALTER TABLE messages ADD COLUMN sent_chunks INTEGER DEFAULT 0"),
        ("claimed_at", "ALTER TABLE messages ADD COLUMN claimed_at INTEGER DEFAULT 0"),
        ("handled_by", "ALTER TABLE messages ADD COLUMN handled_by TEXT DEFAULT ''"),
        ("replied_at", "ALTER TABLE messages ADD COLUMN replied_at INTEGER"),
        ("intent", "ALTER TABLE messages ADD COLUMN intent TEXT DEFAULT ''"),
        # P1（phase 2，R-F3-01）：消息来源。'wss' 为实时收到的消息，
        # 'backfill' 为启动回补入队的消息（恢复通知与 worker 提示用）。
        ("source", "ALTER TABLE messages ADD COLUMN source TEXT DEFAULT 'wss'"),
        # P3b（phase 2，§4.5）：快路径失败标记。release 时 reason=
        # 'fast_path_failed' 会写该列（epoch 毫秒）；分类器跳过非空
        # 的行，防放回后无限重试。
        ("fast_path_failed_at", "ALTER TABLE messages ADD COLUMN fast_path_failed_at INTEGER"),
        # 改进方案 D1：网关加的 Typing 表情 id（回复后由 queue_api 删）。
        ("ack_reaction_id", "ALTER TABLE messages ADD COLUMN ack_reaction_id TEXT DEFAULT ''"),
        # 改进方案 A3：自动重试计数与退避、交 agent 标记（与 queue_api 同款）。
        ("send_attempts", "ALTER TABLE messages ADD COLUMN send_attempts INTEGER DEFAULT 0"),
        ("retry_at", "ALTER TABLE messages ADD COLUMN retry_at INTEGER DEFAULT 0"),
        ("first_attempt_at", "ALTER TABLE messages ADD COLUMN first_attempt_at INTEGER DEFAULT 0"),
        ("needs_agent", "ALTER TABLE messages ADD COLUMN needs_agent INTEGER DEFAULT 0"),
        # 每行唤醒退避（2026-12-09 审计）：hook 按行记上次唤醒时间与
        # 次数（last_wake_at / wake_attempts），与 queue_api 同款。
        ("last_wake_at", "ALTER TABLE messages ADD COLUMN last_wake_at INTEGER DEFAULT 0"),
        ("wake_attempts", "ALTER TABLE messages ADD COLUMN wake_attempts INTEGER DEFAULT 0"),
        # 重试耗尽失败告知已发送标记，与 queue_api 同款。
        ("failure_notified", "ALTER TABLE messages ADD COLUMN failure_notified INTEGER DEFAULT 0"),
        # Marley P0-3：claim 围栏令牌（queue_api 发放，reply/renew/release 校验）。
        ("claim_token", "ALTER TABLE messages ADD COLUMN claim_token TEXT DEFAULT ''"),
        # 处理中卡片（2026-12-13）：与 queue_api/core.progress_card 同款。
        ("progress_card_message_id", "ALTER TABLE messages ADD COLUMN progress_card_message_id TEXT DEFAULT ''"),
        ("progress_card_state", "ALTER TABLE messages ADD COLUMN progress_card_state TEXT DEFAULT ''"),
        ("progress_updates", "ALTER TABLE messages ADD COLUMN progress_updates INTEGER DEFAULT 0"),
        ("progress_last_at_ms", "ALTER TABLE messages ADD COLUMN progress_last_at_ms INTEGER DEFAULT 0"),
        # CardKit 流式卡实体 id + sequence，与 queue_api/core.progress_card 同款。
        ("progress_card_entity_id", "ALTER TABLE messages ADD COLUMN progress_card_entity_id TEXT DEFAULT ''"),
        ("progress_card_seq", "ALTER TABLE messages ADD COLUMN progress_card_seq INTEGER DEFAULT 0"),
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
    ):
        if col not in cols:
            try:
                conn.execute(ddl)
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e):
                    raise
    # P2：消息表索引。hook / queue_api 的 status='new' 扫描与回补的
    # created_at 范围查询走索引；13 行时收益为零，长期卫生用。
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_messages_status_id "
        "ON messages(status, id)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_messages_created_at "
        "ON messages(created_at)")
    # P0（phase 2，§4.1）：每会话回补水位表。建表在 P0 完成，回补逻辑
    # 在 P1 接入；prune_old_messages() 只删 messages 行，不动此表。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS backfill_watermarks (
            chat_id TEXT PRIMARY KEY,
            last_create_ms INTEGER NOT NULL DEFAULT 0,
            last_message_id TEXT NOT NULL DEFAULT '',
            updated_at_ms INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    # 改进方案 D2：/clear 的上下文截断点（chat_id → 此后只读 id 更大的记录）。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS chat_context_cutoff (
            chat_id TEXT PRIMARY KEY,
            cutoff_id INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    # 引用还原本地缓存（2026-12-13）：桥自己发出的卡片/答案
    # message_id -> 文本摘要，引用时先查本地再调 API（卡片实体
    # content 只有 card_id，API 取不到正文时靠它兜底）。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS sent_message_cache (
            message_id TEXT PRIMARY KEY,
            text TEXT NOT NULL DEFAULT '',
            created_at_ms INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    # P0（phase 2，D-F3-06）：埋点列。handled_by 快路径回复时写
    # 'fast-path:<命令>'；replied_at 由 queue_api 的 /reply 成功路径
    # 写入（epoch 毫秒）；intent 由 hook 只读分类写入。只加列与日志，
    # 不改变任何行为。
    # L3：已 flush 的转发去重表。ForwardedCoalescer 的 _flushed 集合
    # 只在内存里（10 分钟 TTL），网关重启后清空；此表让重启窗口内
    # 的重推仍能去重。companion/pending 状态仍只在内存里（已知限制）。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS forwarded_flushed (
            chat_id TEXT NOT NULL,
            forwarded_id TEXT NOT NULL,
            flushed_at_ms INTEGER NOT NULL,
            PRIMARY KEY (chat_id, forwarded_id)
        )
        """
    )
    # P3b（phase 2，§4.3）：卡片点击去重 + worker 幂等执行表。
    # action_key = open_message_id || ':' || action_id。
    # last_row_id：最近一次执行该动作的队列行 id。失败后同行重试
    # （card-done 失败）60 秒内不重跑 CLI；用户重点击产生新行时
    # 重跑 CLI（P5 修正，见 fast_path.py 的 failed 节流）。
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
    # card_actions 是 P3b 建的表；已存在的表用 ALTER 补 last_row_id 列。
    _cols = [r[1] for r in conn.execute(
        "PRAGMA table_info(card_actions)")]
    if "last_row_id" not in _cols:
        conn.execute(
            "ALTER TABLE card_actions ADD COLUMN last_row_id INTEGER")
    # P3b（phase 2，§4.6）：快路径 interim 回复去重表。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS interim_sent (
            message_id TEXT PRIMARY KEY,
            sent_at_ms INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    # 非白名单 @ 告知去重表——同一人每天只回一句，
    # 防刷屏。表由网关自建，不依赖迁移。
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS nonwhitelist_notice (
            open_id TEXT NOT NULL,
            day TEXT NOT NULL,
            PRIMARY KEY (open_id, day)
        )
        """
    )
    conn.commit()
    return conn


def prune_old_messages(conn: sqlite3.Connection, days: int = 30) -> int:
    """P2：清理 30 天前已 done 的消息（只删 done，new/send_failed/
    processing 绝不动）。回补文本去重只看 24 小时窗口，不受影响。
    返回删除行数；调用方在网关启动时执行一次，不要放进 5 秒 hook。
    删前须先备份 messages.db（见 P2 核查结论）。
    类型安全（G 阶段修复）：created_at 列是 TIMESTAMP，正常值为 TEXT
    （'2026-12-09 01:58:33'）；但合成测试行曾用整数 epoch 秒写入。
    SQLite 里 INTEGER < TEXT 恒为真，直接比较会把当天的整数行也误删。
    所以先按 typeof 归一化成 datetime 再比较：整数按 unixepoch 换算，
    TEXT 按原样解析，其它类型 / NULL 解析为 NULL，比较为 NULL 即保留
    （宁可漏删，不可误删）。"""
    cur = conn.execute(
        "DELETE FROM messages WHERE status='done' "
        "AND CASE WHEN typeof(created_at)='integer' "
        "THEN datetime(created_at, 'unixepoch') "
        "ELSE datetime(created_at) END < datetime('now', ?)",
        (f"-{int(days)} days",),
    )
    conn.commit()
    return cur.rowcount


DB = init_db(CONFIG.db_path)
DB_LOCK = threading.Lock()


# --- wss 心跳（断线自愈） --------------------------------------------------
# 网关把连接状态写进 wss_status.json，供看门狗判断网关是否失联：
# {"connected": bool, "conn_id": str, "connected_at": 毫秒时间戳,
#  "last_heartbeat_at": 毫秒时间戳, "last_event_at": 毫秒时间戳,
#  "last_backfill": {"at": 毫秒时间戳, "window_minutes": 60,
#                   "found": N, "enqueued": N} 或 null}
# 连接状态来源（lark-oapi ws.Client 的公开行为，不改 SDK）：
# - on_reconnecting / on_reconnected 回调：断开 / 重连成功时触发；
# - 监控线程轮询 ws_client._conn_id：SDK 在 _connect() 成功时赋值，
#   在 _disconnect() 时清成 ""，所以非空即已连接，能覆盖初始连接。
# 心跳线程每 30 秒刷新 last_heartbeat_at，但仅当 connected 为真；
# 写文件一律 try/except，写失败绝不影响主循环。
WSS_STATUS_FILE = os.environ.get("WSS_STATUS_FILE", os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "wss_status.json"))
WSS_HEARTBEAT_INTERVAL_S = 30
WSS_STALE_MS = 180_000
WSS_MONITOR_POLL_S = 5


class WssStatus:
    """wss 连接状态，线程安全；写文件失败只记日志，永不抛错。"""

    def __init__(self, path: str = WSS_STATUS_FILE):
        self.path = path
        self._lock = threading.Lock()
        self.data = {"connected": False, "conn_id": "", "connected_at": 0,
                     "last_heartbeat_at": 0, "last_event_at": 0,
                     "last_backfill": None}

    def _write(self) -> None:
        try:
            tmp = self.path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False)
            os.replace(tmp, self.path)
        except Exception as exc:  # noqa: BLE001 - 状态写失败不影响主循环
            print(f"[wss-status] write failed: {exc}")

    def update(self, **kw) -> None:
        with self._lock:
            self.data.update(kw)
            self._write()

    def mark_connected(self, conn_id: str = "") -> None:
        now = int(time.time() * 1000)
        with self._lock:
            self.data.update({"connected": True, "conn_id": conn_id or "",
                              "connected_at": now, "last_heartbeat_at": now})
            self._write()

    def mark_disconnected(self) -> None:
        with self._lock:
            self.data["connected"] = False
            self._write()

    def mark_event(self) -> None:
        with self._lock:
            self.data["last_event_at"] = int(time.time() * 1000)
            self._write()

    def heartbeat(self) -> None:
        with self._lock:
            if self.data.get("connected"):
                self.data["last_heartbeat_at"] = int(time.time() * 1000)
                self._write()

    def set_backfill(self, summary: dict) -> None:
        with self._lock:
            self.data["last_backfill"] = summary
            self._write()


WSS_STATUS = WssStatus()


def is_wss_stale(status_data, now_ms: int, stale_ms: int = WSS_STALE_MS) -> bool:
    """心跳过期判定（看门狗 bash 侧同款规则）：未连接，或心跳超过
    stale_ms 未刷新，或数据缺失/非法，都算失联。"""
    if not isinstance(status_data, dict):
        return True
    if not status_data.get("connected"):
        return True
    try:
        last = int(status_data.get("last_heartbeat_at") or 0)
    except (TypeError, ValueError):
        return True
    return now_ms - last > stale_ms


def _wss_monitor_loop(ws_client, status: WssStatus, stop_event: threading.Event) -> None:
    """轮询 ws_client._conn_id，发现初始连接与回调漏掉的重连。"""
    last_conn_id = ""
    while not stop_event.is_set():
        try:
            conn_id = getattr(ws_client, "_conn_id", "") or ""
        except Exception:  # noqa: BLE001 - 取不到只当未连接
            conn_id = ""
        if conn_id and conn_id != last_conn_id:
            last_conn_id = conn_id
            status.mark_connected(conn_id)
        elif not conn_id and last_conn_id:
            # L2：_conn_id 被清空（SDK _disconnect 时清成 ""）时也要
            # 置 disconnected，否则 connected 会卡在 True、心跳一直新鲜，
            # 看门狗永远看不到失联。SDK 每次清 _conn_id 前后都会触发
            # on_reconnecting，但监控线程补这一支防回调漏掉的极端路径。
            last_conn_id = ""
            status.mark_disconnected()
        stop_event.wait(WSS_MONITOR_POLL_S)


def _wss_heartbeat_loop(status: WssStatus, stop_event: threading.Event) -> None:
    """每 30 秒刷新心跳；仅当 connected 为真时写 last_heartbeat_at。"""
    while not stop_event.is_set():
        status.heartbeat()
        stop_event.wait(WSS_HEARTBEAT_INTERVAL_S)

# --- 第 16 项：逐群串行队列 -----------------------------------------------
# 按 chat_id 的串行任务链（对应 clawdbot-feishu monitor.ts 的
# createChatQueue）：同一 chat_id 的消息按提交顺序串行执行，不同
# chat_id 各有自己的队列/工作线程，可并发；单条任务抛错只记日志，
# 不阻塞该群的下一条。工作线程空闲 60 秒后退出，避免常驻线程泄漏；
# 下一条消息来时按需重建。只管“处理顺序”，去重与过期逻辑不动。
_CHAT_QUEUES: dict[str, queue.Queue] = {}
_CHAT_QUEUES_LOCK = threading.Lock()
_CHAT_WORKER_IDLE_TIMEOUT = 60.0


def _chat_worker(chat_id: str, q: "queue.Queue") -> None:
    while True:
        try:
            fn, done = q.get(timeout=_CHAT_WORKER_IDLE_TIMEOUT)
        except queue.Empty:
            with _CHAT_QUEUES_LOCK:
                # 只有本队列仍注册且确实为空时才退出；提交与退出
                # 共用同一把锁，不会丢掉刚入队的任务。
                if _CHAT_QUEUES.get(chat_id) is q and q.empty():
                    del _CHAT_QUEUES[chat_id]
                    return
                continue
        try:
            fn()
        except Exception as exc:  # noqa: BLE001 - 单条失败不阻塞下一条
            print(f"[chat-queue] chat={chat_id} task failed: {exc}")
        finally:
            q.task_done()
            done.set()


def run_serial_per_chat(chat_id: str, fn) -> threading.Event:
    """把 fn 提交到 chat_id 的串行队列，返回其完成事件。

    同一 chat_id 的 fn 按提交顺序执行；不同 chat_id 互不阻塞。
    fn 抛错时事件照常置位，下一条继续执行。
    """
    done = threading.Event()
    with _CHAT_QUEUES_LOCK:
        q = _CHAT_QUEUES.get(chat_id)
        if q is None:
            q = queue.Queue()
            _CHAT_QUEUES[chat_id] = q
            threading.Thread(
                target=_chat_worker,
                args=(chat_id, q),
                daemon=True,
                name=f"chat-queue-{chat_id}",
            ).start()
        q.put((fn, done))
    return done


# --- 第 23 项：引用上下文 -------------------------------------------------
# parent_id 存在时取被引用消息拼 [Replying to: "…"]；取不到只跳过，
# 绝不报错阻塞。引用摘要上限 300 字符，换行压成空格。
# 2026-12-13 修卡片引用只显示 [interactive]：interactive 解析卡片
# JSON 提取文本元素；CardKit 实体引用（content 只有 card_id）先查
# 本地缓存（桥自己发的卡/答案），再试 cardkit:card:read 取实体，
# 都取不到回落 [interactive]。
REPLY_QUOTE_MAX_LEN = 300

import re as _re

_MD_STRIP_RES = (
    (_re.compile(r"!\[([^\]]*)\]\([^)]*\)"), r"\1"),
    (_re.compile(r"\[([^\]]+)\]\([^)]*\)"), r"\1"),
    (_re.compile(r"(?m)^\s{0,3}#{1,6}\s+"), ""),
    (_re.compile(r"(?m)^\s*>\s?"), ""),
    (_re.compile(r"\*\*([^*]+)\*\*"), r"\1"),
    (_re.compile(r"__([^_]+)__"), r"\1"),
    (_re.compile(r"`([^`]+)`"), r"\1"),
)


def _strip_markdown(text: str) -> str:
    for rx, rep in _MD_STRIP_RES:
        text = rx.sub(rep, text or "")
    return text


def _card_text_parts(node, parts: list, depth: int = 0) -> None:
    """递归收集卡片 JSON 里的文本元素（2.0 与旧版同路）。

    认 markdown/content、div/plain_text 的 text.content、header
    title、按钮 text、表格单元格等常见形状；容器（column_set/
    form/collapsible_panel/interactive_container/columns/elements）
    靠通用递归穿透，不逐个枚举。"""
    if depth > 12 or node is None:
        return
    if isinstance(node, list):
        for item in node:
            _card_text_parts(item, parts, depth + 1)
        return
    if not isinstance(node, dict):
        return
    tag = node.get("tag") or ""
    if tag == "markdown" and isinstance(node.get("content"), str):
        parts.append(node["content"])
    text = node.get("text")
    if isinstance(text, dict) and isinstance(text.get("content"), str):
        parts.append(text["content"])
    elif isinstance(text, str) and tag in ("plain_text", "div", "button"):
        parts.append(text)
    title = node.get("title")
    if isinstance(title, dict) and isinstance(title.get("content"), str):
        parts.append(title["content"])
    elif isinstance(title, str) and tag == "header":
        parts.append(title)
    # 表格行/单元格等其余结构通用递归（跳过已取的 text/title 防重复）
    for key, value in node.items():
        if key in ("text", "title", "content") and tag in (
                "markdown", "plain_text", "div", "button", "header"):
            continue
        if isinstance(value, (dict, list)):
            _card_text_parts(value, parts, depth + 1)


def extract_card_text(data) -> str:
    """卡片 JSON（dict 或 JSON 字符串）-> 纯文本摘要，取不到回 ""。"""
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except (ValueError, TypeError):
            return ""
    if not isinstance(data, dict):
        return ""
    parts: list = []
    _card_text_parts(data, parts)
    seen, out = set(), []
    for part in parts:
        cleaned = " ".join(_strip_markdown(part).split())
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return " ".join(out)


def _card_id_from_content(data) -> str:
    """interactive content 是 CardKit 实体引用时取 card_id。"""
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except (ValueError, TypeError):
            return ""
    if not isinstance(data, dict):
        return ""
    inner = data.get("data") if isinstance(data.get("data"), dict) else {}
    return (inner.get("card_id") or data.get("card_id") or "").strip()


def _fetch_card_entity_text(card_id: str) -> str:
    """cardkit:card:read 取卡片实体内容解析文本；失败回 ""。

    GET /cardkit/v1/cards/{card_id} 返回形状未在官方文档确证，
    对 data.card / data.data（JSON 字符串）/ data 本身都做兼容
    解析；接口不支持或无权限时异常被吞、回落本地缓存/[interactive]。"""
    try:
        from feishu_bridge.core.feishu_api import (api_request,
                                                   get_tenant_access_token)
        token = get_tenant_access_token()
        data = api_request("GET", f"/cardkit/v1/cards/{card_id}", token,
                           "get card entity") or {}
    except Exception as exc:  # noqa: BLE001 - 取不到只回落
        print(f"[reply] card entity fetch skipped: {type(exc).__name__}")
        return ""
    for cand in (data.get("card"), data.get("data"), data):
        text = extract_card_text(cand)
        if text:
            return text
    return ""


def _lookup_sent_cache(parent_id: str, db_path: str = "") -> str:
    """本地缓存查被引用消息文本：sent_message_cache 优先，其次
    队列行 progress_card_message_id -> reply_text（流式答案卡）、
    message_id -> content（入站原文）。查不到/库不可用回 ""。"""
    try:
        conn = sqlite3.connect(db_path or CONFIG.db_path, timeout=5)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sent_message_cache ("
                "message_id TEXT PRIMARY KEY, text TEXT NOT NULL DEFAULT '',"
                " created_at_ms INTEGER NOT NULL DEFAULT 0)")
            row = conn.execute(
                "SELECT text FROM sent_message_cache WHERE message_id=?",
                (parent_id,)).fetchone()
            if row and (row[0] or "").strip():
                return " ".join(_strip_markdown(row[0]).split())
            cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
            if "progress_card_message_id" in cols:
                row = conn.execute(
                    "SELECT reply_text FROM messages "
                    "WHERE progress_card_message_id=? "
                    "AND reply_text IS NOT NULL AND reply_text<>'' "
                    "ORDER BY id DESC LIMIT 1", (parent_id,)).fetchone()
                if row and (row[0] or "").strip():
                    return " ".join(_strip_markdown(row[0]).split())
            row = conn.execute(
                "SELECT content FROM messages WHERE message_id=?",
                (parent_id,)).fetchone()
            if row and (row[0] or "").strip():
                return " ".join(row[0].split())
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - 缓存查不到只回落 API
        return ""
    return ""


def cache_sent_message(message_id: str, text: str,
                       db_path: str = "") -> None:
    """桥自己发出的卡片/答案落本地缓存（引用还原兜底）。
    保留最近 10000 条；失败静默，不阻塞发送。"""
    if not message_id or not (text or "").strip():
        return
    try:
        conn = sqlite3.connect(db_path or CONFIG.db_path, timeout=5)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sent_message_cache ("
                "message_id TEXT PRIMARY KEY, text TEXT NOT NULL DEFAULT '',"
                " created_at_ms INTEGER NOT NULL DEFAULT 0)")
            conn.execute(
                "INSERT OR REPLACE INTO sent_message_cache "
                "(message_id, text, created_at_ms) VALUES (?, ?, ?)",
                (message_id, text[:2000], int(time.time() * 1000)))
            conn.execute(
                "DELETE FROM sent_message_cache WHERE message_id NOT IN "
                "(SELECT message_id FROM sent_message_cache "
                "ORDER BY created_at_ms DESC LIMIT 10000)")
            conn.commit()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - 缓存失败不阻塞
        pass


def attach_reply_context(text: str, quoted: str) -> str:
    """把被引用内容的摘要以前缀拼进正文；已包含该引用时不再重复拼。"""
    quoted = (quoted or "").strip()
    if not quoted:
        return text
    if quoted in text:
        return text
    if len(quoted) > REPLY_QUOTE_MAX_LEN:
        quoted = quoted[:REPLY_QUOTE_MAX_LEN].rstrip() + "…"
    return f'[Replying to: "{quoted}"]\n{text}'


def _fetch_parent_via_sdk(parent_id: str) -> tuple[str, str]:
    """用 lark-oapi 取单条被引用消息，返回 (msg_type, raw_content)。

    接口以 SDK 为准：GetMessageRequest.builder().message_id(..)，
    client.im.v1.message.get(req)，resp.data.items[0] 为 Message，
    正文在 .body.content。任何异常由调用方处理，这里直接抛出。
    """
    client = lark.Client.builder().app_id(CONFIG.app_id).app_secret(CONFIG.app_secret).build()
    req = GetMessageRequest.builder().message_id(parent_id).build()
    resp = client.im.v1.message.get(req)
    if not resp.success():
        raise RuntimeError(f"get message failed: {resp.code} {resp.msg}")
    items = (resp.data.items or []) if resp.data else []
    if not items:
        raise RuntimeError("get message returned no items")
    parent = items[0]
    body = getattr(parent, "body", None)
    return parent.msg_type or "", (body.content if body else "") or ""


def fetch_parent_text(parent_id: str, fetch_fn=None, cache_fn=None,
                      card_fn=None) -> str:
    """取被引用消息的文本摘要；取不到返回 ""，永不抛错阻塞主流程。

    顺序：本地缓存（桥自己发的卡/答案）-> API 取父消息 ->
    interactive 解析卡片 JSON -> CardKit 实体引用试 cardkit 读
    -> 回落 [interactive]。fetch_fn/cache_fn/card_fn 可注入测试
    替身；注入 fetch_fn 时默认不查本地缓存（保持测试隔离），
    显式传 cache_fn 则先查它。"""
    if not parent_id:
        return ""
    try:
        if cache_fn is not None:
            cached = cache_fn(parent_id)
        elif fetch_fn is None:
            cached = _lookup_sent_cache(parent_id)
        else:
            cached = ""
        if cached and cached.strip():
            return " ".join(cached.split())
        msg_type, raw = (fetch_fn or _fetch_parent_via_sdk)(parent_id)
        if msg_type == "interactive":
            text = extract_card_text(raw)
            if text:
                return text
            card_id = _card_id_from_content(raw)
            if card_id:
                text = (card_fn or _fetch_card_entity_text)(card_id)
                if text and text.strip():
                    return " ".join(text.split())
            return "[interactive]"
        text, _file_key, _file_name = parse_content(msg_type, raw)
        return " ".join(text.split())
    except Exception as exc:  # noqa: BLE001 - 引用取不到只跳过
        print(f"[reply] parent fetch skipped {parent_id}: {exc}")
        return ""

# 消息过期丢弃：create_time 距现在超过该值（毫秒）直接丢弃，
# 防网关重启后飞书重放旧消息。按 clawdbot-feishu 的
# DEFAULT_MAX_MESSAGE_AGE_MS=300_000。
MAX_MESSAGE_AGE_MS = 300_000


def is_stale(create_time, now_ms: int) -> bool:
    """create_time 为飞书事件消息的毫秒时间戳；拿不到则不丢弃。"""
    if not create_time:
        return False
    try:
        ts = int(create_time)
    except (TypeError, ValueError):
        return False
    if ts < 10**12:  # 容错：若给的是秒级时间戳，转毫秒
        ts *= 1000
    return now_ms - ts > MAX_MESSAGE_AGE_MS


# --- P0：网关非 @ 群消息分流（R-F1-12 / D-F1-12） -------------------------
# group_msg 开通后，飞书会把群里全部用户消息推到 wss；没有分流，机器人
# 会对群里每句话都回复。分流在白名单检查之后、入队之前，只拦非 p2p
# 会话里不含机器人 @ 的消息；私聊永远不拦；实时路径不推进回补水位。
# 判定函数是纯函数，实时路径与回补路径共用（回补在 P1 接入）。
BOT_OPEN_ID_ENV = os.environ.get("FEISHU_BOT_OPEN_ID", "").strip()
SHUNT_RETRY_INTERVAL_S = 3600  # 降级模式下每小时重试获取一次 bot open_id
SHUNT_DAILY_ALERT_FILE_FMT = "shunt_daily_{date}.json"


def _fetch_bot_open_id_from_api() -> str:
    """调 GET /bot/v3/info 取机器人自己的 open_id。

    返回体是 {"bot": {"open_id": ...}, "code": 0, ...}（注意不在 data
    字段里，所以不用 feishu_api.api_request）。失败返回 ""，不抛错；
    open_id 本身不打印、不记日志。"""
    try:
        import requests

        from feishu_bridge.core.feishu_api import BASE, get_tenant_access_token

        token = get_tenant_access_token()
        resp = requests.get(f"{BASE}/bot/v3/info",
                            headers={"Authorization": f"Bearer {token}"},
                            timeout=30)
        data = resp.json()
        bot = data.get("bot") or {}
        return (bot.get("open_id") or "").strip()
    except Exception as exc:  # noqa: BLE001 - 取不到只进降级模式
        print(f"[shunt] bot open_id fetch failed: {exc}")
        return ""


def resolve_bot_open_id() -> str:
    """机器人 open_id 来源（按优先级）：.env 的 FEISHU_BOT_OPEN_ID，
    否则调接口获取。都取不到返回 ""（调用方进降级模式）。"""
    if BOT_OPEN_ID_ENV:
        return BOT_OPEN_ID_ENV
    return _fetch_bot_open_id_from_api()


def _mention_open_ids(mentions) -> list:
    """从事件/列表接口的 mentions 里抽 open_id 字符串。

    覆盖三种形态：SDK MentionEvent（id 是 UserId 对象，取 .open_id）、
    列表接口 Mention（id 是 str 或 {"open_id": ...} 的 dict）、
    纯 dict（id 同上）。"all"（@所有人）原样保留，由调用方判断。"""
    ids = []
    for m in mentions or []:
        ident = getattr(m, "id", None)
        if ident is None and isinstance(m, dict):
            ident = m.get("id")
        if ident is None:
            continue
        if isinstance(ident, str):
            oid = ident
        elif isinstance(ident, dict):
            oid = ident.get("open_id") or ""
        else:
            oid = getattr(ident, "open_id", "") or ""
        if oid:
            ids.append(oid)
    return ids


def should_shunt(chat_id: str, chat_type, mentions, bot_open_id,
                 dm_chat_id: str = "") -> bool:
    """是否丢弃这条消息（P0 分流判定，实时与回补共用）。

    - p2p（私聊）永远不拦；chat_type 为空时按 chat_id 是否等于 DM
      chat_id 判断（本桥只有一个私聊会话）。
    - bot_open_id 为 None（尚未初始化，如单元测试直接 import 时）：
      不拦，保持旧行为。
    - bot open_id 已知：mentions 里不含机器人 → 拦。
    - bot open_id 为 ""（降级模式）：mentions 为空、或只含 @所有人
      ("all") 时必定没 @ 机器人 → 拦；mentions 非空时放行，保住群 @。
    """
    ctype = (chat_type or "").strip()
    if not ctype:
        ctype = "p2p" if (chat_id or "") == (dm_chat_id or "") else "group"
    if ctype == "p2p":
        return False
    if bot_open_id is None:
        return False
    ids = _mention_open_ids(mentions)
    if bot_open_id:
        return bot_open_id not in ids
    # 降级模式：只丢弃明确不含 @ 的消息。
    return not ids or set(ids) == {"all"}


def mentions_bot(mentions, bot_open_id: str) -> bool:
    """mentions 里是否含机器人（回补群聊过滤用，P1；P0 先提供函数）。"""
    if not bot_open_id:
        return False
    return bot_open_id in _mention_open_ids(mentions)


class ShuntState:
    """分流运行状态：bot open_id 与降级模式（线程安全）。

    bot_open_id 三态：None=尚未初始化（不分流）、""=已初始化但取不到
    （降级模式）、"ou_..."=正常。降级/恢复通知每轮降级各只发一次。"""

    def __init__(self):
        self._lock = threading.Lock()
        self.bot_open_id = None
        self.degraded = False
        self.degraded_since_ms = 0
        self._degrade_notice_sent = False
        self._recover_notice_sent = False

    def get_bot_open_id(self):
        with self._lock:
            return self.bot_open_id

    def is_degraded(self) -> bool:
        with self._lock:
            return self.degraded

    def _write_daily_alert(self, alert: bool, event: str) -> None:
        """写每日汇总文件 logs/shunt_daily_YYYY-MM-DD.json：
        {"date": ..., "alert": bool, "events": [{at, event}]}。
        写失败只记日志，永不抛错。"""
        try:
            logs_dir = os.path.join(
                os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "logs")
            os.makedirs(logs_dir, exist_ok=True)
            date = time.strftime("%Y-%m-%d", time.localtime())
            path = os.path.join(
                logs_dir, SHUNT_DAILY_ALERT_FILE_FMT.format(date=date))
            data = {"date": date, "alert": alert, "events": []}
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
                    data.setdefault("events", [])
            except (OSError, ValueError):
                pass
            data["alert"] = alert
            data["events"].append(
                {"at": int(time.time() * 1000), "event": event})
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception as exc:  # noqa: BLE001 - 告警写失败不影响主流程
            print(f"[shunt] daily alert write failed: {exc}")

    def _send_dm_notice(self, text: str) -> bool:
        """复用 feishu_api 的 DM 发送路径发一条文本通知到用户私聊。
        失败只记日志，返回 False（调用方下次重试时再发）。"""
        try:
            from feishu_bridge.core.feishu_api import get_tenant_access_token, send_text_message

            token = get_tenant_access_token()
            send_text_message(token, CONFIG.dm_chat_id, text,
                              receive_id_type="chat_id")
            return True
        except Exception as exc:  # noqa: BLE001 - 通知失败不阻塞主流程
            print(f"[shunt] dm notice failed: {exc}")
            return False

    def enter_degraded(self) -> None:
        """进入降级模式：记告警日志 + 每日汇总 alert=true + 发一次 DM 通知。"""
        with self._lock:
            if self.degraded:
                return
            self.degraded = True
            self.degraded_since_ms = int(time.time() * 1000)
            self._recover_notice_sent = False
            notice_needed = not self._degrade_notice_sent
        print("[shunt] ALERT: bot open_id unavailable, entering degraded mode "
              "(drop only messages with empty mentions)")
        self._write_daily_alert(True, "degraded_start")
        if notice_needed and CONFIG.dm_chat_id:
            if self._send_dm_notice(
                    "【飞书桥提醒】取不到机器人自己的 open_id，群消息分流进入"
                    "降级模式：只有明确没 @ 机器人的群消息会被丢弃，@ 机器人"
                    "的消息照常处理；@ 别人的消息可能漏网入队。私聊不受影响，"
                    "正在每小时重试获取。"):
                with self._lock:
                    self._degrade_notice_sent = True

    def exit_degraded(self, bot_open_id: str) -> None:
        """退出降级模式：恢复正常分流，记日志 + 每日汇总 + 发一次恢复通知。"""
        with self._lock:
            was_degraded = self.degraded
            self.bot_open_id = bot_open_id
            self.degraded = False
            self.degraded_since_ms = 0
            self._degrade_notice_sent = False
            notice_needed = was_degraded and not self._recover_notice_sent
        print("[shunt] bot open_id recovered, exiting degraded mode")
        self._write_daily_alert(False, "degraded_recovered")
        if notice_needed and CONFIG.dm_chat_id:
            if self._send_dm_notice(
                    "【飞书桥提醒】机器人 open_id 已恢复，群消息分流退出"
                    "降级模式，恢复正常。"):
                with self._lock:
                    self._recover_notice_sent = True

    def initialize(self) -> None:
        """启动时解析 bot open_id：取到则正常模式，取不到则进降级模式。"""
        bot_open_id = resolve_bot_open_id()
        with self._lock:
            self.bot_open_id = bot_open_id
        if bot_open_id:
            print("[shunt] bot open_id resolved, shunt active")
        else:
            self.enter_degraded()

    def retry_loop(self, stop_event: threading.Event) -> None:
        """降级模式下的重试线程：每小时重试获取一次，取到即退出降级；
        未降级时直接返回。失败时不抛错，下次继续重试。"""
        while not stop_event.is_set():
            if not self.is_degraded():
                return
            stop_event.wait(SHUNT_RETRY_INTERVAL_S)
            if stop_event.is_set() or not self.is_degraded():
                return
            bot_open_id = resolve_bot_open_id()
            if bot_open_id:
                self.exit_degraded(bot_open_id)
                return
            print("[shunt] bot open_id retry failed, staying in degraded mode")


SHUNT = ShuntState()


def _ack_reaction_enabled(chat_id: str, chat_type: str = "") -> bool:
    """D1 开关：总开关 ACK_REACTION_ENABLED（默认开，0 关，运维兜底）；
    群聊另有 ACK_REACTION_GROUPS（默认开，0 关）。

    群聊判断：有 chat_type 时看它是否为 p2p；没有时用 dm_chat_id 比对。
    """
    if os.environ.get("ACK_REACTION_ENABLED", "1") == "0":
        return False
    if chat_type:
        is_group = chat_type != "p2p"
    else:
        is_group = bool(CONFIG.dm_chat_id) and chat_id != CONFIG.dm_chat_id
    if is_group and os.environ.get("ACK_REACTION_GROUPS", "1") == "0":
        return False
    return True


def _add_ack_reaction_bg(message_id: str, chat_id: str,
                         chat_type: str = "") -> None:
    """D1：入队成功后在独立线程加 Typing 表情，不占事件应答时间。

    只加、不删：删除由 queue_api 的 /reply 成功路径与 maintenance 的
    兜底清理负责。失败（限流/无权限/网络）只记日志，不影响入队。
    """
    if not _ack_reaction_enabled(chat_id, chat_type):
        return

    def _run():
        try:
            from feishu_bridge.core.feishu_api import add_typing_reaction, get_tenant_access_token
            token = get_tenant_access_token()
            reaction_id = add_typing_reaction(token, message_id)
            conn = sqlite3.connect(CONFIG.db_path, timeout=10)
            try:
                # 分层目标①埋点：Typing 上屏时刻（探针算入队->确认）。
                cols = {r[1] for r in conn.execute(
                    "PRAGMA table_info(messages)")}
                if "ack_reaction_at_ms" in cols:
                    conn.execute(
                        "UPDATE messages SET ack_reaction_id=?, "
                        "ack_reaction_at_ms=? WHERE message_id=?",
                        (reaction_id, int(time.time() * 1000),
                         message_id))
                else:
                    conn.execute(
                        "UPDATE messages SET ack_reaction_id=? "
                        "WHERE message_id=?",
                        (reaction_id, message_id))
                _r = conn.execute(
                    "SELECT id FROM messages WHERE message_id=?",
                    (message_id,)).fetchone()
                if _r:
                    _probe.record(conn, _r[0], "typing_ack")
                conn.commit()
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 - 指示失败不影响主流程
            print(f"[ack-reaction] add failed message={message_id}: {exc}")

    threading.Thread(target=_run, daemon=True, name="ack-reaction").start()



def _maybe_fast_path_bg(row_id, content):
    """分层目标②③：入队即触发快路径，不等 hook 5 秒轮询。

    hook poll 下限 5 秒是快路径端到端 <1s 的硬下限；gateway
    入队成功后在独立线程 spawn fast_path handle（确定性命令/
    控制命令/interim 命中才 spawn），与 hook 侧 handle 靠
    claim 围栏去重（先 claim 者处理，后者 409 静默）。未命中
    或失败行保持 new，hook 照常唤醒 worker，不丢消息。
    FEISHU_GATEWAY_FASTPATH=0 可关（回落纯 hook 路径）。"""
    if os.environ.get("FEISHU_GATEWAY_FASTPATH", "1") == "0":
        return False
    try:
        from feishu_bridge.tools.fast_path import (
            match_command, match_interim)
        from feishu_bridge.tools.intent_classifier import (
            normalize_text)
        text = normalize_text(content or "")
        if not (match_command(content or "")
                or match_interim(content or "")
                or text in ("/stop", "/new", "停止", "新话题")):
            return False
    except Exception:  # noqa: BLE001（匹配失败回落 hook）
        return False

    def _run():
        try:
            bridge = os.path.dirname(os.path.dirname(
                os.path.dirname(os.path.abspath(__file__))))
            env = dict(os.environ, PYTHONPATH=bridge,
                       FEISHU_FAST_CACHE="1",
                       QUEUE_DB=CONFIG.db_path)
            subprocess.run(
                [sys.executable, "-m",
                 "feishu_bridge.tools.fast_path", "handle",
                 str(row_id)],
                env=env, timeout=25,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL)
        except Exception as exc:  # noqa: BLE001
            print(f"[fast-path-bg] row={row_id} failed: "
                  f"{type(exc).__name__}")

    threading.Thread(target=_run, daemon=True,
                     name="fast-path-bg").start()
    return True

def enqueue(message_id, chat_id, open_id, message_type, content, file_key="", file_name="",
            create_time_ms=0, source="wss", chat_type=""):
    """message_id 去重：飞书重试时同一条只存一次。

    source：'wss'（实时）或 'backfill'（启动回补入队，P1）。

    #11：OperationalError（database is locked）重试 3 次、100/200/400ms
    退避并记日志；WAL + busy_timeout=10s 已能吸收短暂碰撞，这层是
    最后一道防线——重试耗尽才抛错（调用方 _chat_worker 只记日志，
    极端情况下仍可能丢消息，但比无重试时 5 秒即丢好得多）。"""
    delays = (0.1, 0.2, 0.4)
    for attempt in range(4):
        try:
            with DB_LOCK:
                cur = DB.execute(
                    """INSERT OR IGNORE INTO messages
                       (message_id, chat_id, open_id, message_type, content, file_key, file_name,
                        create_time_ms, source)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (message_id, chat_id, open_id, message_type, content, file_key, file_name,
                     int(create_time_ms or 0), source),
                )
                inserted = cur.rowcount == 1
                if inserted:
                    try:
                        _probe.record(DB, cur.lastrowid, "enqueued",
                                      source)
                    except Exception:  # noqa: BLE001 探针不阻塞入队
                        pass
                DB.commit()
                # D1：入队成功后加 Typing 表情（实时 source='wss' 与
                # 回补 source='backfill' 都加；卡片动作行
                # message_type='card_action' 不加；线程内做，
                # 不占事件应答时间）。回补消息此前被排除在外，导致
                # 断线期间的消息恢复后无状态信号。
                if inserted and source in ("wss", "backfill") and message_type != "card_action":
                    _add_ack_reaction_bg(message_id, chat_id, chat_type)
                if inserted and source == "wss" and message_type == "text":
                    _maybe_fast_path_bg(cur.lastrowid, content)
                if inserted:
                    try:
                        from feishu_bridge.core.shared_context import (
                            maybe_refresh_async)
                        maybe_refresh_async()
                    except Exception:
                        pass
                    # 本地镜像自动刷新：节流+后台线程，不阻塞入队；
                    # FEISHU_MIRROR_AUTO=0 可关（见 core/mirror.py）。
                    try:
                        from feishu_bridge.core import mirror
                        mirror.maybe_refresh_async(
                            db_path=CONFIG.db_path)
                    except Exception:
                        pass
                return inserted
        except sqlite3.OperationalError as exc:
            try:
                DB.rollback()
            except sqlite3.Error:
                pass
            if attempt >= 3:
                raise
            print(f"[enqueue] OperationalError ({exc}), retry {attempt + 1}/3 "
                  f"after {delays[attempt]}s: message_id={message_id}")
            time.sleep(delays[attempt])
    return False


def parse_content(message_type: str, raw: str) -> tuple[str, str, str]:
    """返回 (text, file_key, file_name)。只解析最常见的几种类型。"""
    try:
        data = json.loads(raw or "{}")
    except json.JSONDecodeError:
        return raw or "", "", ""
    if message_type == "text":
        return data.get("text", ""), "", ""
    if message_type == "image":
        return "[图片]", data.get("image_key", ""), ""
    if message_type == "file":
        return f"[文件] {data.get('file_name', '')}", data.get("file_key", ""), data.get("file_name", "")
    if message_type == "audio":
        return "[语音]", data.get("file_key", ""), data.get("file_name", "")
    if message_type == "video":
        return "[视频]", data.get("file_key", ""), data.get("file_name", "")
    if message_type == "post":
        return _parse_post(data)
    if message_type in FORWARDED_MESSAGE_TYPES:
        return _parse_forwarded_fallback(data)
    return f"[{message_type}]", "", ""


def _parse_forwarded_fallback(data: dict) -> tuple[str, str, str]:
    """转发消息事件自带内容的兜底解析：取 text 字段，post 形取正文，
    否则只留占位。正常路径是 _fetch_forwarded_via_sdk 读接口完整内容；
    这里只在接口取数失败时用，不静默丢消息。"""
    text = data.get("text")
    if isinstance(text, str) and text.strip():
        return text.strip(), "", ""
    if isinstance(data.get("content"), list):
        return _parse_post(data)
    return "[转发消息]", "", ""


def _parse_post(data: dict) -> tuple[str, str, str]:
    """解析飞书富文本 post：抽出标题、正文和图片。

    post 的 content 可能是两种形状：
    - {"title": ..., "content": [[{"tag": "text", "text": ...},
      {"tag": "img", "image_key": ...}], ...]}
    - {"zh_cn": {"title": ..., "content": [[...]]}} / en_us 同理

    返回 (text, first_image_key, "")。text 里保留正文和 [图片] 标记，
    这样队列里的 worker 不用再手动去飞书接口下载也能知道图在哪。
    """
    body = data
    if isinstance(data.get("zh_cn"), dict):
        body = data["zh_cn"]
    elif isinstance(data.get("en_us"), dict):
        body = data["en_us"]
    title = (body.get("title") or "").strip()
    rows = body.get("content") or []
    texts: list[str] = []
    image_keys: list[str] = []
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, list):
                continue
            for el in row:
                if not isinstance(el, dict):
                    continue
                tag = el.get("tag", "")
                if tag == "text":
                    if el.get("text"):
                        texts.append(str(el["text"]))
                elif tag == "a":
                    t = str(el.get("text") or "")
                    href = str(el.get("href") or "")
                    texts.append(f"{t} ({href})" if href else t)
                elif tag == "at":
                    texts.append(f"@{el.get('user_id') or el.get('name') or ''}")
                elif tag == "img":
                    key = str(el.get("image_key") or "")
                    if key:
                        image_keys.append(key)
                        texts.append("[图片]")
                elif tag in ("media", "video"):
                    key = str(el.get("file_key") or el.get("image_key") or "")
                    if key:
                        image_keys.append(key)
                    texts.append("[视频]")
                elif tag:
                    texts.append(f"[{tag}]")
    text = " ".join(t for t in texts if t).strip()
    if title:
        text = f"{title} {text}".strip() if text else title
    if not text and not image_keys:
        return "[富文本消息]", "", ""
    if image_keys and "[图片]" not in text:
        text = f"{text} [图片]".strip() if text else "[图片]"
    return text or "[富文本消息]", image_keys[0] if image_keys else "", ""


# --- 第 18 项：转发消息接收侧合并 -------------------------------------------
# 按 clawdbot-feishu bot.ts 的接收侧规则（send.ts 的 merge_forward 取数）：
# - 转发消息（forwarded / merged_forwarded / merge_forward）先调接口
#   读完整内容（merge_forward 时接口还返回全部子消息），再挂 1.5 秒
#   窗口；窗口结束才合成一条 text 事件入队，message_id 为
#   {原id}:forwarded-flush:{毫秒时间戳}；
# - 窗口内到达的跟随消息（parent_id 指向该转发消息）与之合并
#   （"\n\n---\n\n" 连接并去重），由跟随消息本身入队，挂起的 flush 取消；
# - flush 后 10 分钟内重推同一条转发直接跳过（L3：_flushed 带 TTL
#   的已 flush 集合），防 synthetic_id 时间戳不同导致重复入队、
#   重复回复；10 分钟后再次主动转发可正常入队；
# - 跟随消息若先于转发消息到达（乱序），记 companion 标记（20 秒），
#   随后到达的转发消息直接丢弃，防父子各回一次；
# - 引用回复的合并仍靠 parent_id（既有的 [Replying to] 前缀），只有
#   parent_id 指向挂起中转发消息的跟随消息才参与窗口合并，其余引用
#   不进时间窗。
# 逐群串行队列保证同一 chat 内事件按序处理，所以转发取数期间不会
# 有同群跟随消息插队；窗口 flush 经同一串行队列入队，保序。
# 已知限制：挂起中的转发消息若在窗口结束前进程退出，flush 丢失，
# 不做持久化（与 clawdbot 内存 Map 一致）。
FORWARDED_MESSAGE_TYPES = frozenset({"forwarded", "merged_forwarded", "merge_forward"})
FORWARDED_COALESCE_WINDOW_MS = 1500
FORWARDED_COMPANION_TTL_MS = 20_000
FORWARDED_FLUSH_DEDUP_TTL_MS = 600_000  # 10 分钟
# L3：已 flush 的转发去重 TTL。flush 后重推的同一条转发会生成新的
# synthetic_id（带毫秒时间戳），库的 message_id 去重挡不住，会重复
# 入队、重复回复。这里记 (chat_id, forwarded_id) → 过期时间，10 分钟
# 内重推直接跳过；10 分钟后同一条原消息被用户再次主动转发时可正常
# 入队（所以不能简单去掉 synthetic_id 里的时间戳）。


def is_forwarded_message_type(message_type: str) -> bool:
    return (message_type or "") in FORWARDED_MESSAGE_TYPES


def merge_forwarded_content(base: str, addition: str) -> str:
    """用 "\n\n---\n\n" 连接转发内容与跟随消息；一方已包含另一方时去重。"""
    base = (base or "").strip()
    addition = (addition or "").strip()
    if not addition:
        return base
    if not base:
        return addition
    if addition in base or base in addition:
        return base if len(base) >= len(addition) else addition
    return f"{base}\n\n---\n\n{addition}"


def _fetch_forwarded_via_sdk(message_id: str) -> tuple[str, str, str]:
    """用 lark-oapi 取转发消息的完整内容，返回 (text, file_key, file_name)。

    merge_forward 时接口返回首条合并消息 + 全部子消息（items[1:]），
    逐条解析后用 "\\n\\n---\\n\\n" 连接；单条转发直接解析首条。
    任何异常由调用方处理，这里直接抛出。
    """
    client = lark.Client.builder().app_id(CONFIG.app_id).app_secret(CONFIG.app_secret).build()
    req = GetMessageRequest.builder().message_id(message_id).build()
    resp = client.im.v1.message.get(req)
    if not resp.success():
        raise RuntimeError(f"get message failed: {resp.code} {resp.msg}")
    items = (resp.data.items or []) if resp.data else []
    if not items:
        raise RuntimeError("get message returned no items")
    first_type = (items[0].msg_type or "") if items else ""
    if len(items) > 1 and first_type == "merge_forward":
        parts: list[str] = []
        file_key, file_name = "", ""
        for item in items[1:]:
            body = getattr(item, "body", None)
            t, fk, fn = parse_content(item.msg_type or "", (body.content if body else "") or "")
            if t.strip():
                parts.append(t.strip())
            if not file_key and fk:
                file_key, file_name = fk, fn
        return "\n\n---\n\n".join(parts), file_key, file_name
    first = items[0]
    body = getattr(first, "body", None)
    return parse_content(first.msg_type or "", (body.content if body else "") or "")


def fetch_forwarded_text(message_id: str, fetch_fn=None) -> tuple[str, str, str]:
    """取转发消息的完整内容；取不到返回 ("", "", "")，永不抛错阻塞主流程。

    fetch_fn(message_id) -> (text, file_key, file_name)，可注入测试替身；
    省略时走 _fetch_forwarded_via_sdk。
    """
    if not message_id:
        return "", "", ""
    try:
        return (fetch_fn or _fetch_forwarded_via_sdk)(message_id)
    except Exception as exc:  # noqa: BLE001 - 取不到只回退到事件内容
        print(f"[forwarded] full fetch skipped {message_id}: {exc}")
        return "", "", ""


class ForwardedCoalescer:
    """转发消息的 1.5 秒合并窗口（§18 接收侧），线程安全。"""

    def __init__(self, window_ms=FORWARDED_COALESCE_WINDOW_MS,
                 companion_ttl_ms=FORWARDED_COMPANION_TTL_MS,
                 flushed_ttl_ms=FORWARDED_FLUSH_DEDUP_TTL_MS,
                 enqueue_fn=None, submit_serial=None, db_conn=None):
        self.window_s = window_ms / 1000.0
        self.companion_ttl_ms = companion_ttl_ms
        self.flushed_ttl_ms = flushed_ttl_ms
        self._enqueue = enqueue_fn or enqueue
        self._submit_serial = submit_serial or run_serial_per_chat
        self._lock = threading.Lock()
        self._pending: dict = {}
        self._companions: dict = {}
        # L3：已 flush 的 (chat_id, forwarded_id) -> 过期时间（毫秒）。
        # 10 分钟内重推同一条转发时跳过，防重复入队、重复回复。
        self._flushed: dict = {}
        # L3 持久化：db_conn 给定时，已 flush 记录同时写
        # forwarded_flushed 表，网关重启后仍能去重；为 None 时保持
        # 现有纯内存行为。DB 操作失败时回退到纯内存、记日志，绝不
        # 阻塞 flush。
        self._db = db_conn

    def _db_already_flushed(self, key, now_ms: int) -> bool:
        """查 forwarded_flushed 表：TTL 内已 flush 过返回 True，否则
        记一行并返回 False。须在 self._lock 内调用。DB 失败返回
        False（回退纯内存），调用方仍按内存集合去重。"""
        if self._db is None:
            return False
        try:
            cutoff = now_ms - self.flushed_ttl_ms
            self._db.execute(
                "DELETE FROM forwarded_flushed WHERE flushed_at_ms < ?",
                (cutoff,))
            row = self._db.execute(
                "SELECT 1 FROM forwarded_flushed "
                "WHERE chat_id = ? AND forwarded_id = ? "
                "AND flushed_at_ms >= ?",
                (key[0], key[1], cutoff)).fetchone()
            if row is not None:
                self._db.commit()
                return True
            self._db.execute(
                "INSERT OR REPLACE INTO forwarded_flushed "
                "(chat_id, forwarded_id, flushed_at_ms) VALUES (?, ?, ?)",
                (key[0], key[1], now_ms))
            self._db.commit()
            return False
        except Exception as exc:  # noqa: BLE001 - DB 失败只回退内存
            print(f"[recv] forwarded-flush db fallback: {exc}")
            try:
                self._db.rollback()
            except Exception:
                pass
            return False

    def reset(self):
        """测试用：取消全部挂起定时器并清空状态。"""
        with self._lock:
            for entry in self._pending.values():
                entry["timer"].cancel()
            self._pending.clear()
            self._companions.clear()
            self._flushed.clear()

    def _now_ms(self) -> int:
        return int(time.time() * 1000)

    def _prune_flushed(self, now_ms: int) -> None:
        for key, expire in list(self._flushed.items()):
            if expire <= now_ms:
                del self._flushed[key]

    def _prune_companions(self, now_ms: int) -> None:
        for key, expire in list(self._companions.items()):
            if expire <= now_ms:
                del self._companions[key]

    def mark_companion(self, chat_id: str, parent_id: str) -> None:
        """记一条跟随消息：parent_id 指向的转发消息若随后到达则跳过。"""
        if not parent_id:
            return
        now_ms = int(time.time() * 1000)
        with self._lock:
            self._prune_companions(now_ms)
            self._companions[(chat_id, parent_id)] = now_ms + self.companion_ttl_ms

    def consume_companion(self, chat_id: str, forwarded_id: str) -> bool:
        """转发消息到达时查：已有跟随消息先回过则 True（只消费一次）。"""
        now_ms = int(time.time() * 1000)
        with self._lock:
            self._prune_companions(now_ms)
            return self._companions.pop((chat_id, forwarded_id), None) is not None

    def register(self, chat_id: str, forwarded_id: str, open_id: str,
                 content: str, file_key: str = "", file_name: str = "") -> None:
        """挂起一条转发消息，窗口结束时 flush 合成 text 事件入队。
        同一 key 重复注册时取消旧定时器（与 clawdbot 一致）。"""
        key = (chat_id, forwarded_id)
        token = f"{forwarded_id}:{time.time_ns()}"
        timer = threading.Timer(self.window_s, self._flush, args=(key, token))
        timer.daemon = True
        entry = {"token": token, "timer": timer, "chat_id": chat_id,
                 "forwarded_id": forwarded_id, "open_id": open_id,
                 "content": content, "file_key": file_key, "file_name": file_name}
        with self._lock:
            self._prune_flushed(self._now_ms())
            old = self._pending.pop(key, None)
            if old is not None:
                old["timer"].cancel()
            self._pending[key] = entry
        timer.start()

    def try_merge_companion(self, chat_id: str, parent_id: str, text: str):
        """parent_id 指向挂起中转发消息时合并并返回合并后文本，否则 None。
        合并成功即取消挂起的 flush，防父子各回一次。"""
        key = (chat_id, parent_id)
        with self._lock:
            entry = self._pending.pop(key, None)
        if entry is None:
            return None
        entry["timer"].cancel()
        return merge_forwarded_content(entry["content"], text)

    def _flush(self, key, token):
        with self._lock:
            entry = self._pending.get(key)
            if entry is None or entry["token"] != token:
                return
            del self._pending[key]
            # L3：10 分钟内已 flush 过同一条转发则跳过（查 + 记在同一把
            # 锁内完成，防并发两次 flush 都通过）。过期项顺手清理。
            # 内存集合是快路径；db_conn 给定时再查 forwarded_flushed
            # 表（重启后仍去重），DB 失败时回退纯内存。
            now_ms = self._now_ms()
            self._prune_flushed(now_ms)
            if key in self._flushed:
                print(f"[recv] forwarded-flush skip dup-in-ttl {key[1]}")
                return
            if self._db_already_flushed(key, now_ms):
                self._flushed[key] = now_ms + self.flushed_ttl_ms
                print(f"[recv] forwarded-flush skip dup-in-ttl(db) {key[1]}")
                return
            self._flushed[key] = now_ms + self.flushed_ttl_ms
        chat_id = entry["chat_id"]
        synthetic_id = f"{entry['forwarded_id']}:forwarded-flush:{int(time.time() * 1000)}"
        content, file_key, file_name = entry["content"], entry["file_key"], entry["file_name"]
        open_id = entry["open_id"]

        def _do_flush():
            inserted = self._enqueue(synthetic_id, chat_id, open_id, "text",
                                     content, file_key, file_name)
            print(f"[recv] forwarded-flush {'new' if inserted else 'dup'} "
                  f"{synthetic_id} {redact_body(content)}")

        # 经同一 chat 的串行队列入队，保序；定时器线程不直接写库。
        self._submit_serial(chat_id, _do_flush)


FORWARD_COALESCE = ForwardedCoalescer(db_conn=DB)


# --- 启动回补（断线期间漏消息找回） -----------------------------------------
# 网关启动时（wss 启动前，走 HTTP 接口，不依赖 wss）按会话拉取断线期间
# 的消息，只把满足以下条件的入队（status='new'，SQLite 按 message_id
# 去重）：时间在启动前 24 小时窗口内、且比该会话的水位新；再加去重：
# 同一会话 24 小时内已有文本完全相同的消息时跳过（防用户已重发后又
# 回补出重复回答），同一批里相同文本只留最新一条。私聊与群聊都补，
# 群聊只补 @ 机器人的消息（见 D-F1-05；需要 im:message.group_msg，
# 未开通时该会话报错跳过，私聊照常）。注意：5 分钟过期丢弃规则只针对
# 实时收到的 wss 消息，回补不走那条。
# 水位（backfill_watermarks，每会话一行）只前进不后退；实时路径不推
# 进水位，只有回补推进（R1(3)）。逐页提交时水位不越过未入队的候选
# 消息（cap 到最旧候选前 1 毫秒），中途出错下一轮从同一位置继续，
# 绝不出现“水位已推进、消息没处理”的空洞。
# 超过 5 条候选时一律只入队最新 5 条（R-F1-03 统一规则），其余计入
# skipped_overflow，恢复通知会说清未补数量；水位仍推进到窗口末端。
BACKFILL_WINDOW_MINUTES = 1440
BACKFILL_TEXT_DEDUP_HOURS = 24
BACKFILL_MAX_PAGES = 10
BACKFILL_PAGE_SIZE = 50
BACKFILL_MAX_ENQUEUE_PER_CHAT = 5
BACKFILL_TIME_BUDGET_S = 60


def get_watermark(conn, chat_id: str):
    """取某会话的回补水位 (last_create_ms, last_message_id)，无行返回 (0, "")。"""
    try:
        row = conn.execute(
            "SELECT last_create_ms, last_message_id FROM backfill_watermarks "
            "WHERE chat_id=?", (chat_id,)).fetchone()
        return (int(row[0] or 0), row[1] or "") if row else (0, "")
    except Exception:  # noqa: BLE001 - 表不存在等情况按 0 处理
        return (0, "")


def set_watermark(conn, chat_id: str, last_create_ms: int, last_message_id: str) -> None:
    """写某会话的回补水位（INSERT OR REPLACE，立即提交）。"""
    conn.execute(
        "INSERT OR REPLACE INTO backfill_watermarks "
        "(chat_id, last_create_ms, last_message_id, updated_at_ms) "
        "VALUES (?, ?, ?, ?)",
        (chat_id, int(last_create_ms or 0), last_message_id or "",
         int(time.time() * 1000)))
    conn.commit()


def init_dm_watermark(conn, chat_id: str) -> None:
    """私聊水位初值：新表建好后只算一次，取库里该会话已有的最大
    create_time_ms（避免首轮把旧消息全当新消息回补）。已有水位行时不动。"""
    row = conn.execute("SELECT 1 FROM backfill_watermarks WHERE chat_id=?",
                       (chat_id,)).fetchone()
    if row:
        return
    row = conn.execute("SELECT MAX(create_time_ms) FROM messages WHERE chat_id=?",
                       (chat_id,)).fetchone()
    set_watermark(conn, chat_id, int(row[0] or 0), "")


def _has_same_text_recently(conn, text: str, chat_id: str = None,
                            hours: int = BACKFILL_TEXT_DEDUP_HOURS) -> bool:
    """库里最近 hours 小时内、同一会话是否已有文本完全相同的消息
    （created_at 为 UTC；chat_id 为空时不分会话，只用于旧调用兼容）。"""
    if not (text or "").strip():
        return False
    try:
        if chat_id:
            row = conn.execute(
                "SELECT COUNT(*) FROM messages WHERE content = ? AND chat_id = ? "
                "AND created_at >= datetime('now', ?)",
                (text, chat_id, f"-{int(hours)} hours")).fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) FROM messages WHERE content = ? "
                "AND created_at >= datetime('now', ?)",
                (text, f"-{int(hours)} hours")).fetchone()
        return (row[0] or 0) > 0
    except Exception:  # noqa: BLE001 - 查不到只当没有
        return False


def _sender_open_id(sender) -> str:
    """取列表接口 sender 的 open_id：id 可能是 {"open_id": ...}，
    也可能是纯字符串 open_id（id_type=open_id 时）；app 的 id 是
    cli_... 字符串，不算 open_id，返回 ""。"""
    sid = (sender or {}).get("id") or ""
    if isinstance(sid, dict):
        return sid.get("open_id") or ""
    if isinstance(sid, str) and sid.startswith("ou_"):
        return sid
    return ""


def _item_create_ms(item) -> int:
    try:
        ct = int(item.get("create_time") or 0)
    except (TypeError, ValueError):
        return 0
    if ct < 10**12:  # 容错：秒级时间戳转毫秒
        ct *= 1000
    return ct


def filter_backfill_items(items, watermark_ms: int, watermark_id: str,
                          window_start_ms: int, window_end_ms: int,
                          allowed_open_ids=None, is_group=False, bot_open_id=None):
    """纯过滤：只保留用户本人发的、时间在窗口内、且比该会话水位新的消息；
    已撤回（deleted=true）跳过；群聊只保留 mentions 含机器人的。
    按 (create_time, message_id) 升序返回（入队后队列保持时间顺序）。
    水位比较用 (create_time, message_id) 字典序，同一毫秒多条不丢不重。"""
    kept = []
    for item in items or []:
        sender = item.get("sender") or {}
        if (sender.get("sender_type") or "") != "user":
            continue
        open_id = _sender_open_id(sender)
        if not sender_allowed(open_id, allowed_open_ids):
            continue
        if (item.get("deleted") or False) is True:
            continue
        if is_group and not mentions_bot(item.get("mentions"), bot_open_id):
            continue
        ct = _item_create_ms(item)
        if not ct:
            continue
        if ct < window_start_ms or ct > window_end_ms:
            continue
        mid = item.get("message_id") or ""
        if ct < watermark_ms or (ct == watermark_ms and mid <= watermark_id):
            continue
        kept.append((ct, mid, item))
    kept.sort(key=lambda p: (p[0], p[1]))
    return [item for _, _, item in kept]


def _backfill_item_to_parts(item, fetch_forwarded=None):
    """把列表接口的一条消息转成 (message_type, text, file_key, file_name,
    parent_id)。转发消息尽量读完整内容，取不到用事件内容兜底。"""
    msg_type = item.get("msg_type", "") or ""
    body = (item.get("body") or {}).get("content", "") or ""
    text, fk, fn = parse_content(msg_type, body)
    if msg_type in FORWARDED_MESSAGE_TYPES:
        full_text, full_fk, full_fn = fetch_forwarded_text(item.get("message_id", ""),
                                                           fetch_forwarded)
        if full_text.strip():
            text, fk, fn = full_text, full_fk, full_fn
    return msg_type, text, fk, fn, item.get("parent_id") or ""


def run_backfill_session(conn, chat_id: str, list_fn, now_ms: int,
                         window_minutes: int = BACKFILL_WINDOW_MINUTES,
                         allowed_open_ids=None, bot_open_id=None, is_group=False,
                         fetch_parent=None, fetch_forwarded=None,
                         deadline_ms: float = None, chat_name: str = ""):
    """单个会话的回补。list_fn(page_token) -> (items, has_more, next_page_token)，
    内部已按 ByCreateTimeAsc + start_time=水位拉取。返回 per-session summary：
    {"chat_id", "chat_name", "found", "enqueued", "skipped_dup_text",
     "skipped_overflow", "skipped_dup_id", "error", "truncated"}。
    found = 过滤后候选数；found = enqueued + skipped_dup_text +
    skipped_overflow + skipped_dup_id。list_fn 失败时 error 记原因，
    永不抛错阻塞启动。"""
    summary = {"chat_id": chat_id, "chat_name": chat_name, "found": 0,
               "enqueued": 0, "skipped_dup_text": 0, "skipped_overflow": 0,
               "skipped_dup_id": 0, "error": None, "truncated": False}
    if not chat_id:
        summary["error"] = "no chat_id"
        return summary
    if deadline_ms is None:
        deadline_ms = time.monotonic() + BACKFILL_TIME_BUDGET_S
    if not is_group:
        init_dm_watermark(conn, chat_id)
    wm_ms, wm_id = get_watermark(conn, chat_id)
    window_start_ms = now_ms - int(window_minutes) * 60 * 1000
    effective_start_ms = max(wm_ms, window_start_ms)
    # list_fn 按水位拉取；客户端再按水位 + 窗口双重过滤（API 的 start_time
    # 是秒级，边界以客户端为准）。
    candidates = []  # [(create_ms, message_id, item)]，缓冲后统一去重 + 上限 + 入队
    session_max = (wm_ms, wm_id)  # 本轮见过的最大 (create_ms, message_id)
    page_token = ""
    pages = 0
    try:
        while pages < BACKFILL_MAX_PAGES:
            if time.monotonic() > deadline_ms:
                summary["truncated"] = True
                break
            items, has_more, next_token = list_fn(page_token)
            pages += 1
            for item in items or []:
                ct = _item_create_ms(item)
                mid = item.get("message_id") or ""
                if ct and (ct, mid) > session_max:
                    session_max = (ct, mid)
            kept = filter_backfill_items(items, wm_ms, wm_id,
                                         effective_start_ms, now_ms,
                                         allowed_open_ids, is_group, bot_open_id)
            for item in kept:
                candidates.append((_item_create_ms(item),
                                   item.get("message_id") or "", item))
            summary["found"] += len(kept)
            # 逐页提交水位，但不越过未入队的候选消息：cap 到最旧候选前 1 毫秒。
            page_max_ms, page_max_id = session_max
            oldest_pending = min((c[0] for c in candidates), default=None)
            if oldest_pending is not None and page_max_ms >= oldest_pending:
                page_max_ms, page_max_id = oldest_pending - 1, ""
            if (page_max_ms, page_max_id) > (wm_ms, wm_id):
                set_watermark(conn, chat_id, page_max_ms, page_max_id)
                wm_ms, wm_id = page_max_ms, page_max_id
            if not has_more or not next_token:
                break
            page_token = next_token
    except Exception as exc:  # noqa: BLE001 - 回补失败不阻塞网关启动
        summary["error"] = str(exc)
        print(f"[backfill] chat={chat_id} aborted: {exc}")
        return summary
    if summary["truncated"]:
        print(f"[backfill] chat={chat_id} truncated: budget exceeded, "
              f"found={summary['found']}")
        return summary
    # 批内去重：同一文本只留最新一条（按 (create_ms, message_id) 取最大）。
    by_text = {}
    for ct, mid, item in candidates:
        _, text, _, _, _ = _backfill_item_to_parts(item, fetch_forwarded)
        key = (text or "").strip()
        if not key:
            by_text.setdefault(("", mid), (ct, mid, item, text))
            continue
        prev = by_text.get(key)
        if prev is None or (ct, mid) > (prev[0], prev[1]):
            by_text[key] = (ct, mid, item, text)
    deduped = sorted(by_text.values(), key=lambda p: (p[0], p[1]))
    summary["skipped_dup_text"] += len(candidates) - len(deduped)
    # 重启静默修复：实时路径已入库的消息（message_id 已在库）必须在
    # overflow 上限之前剔除。实时路径不推进水位，重启回补会重扫上次
    # 重启以来的全部用户消息；旧顺序先按 5 条上限截断、再靠入队去重，
    # 已处理消息被误计 skipped_overflow，看门狗据此每次重启都发恢复
    # 通知。先剔已入库，overflow 只统计真正未见过且被上限丢弃的。
    if deduped:
        try:
            marks = ",".join("?" for _ in deduped)
            existing = {r[0] for r in conn.execute(
                f"SELECT message_id FROM messages WHERE message_id IN ({marks})",
                [p[1] for p in deduped])}
        except Exception:  # noqa: BLE001 - 查不到按未入库，入队去重兜底
            existing = set()
        if existing:
            fresh = [p for p in deduped if p[1] not in existing]
            summary["skipped_dup_id"] += len(deduped) - len(fresh)
            deduped = fresh
    # 上限：超过 5 条只入队最新 5 条，其余计 skipped_overflow。
    if len(deduped) > BACKFILL_MAX_ENQUEUE_PER_CHAT:
        overflow = len(deduped) - BACKFILL_MAX_ENQUEUE_PER_CHAT
        summary["skipped_overflow"] = overflow
        deduped = deduped[-BACKFILL_MAX_ENQUEUE_PER_CHAT:]
    for ct, mid, item, text in deduped:
        if time.monotonic() > deadline_ms:
            summary["truncated"] = True
            break
        msg_type, _, fk, fn, parent_id = _backfill_item_to_parts(item, fetch_forwarded)
        if parent_id and parent_id != mid:
            text = attach_reply_context(
                text, fetch_parent_text(parent_id, fetch_parent))
        if _has_same_text_recently(conn, text, chat_id):
            summary["skipped_dup_text"] += 1
            continue
        if msg_type == "audio" and fk:
            try:
                from feishu_bridge.core.voice_transcribe import (
                    enrich_audio_text)
                text = enrich_audio_text(mid, fk, text)
            except Exception:
                pass
        sender = item.get("sender") or {}
        open_id = _sender_open_id(sender)
        inserted = enqueue(mid, chat_id, open_id, msg_type, text, fk, fn,
                           create_time_ms=ct, source="backfill")
        if inserted:
            summary["enqueued"] += 1
        else:
            summary["skipped_dup_id"] += 1
    if not summary["truncated"]:
        # 正常扫完：水位推进到本轮见过的最大 (create_ms, message_id)，
        # 即窗口末端（被上限丢弃的消息也不再重扫，见 D-F1-03）。
        if session_max > (wm_ms, wm_id):
            set_watermark(conn, chat_id, session_max[0], session_max[1])
    print(f"[backfill] chat={chat_id} found={summary['found']} "
          f"enqueued={summary['enqueued']} "
          f"skipped_dup_text={summary['skipped_dup_text']} "
          f"skipped_overflow={summary['skipped_overflow']} "
          f"error={summary['error']} truncated={summary['truncated']}")
    return summary


def discover_backfill_chats(conn, dm_chat_id: str, list_chats_fn=None):
    """回补会话发现：GET /im/v1/chats（翻页取全量）里的群聊 ∪ 库里已
    出现过的非私聊 chat_id。返回 (group_chat_ids, group_names, error)。
    列表接口失败时 error 记原因，群聊段只用库里的集合，私聊不受影响。"""
    groups = {}
    error = None
    if list_chats_fn is not None:
        try:
            for item in list_chats_fn():
                cid = item.get("chat_id") or ""
                if cid and (item.get("chat_type") or "") != "p2p":
                    groups[cid] = item.get("name") or ""
        except Exception as exc:  # noqa: BLE001 - 发现失败只影响群聊段
            error = str(exc)
    try:
        rows = conn.execute(
            "SELECT DISTINCT chat_id FROM messages WHERE chat_id != ? "
            "AND chat_id != '' AND chat_id IS NOT NULL", (dm_chat_id,)).fetchall()
        for (cid,) in rows:
            groups.setdefault(cid, "")
    except Exception:  # noqa: BLE001 - 查不到只当没有
        pass
    return sorted(groups), groups, error


def _production_list_chats_fn():
    """生产环境的会话发现：GET /im/v1/chats 翻页取全量，返回 items 列表。"""
    from feishu_bridge.core.feishu_api import api_request, get_tenant_access_token

    token = get_tenant_access_token()
    items_all = []
    page_token = ""
    for _ in range(20):
        params = {"sort_type": "ByCreateTimeAsc", "page_size": 100}
        if page_token:
            params["page_token"] = page_token
        data = api_request("GET", "/im/v1/chats", token, "list chats",
                           params=params)
        items_all.extend(data.get("items") or [])
        if not data.get("has_more") or not data.get("page_token"):
            break
        page_token = data.get("page_token")
    return items_all


def run_backfill_all(conn, dm_chat_id: str, now_ms: int,
                     window_minutes: int = BACKFILL_WINDOW_MINUTES,
                     allowed_open_ids=None, bot_open_id=None,
                     fetch_parent=None, fetch_forwarded=None,
                     list_chats_fn=None, list_fn_factory=None,
                     time_budget_s: float = BACKFILL_TIME_BUDGET_S):
    """P1 回补总入口：会话发现 → 私聊先行、群聊随后 → 逐会话回补 → 汇总。
    返回 {"at", "window_minutes", "chats": [per-session summary...],
    "total_enqueued", "truncated", "duration_ms", "discovery_error"}。
    任何会话失败只记 error，不阻塞其他会话与网关启动。"""
    started = time.monotonic()
    deadline_ms = started + time_budget_s
    summary = {"at": now_ms, "window_minutes": window_minutes, "chats": [],
               "total_enqueued": 0, "truncated": False, "duration_ms": 0,
               "discovery_error": None}
    sessions = []  # [(chat_id, is_group, chat_name)]
    if dm_chat_id:
        sessions.append((dm_chat_id, False, "私聊"))
    group_ids, group_names, discovery_error = discover_backfill_chats(
        conn, dm_chat_id, list_chats_fn)
    summary["discovery_error"] = discovery_error
    for gid in group_ids:
        sessions.append((gid, True, group_names.get(gid) or ""))
    for chat_id, is_group, chat_name in sessions:
        if time.monotonic() > deadline_ms:
            summary["truncated"] = True
            break
        wm_ms, _ = get_watermark(conn, chat_id)
        window_start_ms = now_ms - int(window_minutes) * 60 * 1000
        start_s = max(wm_ms, window_start_ms) // 1000
        end_s = now_ms // 1000
        if list_fn_factory is not None:
            list_fn = list_fn_factory(chat_id, start_s, end_s)
        else:
            list_fn = _production_backfill_list_fn(chat_id, start_s, end_s)
        sess = run_backfill_session(
            conn, chat_id, list_fn, now_ms, window_minutes,
            allowed_open_ids=allowed_open_ids, bot_open_id=bot_open_id,
            is_group=is_group, fetch_parent=fetch_parent,
            fetch_forwarded=fetch_forwarded, deadline_ms=deadline_ms,
            chat_name=chat_name)
        summary["chats"].append(sess)
        summary["total_enqueued"] += sess["enqueued"]
        if sess["truncated"]:
            summary["truncated"] = True
    summary["duration_ms"] = int((time.monotonic() - started) * 1000)
    print(f"[backfill] total_enqueued={summary['total_enqueued']} "
          f"truncated={summary['truncated']} "
          f"duration_ms={summary['duration_ms']} "
          f"chats={len(summary['chats'])}")
    return summary


def _production_backfill_list_fn(chat_id: str, start_s: int, end_s: int):
    """生产环境的 list_fn：feishu_api 取 token + 分页拉历史（带白名单重试）。
    ByCreateTimeAsc + start_time=水位（秒），逐页推进；start_time/end_time
    是秒级，边界以客户端过滤为准。"""
    from feishu_bridge.core.feishu_api import api_request, get_tenant_access_token

    token = get_tenant_access_token()

    def list_fn(page_token):
        params = {"container_id_type": "chat", "container_id": chat_id,
                  "sort_type": "ByCreateTimeAsc", "page_size": BACKFILL_PAGE_SIZE,
                  "start_time": str(start_s), "end_time": str(end_s)}
        if page_token:
            params["page_token"] = page_token
        data = api_request("GET", "/im/v1/messages", token, "list messages",
                           params=params)
        return (data.get("items") or [], bool(data.get("has_more")),
                data.get("page_token") or "")

    return list_fn


def send_text(chat_id: str, text: str, uuid: str | None = None) -> str:
    """用 REST 客户端发文本。长连接客户端不能发消息。

    成功返回飞书 message_id；失败时打印后抛异常（调用方据此把消息
    标为 send_failed 而不是 done，见 #2）。

    ``uuid`` 为可选幂等键（A2）：传了就用 ``CreateMessageRequestBody``
    的 ``.uuid(...)`` 带上，飞书 1 小时内对同一 ``uuid`` 只成功一次。
    """
    client = lark.Client.builder().app_id(CONFIG.app_id).app_secret(CONFIG.app_secret).build()
    body_builder = (
        CreateMessageRequestBody.builder()
        .receive_id(chat_id)
        .msg_type("text")
        .content(json.dumps({"text": text}, ensure_ascii=False))
    )
    if uuid:
        body_builder = body_builder.uuid(uuid)
    req = (
        CreateMessageRequest.builder()
        .receive_id_type("chat_id")
        .request_body(body_builder.build())
        .build()
    )
    resp = client.im.v1.message.create(req)
    if not resp.success():
        print(f"[send] failed chat={chat_id}: {resp.code} {resp.msg}")
        raise RuntimeError(f"send_text failed: {resp.code} {resp.msg}")
    data = getattr(resp, "data", None)
    message_id = getattr(data, "message_id", None) if data is not None else None
    return message_id or ""


def _maybe_notify_nonwhitelist(open_id: str, chat_id: str) -> None:
    """非白名单 @ 告知：同一 open_id 每天只发一次固定说明。

    发失败不抛错、不阻塞网关（调用方已决定丢弃本条消息）。表不存在
    的旧库先建表（与 init_db 同款 CREATE TABLE IF NOT EXISTS）。
    """
    if not open_id:
        return
    day = time.strftime("%Y-%m-%d")
    try:
        conn = sqlite3.connect(CONFIG.db_path, timeout=10)
    except sqlite3.Error as exc:
        print(f"[nonwhitelist-notice] db open failed: {exc}")
        return
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS nonwhitelist_notice ("
            " open_id TEXT NOT NULL, day TEXT NOT NULL,"
            " PRIMARY KEY (open_id, day))"
        )
        cur = conn.execute(
            "INSERT OR IGNORE INTO nonwhitelist_notice (open_id, day)"
            " VALUES (?, ?)",
            (open_id, day),
        )
        conn.commit()
        if cur.rowcount != 1:
            return
    except sqlite3.Error as exc:
        print(f"[nonwhitelist-notice] db failed: {exc}")
        return
    finally:
        conn.close()
    try:
        send_text(chat_id,
                  "你好，我是 Muse 的飞书助手，目前只为已开通的成员服务。"
                  "请联系已开通的成员把你的账号加入白名单后再试。")
    except Exception as exc:  # noqa: BLE001（飞书发送失败不阻塞网关）
        print(f"[nonwhitelist-notice] send failed: {exc}")


def _process_message(data: P2ImMessageReceiveV1, fetch_parent=None,
                     fetch_forwarded=None) -> None:
    """单条消息的实际处理：白名单、过期丢弃、转发合并、引用拼接、入队。

    在所属 chat_id 的串行队列里执行（见 run_serial_per_chat），
    SQLite 去重（INSERT OR IGNORE）与 5 分钟过期逻辑保持原样。
    fetch_parent / fetch_forwarded 仅供测试注入，生产调用不传，
    走 SDK 取被引用消息 / 转发消息完整内容。
    """
    msg = data.event.message
    sender = data.event.sender
    open_id = sender.sender_id.open_id if sender and sender.sender_id else ""
    if not sender_allowed(open_id, CONFIG.allowed_open_ids):
        # 非白名单不再全程静默。私聊、或群里 @ 了
        # 机器人时回一句固定说明（同一人每天只回一次，见
        # _maybe_notify_nonwhitelist）；群里没 @ 的照旧静默丢弃，
        # 否则每句群聊都会触发一次回复。
        if not should_shunt(msg.chat_id, getattr(msg, "chat_type", None),
                            getattr(msg, "mentions", None),
                            SHUNT.get_bot_open_id(), CONFIG.dm_chat_id):
            _maybe_notify_nonwhitelist(open_id, msg.chat_id)
        print(f"[skip] open_id not allowed: {open_id}")
        return
    # 只处理用户发来的消息，跳过机器人自己发的回显
    if sender and getattr(sender, "sender_type", "") == "app":
        return
    # 过期丢弃：飞书重放的旧消息（create_time 超过 5 分钟）直接丢弃
    if is_stale(getattr(msg, "create_time", None), int(time.time() * 1000)):
        print(f"[skip] stale message {msg.message_id} create_time={msg.create_time}")
        return
    # P0 分流（R-F1-12）：非 p2p 会话里不含机器人 @ 的消息不入队、不回复、
    # 不推进回补水位（实时路径本来就不推进水位）。放在转发分支之前，
    # 覆盖全部消息类型。
    if should_shunt(msg.chat_id, getattr(msg, "chat_type", None),
                    getattr(msg, "mentions", None),
                    SHUNT.get_bot_open_id(), CONFIG.dm_chat_id):
        print(f"[shunt] drop non-@ group message {msg.message_id} chat={msg.chat_id}")
        return
    # 转发消息（§18 接收侧）：先读完整内容，再挂 1.5 秒窗口等跟随消息，
    # 窗口结束才合成 text 事件入队；这里不立即入队。跟随消息若已先
    # 回过（乱序），直接丢弃，防父子各回一次。
    if is_forwarded_message_type(msg.message_type):
        if FORWARD_COALESCE.consume_companion(msg.chat_id, msg.message_id):
            print(f"[skip] forwarded {msg.message_id} covered by companion reply")
            return
        text, file_key, file_name = fetch_forwarded_text(msg.message_id, fetch_forwarded)
        if not text.strip():
            text, file_key, file_name = parse_content(msg.message_type, msg.content)
        FORWARD_COALESCE.register(msg.chat_id, msg.message_id, open_id,
                                  text, file_key, file_name)
        print(f"[recv] forwarded {msg.message_id} queued for coalesce window")
        return
    text, file_key, file_name = parse_content(msg.message_type, msg.content)
    if msg.message_type == "audio" and file_key:
        # 入站语音本地转写（串行/超时回落 [语音]）；先加 Typing
        # 表情再转写，等待期有反馈。转写在 chat 串行队列内，
        # 同会话后续消息排队（语音条场景可接受，超时 90s 封顶）。
        _add_ack_reaction_bg(msg.message_id, msg.chat_id,
                             getattr(msg, "chat_type", None) or "")
        try:
            from feishu_bridge.core.voice_transcribe import (
                enrich_audio_text)
            text = enrich_audio_text(msg.message_id, file_key, text)
        except Exception:
            pass
    # 跟随消息：parent_id 指向挂起中的转发消息 → 合并后由本条入队，
    # 挂起的 flush 取消；合并后不再拼 [Replying to] 前缀，转发全文已在内。
    # 其余引用回复仍走既有的 parent_id 前缀，不进时间窗；同时记一条
    # companion 标记，防随后到达的转发消息重复处理。
    parent_id = getattr(msg, "parent_id", None)
    if parent_id and parent_id != msg.message_id:
        merged = FORWARD_COALESCE.try_merge_companion(msg.chat_id, parent_id, text)
        if merged is not None:
            text = merged
        else:
            text = attach_reply_context(text, fetch_parent_text(parent_id, fetch_parent))
            FORWARD_COALESCE.mark_companion(msg.chat_id, parent_id)
    try:
        create_ms = int(getattr(msg, "create_time", None) or 0)
    except (TypeError, ValueError):
        create_ms = 0
    if create_ms < 10**12:
        create_ms *= 1000
    inserted = enqueue(
        message_id=msg.message_id,
        chat_id=msg.chat_id,
        open_id=open_id,
        message_type=msg.message_type,
        content=text,
        file_key=file_key,
        file_name=file_name,
        create_time_ms=create_ms,
        chat_type=getattr(msg, "chat_type", None) or "",
    )
    print(f"[recv] {'new' if inserted else 'dup'} {msg.message_id} {msg.message_type} {redact_body(text)}")


def on_message(data: P2ImMessageReceiveV1) -> None:
    """飞书事件回调：只提交到所属 chat 的串行队列，立即返回，
    避免 3 秒超时重试。同一群按序处理，不同群并发。"""
    WSS_STATUS.mark_event()
    chat_id = getattr(data.event.message, "chat_id", "") or "default"
    run_serial_per_chat(chat_id, lambda: _process_message(data))


def _toast_response(content: str) -> P2CardActionTriggerResponse:
    """卡片回调的 toast 响应（MVP 只回 toast，不带 card）。"""
    resp = P2CardActionTriggerResponse()
    toast = CallBackToast()
    toast.type = "info"
    toast.content = content
    resp.toast = toast
    return resp


def _process_card_action(data: P2CardActionTrigger) -> P2CardActionTriggerResponse:
    """卡片回调的实际处理（P5，D-F5-05/D-F5-07）：白名单、去重、入队。

    全部是 SQLite 操作（毫秒级），3 秒红线内完成。白名单与去重在
    处理器内同步做（决定 toast 内容），入队也在处理器内同步做——
    不走串行队列：toast 必须反映入队结果；若先回 toast 再异步入队，
    进程在两者之间崩溃会丢掉这次点击，而去重行已是 processing，
    重点击只会得到“已在处理中”。与 D-F5-05 的“提交到串行队列”
    有偏差，理由见上；hook 按 id 顺序处理 card_action 行， ordering
    由认领语义保证。回调 token 存进 content 备用（R-F5-13：不打印、
    不外传）。operator 没有名字字段，终态卡片署名取不到时写 open_id
    后四位（执行器侧处理，见 fast_path.py）。
    """
    event = data.event
    operator = ""
    if event and event.operator:
        operator = event.operator.open_id or ""
    # 白名单（R-F5-08）：卡片是应用发的，群里任何人都能看到按钮，
    # 必须在网关层拦，不能只靠 worker。
    if not sender_allowed(operator, CONFIG.allowed_open_ids):
        print(f"[card-action] operator not allowed: {operator}")
        return _toast_response("你没有权限操作这张卡片")
    value = {}
    if event and event.action and event.action.value:
        value = event.action.value
    action_id = value.get("action_id", "") if isinstance(value, dict) else ""
    open_message_id = ""
    open_chat_id = ""
    if event and event.context:
        open_message_id = event.context.open_message_id or ""
        open_chat_id = event.context.open_chat_id or ""
    event_id = getattr(data, "event_id", "") or ""
    if not open_message_id or not action_id:
        print("[card-action] missing open_message_id/action_id")
        return _toast_response("这张卡片无法操作")
    action_key = f"{open_message_id}:{action_id}"
    now_ms = int(time.time() * 1000)
    # 去重层 1（D-F5-07）：首次点击写 processing；后续点击查到
    # processing/done 只回 toast，不入队；failed 允许重点击入队。
    with DB_LOCK:
        row = DB.execute(
            "SELECT status FROM card_actions WHERE action_key=?",
            (action_key,),
        ).fetchone()
        if row and row[0] in ("processing", "done"):
            print(f"[card-action] dup click {action_key} status={row[0]}")
            return _toast_response(
                "已在处理中" if row[0] == "processing" else "已处理过")
        DB.execute(
            "INSERT INTO card_actions (action_key, open_message_id,"
            " action_id, kind, status, operator_open_id, result,"
            " created_at_ms, updated_at_ms) VALUES (?, ?, ?, ?,"
            " 'processing', ?, '', ?, ?)"
            " ON CONFLICT(action_key) DO UPDATE SET status='processing',"
            " operator_open_id=excluded.operator_open_id,"
            " updated_at_ms=excluded.updated_at_ms",
            (action_key, open_message_id, action_id,
             value.get("kind", "") if isinstance(value, dict) else "",
             operator, now_ms, now_ms),
        )
        DB.commit()
    # 入队：message_id 存 event_id（回调唯一，复用 UNIQUE 去重）；
    # content 存 JSON（执行器侧解析 kind/action_id/value）。
    content = json.dumps({
        "kind": "card_action",
        "action": value.get("kind", "") if isinstance(value, dict) else "",
        "action_id": action_id,
        "decision": value.get("decision", "") if isinstance(value, dict) else "",
        "open_message_id": open_message_id,
        "open_chat_id": open_chat_id,
        "operator_open_id": operator,
        "callback_token": event.token if event else "",
        "event_id": event_id,
        "value": value,
        "form_value": (getattr(event.action, "form_value", None)
                       if event and event.action else None) or {},
    }, ensure_ascii=False)
    inserted = enqueue(
        message_id=event_id or f"card-{action_key}-{now_ms}",
        chat_id=open_chat_id,
        open_id=operator,
        message_type="card_action",
        content=content,
        create_time_ms=now_ms,
    )
    print(f"[card-action] {'new' if inserted else 'dup'} {action_key} "
          f"operator={operator}")
    return _toast_response("已收到，正在处理")


def on_card_action(data: P2CardActionTrigger) -> P2CardActionTriggerResponse:
    """飞书卡片回调：白名单、去重、入队后 3 秒内回 toast。
    不调 model、不调慢接口。"""
    WSS_STATUS.mark_event()
    return _process_card_action(data)


def _acquire_single_instance_lock(lock_path: str):
    """B2(c)：网关单实例锁。成功返回打开的锁文件对象（进程持有期间
    不关闭）；抢不到锁抛 RuntimeError；fcntl 不可用（如非 Linux）
    时返回 None 降级为不加锁。"""
    try:
        import fcntl
    except ImportError:
        print("[lock] fcntl unavailable, running without instance lock")
        return None
    f = open(lock_path, "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise RuntimeError(
            f"another gateway instance is running (lock {lock_path})")
    return f


def main() -> None:
    # Marley P0-1：白名单为空拒绝启动（fail-closed），除非 ALLOW_ALL=1。
    require_allowlist_or_exit()
    # Marley P1-14：状态面权限收紧（目录 0700、.env/messages.db 0600）。
    for _act in tighten_permissions(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))):
        print(f"[perms] {_act}")
    # B2(c)：单实例锁（start.sh 手动启动与 systemd 并存时防双进程；
    # 锁随进程退出由内核释放）。抢不到直接退出，不启动回补/wss。
    _lock = _acquire_single_instance_lock(
        os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
                     "gateway.lock"))
    if not CONFIG.app_id or not CONFIG.app_secret:
        raise SystemExit("请先在 .env 里填 FEISHU_APP_ID 和 FEISHU_APP_SECRET")
    os.makedirs(CONFIG.download_dir, exist_ok=True)
    # P0 分流身份初始化：解析机器人自己的 open_id；取不到时进降级模式
    # （只丢弃明确不含 @ 的群消息），并起每小时重试线程。必须在 wss
    # 启动前完成，否则首批群消息的分流判定无身份可用。重试线程用下面
    # 已有的 stop_event（与 wss 监控线程同一个）。
    SHUNT.initialize()
    # 先写一份未连接的心跳文件，看门狗在连接建立前不会误判旧状态。
    WSS_STATUS.update(connected=False, conn_id="", connected_at=0,
                      last_heartbeat_at=0, last_event_at=0)
    # P2：启动时清理一次 30 天前已 done 的消息（只此一次，不进 5 秒
    # hook、不新建 cron）。删前备份是运维动作，不在代码里自动备份。
    try:
        pruned = prune_old_messages(DB)
        if pruned:
            print(f"[prune] removed {pruned} done messages older than 30 days")
    except Exception as exc:  # noqa: BLE001 - 清理失败不阻塞网关启动
        print(f"[prune] failed: {exc}")
    # 帧目录清理：启动时删 7 天前的 *_frames 目录（1 小时内改动过的永不删，
    # 见 prune_old_frames.py）。失败不阻塞启动。
    try:
        removed, freed = prune_old_frames(CONFIG.download_dir)
        if removed:
            print(f"[prune-frames] removed {removed} frame dir(s), freed {freed} bytes")
    except Exception as exc:  # noqa: BLE001 - 清理失败不阻塞网关启动
        print(f"[prune-frames] failed: {exc}")
    # 启动回补：走 HTTP 拉私聊 + 群聊最近 24 小时的消息，找回断线期间漏掉的；
    # 失败不阻塞启动（回补函数内部已兜底）。汇总写进 wss_status.json 供
    # 看门狗恢复通知引用（D-F1-07：per-session 数字）。
    try:
        summary = run_backfill_all(
            DB, CONFIG.dm_chat_id, int(time.time() * 1000),
            allowed_open_ids=CONFIG.allowed_open_ids,
            bot_open_id=SHUNT.bot_open_id if SHUNT.bot_open_id else None,
            list_chats_fn=_production_list_chats_fn)
        WSS_STATUS.set_backfill(summary)
    except Exception as exc:  # noqa: BLE001 - 回补失败不阻塞网关启动
        print(f"[backfill] startup backfill failed: {exc}")
    handler = (
        lark.EventDispatcherHandler.builder("", "")
        .register_p2_im_message_receive_v1(on_message)
        .register_p2_card_action_trigger(on_card_action)
        # Typing/语义 reaction 的 created/deleted 事件只确认
        # 收到不处理（不注册 SDK 每轮报 processor not found）。
        .register_p2_im_message_reaction_created_v1(
            lambda data: None)
        .register_p2_im_message_reaction_deleted_v1(
            lambda data: None)
        .build()
    )
    ws_client = lark.ws.Client(CONFIG.app_id, CONFIG.app_secret, event_handler=handler)
    # SDK 回调：断开 / 重连成功时更新心跳状态（初始连接由监控线程发现）。
    ws_client.on_reconnecting = lambda: WSS_STATUS.mark_disconnected()
    ws_client.on_reconnected = lambda: WSS_STATUS.mark_connected(
        getattr(ws_client, "_conn_id", "") or "")
    try:
        from feishu_bridge.core.shared_context import ensure_fresh
        ensure_fresh()
    except Exception:
        pass
    stop_event = threading.Event()

    def _snapshot_loop():
        while not stop_event.wait(3600):
            try:
                from feishu_bridge.core.shared_context import (
                    ensure_fresh as _ef)
                _ef()
            except Exception:
                pass
    threading.Thread(target=_snapshot_loop, daemon=True,
                     name="shared-context-refresh").start()
    threading.Thread(target=_wss_monitor_loop,
                     args=(ws_client, WSS_STATUS, stop_event),
                     daemon=True, name="wss-monitor").start()
    threading.Thread(target=_wss_heartbeat_loop,
                     args=(WSS_STATUS, stop_event),
                     daemon=True, name="wss-heartbeat").start()
    threading.Thread(target=SHUNT.retry_loop, args=(stop_event,),
                     daemon=True, name="shunt-retry").start()
    print("[gateway] starting Feishu long connection (wss), Ctrl+C to stop")
    ws_client.start()


if __name__ == "__main__":
    main()
