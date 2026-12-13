"""Marley 部署补丁：集中式安全门（纯标准库，可离线单测）。

覆盖审查报告 P0-1/P0-2 与 P1-2/P1-3/P1-6/P1-14 的确定性部分：
- 入站白名单 fail-closed：ALLOWED_OPEN_IDS 为空且未显式 ALLOW_ALL=1
  时，任何发送者都不放行，gateway 启动直接拒绝。
- 出站目标白名单：主动发送只允许机主 DM（FEISHU_DM_CHAT_ID）、
  ALLOWED_CHAT_IDS 里的会话、ALLOWED_OPEN_IDS/FEISHU_OWNER_OPEN_ID
  里的用户；未配置任何目标时拒绝（ALLOW_ALL_TARGETS=1 才放行）。
- mention 门：mention-all 默认禁（ALLOW_MENTION_ALL=1 才放行），
  被 @ 的 open_id 必须在入站白名单内。
- 文件读取门：send_card 的 --content-file/--action-card-json 过
  path_guard.ensure_sendable 并限大小。
- 下载落盘门：file_key 净化（拒绝路径分隔符/绝对路径/穿越），
  落盘 realpath 断言在 downloads 目录内。
- 日志打码：消息正文默认不进日志（LOG_MESSAGE_BODY=1 才打）。
- 权限收紧：状态目录 0700、.env/messages.db* 0600。
"""
import os
import re

from feishu_bridge.core.path_guard import ensure_sendable

# send_card 内容文件大小上限：卡片/文本回复远小于此，防把大文件整读外发。
MAX_CONTENT_FILE_BYTES = 256 * 1024
MAX_ACTION_CARD_JSON_BYTES = 64 * 1024

_FILE_KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def _csv_env(name: str) -> set:
    raw = os.environ.get(name, "") or ""
    return {x.strip() for x in raw.split(",") if x.strip()}


def _flag(name: str) -> bool:
    return (os.environ.get(name, "") or "").strip() == "1"


def allowed_open_ids() -> set:
    return _csv_env("ALLOWED_OPEN_IDS")


def allow_all() -> bool:
    return _flag("ALLOW_ALL")


def sender_allowed(open_id: str, allowed=None) -> bool:
    """入站白名单判定，fail-closed。

    allowed 传 None 时读环境；传集合时以集合为准（回补路径）。
    白名单为空：只有显式 ALLOW_ALL=1 才放行，否则一律拒绝。
    """
    ids = allowed_open_ids() if allowed is None else set(allowed or set())
    if not ids:
        return allow_all()
    return bool(open_id) and open_id in ids


def require_allowlist_or_exit() -> None:
    """gateway 启动门：白名单为空且未显式 ALLOW_ALL=1 时拒绝启动。"""
    if not allowed_open_ids() and not allow_all():
        raise SystemExit(
            "拒绝启动：ALLOWED_OPEN_IDS 为空（白名单 fail-closed）。"
            "请在 .env 里填机主 open_id；确需全放行请显式设 ALLOW_ALL=1。")


def owner_open_ids() -> set:
    ids = allowed_open_ids()
    owner = (os.environ.get("FEISHU_OWNER_OPEN_ID", "") or "").strip()
    if owner:
        ids.add(owner)
    return ids


def is_owner(open_id: str) -> bool:
    """机主判定（fast_path /stop /new 用）：未配置机主时一律 False。"""
    if not open_id:
        return False
    owner = (os.environ.get("FEISHU_OWNER_OPEN_ID", "") or "").strip()
    if owner:
        return open_id == owner
    return open_id in allowed_open_ids()


def allowed_chat_ids() -> set:
    ids = _csv_env("ALLOWED_CHAT_IDS")
    dm = (os.environ.get("FEISHU_DM_CHAT_ID", "") or "").strip()
    if dm:
        ids.add(dm)
    return ids


def parse_outbound_target(raw: str):
    """归一化出站目标 -> (receive_id_type, receive_id)，与 feishu_util
    parse_target 同口径的最小实现（避免 guard 依赖 util 的其它逻辑）。"""
    s = (raw or "").strip()
    lowered = s.lower()
    for prefix in ("chat:", "user:", "open_id:"):
        if lowered.startswith(prefix):
            s = s[len(prefix):].strip()
            break
    if not s:
        return "", ""
    if s.startswith("oc_"):
        return "chat_id", s
    if s.startswith("ou_"):
        return "open_id", s
    return "user_id", s


def ensure_outbound_target(raw: str):
    """出站目标白名单门。返回 (receive_id_type, receive_id)。

    未配置任何允许目标时拒绝发送（fail-closed），除非显式
    ALLOW_ALL_TARGETS=1。目标不在名单内抛 ValueError。
    """
    rtype, rid = parse_outbound_target(raw)
    if not rtype or not rid:
        raise ValueError(f"无效的目标 id：{raw!r}")
    if _flag("ALLOW_ALL_TARGETS"):
        return rtype, rid
    chats = allowed_chat_ids()
    users = owner_open_ids()
    if not chats and not users:
        raise ValueError(
            "出站目标白名单未配置（FEISHU_DM_CHAT_ID / ALLOWED_CHAT_IDS / "
            "ALLOWED_OPEN_IDS 均为空），拒绝发送；确需全放行请显式设 "
            "ALLOW_ALL_TARGETS=1。")
    if rtype == "chat_id" and rid in chats:
        return rtype, rid
    if rtype in ("open_id", "user_id") and rid in users:
        return rtype, rid
    raise ValueError(f"出站目标不在白名单内：{rtype}={rid}")


def ensure_mentions_allowed(open_ids, mention_all: bool = False) -> None:
    """mention 门：mention-all 默认禁；被 @ 者须在白名单内。"""
    if mention_all and not _flag("ALLOW_MENTION_ALL"):
        raise ValueError("@所有人默认禁用（确需开启请设 ALLOW_MENTION_ALL=1）")
    ids = [x for x in (open_ids or []) if x]
    if not ids:
        return
    if allow_all():
        return
    users = owner_open_ids()
    bad = [x for x in ids if x not in users]
    if bad:
        raise ValueError(f"mention 目标不在白名单内：{', '.join(bad)}")


def read_guarded_text_file(path: str, max_bytes: int = MAX_CONTENT_FILE_BYTES) -> str:
    """读待外发文本文件：过 path_guard + 大小上限，读 realpath。"""
    real = ensure_sendable(path)
    size = os.path.getsize(real)
    if size > max_bytes:
        raise ValueError(f"文件过大：{path}（{size} 字节，上限 {max_bytes}）")
    with open(real, encoding="utf-8") as f:
        return f.read()


def sanitize_file_key(file_key: str) -> str:
    """净化入站 file_key：拒绝路径分隔符、绝对路径、穿越与怪字符。"""
    key = (file_key or "").strip()
    if (not key or "/" in key or "\\" in key or key in (".", "..")
            or ".." in key.split(".") and key.startswith(".")
            or not _FILE_KEY_RE.match(key)):
        raise ValueError(f"非法 file_key：{file_key!r}")
    if os.path.basename(key) != key:
        raise ValueError(f"非法 file_key：{file_key!r}")
    return key


def resolve_download_path(download_dir: str, file_key: str,
                          out: str = "") -> str:
    """解析下载落盘路径，断言 realpath 在 download_dir 内。

    默认 downloads/<file_key>；--out 也必须落在 download_dir 内
    （原实现任意路径可写，是 agent 被注入传参时的覆写面）。
    """
    base = os.path.realpath(download_dir)
    if out:
        target = os.path.realpath(out)
    else:
        target = os.path.realpath(os.path.join(base, sanitize_file_key(file_key)))
    if target != base and not target.startswith(base + os.sep):
        raise ValueError(f"下载落盘路径越界：{target} 不在 {base} 内")
    if target == base:
        raise ValueError("下载落盘路径不能是目录本身")
    return target


def redact_body(text) -> str:
    """日志正文打码：默认只打长度，LOG_MESSAGE_BODY=1 才打前 80 字。"""
    s = text or ""
    if _flag("LOG_MESSAGE_BODY"):
        return s[:80]
    return f"<{len(s)} chars>"


def tighten_permissions(base_dir: str) -> list:
    """收紧状态面权限：目录 0700、.env/messages.db* 0600。

    返回实际执行的动作列表（供日志/测试断言）；缺失文件跳过，
    单项失败不抛错（启动路径调用，不能因权限问题起不来——但会
    在返回里标明失败，doctor 侧另有检查）。
    """
    actions = []

    def _chmod(path, mode):
        try:
            if os.path.exists(path):
                os.chmod(path, mode)
                actions.append(f"chmod {oct(mode)} {path}")
        except OSError as exc:
            actions.append(f"chmod FAILED {path}: {exc}")

    _chmod(base_dir, 0o700)
    for sub in ("downloads", "logs", "outgoing"):
        _chmod(os.path.join(base_dir, sub), 0o700)
    _chmod(os.path.join(base_dir, ".env"), 0o600)
    for name in os.listdir(base_dir) if os.path.isdir(base_dir) else []:
        if name.startswith("messages.db"):
            _chmod(os.path.join(base_dir, name), 0o600)
    return actions
