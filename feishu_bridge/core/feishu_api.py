"""飞书共用 API 模块（clawdbot-feishu 提取报告第 22 节）。

供桥内各脚本 import，不改任何 CLI 行为：

- tenant token 获取：只从 .env 读 FEISHU_APP_ID / FEISHU_APP_SECRET，绝不打印。
- 统一错误格式：``<context> failed: <msg>, code=<n>, log_id=<id>``，
  code / log_id 挂在 ``FeishuError`` 上；99991672 时附带缺的权限名，
  不反复重试。
- 重试只按码白名单：默认 ``{429, 1254290, 1254291, 1255040, 1254607}``
  （doc 写入 / bitable 两处报告里的码并集），指数退避（基数 250ms、
  上限 2500ms、±20% 抖动，最多 4 次）；调用方可传自己的码表与退避表。
  不在白名单的码、99991672、网络异常一律不重试。
- 媒体上限：``MEDIA_MAX_BYTES`` 默认 30MB（报告第 20 节 mediaMaxMb），
  超限先报错，不静默失败。
- 音视频时长：``get_media_duration_ms`` 用 ffprobe 读，失败返回 None，
  不阻塞上传。

用法示例::

    from feishu_bridge.core.feishu_api import api_request, fail_error, get_tenant_access_token
    try:
        token = get_tenant_access_token()
        data = api_request("GET", "/wiki/v2/spaces", token, "list spaces")
    except FeishuError as e:
        fail_error(e, "list spaces", scope_hint="wiki:wiki:readonly")
"""
import json
import os
import random
import re
import subprocess
import sys
import threading
import time

import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

BASE = "https://open.feishu.cn/open-apis"

# 可重试的飞书错误码白名单（报告第 22 节 doc/bitable 两处并集）。
# 429 限流、1254290 限流、1254291 写冲突、1255040 超时、1254607 数据未就绪。
RETRYABLE_CODES = {429, 1254290, 1254291, 1255040, 1254607}
PERMISSION_CODE = 99991672

# A3（改进方案 rev3）：发送失败的错误文本里找飞书 code 的两处格式。
# feishu_api 侧：FeishuError 格式化为 "{msg} code=<n> log_id=..."；
# gateway.send_text（lark SDK）侧：RuntimeError "send_text failed: <n> ..."。
_SEND_ERROR_CODE_RES = (
    re.compile(r"code=(\d+)"),
    re.compile(r"send_text failed:\s*(\d+)"),
    re.compile(r"\(http (\d{3})\)"),
)


def is_retryable_send_error(error_text: str) -> bool:
    """A3：这次发送失败是否值得 queue_api 自动重试。

    可重试：网络/超时（错误里没有明确的飞书 code）、限频与超时类
    code（RETRYABLE_CODES）、5xx。其余带明确 code 的飞书错误
    （缺权限 99991672、机器人不在群 230002、内容非法等）一律不重试，
    调用方应立刻把行标 needs_agent=1 交给 agent，不要等 8 次用完。
    无 code 的未知异常先当可重试——8 次 + 1 小时封顶兜底，不会无限重试。
    """
    for rx in _SEND_ERROR_CODE_RES:
        m = rx.search(error_text or "")
        if m:
            code = int(m.group(1))
            return code in RETRYABLE_CODES or 500 <= code < 600
    return True

# 媒体默认上限 30MB（报告第 20 节 mediaMaxMb，默认 30）。
MEDIA_MAX_MB = 30
MEDIA_MAX_BYTES = MEDIA_MAX_MB * 1024 * 1024

DEFAULT_MAX_RETRIES = 4       # 最多重试次数（不含首次请求）
DEFAULT_BASE_MS = 250         # 指数退避基数
DEFAULT_CAP_MS = 2500         # 指数退避上限


class FeishuError(Exception):
    """飞书 API 错误，带 code / log_id / 权限缺口。"""

    def __init__(self, msg: str = "", code=None, log_id=None,
                 permission_violations=None, raw=None):
        super().__init__(msg or f"Feishu error code={code}")
        self.msg = msg or ""
        self.code = code
        self.log_id = log_id
        self.permission_violations = permission_violations or []
        self.raw = raw

    @property
    def scopes(self) -> list:
        """从 permission_violations 里抠出的缺失权限名（去重排序）。"""
        return permission_scopes(self.raw or {})


def extract_error_info(data) -> tuple:
    """从多种形态的飞书错误体里抠出 (code, msg, log_id, violations)。

    覆盖：扁平 ``{"code","msg","log_id"}``、嵌套
    ``{"error": {"permission_violations": [...]}}``、以及
    ``permission_violations`` 直接挂在顶层的形态。
    """
    if not isinstance(data, dict):
        return None, str(data)[:500] if data is not None else "", None, []
    code = data.get("code")
    msg = data.get("msg") or ""
    log_id = data.get("log_id")
    violations = data.get("permission_violations") or []
    err = data.get("error")
    if isinstance(err, dict):
        if code is None:
            code = err.get("code")
        if not msg:
            msg = err.get("message") or err.get("msg") or ""
        if log_id is None:
            log_id = err.get("log_id")
        violations = violations or err.get("permission_violations") or []
    if isinstance(err, str) and not msg:
        msg = err
    return code, msg, log_id, violations


def permission_scopes(data: dict) -> list:
    """返回 99991672 错误里指明的缺失 scope（去重排序；未指明则为空）。"""
    _, _, _, violations = extract_error_info(data)
    scopes = set()
    for v in violations:
        if isinstance(v, dict):
            scope = v.get("scope") or v.get("permission") or ""
            if scope:
                scopes.add(scope)
    return sorted(scopes)


def format_error(context: str, data_or_error) -> str:
    """统一错误格式：``<context> failed: <msg>, code=<n>, log_id=<id>``。"""
    if isinstance(data_or_error, FeishuError):
        code, msg, log_id = (data_or_error.code, data_or_error.msg,
                             data_or_error.log_id)
    else:
        code, msg, log_id, _ = extract_error_info(data_or_error)
    parts = [f"{context} failed:"]
    if msg:
        parts.append(str(msg))
    if code is not None:
        parts.append(f"code={code}")
    if log_id is not None:
        parts.append(f"log_id={log_id}")
    return " ".join(parts)


def permission_hint_text(scopes: list, scope_hint: str = "") -> str:
    """99991672 时的提示：缺的权限名 + 发版步骤。"""
    names = scopes or ([scope_hint] if scope_hint else [])
    if names:
        return ("权限不足（99991672）：请在飞书开放平台给本应用开通以下权限"
                f"并发布新版本：{', '.join(names)}")
    return ("权限不足（99991672）：飞书未在返回中指明具体权限名，"
            "请在飞书开放平台后台核对应用权限并发布新版本后重试。")


def fail(context: str, data: dict, scope_hint: str = "") -> None:
    """打印统一格式错误（99991672 附权限提示）并以非零退出，不重试。"""
    print(format_error(context, data), file=sys.stderr)
    code, _, _, _ = extract_error_info(data)
    if code == PERMISSION_CODE:
        print(permission_hint_text(permission_scopes(data), scope_hint),
              file=sys.stderr)
    sys.exit(1)


def fail_error(err: FeishuError, context: str, scope_hint: str = "") -> None:
    """``fail`` 的 FeishuError 版本。"""
    print(format_error(context, err), file=sys.stderr)
    if err.code == PERMISSION_CODE:
        print(permission_hint_text(err.scopes, scope_hint), file=sys.stderr)
    sys.exit(1)


def _backoff_sleep(attempt: int, backoff_ms, base_ms: int, cap_ms: int,
                   sleep) -> None:
    """第 attempt 次重试前的等待：指定退避表优先，否则指数退避 ±20% 抖动。"""
    if backoff_ms is not None:
        delay = backoff_ms[min(attempt, len(backoff_ms) - 1)] / 1000.0
    else:
        delay = min(cap_ms, base_ms * (2 ** attempt)) / 1000.0
        delay *= random.uniform(0.8, 1.2)
    sleep(delay)


_TOKEN_CACHE = {"token": "", "expires_at": 0.0}
_TOKEN_LOCK = threading.Lock()


def clear_token_cache(token=None):
    """失效清缓存（token 不匹配时不动，防清掉别人刚刷新的）。"""
    with _TOKEN_LOCK:
        if token is None or _TOKEN_CACHE["token"] == token:
            _TOKEN_CACHE["token"] = ""
            _TOKEN_CACHE["expires_at"] = 0.0


def get_tenant_access_token() -> str:
    """取 tenant_access_token（进程内缓存约 1 小时，提前
    5 分钟过期重取；线程安全双检锁）。失败抛 FeishuError，
    绝不打印凭证。此前每次调用都打 token 接口（流式每帧
    一次），缓存后普通轮省多次往返。"""
    now = time.time()
    if _TOKEN_CACHE["token"] and now < _TOKEN_CACHE["expires_at"]:
        return _TOKEN_CACHE["token"]
    with _TOKEN_LOCK:
        now = time.time()
        if _TOKEN_CACHE["token"] and now < _TOKEN_CACHE["expires_at"]:
            return _TOKEN_CACHE["token"]
        try:
            resp = requests.post(
                f"{BASE}/auth/v3/tenant_access_token/internal",
                json={"app_id": os.environ["FEISHU_APP_ID"],
                      "app_secret": os.environ["FEISHU_APP_SECRET"]},
                timeout=30,
            )
            data = resp.json()
        except requests.RequestException as e:
            raise FeishuError(msg=f"request error: {e}")
        except ValueError:
            raise FeishuError(
                msg="request error: non-JSON response from token endpoint")
        code, msg, log_id, violations = extract_error_info(data)
        if code != 0:
            raise FeishuError(msg=msg, code=code, log_id=log_id,
                              permission_violations=violations, raw=data)
        token = data["tenant_access_token"]
        expire = data.get("expire") or 7200
        try:
            expire = int(expire)
        except (TypeError, ValueError):
            expire = 7200
        _TOKEN_CACHE["token"] = token
        _TOKEN_CACHE["expires_at"] = time.time() + max(
            60, min(expire, 7200) - 300)
        return token

def api_request(method: str, path: str, token: str, action: str,
                scope_hint: str = "", params=None, body=None,
                retry_codes=None, max_retries: int = DEFAULT_MAX_RETRIES,
                backoff_ms=None, timeout: int = 30,
                sleep=time.sleep, files=None) -> dict:
    """发一次飞书 REST 请求，返回 ``data`` 字段（无 data 时为 ``{}``）。

    只对 ``retry_codes``（默认 :data:`RETRYABLE_CODES`）里的码重试；
    其它码（含 99991672）直接抛 ``FeishuError``，不重试。
    网络异常 / 非 JSON 响应也直接抛 ``FeishuError``，不重试。
    """
    retry_codes = RETRYABLE_CODES if retry_codes is None else set(retry_codes)
    url = f"{BASE}{path}"
    headers = {"Authorization": f"Bearer {token}"}
    if not files:
        headers["Content-Type"] = "application/json; charset=utf-8"
    last_error = None
    for attempt in range(max_retries + 1):
        try:
            resp = requests.request(
                method, url, headers=headers, params=params,
                json=None if files else body, files=files,
                timeout=timeout)
            data = resp.json()
        except requests.RequestException as e:
            raise FeishuError(msg=f"{action} request error: {e}")
        except ValueError:
            raise FeishuError(
                msg=f"{action} request error: non-JSON response "
                    f"(http {resp.status_code})")
        code, msg, log_id, violations = extract_error_info(data)
        if code == 0:
            return data.get("data") or {}
        if code in (99991663, 99991664, 99991665, 99991668):
            clear_token_cache(token)  # token 失效，下次重取
        last_error = FeishuError(msg=msg, code=code, log_id=log_id,
                                 permission_violations=violations, raw=data)
        if code in retry_codes and attempt < max_retries:
            _backoff_sleep(attempt, backoff_ms, DEFAULT_BASE_MS,
                           DEFAULT_CAP_MS, sleep)
            continue
        raise last_error
    raise last_error  # 不可达，仅安抚类型检查


def send_text_message(token: str, receive_id: str, text: str,
                      receive_id_type: str = "chat_id",
                      uuid: str | None = None) -> str:
    """发一条纯文本消息，返回 message_id（供 send_file 降级等复用）。

    ``uuid`` 为可选幂等键（A2）：传了就放进请求体，飞书 1 小时内对
    同一 ``uuid`` 只成功一次；不传则不带，不改变默认行为。
    """
    body = {"receive_id": receive_id, "msg_type": "text",
            "content": json.dumps({"text": text}, ensure_ascii=False)}
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={receive_id_type}",
        token, "send text message",
        body=body,
    )
    return data["message_id"]


def build_post_content(text: str, title: str = "") -> str:
    """构造 post 富文本 content（JSON 字符串）。

    官方格式：{"zh_cn": {"title": ..., "content": [[{"tag": "md",
    "text": markdown}]]}}。md 标签由客户端按 CommonMark+GFM
    渲染（标题/列表/引用/代码/链接），接收侧 content_v2 保留
    原文。title 留空不占一行标题。
    """
    return json.dumps(
        {"zh_cn": {"title": title or "",
                   "content": [[{"tag": "md", "text": text or ""}]]}},
        ensure_ascii=False)


def send_post_message(token: str, receive_id: str, text: str,
                      receive_id_type: str = "chat_id",
                      uuid: str | None = None,
                      title: str = "") -> str:
    """发一条 post 富文本气泡，返回 message_id。

    与 send_text_message 同口径幂等 uuid；失败抛 FeishuError，
    调用方回落卡片/文本不丢答案。
    """
    body = {"receive_id": receive_id, "msg_type": "post",
            "content": build_post_content(text, title)}
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={receive_id_type}",
        token, "send post message",
        body=body,
    )
    return data["message_id"]


def reply_message(token: str, parent_message_id: str, msg_type: str,
                  content: str, uuid: str | None = None) -> str:
    """引用回复原消息（reply_in_thread=false，不进话题）。

    POST /im/v1/messages/{message_id}/reply，权限
    im:message:send_as_bot。content 为已 JSON 化的字符串。
    失败抛 FeishuError，调用方回落普通发送不丢答案。"""
    body = {"msg_type": msg_type, "content": content,
            "reply_in_thread": False}
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages/{parent_message_id}/reply",
        token, "reply message", body=body)
    return data["message_id"]


# 语义 reaction 允许的 emoji_type 子集（2026-12-13 核对飞书
# 官方「表情文案说明」emojis-introduce 全表后精选；大小写
# 与官方枚举逐字一致，如 Coffee/BubbleTea/CheckMark 是
# 混合大小写）。Typing 不在内：它归 ack 指示专用、回复后
# 会被删，语义表情与它共存互不干扰。
SEMANTIC_EMOJI_TYPES = frozenset({
    "OK", "THUMBSUP", "THANKS", "MUSCLE", "FINGERHEART",
    "APPLAUSE", "FISTBUMP", "DONE", "SMILE", "BLUSH", "LAUGH",
    "LOL", "LOVE", "WINK", "PROUD", "JOYFUL", "WOW", "YEAH",
    "COMFORT", "CLAP", "PRAISE", "STRIVE", "WAVE", "HUG",
    "HEART", "PARTY", "ROSE", "CAKE", "GIFT", "Coffee",
    "BubbleTea", "Music", "Trophy", "Fire", "CheckMark",
    "Hundred", "AWESOMEN", "YouAreTheBest", "HIGHFIVE",
    "EatingFood", "Sigh", "CRY", "SOB", "FROWN", "SHY",
    "SLEEP", "YAWN", "SICK", "THINKING", "SHOCKED", "Get",
    "LGTM", "OnIt", "SALUTE", "JIAYI",
    # 2026-12-13 场景映射扩展（同出官方枚举；负面/粗鲁的
    # ANGRY/SLAP/POOP/ThumbsDown 等不进白名单）
    "SMIRK", "FACEPALM", "WITTY", "SMART", "TEASE", "CHUCKLE",
    "INNOCENTSMILE", "EMBARRASSED", "DROOL", "MONEY", "KISS",
    "WHAT", "XBLUSH", "SILENT", "SWEAT", "DROWSY", "SHAKE",
    "HUSKY", "BEAR", "CALF", "HappyDragon", "GeneralSun",
    "GeneralMoonRest", "Snowman", "BEER", "Drumstick", "Pepper",
    "CANDIEDHAWS", "Lemon", "Soccer", "Basketball", "Movie",
    "TV", "VRHeadset", "REDPACKET", "FORTUNE", "LUCK",
    "FIREWORKS", "GoGoGo", "Partying", "Delighted",
    "BeamingFace", "ThanksFace", "SaluteFace", "Shrug",
    "StatusFlashOfInspiration", "OneSecond", "Yes", "OKR",
})


def add_reaction(token: str, message_id: str, emoji_type: str) -> str:
    """给指定消息加语义表情回复，返回 reaction_id。

    POST /im/v1/messages/{message_id}/reactions，权限
    ``im:message.reactions:write_only``（已开通）。emoji_type
    只接受 SEMANTIC_EMOJI_TYPES 白名单（官方枚举子集），
    非法值本地抛 ValueError 不外呼；接口失败抛 FeishuError。
    """
    if emoji_type not in SEMANTIC_EMOJI_TYPES:
        raise ValueError(f"emoji_type not allowed: {emoji_type!r}")
    data = api_request(
        "POST", f"/im/v1/messages/{message_id}/reactions", token,
        "add reaction",
        body={"reaction_type": {"emoji_type": emoji_type}},
    )
    return data["reaction_id"]


def remove_reaction(token: str, message_id: str,
                    reaction_id: str) -> None:
    """删掉指定表情回复（通用版）；失败抛 FeishuError。"""
    api_request(
        "DELETE",
        f"/im/v1/messages/{message_id}/reactions/{reaction_id}",
        token, "remove reaction")


def add_typing_reaction(token: str, message_id: str) -> str:
    """给原消息加 Typing 表情（D1 即时确认），返回 reaction_id。

    需要权限 ``im:message.reactions:write_only``；失败抛 FeishuError，
    调用方只记日志、不阻塞主流程。
    """
    data = api_request(
        "POST", f"/im/v1/messages/{message_id}/reactions", token,
        "add Typing reaction",
        body={"reaction_type": {"emoji_type": "Typing"}},
    )
    return data["reaction_id"]


def remove_typing_reaction(token: str, message_id: str,
                           reaction_id: str) -> None:
    """删掉指定 Typing 表情（D1 清理）；失败抛 FeishuError。"""
    api_request(
        "DELETE",
        f"/im/v1/messages/{message_id}/reactions/{reaction_id}",
        token, "remove Typing reaction")


class MediaTooLargeError(ValueError):
    """文件超过媒体上限（默认 30MB）。"""


def check_media_size(path: str, limit_bytes: int = MEDIA_MAX_BYTES) -> int:
    """校验本地文件大小：不存在抛 FileNotFoundError，超限抛 MediaTooLargeError。

    返回文件字节数。只做校验，不读文件内容、不传文件。
    """
    size = os.path.getsize(path)
    if size > limit_bytes:
        raise MediaTooLargeError(
            f"文件 {size} 字节超过媒体上限 {limit_bytes} 字节"
            f"（{limit_bytes // (1024 * 1024)}MB），请压缩/换发后重试")
    return size


def check_media_bytes(size: int, limit_bytes: int = MEDIA_MAX_BYTES) -> int:
    """按字节数校验（如下载到的内容长度），超限抛 MediaTooLargeError。"""
    if size > limit_bytes:
        raise MediaTooLargeError(
            f"内容 {size} 字节超过媒体上限 {limit_bytes} 字节"
            f"（{limit_bytes // (1024 * 1024)}MB）")
    return size


def get_media_duration_ms(path: str):
    """用 ffprobe 读音视频时长（毫秒）；读不到返回 None，不阻塞上传。"""
    try:
        proc = subprocess.run(
            ["ffprobe", "-v", "quiet", "-print_format", "json",
             "-show_format", path],
            capture_output=True, text=True, timeout=30)
        if proc.returncode != 0:
            return None
        info = json.loads(proc.stdout or "{}")
        duration = float(info.get("format", {}).get("duration") or 0)
        if duration <= 0:
            return None
        return int(round(duration * 1000))
    except (ValueError, OSError, subprocess.SubprocessError):
        return None
