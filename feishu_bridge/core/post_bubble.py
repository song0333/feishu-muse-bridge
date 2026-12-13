"""post 富文本气泡（2026-12-13 试用）。

中长结构化回复走 msg_type=post + md 标签：客户端原生渲染
标题/列表/引用/代码/链接，形态是消息气泡不是卡片框，更像
Muse App 的回复。短答仍普通文本气泡，长文/选项/图表/
表单仍答案卡。开关 FEISHU_POST_BUBBLE=0 关闭（回落卡片）。
post 不渲染 markdown 表格，含表格仍走卡片（表格转列表）。
"""
import os
import re

from feishu_bridge.core.feishu_api import (build_post_content,
                                           get_tenant_access_token,
                                           reply_message,
                                           send_post_message)
from feishu_bridge.core.feishu_util import (is_short_link_share,
                                            normalize_card_markdown,
                                            normalize_post_links,
                                            parse_target)
from feishu_bridge.core.guard import ensure_outbound_target, sender_allowed

POST_MIN_CHARS = 151   # ≤150 短答气泡（用户定版分界）
POST_MAX_CHARS = 1200  # >1200 长文答案卡（折叠/流式）

_TABLE_SEP_RE = re.compile(r"(?m)^\s*\|?[\s:|-]*-{3,}[\s:|-]*\|?\s*$")
# 短结构化（第八轮短答气泡优化）：≤150 字但带列表/标题/
# 引用/代码/链接的回复，原先走流式卡（建卡+多步推送+
# 定稿多次 API，发送段数秒）；改走 post 气泡一次发送
# 原生渲染。纯短句仍普通文本气泡，不进 post。
_SHORT_STRUCTURE_RE = re.compile(
    r"(?m)^(#{1,6}\s|[-*+]\s|\d+[.)]\s|>|```)|"
    r"\[[^\]\n]+\]\(https?://")


def post_bubble_enabled():
    return os.environ.get("FEISHU_POST_BUBBLE", "1").strip() != "0"


def _has_markdown_table(text):
    lines = (text or "").split("\n")
    return any("|" in lines[i] and i + 1 < len(lines)
               and _TABLE_SEP_RE.match(lines[i + 1])
               and "|" in lines[i + 1]
               for i in range(len(lines) - 1))


def post_body(reply_text):
    """判定并返回 post 正文；不走 post 返回 None。

    条件：开关开、正文 151-1200 字（或 ≤150 字的短结构化，
    第八轮）、无选项/追问/动作/思考标记、无 markdown 表格。
    短说明+链接不走 post（裸 URL 在 post md 里会被展开成
    蓝色标题，改普通 text+原生预览）。标记剥离与答案卡
    同口径。
    """
    if not post_bubble_enabled():
        return None
    from feishu_bridge.core import progress_card
    marks = progress_card.extract_answer_markers_v2(reply_text or "")
    if (marks["options"] or marks["followups"] or marks["actions"]
            or marks["thinking"]):
        return None
    body = marks["body"]
    if len(body) > POST_MAX_CHARS:
        return None
    if len(body) < POST_MIN_CHARS and not (
            body and _SHORT_STRUCTURE_RE.search(body)):
        return None
    if _has_markdown_table(body):
        return None
    if is_short_link_share(body):
        return None
    return normalize_post_links(normalize_card_markdown(body))


def wants_post_bubble(reply_text):
    return post_body(reply_text) is not None


def _check_target(chat_id, open_id):
    try:
        return ensure_outbound_target(chat_id)
    except ValueError:
        if sender_allowed(open_id or ""):
            rtype, rid = parse_target(chat_id)
            if rtype and rid:
                return rtype, rid
        raise


def send_post_bubble(chat_id, open_id, reply_text, reply_to="",
                     uuid=None):
    """发 post 气泡，返回 message_id；不合判定返回 None。

    reply_to 非空先走引用回复接口（msg_type=post），失败回落
    普通 post 发送（同 uuid 幂等防双发）；再失败抛异常，调用方
    回落卡片/文本。
    """
    body = post_body(reply_text)
    if body is None:
        return None
    rtype, rid = _check_target(chat_id, open_id)
    token = get_tenant_access_token()
    if reply_to:
        try:
            return reply_message(token, reply_to, "post",
                                 build_post_content(body), uuid=uuid)
        except Exception as exc:  # noqa: BLE001（回落普通发送）
            print(f"[post] reply quote failed, fallback send: "
                  f"{type(exc).__name__} "
                  f"code={getattr(exc, 'code', '')}")
    return send_post_message(token, rid, body, rtype, uuid=uuid)
