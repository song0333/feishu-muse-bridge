"""答案卡片（2026-12-13 形态调整）。

现形态（用户确认）：入站不发处理中卡，等待期只 Typing；
worker 回复时 queue_api /reply 才新建 CardKit 流式卡，首帧
即首句结论、渐进推送定稿；短闲聊走纯文本气泡。旧处理中卡
路径保留兼容（已有 active 卡仍同卡收尾），开关
FEISHU_PROGRESS_CARD=1 可回滚入站发处理中卡，默认关。

关联存 messages 四列（迁移见 queue_api.ensure_columns /
gateway.init_db，本模块 ensure_progress_columns 兜底）：
- progress_card_message_id：卡片消息 id（连发多行可共用一张）
- progress_card_state：'' / active / done / fallback
- progress_updates / progress_last_at_ms：进度 PATCH 节流计数

流式（2026-12-13 CardKit）：回复时建卡首帧即结论，
渐进推送打字机渲染后关闭流式；建卡/推送失败回落文本
（旧卡在场时 PATCH 全文覆盖）。FEISHU_STREAMING=0 关闭。
"""
import json
import os
import sqlite3
import time

from feishu_bridge.core.feishu_api import (api_request,
                                           get_tenant_access_token)
from feishu_bridge.core.feishu_util import (card_summary, chunk_text,
                                            convert_markdown_tables,
                                            normalize_card_markdown,
                                            normalize_markdown_links)
from feishu_bridge.core.guard import ensure_outbound_target, sender_allowed

# 卡片 markdown 单元素上限（与 send_card.CARD_CHUNK 同口径）。
CARD_ELEMENT_LIMIT = 3000
# 终态卡片总长上限：超过则回落分段文本（卡片元素太多渲染慢且
# 可能撞飞书卡片大小限制）。20000 是 /reply 上限，这里保守取
# 12000（4 个元素）。
CARD_ANSWER_LIMIT = 12000
# 连发复用窗口：已有 active 卡且关联行都还没被 claim（status=new）
# 且卡片不旧于此窗口时共用一张。
REUSE_WINDOW_MS = 15 * 60 * 1000
# 进度 PATCH 节流：每行至多 6 次、间隔至少 15 秒（额度保护）。
PROGRESS_MAX_UPDATES = 6
PROGRESS_MIN_INTERVAL_MS = 15 * 1000


def progress_card_enabled():
    """入站处理中卡开关：默认关（新形态），=1 回滚旧形态。"""
    return os.environ.get("FEISHU_PROGRESS_CARD", "0").strip() == "1"

_COLUMNS = (
    ("progress_card_message_id",
     "ALTER TABLE messages ADD COLUMN progress_card_message_id "
     "TEXT DEFAULT ''"),
    ("progress_card_state",
     "ALTER TABLE messages ADD COLUMN progress_card_state "
     "TEXT DEFAULT ''"),
    ("progress_updates",
     "ALTER TABLE messages ADD COLUMN progress_updates "
     "INTEGER DEFAULT 0"),
    ("progress_last_at_ms",
     "ALTER TABLE messages ADD COLUMN progress_last_at_ms "
     "INTEGER DEFAULT 0"),
    # CardKit 流式卡实体 id + 已用 sequence（严格递增记账）。
    ("progress_card_entity_id",
     "ALTER TABLE messages ADD COLUMN progress_card_entity_id "
     "TEXT DEFAULT ''"),
    ("progress_card_seq",
     "ALTER TABLE messages ADD COLUMN progress_card_seq "
     "INTEGER DEFAULT 0"),
    ("first_frame_at",
     "ALTER TABLE messages ADD COLUMN first_frame_at "
     "INTEGER DEFAULT 0"),
)


def ensure_progress_columns(conn):
    """旧库容错迁移：缺列就补，duplicate column 容忍。"""
    try:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(messages)")]
    except sqlite3.Error:
        return
    if not cols:
        return
    for col, ddl in _COLUMNS:
        if col not in cols:
            try:
                conn.execute(ddl)
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e):
                    raise
    conn.commit()


def _card(title, elements, template="blue"):
    """纯内容卡：无 header 标题栏（2026-12-13 用户反馈）。
    有意义的标题降为正文首行粗体；「Marley」/处理中字样不进
    终态卡（处理中内容本身已说明）。"""
    title = (title or "").strip()
    if title and title != "Marley" and "正在处理" not in title:
        elements = [{"tag": "markdown",
                     "content": f"**{title}**"}] + list(elements)
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "body": {"elements": elements},
    }


def build_processing_card(stage="", count=1):
    """处理中卡片。stage 为阶段文案（进度更新复用同一张卡）。"""
    stage = (stage or "").strip()[:200]
    lines = []
    if count and count > 1:
        lines.append(f"收到 {count} 条消息，正在一起处理…")
    else:
        lines.append("收到，正在处理…")
    if stage:
        lines.append(stage)
    return _card("Marley 正在处理…",
                 [{"tag": "markdown", "content": "\n".join(lines)}])


def build_answer_card(reply_text):
    """终态答案卡片：markdown 元素分块（每块 <=3000 字）。"""
    text = normalize_card_markdown(convert_markdown_tables(
        normalize_markdown_links(reply_text or ""), mode="list"))
    chunks = chunk_text(text, limit=CARD_ELEMENT_LIMIT, mode="newline")
    if not chunks:
        chunks = ["(空回复)"]
    elements = [{"tag": "markdown", "content": c} for c in chunks]
    return _card("Marley", elements, template="green")


def build_done_notice_card():
    """PATCH 终态失败、已回落文本回复时，把处理中卡改成提示，
    避免永远显示处理中。"""
    return _card("Marley",
                 [{"tag": "markdown",
                   "content": "已回复，请看下方消息。"}],
                 template="green")


def card_entity(conn, card_message_id):
    """查共用此卡的实体 id 与最大 sequence（无流式卡返回 ('',0)）。"""
    ensure_progress_columns(conn)
    row = conn.execute(
        "SELECT MAX(progress_card_entity_id), MAX(progress_card_seq) "
        "FROM messages WHERE progress_card_message_id=?",
        (card_message_id,)).fetchone()
    if not row:
        return "", 0
    return row[0] or "", int(row[1] or 0)


def _save_seq(conn, card_message_id, seq):
    conn.execute(
        "UPDATE messages SET progress_card_seq=? "
        "WHERE progress_card_message_id=?", (int(seq), card_message_id))
    conn.commit()


def stream_answer_card(conn, card_message_id, reply_text):
    """流式推送最终答案。成功返回 stats；无实体/超长/开关关
    返回 None（调用方回落 PATCH）；推送失败抛异常（流式已在
    finally 关闭，调用方回落 PATCH 全文覆盖，不丢答案）。"""
    from feishu_bridge.core import streaming_card
    if not streaming_card.streaming_enabled():
        return None
    if len(reply_text or "") > streaming_card.STREAM_ANSWER_LIMIT:
        return None
    entity_id, seq = card_entity(conn, card_message_id)
    if not entity_id:
        return None
    try:
        stats = streaming_card.stream_answer(entity_id, reply_text,
                                             start_sequence=seq)
    except Exception as e:
        stats = getattr(e, "stream_stats", None)
        if stats:
            _save_seq(conn, card_message_id, stats["last_sequence"])
        raise
    _save_seq(conn, card_message_id, stats["last_sequence"])
    print(f"[stream] card done steps={stats['steps']} "
          f"calls={stats['calls']}")
    return stats


def stream_new_answer_card(conn, row_id, chat_id, open_id,
                           reply_text, uuid=None, reply_to=""):
    """无处理中卡时回复直达：新建流式卡，首帧即首句结论。

    成功返回 stats（含 card_message_id/calls 总数）；建卡或
    推送失败抛异常，异常带 card_message_id 属性（已建卡时）
    供调用方收尾，答案由调用方回落文本不丢失。卡片关联写回
    本行 progress_card_* 列（send_failed 重试复用同卡 PATCH，
    不重复建卡）。"""
    from feishu_bridge.core import streaming_card
    from feishu_bridge.core.feishu_util import make_uuid
    ensure_progress_columns(conn)
    text = normalize_card_markdown(convert_markdown_tables(
        normalize_markdown_links(reply_text or ""), mode="list"))
    prefixes = streaming_card.progressive_prefixes(text)
    first = prefixes[0] if prefixes else text
    card_id, entity_id, calls = streaming_card.create_and_send(
        chat_id, open_id or "", initial=first, reply_to=reply_to,
        uuid=uuid or make_uuid(f"stream{row_id}", 0, chat_id or ""))
    conn.execute(
        "UPDATE messages SET progress_card_message_id=?, "
        "progress_card_state='active', progress_last_at_ms=?, "
        "progress_card_entity_id=?, progress_card_seq=0, "
        "first_frame_at=CASE WHEN COALESCE(first_frame_at,0)=0 "
        "THEN ? ELSE first_frame_at END "
        "WHERE id=?", (card_id, _now_ms(), entity_id, _now_ms(),
                       row_id))
    conn.commit()
    try:
        stats = streaming_card.stream_answer(
            entity_id, text, start_sequence=0, first_frame_sent=True)
    except Exception as e:
        st = getattr(e, "stream_stats", None)
        if st:
            _save_seq(conn, card_id, st["last_sequence"])
        e.card_message_id = card_id
        raise
    _save_seq(conn, card_id, stats["last_sequence"])
    stats = dict(stats)
    stats["calls"] += calls
    stats["card_message_id"] = card_id
    print(f"[stream] new answer card steps={stats['steps']} "
          f"calls={stats['calls']}")
    return stats



def start_interim_card(conn, row_id, chat_id, open_id, text,
                       reply_to=""):
    """首句先行同卡补全：interim 结论句建流式卡（initial=
    首句），行挂 active 卡，终答 /reply 走 stream_answer_card
    同卡渐进补全定稿。返回 card_message_id；建卡失败抛异常
    由调用方回落文本气泡。"""
    from feishu_bridge.core import streaming_card
    from feishu_bridge.core.feishu_util import make_uuid
    ensure_progress_columns(conn)
    card_id, entity_id, calls = streaming_card.create_and_send(
        chat_id, open_id or "", initial=text or "",
        reply_to=reply_to,
        uuid=make_uuid(f"interim{row_id}", 0, chat_id or ""))
    conn.execute(
        "UPDATE messages SET progress_card_message_id=?, "
        "progress_card_state='active', progress_last_at_ms=?, "
        "progress_card_entity_id=?, progress_card_seq=0, "
        "first_frame_at=CASE WHEN COALESCE(first_frame_at,0)=0 "
        "THEN ? ELSE first_frame_at END WHERE id=?",
        (card_id, _now_ms(), entity_id, _now_ms(), row_id))
    conn.commit()
    print(f"[stream] interim card calls={calls}")
    return card_id

def update_stage(conn, card_message_id, stage, count=1):
    """进度阶段更新：流式卡推 content（sequence 记账），
    普通卡 PATCH。失败抛异常。"""
    entity_id, seq = card_entity(conn, card_message_id)
    if entity_id:
        from feishu_bridge.core import streaming_card
        lines = []
        if count and count > 1:
            lines.append(f"收到 {count} 条消息，正在一起处理…")
        else:
            lines.append("收到，正在处理…")
        if (stage or "").strip():
            lines.append(stage.strip()[:200])
        streaming_card.push_content(entity_id, "\n".join(lines),
                                    seq + 1)
        _save_seq(conn, card_message_id, seq + 1)
        return "stream"
    patch_card(card_message_id,
               build_processing_card(stage=stage, count=count))
    return "patch"


def answer_fits_card(reply_text):
    return bool((reply_text or "").strip()) and \
        len(reply_text) <= CARD_ANSWER_LIMIT


def _check_target(chat_id, open_id):
    """出站白名单门：目标在名单内，或本行来自白名单发送者
    （与 queue /reply、fast_path 告知同口径）。返回
    (receive_id_type, receive_id)，不放行抛 ValueError。"""
    try:
        return ensure_outbound_target(chat_id)
    except ValueError:
        if sender_allowed(open_id or ""):
            from feishu_bridge.core.feishu_util import parse_target
            rtype, rid = parse_target(chat_id)
            if rtype and rid:
                return rtype, rid
        raise


def send_processing_card(chat_id, open_id="", stage="", count=1,
                         uuid=None):
    """发处理中卡片，返回 card message_id。失败抛异常。"""
    rtype, rid = _check_target(chat_id, open_id)
    token = get_tenant_access_token()
    body = {
        "receive_id": rid,
        "msg_type": "interactive",
        "content": json.dumps(build_processing_card(stage, count),
                              ensure_ascii=False),
    }
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={rtype}", token,
        "send processing card", body=body)
    return data["message_id"]


def patch_card(card_message_id, card):
    """PATCH 更新卡片。成功 True；失败抛异常（调用方决定回落）。"""
    token = get_tenant_access_token()
    api_request("PATCH", f"/im/v1/messages/{card_message_id}", token,
                "update progress card",
                body={"content": json.dumps(card, ensure_ascii=False)})
    return True


def patch_answer(card_message_id, reply_text):
    return patch_card(card_message_id, build_answer_card(reply_text))


def patch_done_notice(card_message_id):
    """best-effort：失败只返回 False，不抛。"""
    try:
        return patch_card(card_message_id, build_done_notice_card())
    except Exception:  # noqa: BLE001
        return False


def _now_ms():
    return int(time.time() * 1000)


def attach_processing_card(conn, row_id, send_fn=None, now_ms=None):
    """给一行挂处理中卡片（发新卡或复用连发批次卡）。

    返回 (card_message_id, action)，action in
    sent/reused/exists/skipped。行不存在/已 done/cancelled/
    card_action 行返回 ('', 'skipped')。发送失败抛异常，
    调用方 best-effort（不阻塞唤醒）。

    复用规则：同 chat 已有 active 卡、关联行全部 status='new'
    （还没被 worker claim，属连发突发）、且卡不旧于
    REUSE_WINDOW_MS 时共用；否则发新卡。复用时更新卡片文案
    为「收到 N 条」（节流：同卡 15 秒内只 PATCH 一次计数，
    靠 progress_last_at_ms 记账，失败不阻塞）。
    """
    if not progress_card_enabled():
        return "", "disabled"
    ensure_progress_columns(conn)
    now_ms = now_ms if now_ms is not None else _now_ms()
    row = conn.execute(
        "SELECT chat_id, open_id, message_type, status, "
        "progress_card_message_id, progress_card_state "
        "FROM messages WHERE id=?", (row_id,)).fetchone()
    if not row:
        return "", "skipped"
    chat_id, open_id, message_type, status = row[0], row[1], row[2], row[3]
    existing_id, existing_state = row[4] or "", row[5] or ""
    if message_type == "card_action" or status in ("done", "cancelled"):
        return "", "skipped"
    if existing_id and existing_state == "active":
        return existing_id, "exists"

    # 找可复用的批次卡。
    cand = conn.execute(
        "SELECT progress_card_message_id, MAX(progress_last_at_ms), "
        "MAX(progress_card_entity_id), MAX(progress_card_seq) "
        "FROM messages WHERE chat_id=? AND progress_card_state='active' "
        "AND progress_card_message_id<>'' AND id<>? "
        "GROUP BY progress_card_message_id "
        "ORDER BY MAX(id) DESC LIMIT 1", (chat_id, row_id)).fetchone()
    if cand and cand[0]:
        card_id = cand[0]
        siblings = conn.execute(
            "SELECT status FROM messages "
            "WHERE progress_card_message_id=?", (card_id,)).fetchall()
        last_ms = cand[1] or 0
        if siblings and all(s[0] == "new" for s in siblings) and \
                now_ms - last_ms <= REUSE_WINDOW_MS:
            conn.execute(
                "UPDATE messages SET progress_card_message_id=?, "
                "progress_card_state='active', progress_last_at_ms=?, "
                "progress_card_entity_id=?, progress_card_seq=? "
                "WHERE id=?",
                (card_id, now_ms, cand[2] or "", int(cand[3] or 0),
                 row_id))
            conn.commit()
            # 计数文案更新（每行一次；失败不阻塞，终态仍会覆盖）。
            try:
                update_stage(conn, card_id, "",
                             count=len(siblings) + 1)
            except Exception:  # noqa: BLE001
                pass
            return card_id, "reused"

    from feishu_bridge.core.feishu_util import make_uuid
    msg_uuid = make_uuid(f"progress{row_id}", 0, chat_id or "")
    entity_id = ""
    if send_fn is None:
        # 流式优先；建卡/发送失败回落普通处理中卡（不阻塞唤醒，
        # 错误只记类型/码，不含正文与凭证）。
        from feishu_bridge.core import streaming_card
        if streaming_card.streaming_enabled():
            try:
                card_id, entity_id, calls = \
                    streaming_card.create_and_send(
                        chat_id, open_id or "",
                        initial="收到，正在处理…", uuid=msg_uuid,
                        title="Marley 正在处理…")
                print(f"[stream] card created calls={calls}")
            except Exception as e:  # noqa: BLE001
                print(f"[stream] create failed, fallback patch card: "
                      f"{type(e).__name__} "
                      f"code={getattr(e, 'code', '')} "
                      f"scopes={getattr(e, 'scopes', [])}")
                entity_id = ""
                card_id = send_processing_card(chat_id, open_id or "",
                                               uuid=msg_uuid)
        else:
            card_id = send_processing_card(chat_id, open_id or "",
                                           uuid=msg_uuid)
    else:
        card_id = send_fn(chat_id, open_id or "", uuid=msg_uuid)
    conn.execute(
        "UPDATE messages SET progress_card_message_id=?, "
        "progress_card_state='active', progress_last_at_ms=?, "
        "progress_card_entity_id=?, progress_card_seq=0 "
        "WHERE id=?", (card_id, now_ms, entity_id, row_id))
    conn.commit()
    return card_id, "sent"


def mark_card_state(conn, card_message_id, state):
    """把共用同一张卡的所有行标为终态（done/fallback）。"""
    if not card_message_id:
        return
    ensure_progress_columns(conn)
    conn.execute(
        "UPDATE messages SET progress_card_state=? "
        "WHERE progress_card_message_id=?", (state, card_message_id))
    conn.commit()


def sharing_unfinished(conn, card_message_id, exclude_row_id):
    """共用此卡、除本行外还有未完成行（new/processing/
    send_failed）时返回 True——终态 PATCH 会覆盖批次答案，
    调用方应回落文本或等合并行先 silent。"""
    if not card_message_id:
        return False
    ensure_progress_columns(conn)
    row = conn.execute(
        "SELECT COUNT(*) FROM messages "
        "WHERE progress_card_message_id=? AND id<>? "
        "AND status IN ('new', 'processing', 'send_failed')",
        (card_message_id, exclude_row_id)).fetchone()
    return bool(row and row[0])


# ---------------------------------------------------------------------------
# 答案终卡（2026-12-13 动作行滥用修复）：默认不带动作行/追问，
# 普通问答闲聊定稿即终态。只有 worker 显式标记才加交互：
#   选项：A|B|C            需要用户做选择/决策时（单选标蓝）
#   需要动作：expand,save  明确场景才给对应动作按钮
#   追问：问题1|问题2       真有推荐追问时才写
#   思考记录：<一行摘要>    折叠展示
# 长文（>1200 字）自动折叠余段。无标记且不长：不 PATCH 终卡，
# 流式定稿即完成（省一次 API，也不再刷按钮）。
# ---------------------------------------------------------------------------
import re as _re
import uuid as _uuid

_FOLLOWUP_RE = _re.compile(r"^追问[:：]\s*(.+)$", _re.M)
_THINKING_RE = _re.compile(r"^思考记录[:：]\s*(.+)$", _re.M)
_OPTIONS_RE = _re.compile(r"^选项[:：]\s*(.+)$", _re.M)
_ACTIONS_RE = _re.compile(r"^需要动作[:：]\s*(.+)$", _re.M)
ACTION_LABELS = {"rephrase": "换个说法", "expand": "展开全文",
                 "save": "存下来", "regenerate": "重新生成",
                 "copy": "复制全文", "good": "好", "bad": "不好"}
LONG_ANSWER_CHARS = 1200


def extract_answer_markers(text):
    """剥离标记，返回 (正文, followups, thinking)（兼容旧调用）。"""
    m = extract_answer_markers_v2(text)
    return m["body"], m["followups"], m["thinking"]


def extract_answer_markers_v2(text):
    text = text or ""
    def _list(rx, limit, each=60):
        m = rx.search(text)
        if not m:
            return []
        return [q.strip()[:each] for q in
                m.group(1).replace("，", "|").replace(",", "|")
                .split("|") if q.strip()][:limit]
    followups = _list(_FOLLOWUP_RE, 3)
    options = _list(_OPTIONS_RE, 6, each=200)
    if len(options) < 2:
        options = []
    m = _ACTIONS_RE.search(text)
    actions = []
    if m:
        for a in _re.split(r"[,，|、\s]+", m.group(1).strip()):
            if a in ACTION_LABELS and a not in actions:
                actions.append(a)
    m = _THINKING_RE.search(text)
    thinking = m.group(1).strip()[:2000] if m else ""
    body = text
    for rx in (_THINKING_RE, _FOLLOWUP_RE, _OPTIONS_RE, _ACTIONS_RE):
        body = rx.sub("", body)
    return {"body": body.strip(), "followups": followups,
            "thinking": thinking, "options": options,
            "actions": actions}


def _action_button(label, action, row_id, extra=None,
                   selected=False, disabled=False):
    value = {"kind": "answer_action", "action": action,
             "row_id": row_id, "action_id": _uuid.uuid4().hex}
    if extra:
        value.update(extra)
    btn = {"tag": "button",
           "text": {"tag": "plain_text",
                    "content": ("✓ " + label) if selected else label},
           "type": "primary" if selected else "default",
           "behaviors": [{"type": "callback", "value": value}]}
    if disabled:
        btn["disabled"] = True
    return btn


def build_final_answer_card(reply_text, row_id, followups=None,
                            thinking="", selected_action=None,
                            selected_option=None):
    """终卡：正文（长文折叠）+ 显式标记的选项/动作/追问。
    selected_* 用于点选后 PATCH：被选 primary 蓝、其余禁用。"""
    from feishu_bridge.core.card_kit import (
        build_choice_card, build_long_answer_elements)
    marks = extract_answer_markers_v2(reply_text)
    body = marks["body"]
    followups = followups if followups is not None \
        else marks["followups"]
    thinking = thinking or marks["thinking"]
    text = normalize_card_markdown(convert_markdown_tables(
        normalize_markdown_links(body), mode="list"))
    if len(text) > LONG_ANSWER_CHARS:
        elements = build_long_answer_elements(
            text, visible_chars=LONG_ANSWER_CHARS)
    else:
        chunks = chunk_text(text, limit=CARD_ELEMENT_LIMIT,
                            mode="newline") or ["(空回复)"]
        elements = [{"tag": "markdown", "content": c}
                    for c in chunks]
    if thinking:
        elements.append({
            "tag": "collapsible_panel", "expanded": False,
            "header": {"title": {"tag": "plain_text",
                                 "content": "思考/工具记录"}},
            "elements": [{"tag": "markdown",
                          "content": thinking}]})
    chosen = selected_action is not None
    if marks["options"] or followups or marks["actions"]:
        elements.append({"tag": "hr"})
    # 答案卡选项与追问/动作统一走 answer_action（带 row_id），
    # 点击后重建整张终卡标蓝；旧版借 choice 按钮导致点击
    # 只重建选择卡、答案正文丢失/无选中效果（id78）。
    opt_chosen = selected_option is not None
    for opt in marks["options"]:
        elements.append(_action_button(
            opt, "option", row_id, extra={"decision": opt},
            selected=(selected_option == opt),
            disabled=opt_chosen and selected_option != opt))
    for q in followups[:3]:
        elements.append(_action_button(
            q, "followup", row_id, extra={"question": q},
            selected=(selected_action == f"followup:{q}"),
            disabled=chosen and selected_action != f"followup:{q}"))
    for action in marks["actions"]:
        elements.append(_action_button(
            ACTION_LABELS[action], action, row_id,
            selected=(selected_action == action),
            disabled=chosen and selected_action != action))
    return {"schema": "2.0",
            "config": {"wide_screen_mode": True,
                       "summary": {"content": card_summary(body)}},
            "body": {"elements": elements}}


def final_card_needed(reply_text):
    """无显式标记且不长文：流式定稿即终态，不 PATCH。"""
    marks = extract_answer_markers_v2(reply_text)
    return bool(marks["options"] or marks["actions"]
                or marks["followups"] or marks["thinking"]
                or len(marks["body"]) > LONG_ANSWER_CHARS)


def patch_final_answer(card_message_id, reply_text, row_id):
    """按需 PATCH 终卡（显式交互/长文折叠）；默认无动作行。
    开关 FEISHU_ANSWER_ACTIONS=0 全关。失败抛错由调用方忽略。"""
    if os.environ.get("FEISHU_ANSWER_ACTIONS", "1") == "0":
        return False
    if not final_card_needed(reply_text):
        return False
    return patch_card(card_message_id, build_final_answer_card(
        reply_text, row_id))


# ---------------------------------------------------------------------------
# 普通文本 + 极简选项卡（2026-12-13 用户补场景）：短正文先走
# 普通气泡，下方只跟一张按钮卡，不把正文再塞进答案卡重复一遍。
# 这比单张极简卡更像 Muse：正文是消息，选项是消息下方的
# 可点分支。仅「选项」标记且无追问/动作/思考记录时启用；
# 长文或结构化正文仍走答案卡，信息不拆散。
# ---------------------------------------------------------------------------
_SHORT_OPTIONS_LIMIT = 150
_SHORT_STRUCTURE_RE = _re.compile(
    r"(?m)^(#{1,6}\s|[-*+]\s|\d+[.)]\s|>|```)|"
    r"\[[^\]\n]+\]\(https?://|\|[^\n]+\|")


def short_text_options(reply_text):
    """短正文+选项判定。命中返回 (body, options)，否则 None。"""
    if os.environ.get("FEISHU_ANSWER_ACTIONS", "1") == "0":
        return None
    marks = extract_answer_markers_v2(reply_text)
    body = marks["body"]
    if (not body or not marks["options"] or marks["followups"]
            or marks["actions"] or marks["thinking"]
            or len(body) > _SHORT_OPTIONS_LIMIT
            or _SHORT_STRUCTURE_RE.search(body)):
        return None
    return body, marks["options"]


def build_options_only_card(options, row_id, selected_option=None):
    """极简选项卡：只有按钮行，无标题/正文/分隔线。"""
    opts = [str(o).strip()[:200] for o in options
            if str(o).strip()][:6]
    if len(opts) < 2:
        raise ValueError("极简选项卡需要 2-6 个选项")
    chosen = selected_option is not None
    elements = [
        _action_button(
            opt, "option", row_id,
            extra={"decision": opt, "options": opts,
                   "minimal": True},
            selected=(selected_option == opt),
            disabled=chosen and selected_option != opt)
        for opt in opts]
    return {"schema": "2.0",
            "config": {"wide_screen_mode": True,
                       "summary": {"content": "请选择"}},
            "body": {"elements": elements}}


def send_options_only_card(chat_id, open_id, row_id, options,
                           uuid=None):
    """发送极简选项卡并把卡 id 记到本行（引用还原/收尾用）。
    失败抛异常，调用方保留已发正文并走发送重试。"""
    rtype, rid = _check_target(chat_id, open_id)
    token = get_tenant_access_token()
    body = {
        "receive_id": rid,
        "msg_type": "interactive",
        "content": json.dumps(
            build_options_only_card(options, row_id),
            ensure_ascii=False),
    }
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={rtype}", token,
        "send options-only card", body=body)
    card_message_id = data["message_id"]
    raw_db = os.environ.get("QUEUE_DB") or "messages.db"
    db_path = raw_db if os.path.isabs(raw_db) else os.path.join(
        os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(__file__)))), raw_db)
    conn = sqlite3.connect(db_path)
    try:
        ensure_progress_columns(conn)
        conn.execute(
            "UPDATE messages SET progress_card_message_id=?, "
            "progress_card_state='active', progress_last_at_ms=? "
            "WHERE id=?", (card_message_id, _now_ms(), row_id))
        conn.commit()
    finally:
        conn.close()
    return card_message_id
