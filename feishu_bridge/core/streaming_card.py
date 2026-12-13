"""CardKit 流式 markdown 卡片（2026-12-13）。

机制（飞书官方「流式更新卡片」）：
1. POST /cardkit/v1/cards 创建卡片实体，卡片 JSON 2.0
   config.streaming_mode=true，markdown 元素带 element_id；
2. POST /im/v1/messages 发 interactive，content 传
   {"type":"card","data":{"card_id":...}} 引用实体；
3. PUT /cardkit/v1/cards/{card_id}/elements/{element_id}/content
   推全量文本（新文本以旧文本为前缀时客户端打字机渲染），
   sequence 严格递增；
4. PATCH /cardkit/v1/cards/{card_id}/settings 关闭
   streaming_mode 定稿（不关则聊天预览一直「[生成中...]」，
   且 10 分钟后自动关闭）。

形态（2026-12-13 用户确认）：入站不发处理中卡，等待期只
Typing；worker 回复时才建卡，首帧即首句结论，随后渐进
前缀推送。节流：间隔 >=300ms、总帧数 <=24（短答 4-6 帧
自适应）；短闲聊走纯文本气泡不建卡。额度实查 100 万次/
月、已用 169，不是瓶颈。

开关：.env FEISHU_STREAMING=0 关闭流式（回落文本/旧卡 PATCH）。
失败一律抛异常给调用方回落，关闭流式在 finally 里必达
（best-effort 重试一次），绝不留「生成中」卡。
"""
import json
import os
import re
import time
import uuid as _uuid

from feishu_bridge.core.feishu_api import (api_request,
                                           get_tenant_access_token,
                                           reply_message)
from feishu_bridge.core.feishu_util import (card_summary,
                                           convert_markdown_tables,
                                           has_markdown,
                                           normalize_card_markdown,
                                           normalize_markdown_links)
from feishu_bridge.core.guard import ensure_outbound_target, sender_allowed

ELEMENT_ID = "answer"
# 流式单元素上限：官方 content 上限 10 万字但卡体积 30KB，
# 中文 utf8 约 3 字节/字，9000 字约 27KB 保守封顶；
# 超过回落 progress_card 多元素 PATCH / 文本。
STREAM_ANSWER_LIMIT = 9000
MAX_PUSH_STEPS = 24
PUSH_INTERVAL_SECS = 0.3
# 短回复（无 markdown 标记）直接一步定稿，不分步打字机。
SHORT_DIRECT_LIMIT = 150  # 短答气泡分界（2026-12-13 用户定版）



def streaming_enabled():
    return os.environ.get("FEISHU_STREAMING", "1").strip() != "0"


_STRUCTURE_CARD_RE = re.compile(
    r"(?m)^(#{1,6}\s|[-*+]\s|\d+[.)]\s|>|```)|"
    r"\[[^\]\n]+\]\(https?://|\|[^\n]+\|")


def wants_streaming_card(reply_text):
    """气泡/卡片分界（2026-12-13 用户定版）：短回复
    （≤150字、无列表/代码/链接/表格/标题/引用）一律普通
    文本气泡，少量粗斜体/行内代码由气泡路径剥离符号；
    长文或结构化才卡片。选项/动作标记由 queue 另行强制
    卡片（final_card_needed）。超上限回落文本。"""
    text = (reply_text or "").strip()
    if not text or not streaming_enabled():
        return False
    if len(text) > STREAM_ANSWER_LIMIT:
        return False
    if len(text) <= SHORT_DIRECT_LIMIT:
        return bool(_STRUCTURE_CARD_RE.search(text))
    return True


def build_streaming_card(initial="", title="Marley"):
    return {
        "schema": "2.0",
        "config": {
            "wide_screen_mode": True,
            "streaming_mode": True,
            # summary：聊天预览文案，不再是默认「[生成中...]」。
            "summary": {"content": card_summary(initial)},
            # 打字机参数（客户端 7.23+ 生效，旧版用平台默认）：
            # 50ms/步 x 4 字 = 80 字/秒，长答不积压；fast 策略
            # 新推送到达时旧批立即上屏，观感跟得上推送节奏。
            "streaming_config": {
                "print_frequency_ms": {"default": 50},
                "print_step": {"default": 4},
                "print_strategy": "fast",
            },
        },
        # 无 header 标题栏（2026-12-13 用户实测反馈：终态卡
        # 顶部不要蓝色标题栏，纯内容卡；title 参数仅兼容保留）。
        "body": {"elements": [
            {"tag": "markdown", "content": initial,
             "element_id": ELEMENT_ID},
        ]},
    }


def _check_target(chat_id, open_id):
    try:
        return ensure_outbound_target(chat_id)
    except ValueError:
        if sender_allowed(open_id or ""):
            from feishu_bridge.core.feishu_util import parse_target
            rtype, rid = parse_target(chat_id)
            if rtype and rid:
                return rtype, rid
        raise


def create_and_send(chat_id, open_id="", initial="",
                    uuid=None, token=None, title="Marley",
                    reply_to=""):
    """建流式卡实体并发到目标，返回 (message_id, card_id, calls)。

    initial 为首帧内容（答案首句结论，不是处理中占位）。
    失败抛异常（调用方回落文本）。uuid 只用于发消息
    幂等；建卡实体无幂等键，重复调用会多建实体（不发送无害，
    14 天过期）。
    """
    rtype, rid = _check_target(chat_id, open_id)
    token = token or get_tenant_access_token()
    calls = 0
    data = api_request(
        "POST", "/cardkit/v1/cards", token, "create streaming card",
        body={"type": "card_json",
              "data": json.dumps(
                  build_streaming_card(initial, title=title),
                  ensure_ascii=False)})
    calls += 1
    card_id = data.get("card_id") or ""
    if not card_id:
        raise RuntimeError("create streaming card: no card_id in response")
    content = json.dumps(
        {"type": "card", "data": {"card_id": card_id}},
        ensure_ascii=False)
    # 出站引用：流式卡走 reply 接口引用原消息；不支持/失败
    # 回落普通发送（实体已建，流式更新不受影响）。
    if reply_to:
        try:
            mid = reply_message(token, reply_to, "interactive",
                                content, uuid=uuid)
            return mid, card_id, calls + 1
        except Exception as exc:  # noqa: BLE001（回落普通发送）
            print(f"[stream] reply card failed, fallback send: "
                  f"{type(exc).__name__} code={getattr(exc, 'code', '')}")
            calls += 1
    body = {"receive_id": rid, "msg_type": "interactive",
            "content": content}
    if uuid:
        body["uuid"] = uuid
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={rtype}", token,
        "send streaming card", body=body)
    calls += 1
    return data["message_id"], card_id, calls


def push_content(card_id, content, sequence, token=None):
    token = token or get_tenant_access_token()
    api_request(
        "PUT",
        f"/cardkit/v1/cards/{card_id}/elements/{ELEMENT_ID}/content",
        token, "stream card content",
        body={"content": content, "sequence": int(sequence),
              "uuid": _uuid.uuid4().hex})
    return 1


def close_streaming(card_id, sequence, token=None):
    token = token or get_tenant_access_token()
    settings = {"config": {"streaming_mode": False}}
    api_request(
        "PATCH", f"/cardkit/v1/cards/{card_id}/settings", token,
        "close streaming card",
        body={"settings": json.dumps(settings, ensure_ascii=False),
              "sequence": int(sequence), "uuid": _uuid.uuid4().hex})
    return 1


def progressive_prefixes(text, max_steps=MAX_PUSH_STEPS):
    """把全文切成严格递增的渐进前缀列表（末步=全文）。

    短且无标记：一步直达。否则优先在段落/行/句读边界切，
    候选切点均匀取样至多 max_steps 步；无可用边界时按
    字符均分。切点避开代码围栏内部（围栏未闭合的切点丢弃，
    防中途渲染崩坏；实在无切点时允许）。
    """
    text = text or ""
    if not text:
        return []
    if len(text) <= SHORT_DIRECT_LIMIT and not has_markdown(text):
        return [text]
    # 目标帧数随长度增长，封顶 max_steps（额度 100 万/月
    # 放宽后：短答 4-6 帧、长答封顶 24）。
    if len(text) <= 300:
        steps = 4
    elif len(text) <= 600:
        steps = 6
    else:
        steps = min(max_steps, max(6, len(text) // 150 + 1))
    # 候选切点：段落/行尾/句读之后的位置（不含全文末尾）。
    candidates = set()
    for m in re.finditer(r"\n\n|\n|[。！？；.!?;]\s?", text):
        pos = m.end()
        if 0 < pos < len(text):
            candidates.add(pos)
    # 丢弃落在未闭合代码围栏内的切点。
    fence_positions = [m.start() for m in re.finditer(r"```", text)]
    if fence_positions:
        def _inside_fence(pos):
            return sum(1 for f in fence_positions if f < pos) % 2 == 1
        safe = {p for p in candidates if not _inside_fence(p)}
        if safe:
            candidates = safe
    cuts = []
    # 首推即结论（A 批，借 QQ 首片立即发）：第一步切在首句/
    # 首段结尾（120 字内），先把结论推上屏，后续再展开；
    # prompt 要求首句即结论，切分保证前缀严格递增。
    first_end = None
    for m in re.finditer(r"\n\n|[。！？.!?]", text[:160]):
        if 0 < m.end() < len(text) and not (
                fence_positions and
                sum(1 for f in fence_positions
                    if f < m.end()) % 2 == 1):
            first_end = m.end()
            break
    # 切点避开未闭合粗体/行内代码/链接，防流式帧符号闪烁抖动。
    def _balanced(pos):
        seg = text[:pos]
        return (seg.count("**") % 2 == 0
                and seg.count("`") % 2 == 0
                and seg.count("[") <= seg.count("]"))
    safe_c = {p for p in candidates if _balanced(p)}
    if safe_c:
        candidates = safe_c
    if candidates:
        ordered = sorted(candidates)
        for i in range(1, steps):
            target = len(text) * i / steps
            # 取离 target 最近且严格递增的候选。
            best = min(ordered, key=lambda p: abs(p - target))
            if best not in cuts and (not cuts or best > cuts[-1]):
                cuts.append(best)
        cuts = sorted(cuts)
        if first_end and first_end not in cuts:
            # 首切点优先，均匀切点里离它最近的一个让位，
            # 总步数不变（额度不增）。
            if cuts:
                nearest = min(cuts, key=lambda p: abs(p - first_end))
                cuts.remove(nearest)
            cuts = sorted(cuts + [first_end])
    else:
        cuts = [len(text) * i // steps for i in range(1, steps)]
    prefixes = [text[:c] for c in cuts if 0 < c < len(text)]
    prefixes.append(text)
    # 去重保序（严格递增）。
    out = []
    for p in prefixes:
        if not out or len(p) > len(out[-1]):
            out.append(p)
    return out[:max_steps] if len(out) <= max_steps else \
        out[:max_steps - 1] + [text]


def stream_answer(card_id, reply_text, start_sequence=0,
                  interval=PUSH_INTERVAL_SECS, sleep_fn=time.sleep,
                  token=None, push_fn=None, close_fn=None,
                  first_frame_sent=False):
    """把最终答案渐进推送到流式卡并关闭流式。

    first_frame_sent=True 时首帧（首句结论）已随建卡发出，
    只推其余前缀；stats steps 含首帧、calls 只计实际调用。
    返回 stats {steps, calls, last_sequence, durations_ms}。
    推送失败抛异常，但 finally 必尝试关闭流式（失败重试
    一次，仍失败把 close_error 记进异常属性不掩盖原错误）。
    """
    text = normalize_card_markdown(convert_markdown_tables(
        normalize_markdown_links(reply_text or ""), mode="list"))
    prefixes = progressive_prefixes(text)
    if not prefixes:
        prefixes = ["(空回复)"]
    push = push_fn or (lambda c, s: push_content(card_id, c, s,
                                                 token=token))
    close = close_fn or (lambda s: close_streaming(card_id, s,
                                                   token=token))
    seq = int(start_sequence or 0)
    calls = 0
    durations = []
    error = None
    try:
        todo = prefixes[1:] if first_frame_sent else prefixes
        for i, prefix in enumerate(todo):
            if i or first_frame_sent:
                sleep_fn(interval)
            t0 = time.time()
            seq += 1
            calls += push(prefix, seq)
            durations.append(int((time.time() - t0) * 1000))
    except Exception as e:  # noqa: BLE001（回落由调用方决定）
        error = e
    finally:
        # 关闭流式必达：失败重试一次（sequence 继续递增）。
        close_error = None
        for _ in range(2):
            try:
                seq += 1
                calls += close(seq)
                close_error = None
                break
            except Exception as e:  # noqa: BLE001
                close_error = e
        if error is None and close_error is not None:
            error = close_error
    stats = {"steps": len(prefixes), "calls": calls,
             "last_sequence": seq, "durations_ms": durations}
    if error is not None:
        error.stream_stats = stats
        raise error
    return stats
