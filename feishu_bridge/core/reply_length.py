"""生成长度机制层（2026-12-14）：simple 硬限 3 句/150 字。

探针实测 simple ≤3 句执行率仅 33%、回复中位 281 字——守则
靠自觉压不住。queue_api reply 发送前做机制校验：simple 行
（短文本无长任务词，与 wait_next.is_simple 同口径）的纯文本
回复超限时截到前 3 句/150 字，并记 simple_trimmed 探针事件，
让执行率可观测。豁免：选项/追问/动作/思考标记、markdown
结构、链接、代码、列表——那些说明它不是 simple 长答，
截断会丢信息，不动。
"""
import re

MAX_SENTENCES = 3
MAX_CHARS = 150
MAX_TRIM_SOURCE = 600  # 超此长说明非 simple 长答，截断丢信息，豁免
_LONG_KEYWORDS = ("语音", "视频", "生成", "调研", "文件", "生图",
                  "图片", "讲故事", "TTS", "下载")
_EXEMPT_MARKERS = ("选项：", "追问：", "需要动作：", "思考记录：")
_STRUCTURE = re.compile(
    r"(^|\n)\s*(#{1,6}\s|[-*+]\s|\d+[.)、]\s|>\s|```|\|)"
    r"|https?://|\[[^\]]+\]\([^)]+\)|`[^`]+`")
# 句界：中文句读/英文句点（小数 3.14 不算）/换行
_SENTENCE_END = re.compile(r"[。！？!?；;]+|(?<!\d)\.(?!\d)|\n+")


def is_simple_content(message_type, content):
    text = (content or "").strip()
    return (message_type == "text" and 0 < len(text) <= 60
            and not any(k in text for k in _LONG_KEYWORDS))


def split_sentences(text):
    """切句保留句读。返回非空句列表（原文片段）。"""
    parts, start = [], 0
    for m in _SENTENCE_END.finditer(text or ""):
        seg = text[start:m.end()].strip()
        if seg.strip("。！？!?；;. \n"):
            parts.append(seg)
        start = m.end()
    tail = (text or "")[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def count_sentences(text):
    return len(split_sentences(text))


def enforce_simple_reply(message_type, content, reply_text):
    """返回 (text, trimmed, reason)。非 simple/豁免/未超限
    原样返回 trimmed=False。"""
    text = reply_text or ""
    if not is_simple_content(message_type, content):
        return text, False, ""
    if not text.strip() or text.strip() == "(已合并回复)":
        return text, False, ""
    if any(m in text for m in _EXEMPT_MARKERS):
        return text, False, ""
    if _STRUCTURE.search(text) or len(text) > MAX_TRIM_SOURCE:
        return text, False, ""
    sents = split_sentences(text)
    if len(sents) <= MAX_SENTENCES and len(text) <= MAX_CHARS:
        return text, False, ""
    kept = "".join(sents[:MAX_SENTENCES])
    reason = (f"sents{len(sents)}->{min(len(sents), MAX_SENTENCES)} "
              f"chars{len(text)}")
    if len(kept) > MAX_CHARS:
        # 句界内收：最后一句放不下就整句丢，至少留一句；
        # 单句本身超长才硬截加省略号。
        acc = ""
        for s in sents[:MAX_SENTENCES]:
            if len(acc) + len(s) <= MAX_CHARS:
                acc += s
            else:
                break
        kept = acc or (sents[0][:MAX_CHARS - 1] + "…")
    return kept, True, reason
