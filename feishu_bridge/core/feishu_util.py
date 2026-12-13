"""回复分块 / Markdown 链接规范化 / 目标解析（提取报告第 23 节）。

- 分块：``chunk_text(text, limit=4000, mode="length"|"newline")``，
  fallback 上限 4000（报告第 23 节）；mentions 只挂首块由调用方
  用 ``mention.attach_mentions_first_chunk_only`` 实现。
- Markdown 链接规范化：``normalize_markdown_links``，按 clawdbot
  ``text/markdown-links.ts`` 的规则移植——围栏代码块与行内代码不动；
  裸 URL 与 ``<url>`` 自动链接转成显式 ``[label](url)``（飞书渲染下
  更稳定）；URL 里的 ``_``/``(``/``)`` 做最小编码；已有 Markdown 链接
  的目标只做字符规范化，不重复包装；行尾标点不吞进链接。
- 目标解析：``oc_`` → ``chat_id``、``ou_`` → ``open_id``、其余合法字符
  → ``user_id``；``normalize_feishu_target`` 去 ``chat:``/``user:``/
  ``open_id:`` 前缀（按 clawdbot ``targets.ts``）。
- 表格转换：``convert_markdown_tables(text, mode)``，``native`` 原样；
  ``simple`` 供纯文本去掉分隔行；``list`` 供卡片用——移动端
  markdown 表格首列会被裁切（2026-12-13 实测），转成列表排版。
"""
import hashlib
import re

DEFAULT_TEXT_CHUNK_LIMIT = 4000  # fallback 上限（报告第 23 节）


def make_uuid(scope: str, seq: int, text: str) -> str:
    """发送幂等键（改进方案 rev3，A2）：飞书 ``uuid`` 最长 50 字符。

    ``sha1(f"{scope}:{seq}:{text}")`` 的前 40 位；同一 ``(scope, seq,
    text)`` 在任何重试里生成相同的 ``uuid``，飞书在 1 小时内对同一
    ``uuid`` 只成功一次。队列回复路径用 ``scope=f"q{queue_id}"``，
    ``seq`` 为绝对块序号。
    """
    raw = f"{scope}:{seq}:{text}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:40]


def parse_uuid_opt(argv) -> str | None:
    """从 ``sys.argv[3:]`` 这类可选参数里取 ``--uuid <值>``（A2）。

    位置参数脚本（send_file.py / send_image.py）用：``--uuid`` 后须
    跟非空值；不传返回 None。"""
    args = list(argv or [])
    for i, a in enumerate(args):
        if a == "--uuid" and i + 1 < len(args) and args[i + 1].strip():
            return args[i + 1].strip()
    return None

# --- Markdown 链接规范化（移植自 markdown-links.ts） ---
_FENCED_CODE_RE = re.compile(r"(```[\s\S]*?```)")
_INLINE_CODE_RE = re.compile(r"(`[^`\n]*`)")
# URL 字符类：排除 `]`（避免把刚生成的 [label](url) 的标签部分再匹配进来）
# 与 CJK/全角字符（中文正文里 URL 后常直接跟汉字，如“…看 https://…吧”）。
_URL_RE = re.compile(r"https?://[^\s<>\"'`\]\u2e80-\u9fff\uf900-\ufaff\uff00-\uffef]+")
_TRAILING_PUNCT_RE = re.compile(r"[.,;!?\u3002\uff0c\uff1b\uff01\uff1f\u3001]")
_AUTO_LINK_RE = re.compile(r"<\s*(https?://[^>\s]+)\s*>")
_TABLE_SEPARATOR_RE = re.compile(r"^\s*\|(?:\s*:?-{3,}:?\s*\|)+\s*$")


def _normalize_url_for_feishu(url: str) -> str:
    return url.replace("_", "%5F").replace("(", "%28").replace(")", "%29")


def _build_markdown_link(url: str) -> str:
    label = url.replace("[", "\\[").replace("]", "\\]")
    return f"[{label}]({url})"


def _count_parens(text: str):
    return text.count("("), text.count(")")


def _split_trailing_punctuation(raw_url: str):
    url, trailing = raw_url, ""
    open_c, close_c = _count_parens(raw_url)
    while url:
        tail = url[-1]
        close_paren_overflow = tail == ")" and close_c > open_c
        if not _TRAILING_PUNCT_RE.match(tail) and not close_paren_overflow:
            break
        if tail == ")":
            close_c -= 1
        trailing = tail + trailing
        url = url[:-1]
    return url, trailing


_MD_LINK_RE = re.compile(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)")


def _unwrap_links(text: str) -> str:
    """链接形态定版（2026-12-13 用户截图）：裸 URL + 飞书
    原生预览，不用 markdown 链接语法——[标题](url) 会在预览
    上方展开一堆蓝色标题字。markdown 链接解包为「说明\\n裸URL」
    （行内句中用空格连接），<url> 自动链接去尖括号，裸 URL
    原样保留（不编码下划线，预览按原 URL 抓）。"""
    def _md_link(m):
        label, url = m.group(1).strip(), m.group(2)
        if not label or label == url or label.startswith("http"):
            return url
        before = m.string[:m.start()].rsplit("\n", 1)[-1]
        after = m.string[m.end():].split("\n", 1)[0]
        # 链接独占一行/列表项：说明一行、裸 URL 一行
        if re.fullmatch(r"\s*(?:[-*+]|\d+[.)])?\s*", before) \
                and not after.strip():
            return f"{label}\n{url}"
        return f"{label} {url}"

    converted = _MD_LINK_RE.sub(_md_link, text)
    return _AUTO_LINK_RE.sub(lambda m: m.group(1), converted)


def _normalize_non_code_segments(text: str) -> str:
    parts = _INLINE_CODE_RE.split(text)
    return "".join(
        p if (i % 2 == 1 and p.startswith("`")) else _unwrap_links(p)
        for i, p in enumerate(parts))


def _normalize_code_block_fences(block: str) -> str:
    lines = block.split("\n")
    return "\n".join(
        re.sub(r"^\s+", "", line) if re.match(r"^\s*```", line) else line
        for line in lines)


def normalize_markdown_links(text: str) -> str:
    """发送前统一过一遍：链接解包为裸 URL（原生预览），代码块/行内代码不动。"""
    if not text:
        return text
    text = _normalize_code_block_fences(text)
    if "http://" not in text and "https://" not in text:
        return text
    parts = _FENCED_CODE_RE.split(text)
    return "".join(
        p if (i % 2 == 1 and p.startswith("```")) else _normalize_non_code_segments(p)
        for i, p in enumerate(parts))



# --- 短链接分享 / post 内链接（2026-12-13 用户截图：蓝字仍出现） ---
# post md 里的裸 URL 会被客户端展开成蓝色页面标题 + 原生预览，
# 标题与预览重复成一堆蓝字。短说明+链接改走普通 text（裸 URL
# 独占一行，只出原生预览）；中长 post 内的链接改短标签，不裸露。
SHORT_LINK_SHARE_MAX_PROSE = 160
_LINK_OR_URL_RE = re.compile(
    r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)"
    r"|(?<![\w(])(https?://[^\s<>\"'`\]\u2e80-\u9fff\uf900-\ufaff\uff00-\uffef]+)")


def extract_urls(text: str) -> list:
    """提取正文里的 http(s) URL（markdown 链接与裸 URL，代码内不算）。"""
    text = text or ""
    parts = _FENCED_CODE_RE.split(text)
    urls = []
    for i, part in enumerate(parts):
        if i % 2 == 1 and part.startswith("```"):
            continue
        for seg_i, seg in enumerate(_INLINE_CODE_RE.split(part)):
            if seg_i % 2 == 1 and seg.startswith("`"):
                continue
            for m in _LINK_OR_URL_RE.finditer(seg):
                url, _trail = _split_trailing_punctuation(
                    m.group(2) or m.group(3))
                urls.append(url)
    return urls


def is_short_link_share(text: str) -> bool:
    """短说明+链接分享：含 1-3 个 URL、链接外正文 ≤160 字、
    无标题/列表/引用/代码/表格结构。命中应走普通 text 气泡，
    不走 post md / 答案卡（防蓝色标题展开）。"""
    text = (text or "").strip()
    if not text or "```" in text:
        return False
    urls = extract_urls(text)
    if not (1 <= len(urls) <= 3):
        return False
    if re.search(r"(?m)^(#{1,6}\s|[-*+]\s|\d+[.)]\s|>)", text) \
            or _has_table(text):
        return False
    if re.search(r"(?m)^(选项|追问|需要动作|思考记录)：", text):
        return False
    prose = _LINK_OR_URL_RE.sub("", text)
    prose = re.sub(r"[*_`~#>\s]", "", prose)
    return len(prose) <= SHORT_LINK_SHARE_MAX_PROSE


def normalize_text_link_share(text: str) -> str:
    """短链接分享的 text 形态：剥 markdown、长链接标题丢弃
    （原生预览自带标题）、短说明保留、裸 URL 独占一行。"""
    # 长标题 markdown 链接先只留 URL（标题在原生预览里已有，
    # 留着就是截图里那堆蓝字/重复标题）；短标签走 strip 保留。
    def _drop_long_label(m):
        label, url = m.group(1).strip(), m.group(2)
        return url if len(label) > 30 else m.group(0)
    plain = strip_markdown(_MD_LINK_RE.sub(_drop_long_label, text or ""))
    out = []
    for raw in plain.split("\n"):
        line = raw.strip()
        if not line:
            continue
        urls = extract_urls(line)
        if not urls:
            out.append(line)
            continue
        rest = line
        for url in urls:
            rest = rest.replace(url, " ")
        rest = re.sub(r"\s+", " ", rest).strip(" ：:，,。")
        # 长标题是页面标题复述，预览卡已有，丢弃防蓝字/重复
        if rest and len(rest) <= 30:
            out.append(rest)
        out.extend(urls)
    return "\n".join(out)


def normalize_post_links(text: str) -> str:
    """post md 内链接改短标签：裸 URL / 长标题链接统一成
    [打开链接](url)，短标签保留；代码块/行内代码不动。
    避免客户端把裸 URL 展开成蓝色页面标题与预览重复。"""
    if not text or ("http://" not in text and "https://" not in text):
        return text

    def _sub(m):
        label, url = m.group(1), m.group(2) or m.group(3)
        url, trail = _split_trailing_punctuation(url)
        if label and len(label.strip()) <= 12 \
                and not label.strip().startswith("http"):
            return f"[{label.strip()}]({url}){trail}"
        return f"[打开链接]({url}){trail}"

    def _seg(seg):
        return _LINK_OR_URL_RE.sub(_sub, seg)

    parts = _FENCED_CODE_RE.split(text)
    out = []
    for i, part in enumerate(parts):
        if i % 2 == 1 and part.startswith("```"):
            out.append(part)
            continue
        out.append("".join(
            seg if (j % 2 == 1 and seg.startswith("`")) else _seg(seg)
            for j, seg in enumerate(_INLINE_CODE_RE.split(part))))
    return "".join(out)


def _table_cells(line: str) -> list:
    return [c.strip() for c in line.strip().strip("|").split("|")]


def convert_markdown_tables(text: str, mode: str = "native") -> str:
    """表格转换：native 原样；simple 去分隔行（纯文本用）；
    list 转列表排版（卡片用，防移动端表格首列裁切）。

    list 规则：每数据行一条 ``- **首列**：表头2 值；表头3 值``，
    首列为空时用表头1 兜底；代码围栏内不动。"""
    if mode == "simple":
        return "\n".join(
            line for line in (text or "").split("\n")
            if not _TABLE_SEPARATOR_RE.match(line))
    if mode == "native":
        return text
    if mode != "list":
        raise ValueError(
            f"unknown table mode: {mode!r} (native|simple|list)")
    out, lines, i, in_fence = [], (text or "").split("\n"), 0, False
    while i < len(lines):
        line = lines[i]
        if line.strip().startswith("```"):
            in_fence = not in_fence
            out.append(line); i += 1; continue
        if (not in_fence and "|" in line and i + 1 < len(lines)
                and _TABLE_SEPARATOR_RE.match(lines[i + 1])):
            header = _table_cells(line)
            i += 2
            while i < len(lines) and "|" in lines[i] and lines[i].strip():
                cells = _table_cells(lines[i])
                first = cells[0] if cells and cells[0] else (
                    header[0] if header else "")
                rest = []
                for j in range(1, max(len(header), len(cells))):
                    val = cells[j] if j < len(cells) else ""
                    if not val:
                        continue
                    name = header[j] if j < len(header) else ""
                    rest.append(f"{name} {val}" if name else val)
                out.append(f"- **{first}**" +
                           (f"：{'；'.join(rest)}" if rest else ""))
                i += 1
            continue
        out.append(line); i += 1
    return "\n".join(out)


# --- Markdown 标记判定与纯文本剥离（2026-12-13） ---
# 含任一标记的回复走流式卡渲染；回落纯文本气泡时剥离符号，
# 绝不让 **/`/[链接](url) 原样露出。判定须防误伤：乘法
# 3*4*5、文件名 my_file_name、管道符 a|b 都不是 markdown。
_STRUCTURE_RE = re.compile(r"(?m)^(#{1,6}\s|[-*+]\s|\d+[.)]\s|>|```)")
_BOLD_RE = re.compile(r"(\*\*|__)(?=\S)(.+?)(?<=\S)\1", re.S)
_STRIKE_RE = re.compile(r"~~(?=\S)(.+?)(?<=\S)~~", re.S)
_LINK_RE = re.compile(r"\[([^\]\n]+)\]\((https?://[^)\s]+)\)")
_INLINE_CODE_SPAN_RE = re.compile(r"`([^`\n]+)`")
# 斜体 *x*：内容不含 *、首尾非空白，且两侧不紧贴数字
# （3*4*5 是乘法）；_x_：两侧非单词字符（my_file_name 不中）。
_ITALIC_STAR_RE = re.compile(
    r"(?<![A-Za-z0-9*])\*(?=\S)([^*\n]+?)(?<=\S)\*(?![A-Za-z0-9*])")
_ITALIC_UNDER_RE = re.compile(
    r"(?<![\w_])_(?=\S)([^_\n]+?)(?<=\S)_(?![\w_])")


def _has_table(text: str) -> bool:
    lines = text.split("\n")
    return any(_TABLE_SEPARATOR_RE.match(line) for line in lines) or any(
        line.strip().startswith("|") and line.strip().endswith("|")
        and line.count("|") >= 3 for line in lines)


def has_markdown(text: str) -> bool:
    """文本是否含 markdown 标记（结构/粗斜体/行内代码/链接/
    表格/删除线任一）。纯闲聊与正常星号/下划线文本返回 False。"""
    text = text or ""
    if not text.strip():
        return False
    if _STRUCTURE_RE.search(text) or _has_table(text):
        return True
    if _BOLD_RE.search(text) or _STRIKE_RE.search(text):
        return True
    if _LINK_RE.search(text) or _INLINE_CODE_SPAN_RE.search(text):
        return True
    return bool(_ITALIC_STAR_RE.search(text)
                or _ITALIC_UNDER_RE.search(text))


def normalize_card_markdown(text: str) -> str:
    """卡片 markdown 排版规范化（对照 Muse App）：
    标题降一级防过大、标题/列表/引用前后留空行、连续空行收敛、
    任务列表/图片语法降级、未闭合围栏补齐。代码围栏内不动。"""
    text = (text or "").replace("\r\n", "\n").strip()
    if not text:
        return text
    out, in_fence = [], False
    for raw in text.split("\n"):
        line = raw.rstrip()
        if line.strip().startswith("```"):
            if out and out[-1].strip() and not in_fence:
                out.append("")
            out.append(line.strip())
            in_fence = not in_fence
            continue
        if in_fence:
            out.append(raw)
            continue
        line = re.sub(r"!\[([^\]]*)\]\((https?://[^)\s]+)\)",
                      r"[\1](\2)", line)
        line = re.sub(r"^(\s*[-*+]\s+)\[ \]\s+", r"\1☐ ", line)
        line = re.sub(r"^(\s*[-*+]\s+)\[[xX]\]\s+", r"\1☑ ", line)
        m = re.match(r"^(#{1,6})\s+(.*)$", line)
        if m:
            level = 2 if len(m.group(1)) == 1 else len(m.group(1))
            if out and out[-1].strip():
                out.append("")
            out.append("#" * level + " " + m.group(2).strip())
            out.append("")
            continue
        if re.match(r"^\s*([-*_])\1{2,}\s*$", line):
            if out and out[-1].strip():
                out.append("")
            out.append("---")
            out.append("")
            continue
        out.append(line)
    if in_fence:
        out.append("```")
    text = "\n".join(out)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def card_summary(text: str, limit: int = 60) -> str:
    """聊天列表预览：首句纯文本截断，不露 markdown 符号。"""
    # 长标题 markdown 链接先只留 URL（标题在原生预览里已有，
    # 留着就是截图里那堆蓝字/重复标题）；短标签走 strip 保留。
    def _drop_long_label(m):
        label, url = m.group(1).strip(), m.group(2)
        return url if len(label) > 30 else m.group(0)
    plain = strip_markdown(_MD_LINK_RE.sub(_drop_long_label, text or ""))
    plain = re.sub(r"\s+", " ", plain).strip()
    if not plain:
        return "Marley 正在回复…"
    return plain[:limit] + ("…" if len(plain) > limit else "")


def strip_markdown(text: str) -> str:
    """纯文本气泡兜底：剥离 markdown 符号保留内容。

    表格转列表、链接转「文字 url」、粗斜体/删除线/行内代码
    去符号、标题/引用去前缀、围栏去栏保留代码。正常文本里的
    星号（乘法）/下划线（文件名）不动。
    """
    text = convert_markdown_tables(text or "", mode="list")
    # 围栏：去掉 ``` 行，代码内容原样保留。
    text = re.sub(r"(?m)^\s*```[^\n]*\n?", "", text)
    def _link(m):
        label, url = m.group(1), m.group(2)
        if label == url or label.startswith("http"):
            return url
        before = m.string[:m.start()].rsplit("\n", 1)[-1]
        after = m.string[m.end():].split("\n", 1)[0]
        if re.fullmatch(r"\s*(?:[-*+]|\d+[.)])?\s*", before) \
                and not after.strip():
            return f"{label}\n{url}"
        return f"{label} {url}"
    text = _LINK_RE.sub(_link, text)
    # 粗体/删除线可能嵌套，剥到不再变化（上限防死循环）。
    for _ in range(3):
        new = _BOLD_RE.sub(r"\2", _STRIKE_RE.sub(r"\1", text))
        if new == text:
            break
        text = new
    text = _INLINE_CODE_SPAN_RE.sub(r"\1", text)
    text = _ITALIC_STAR_RE.sub(r"\1", text)
    text = _ITALIC_UNDER_RE.sub(r"\1", text)
    text = re.sub(r"(?m)^#{1,6}\s+", "", text)
    text = re.sub(r"(?m)^>\s?", "", text)
    return text


# --- 分块 ---
def _split_hard(text: str, limit: int) -> list:
    """按长度硬切，尽量在换行处断开；保证每块 <= limit。"""
    chunks = []
    while text:
        if len(text) <= limit:
            chunks.append(text)
            break
        cut = text.rfind("\n", 0, limit)
        if cut <= 0:
            cut = limit
        else:
            cut += 1  # 保留换行符在前一块
        chunks.append(text[:cut])
        text = text[cut:]
    return chunks


def chunk_text(text: str, limit: int = DEFAULT_TEXT_CHUNK_LIMIT,
               mode: str = "length") -> list:
    """把回复按长度/换行分块。

    ``length``：硬切，尽量在换行处断开；``newline``：先按空行分段，
    再按行分，最后对超长行硬切。空文本返回 ``[]``；``limit <= 0``
    视为 ``DEFAULT_TEXT_CHUNK_LIMIT``。每块长度都不超过 limit。
    """
    if not text:
        return []
    if not limit or limit <= 0:
        limit = DEFAULT_TEXT_CHUNK_LIMIT
    if mode not in ("length", "newline"):
        raise ValueError(f"unknown chunk mode: {mode!r} (length|newline)")
    if mode == "length" or len(text) <= limit:
        return _split_hard(text, limit)
    # newline 模式：段 -> 行 -> 硬切，拼接时不丢分隔符。
    chunks, current = [], ""

    def _flush():
        nonlocal current
        if current:
            chunks.append(current)
            current = ""

    def _add(piece: str):
        nonlocal current
        if not current:
            current = piece
        elif len(current) + len(piece) <= limit:
            current += piece
        else:
            _flush()
            current = piece

    for para in re.split(r"(?<=\n\n)", text):
        if not para:
            continue
        if len(para) <= limit:
            _add(para)
            continue
        _flush()
        for line in re.split(r"(?<=\n)", para):
            if not line:
                continue
            if len(line) <= limit:
                _add(line)
            else:
                _flush()
                chunks.extend(_split_hard(line, limit))
    _flush()
    return chunks


# --- 目标解析（移植自 targets.ts） ---
CHAT_ID_PREFIX = "oc_"
OPEN_ID_PREFIX = "ou_"
_USER_ID_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


def detect_id_type(id: str):
    """``oc_`` → chat_id；``ou_`` → open_id；其余合法字符 → user_id；非法 → None。"""
    trimmed = (id or "").strip()
    if trimmed.startswith(CHAT_ID_PREFIX):
        return "chat_id"
    if trimmed.startswith(OPEN_ID_PREFIX):
        return "open_id"
    if _USER_ID_RE.match(trimmed):
        return "user_id"
    return None


def normalize_feishu_target(raw: str):
    """去 ``chat:``/``user:``/``open_id:`` 前缀；空串返回 None。"""
    trimmed = (raw or "").strip()
    if not trimmed:
        return None
    lowered = trimmed.lower()
    for prefix in ("chat:", "user:", "open_id:"):
        if lowered.startswith(prefix):
            return trimmed[len(prefix):].strip() or None
    return trimmed


def resolve_receive_id_type(id: str) -> str:
    """目标解析：``oc_`` → chat_id，``ou_`` → open_id，其余 → user_id。"""
    trimmed = (id or "").strip()
    if trimmed.startswith(CHAT_ID_PREFIX):
        return "chat_id"
    if trimmed.startswith(OPEN_ID_PREFIX):
        return "open_id"
    return "user_id"


def parse_target(raw: str):
    """目标解析入口：返回 ``(receive_id_type, receive_id)``；非法返回 ``(None, None)``。"""
    target = normalize_feishu_target(raw)
    if not target:
        return None, None
    return resolve_receive_id_type(target), target


def format_feishu_target(id: str, type: str | None = None) -> str:
    """按 targets.ts 的格式：chat_id 目标写作 ``chat:<id>``，open_id 写作 ``user:<id>``。"""
    trimmed = (id or "").strip()
    if type == "chat_id" or trimmed.startswith(CHAT_ID_PREFIX):
        return f"chat:{trimmed}"
    if type == "open_id" or trimmed.startswith(OPEN_ID_PREFIX):
        return f"user:{trimmed}"
    return trimmed


def looks_like_feishu_id(raw: str) -> bool:
    trimmed = (raw or "").strip()
    if not trimmed:
        return False
    if re.match(r"^(chat|user|open_id):", trimmed, re.IGNORECASE):
        return True
    return trimmed.startswith(CHAT_ID_PREFIX) or trimmed.startswith(OPEN_ID_PREFIX)
