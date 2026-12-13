"""在飞书创建云文档（docx）并写入内容。v2：走官方 convert 接口转 Markdown。

用法：
    .venv/bin/python -m feishu_bridge.tools.create_doc --title "标题"
        [--content-file 文本文件 | --content "多行文本"]
        [--share-to <open_id>] [--no-share]

流程（已按飞书开放平台文档与 lark-oapi SDK 核对）：
    1. POST /docx/v1/documents 创建文档（只传 title）。
    2. POST /docx/v1/documents/blocks/convert
       {"content_type": "markdown", "content": ...}
       拿到扁平块数组 + first_level_block_ids，按顶层顺序重排，
       剥离只读字段（block_id / parent_id / comment_ids），children 的
       id 列表换成嵌套结构。
    3. POST /docx/v1/documents/{doc_id}/blocks/{doc_id}/children
       分批写入，每批最多 50 个顶层块，每批间隔 0.4 秒。
    4. POST /drive/v1/permissions/{doc_id}/members?type=docx
       {"member_type": "openid", "member_id": ..., "perm": "full_access"}
       把文档以编辑权限分享给发送者（默认本桥用户）；分享失败只告警，
       不影响文档本身。

请求统一走 feishu_api.api_request（返回 data 字段，失败抛
FeishuError；#10 迁移，原自带 get_tenant_access_token / api_call
已删）。api_request 的默认重试码表含 429、1254290、1254291、
1255040、1254607，最多重试 4 次，指数退避。

降级与重试（按 clawdbot-feishu 提取报告）：
    - convert 失败时回退到手拼块（# / ## / - / 段落四种）；
    - convert 成功但返回 0 个块时直接报错；
    - 整批写入失败则逐个重试；
    - #4 幂等：每批带确定性 client_token（uuid5 doc_id:batch:<批号>），
      逐个回退时每块用自己的 token（uuid5 doc_id:block:<全局序号>），
      绝不复用批 token；回退前先 GET children 读回顶层块，
      按内容指纹做多重集合比对、只补缺失块（见 write_blocks），
      已写入则跳过回退防重复；传输层超时/断连抛 FeishuError
      进回退，不再直接崩溃；写完仍有失败块时 main 非零退出并列出
      失败块序号，不再“写了 48/50 也当成功分享”。
    - 内容里的 Markdown 表格飞书无法新建（convert 会跳过），
      检测到表格先告警，不静默丢掉；若 convert 结果里出现
      表格块（block_type 31）也丢弃并告警。

凭证只从 .env 读（FEISHU_APP_ID / FEISHU_APP_SECRET），不打印。
失败时打印飞书返回的 code/msg 并以非零退出。
"""
import argparse
import json
import os
import sys
import time
import uuid
from collections import Counter

from feishu_bridge.core.feishu_api import (FeishuError, api_request, fail_error,  # noqa: E402
                        format_error, get_tenant_access_token)
from dotenv import load_dotenv  # noqa: E402

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

BATCH_SIZE = 50
BATCH_SLEEP = 0.4
DEFAULT_SHARE_TO = os.environ.get("FEISHU_OWNER_OPEN_ID", "").strip()  # 未设置时不自动分享

# 手拼块降级用（v1 的逻辑，convert 失败时回退）
BLOCK_TYPES = {
    "text": (2, "text"),
    "heading1": (3, "heading1"),
    "heading2": (4, "heading2"),
    "bullet": (12, "bullet"),
}
# convert 结果里要剥离的只读字段
READONLY_FIELDS = {"block_id", "parent_id", "comment_ids"}


def _batch_client_token(doc_id: str, batch_index: int) -> str:
    """#4：每批的确定性幂等 token；同一批重试用同一 URL/token，
    服务端去重。"""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:batch:{batch_index}"))


def _block_client_token(doc_id: str, global_index: int) -> str:
    """#4：逐个回退时每块自己的幂等 token（global_index 为 1 起的
    全局序号）。绝不能复用批 token——请求体不同，复用等于没去重，
    反而可能把单块请求误判成已执行的整批。"""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"{doc_id}:block:{global_index}"))


def get_top_level_blocks(token: str, doc_id: str) -> list:
    """#4：GET 文档根块的 children，完整分页返回顶层块的实际 items。

    只返回顶层块（嵌套 children 不展开、不计入）；返回 data.items
    （兼容 children 键）。读不到时抛 FeishuError，调用方据此决定
    不盲目回退（宁可把该批记为失败，也不要在未知状态下重写出重复块）。"""
    items: list = []
    page_token = ""
    while True:
        params = {"page_size": 50}
        if page_token:
            params["page_token"] = page_token
        data = api_request(
            "GET", f"/docx/v1/documents/{doc_id}/blocks/{doc_id}/children",
            token, "list document blocks", params=params, timeout=60)
        items.extend(data.get("items") or data.get("children") or [])
        if not data.get("has_more"):
            break
        page_token = data.get("page_token") or ""
        if not page_token:
            break
    return items


def get_top_level_block_count(token: str, doc_id: str) -> int:
    """#4：复用 get_top_level_blocks，只数顶层块数。"""
    return len(get_top_level_blocks(token, doc_id))


# 指纹用的易变/只读字段：服务端返回的块带 block_id 等，发过去的块
# 没有，归一化时两侧都要去掉，否则同一块指纹对不上。
_VOLATILE_BLOCK_FIELDS = {"block_id", "parent_id", "comment_ids"}


def _extract_text_runs(obj) -> list:
    """递归取块结构里全部 text_run 的 content，按出现顺序返回。

    覆盖发过去的块与服务端返回的块两种形态（嵌套 children、多个
    elements 都按顺序走）；只认 text_run.content，不认其他字符串，
    避免把图片 token 之类误当文本。"""
    texts: list = []
    if isinstance(obj, dict):
        for key, value in obj.items():
            if key == "text_run" and isinstance(value, dict):
                content = value.get("content")
                if isinstance(content, str):
                    texts.append(content)
            else:
                texts.extend(_extract_text_runs(value))
    elif isinstance(obj, list):
        for item in obj:
            texts.extend(_extract_text_runs(item))
    return texts


def _normalize_text(text: str) -> str:
    """空白归一化：全部空白折成单个空格并去首尾。两侧（发出的块与
    服务端返回的块）用同一函数归一化，服务端多出的样式/换行不影响
    比对。"""
    return " ".join(text.split())


def _strip_volatile(obj):
    """递归去掉易变字段后的深拷贝（用于非文本块的稳定 JSON）。"""
    if isinstance(obj, dict):
        return {k: _strip_volatile(v) for k, v in obj.items()
                if k not in _VOLATILE_BLOCK_FIELDS}
    if isinstance(obj, list):
        return [_strip_volatile(v) for v in obj]
    return obj


def _prune_empty(obj):
    """去掉空 dict / 空 list / 空串 / None（不携带区分信息，如
    分隔线的 "divider": {}），再判断是否还有可区分内容。"""
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            pruned = _prune_empty(v)
            if pruned in ({}, [], "", None):
                continue
            out[k] = pruned
        return out
    if isinstance(obj, list):
        return [_prune_empty(v) for v in obj
                if _prune_empty(v) not in ({}, [], "", None)]
    return obj


def _block_fingerprint(block: dict):
    """#4：块的内容指纹，返回 (block_type, kind, value)，不可指纹时
    返回 None。

    - 有文本：(block_type, "text", 归一化文本)。文本相同的块指纹
      相同，比对按多重集合计数，不用区分是哪一个。
    - 无文本：(block_type, "stable", 非文本部分的稳定 JSON)，其中
      text 键（空文本）与易变字段已去掉，键按字典序排。
    - 无文本且除 block_type 外无任何可区分内容时（如纯分隔线
      {"block_type": 22, "divider": {}}，空的 divider 键不算内容）：
      返回 None，标记为“不可指纹”。
    注意：服务端若给非文本块补了发过去时没有的额外字段，稳定 JSON
    会对不上、该块会被当作缺失而重写（可能重复）；文本块不受此影响。
    """
    block_type = block.get("block_type")
    text = _normalize_text("".join(_extract_text_runs(block)))
    if text:
        return (block_type, "text", text)
    stripped = _strip_volatile(block)
    stripped.pop("text", None)
    if isinstance(stripped.get("children"), list) and not stripped["children"]:
        stripped.pop("children", None)
    stripped = _prune_empty(stripped)
    if set(stripped.keys()) <= {"block_type"}:
        return None
    return (block_type, "stable",
            json.dumps(stripped, sort_keys=True, ensure_ascii=False,
                       separators=(",", ":")))


def parse_lines(content: str) -> list:
    """v1 手拼块（降级用）：`# ` 一级标题、`## ` 二级标题、`- ` 列表、其余正文。"""
    blocks = []
    for raw in content.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("## "):
            kind, text = "heading2", line[3:].strip()
        elif line.startswith("# "):
            kind, text = "heading1", line[2:].strip()
        elif line.startswith("- "):
            kind, text = "bullet", line[2:].strip()
        else:
            kind, text = "text", line
        if not text:
            continue
        block_type, key = BLOCK_TYPES[kind]
        blocks.append({"block_type": block_type, key: {"elements": [{"text_run": {"content": text}}]}})
    return blocks


def has_markdown_table(content: str) -> bool:
    """检测 Markdown 表格行（| 列 | 列 |），飞书 convert 无法新建表格。"""
    for line in content.splitlines():
        s = line.strip()
        if s.startswith("|") and s.endswith("|") and s.count("|") >= 3:
            return True
    return False


def _clean_block(raw: dict, by_id: dict) -> dict | None:
    """把 convert 返回的扁平块转成 children-create 可用的嵌套块。

    剥离只读字段；children 的 id 列表递归换成嵌套块；表格块（31）
    无法新建，直接丢弃返回 None。
    """
    if raw.get("block_type") == 31:
        return None
    block = {k: v for k, v in raw.items() if k not in READONLY_FIELDS and k != "children"}
    children = []
    for child_id in raw.get("children") or []:
        child_raw = by_id.get(child_id)
        if not child_raw:
            continue
        child = _clean_block(child_raw, by_id)
        if child is not None:
            children.append(child)
    if children:
        block["children"] = children
    return block


def convert_markdown(token: str, content: str) -> list:
    """调官方 convert 接口把 Markdown 转成顶层块列表（嵌套结构）。"""
    data = api_request(
        "POST", "/docx/v1/documents/blocks/convert", token,
        "convert markdown",
        body={"content_type": "markdown", "content": content}, timeout=60)
    raw_blocks = data.get("blocks") or []
    first_ids = data.get("first_level_block_ids") or []
    by_id = {b.get("block_id"): b for b in raw_blocks if b.get("block_id")}
    top = []
    dropped_tables = 0
    for bid in first_ids:
        raw = by_id.get(bid)
        if not raw:
            continue
        if raw.get("block_type") == 31:
            dropped_tables += 1
            continue
        block = _clean_block(raw, by_id)
        if block is not None:
            top.append(block)
    if dropped_tables:
        print(f"警告：convert 结果含 {dropped_tables} 个表格块，飞书无法新建表格，已丢弃。", file=sys.stderr)
    return top


def write_blocks(token: str, doc_id: str, blocks: list) -> tuple:
    """分批写入顶层块；整批失败时先读回指纹比对、只补缺失块。

    返回 (written, failed_list)：written 为成功块数，failed_list 为
    失败块的全局序号（1 起）列表。#4 规则：
    - 每批 POST 带确定性 client_token（uuid5 doc_id:batch:<批号>），
      经 api_request 的 params 传入；
    - 整批失败后先 GET children 读回顶层块：若数量已包含本批
      （>= 该批开始前的期望数 + 本批块数），说明服务端已写入、只是
      响应丢了（如 1255040），跳过回退、不写重复块；
    - 否则取本批应追加的那一段尾部（从 expected_before 开始），按
      _block_fingerprint 做多重集合比对：每个指纹缺几块就只补几块
      （文本相同的块按数量补，不用管是哪一个），补写仍用每块自己
      的 token（uuid5 doc_id:block:<全局序号>）；
    - 不可指纹块（指纹为 None，如纯分隔线）：部分写入时无法确认
      是否已写入，一律重写并打明确警告（可能重复，需人工检查），
      不静默；服务端 0 写入时正常重写，不另警告；
    - 读回本身失败、或无法定位本批起始位置（初始读回失败）时不
      盲目重写：整批记为失败（进 failed_list），宁可缺内容、非零
      退出，也不造重复块。
    written 只计本批应有的块：已匹配的指纹块 + 补写成功的块；
    不可指纹块的重写若造成重复，服务端实际块数会比 written 多，
    下一批的 expected_before 按服务端实际块数（server_pos）定位，
    不受 written 影响。
    """
    written = 0
    failed: list = []
    path = f"/docx/v1/documents/{doc_id}/blocks/{doc_id}/children"
    # 该批开始前的服务端顶层块数（新文档一般为 0）；读不到则为 None，
    # 后续回退判断一律按“无法确认”处理。server_pos 跟踪服务端实际
    # 块数（与 written 的“应有块数”分开，见上）。
    try:
        server_pos = get_top_level_block_count(token, doc_id)
    except FeishuError as exc:
        print(f"[warn] 读回初始块数失败，后续回退无法确认是否已写入："
              f"{format_error('list document blocks', exc)}",
              file=sys.stderr)
        server_pos = None
    for batch_index, i in enumerate(range(0, len(blocks), BATCH_SIZE)):
        batch = blocks[i:i + BATCH_SIZE]
        what = f"create blocks batch {batch_index + 1}"
        try:
            api_request("POST", path, token, what,
                        params={"client_token": _batch_client_token(doc_id, batch_index)},
                        body={"children": batch}, timeout=60)
            written += len(batch)
            if server_pos is not None:
                server_pos += len(batch)
            else:
                # 初始读回失败过：成功写完后尝试重新同步服务端块数，
                # 失败则继续保持未知（只影响后续回退的定位）。
                try:
                    server_pos = get_top_level_block_count(token, doc_id)
                except FeishuError:
                    server_pos = None
            print(f"wrote {len(batch)} blocks (batch {batch_index + 1})")
        except FeishuError as exc:
            print(f"[fallback] {format_error(what, exc)}，先读回确认本批是否已写入",
                  file=sys.stderr)
            # 回退前读回整段顶层块（完整分页）。
            try:
                server_items = get_top_level_blocks(token, doc_id)
                current = len(server_items)
            except FeishuError as exc2:
                print(f"[warn] 读回块数失败，本批 {len(batch)} 个块记为失败，"
                      f"不盲目重写：{format_error('list document blocks', exc2)}",
                      file=sys.stderr)
                failed.extend(i + j + 1 for j in range(len(batch)))
                server_pos = None
                time.sleep(BATCH_SLEEP)
                continue
            expected_before = server_pos
            if expected_before is None:
                print(f"[warn] 无法定位本批起始位置，本批 {len(batch)} 个块"
                      f"记为失败，不盲目重写", file=sys.stderr)
                failed.extend(i + j + 1 for j in range(len(batch)))
                time.sleep(BATCH_SLEEP)
                continue
            if current >= expected_before + len(batch):
                written += len(batch)
                server_pos = current
                print(f"[fallback] 读回确认 batch {batch_index + 1} 已写入 "
                      f"（服务端 {current} 块），跳过逐个重试", file=sys.stderr)
                time.sleep(BATCH_SLEEP)
                continue
            if current < expected_before:
                print(f"[warn] 服务端块数回退（{current} < 期望 {expected_before}），"
                      f"本批 {len(batch)} 个块记为失败，不盲目重写",
                      file=sys.stderr)
                failed.extend(i + j + 1 for j in range(len(batch)))
                server_pos = current
                time.sleep(BATCH_SLEEP)
                continue
            tail = server_items[expected_before:]
            batch_fps = [_block_fingerprint(b) for b in batch]
            if not tail:
                # 服务端 0 写入：全部缺失，逐个重写，无需指纹比对。
                print(f"[fallback] 读回确认 batch {batch_index + 1} 未写入 "
                      f"（服务端 {current} 块），逐个重试本批 {len(batch)} 个块",
                      file=sys.stderr)
                missing = list(range(len(batch)))
                matched = 0
                unfingerprintable = [j for j, fp in enumerate(batch_fps)
                                     if fp is None]
            else:
                # 部分写入：多重集合比对，只补缺失的指纹。
                server_counter = Counter()
                for server_block in tail:
                    fp = _block_fingerprint(server_block)
                    if fp is not None:
                        server_counter[fp] += 1
                missing = []
                matched = 0
                unfingerprintable = []
                for j, fp in enumerate(batch_fps):
                    if fp is None:
                        unfingerprintable.append(j)
                    elif server_counter.get(fp, 0) > 0:
                        server_counter[fp] -= 1
                        matched += 1
                    else:
                        missing.append(j)
                if unfingerprintable:
                    # 部分写入且涉及不可指纹块：无法确认它们是否已写入，
                    # 全部重写，并明确警告可能重复、需人工检查。
                    print(f"[warn] batch {batch_index + 1} 部分写入且含 "
                          f"{len(unfingerprintable)} 个不可指纹块"
                          f"（块序号：{[i + j + 1 for j in unfingerprintable]}），"
                          f"无法确认是否已写入，将重写这些块，"
                          f"可能产生重复块，请人工检查文档",
                          file=sys.stderr)
                    missing = sorted(set(missing) | set(unfingerprintable))
                print(f"[fallback] 读回指纹比对 batch {batch_index + 1}："
                      f"服务端本批已写 {len(tail)}/{len(batch)} 块，"
                      f"只补缺失的 {len(missing)} 块"
                      f"（块序号：{[i + j + 1 for j in missing]}）",
                      file=sys.stderr)
            rewritten_ok = 0
            for j in missing:
                block = batch[j]
                block_what = f"create block {i + j + 1}"
                try:
                    api_request(
                        "POST", path, token, block_what,
                        params={"client_token": _block_client_token(doc_id, i + j + 1)},
                        body={"children": [block]}, timeout=60)
                    rewritten_ok += 1
                except FeishuError as exc2:
                    print(f"[warn] block {i + j + 1} 写入失败，已跳过："
                          f"{format_error(block_what, exc2)}", file=sys.stderr)
                    failed.append(i + j + 1)
            written += matched + rewritten_ok
            server_pos = current + rewritten_ok
        time.sleep(BATCH_SLEEP)
    return written, failed


def share_document(token: str, doc_id: str, share_to: str) -> None:
    """把文档以 full_access 分享给指定 open_id；失败只告警，不影响主流程。"""
    try:
        api_request(
            "POST", f"/drive/v1/permissions/{doc_id}/members", token,
            "share document", params={"type": "docx"},
            body={"member_type": "openid", "member_id": share_to, "perm": "full_access"},
            timeout=60)
        print("shared to owner (full_access)")
    except FeishuError as exc:
        print(f"[warn] 自动分享失败，文档本身已创建："
              f"{format_error('share document', exc)}", file=sys.stderr)
        print("[warn] 分享是权限问题：上面错误信息里已列出可开通的任一权限"
              "（例如 drive:drive 或 docs:permission.member:create），"
              "请在飞书后台开通其中一个并发布版本后重试。", file=sys.stderr)


def main() -> None:
    parser = argparse.ArgumentParser(description="在飞书创建云文档并写入内容（v2：convert 接口）")
    parser.add_argument("--title", required=True)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--content-file", default="")
    group.add_argument("--content", default="")
    parser.add_argument("--share-to", default=DEFAULT_SHARE_TO,
                        help="建完后以编辑权限分享给该 open_id（默认本桥用户）")
    parser.add_argument("--no-share", action="store_true", help="建完后不自动分享")
    args = parser.parse_args()

    content = ""
    if args.content_file:
        with open(args.content_file, encoding="utf-8") as f:
            content = f.read()
    elif args.content:
        content = args.content

    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")

    if content and has_markdown_table(content):
        print("警告：内容含 Markdown 表格，飞书无法新建表格，"
              "表格部分将被跳过（不会静默丢掉其他内容）。", file=sys.stderr)

    try:
        data = api_request("POST", "/docx/v1/documents", token,
                           "create document", body={"title": args.title},
                           timeout=60)
    except FeishuError as e:
        fail_error(e, "create document")
    doc_id = data["document"]["document_id"]
    print(f"document_id={doc_id}")
    print(f"url=https://feishu.cn/docx/{doc_id}")

    if not content.strip():
        if not args.no_share:
            share_document(token, doc_id, args.share_to)
        return

    blocks = None
    try:
        blocks = convert_markdown(token, content)
    except FeishuError as exc:
        print(f"[warn] convert 接口失败，回退到手拼块："
              f"{format_error('convert markdown', exc)}", file=sys.stderr)
    if blocks is None:
        blocks = parse_lines(content)
        print(f"[fallback] 手拼块 {len(blocks)} 个", file=sys.stderr)
    if not blocks:
        print("error: 内容转换后得到 0 个块，无法写入", file=sys.stderr)
        sys.exit(1)

    written, failed = write_blocks(token, doc_id, blocks)
    print(f"total blocks written: {written}/{len(blocks)}")
    if failed:
        # #4：有失败块即非零退出并列出失败块序号，不再“写了 48/50
        # 也当成功分享”。
        print(f"error: {len(failed)} 个块写入失败，块序号：{failed}",
              file=sys.stderr)
        sys.exit(1)
    if written == 0:
        print("error: 最终插入 0 个块", file=sys.stderr)
        sys.exit(1)

    if not args.no_share:
        share_document(token, doc_id, args.share_to)


if __name__ == "__main__":
    main()
