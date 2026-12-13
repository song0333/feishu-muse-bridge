"""发飞书卡片消息（auto 模式）。

用法：
    .venv/bin/python -m feishu_bridge.send.send_card <chat_id> --title "标题"
        [--content-file 文件 | --content "多行文本"]
        [--mode auto|text|card]
        [--mention <open_id>[:<名字>] ...] [--mention-all]

auto 规则：短文本（约 500 字以内，且无标题/列表/代码围栏）走
普通文本消息（msg_type "text"）；长回复，或含标题/列表/代码
围栏，走 interactive 卡片。--mode text/card 可强制指定。

发送前统一处理（提取报告第 15、23 节）：
- Markdown 链接规范化（feishu_util.normalize_markdown_links）；
- 文本模式按 4000 字 fallback 分块（newline 模式），@ 只挂首块；
- 卡片模式的 @（卡片格式 ``<at id=...>``）只挂首个 markdown 元素；
- 目标解析：``oc_`` → chat_id、``ou_`` → open_id、前缀归一化
  （``chat:``/``user:``/``open_id:``），``<chat_id>`` 位置可填任一形式。

卡片用飞书卡片 JSON schema 2.0：config.wide_screen_mode、
无 header 标题栏（标题降为正文首行粗体）、body.elements
里的 markdown 元素，
内容按段落分块（每块不超约 3000 字），链接用 Markdown 写法。
以 msg_type "interactive" 发到 /open-apis/im/v1/messages。
打印所用模式与返回的 message_id。

凭证只从 .env 读（FEISHU_APP_ID / FEISHU_APP_SECRET），不打印。
失败时打印统一格式的飞书错误（code/msg/log_id）并以非零退出；若报
99991672，把缺的权限名如实记下来，不反复重试。
"""
import argparse
import json
import os
import re
import sys
import uuid

from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import (FeishuError, api_request, fail_error,
                                           reply_message,
                        get_tenant_access_token)
from feishu_bridge.core.feishu_util import (DEFAULT_TEXT_CHUNK_LIMIT, chunk_text,
                         convert_markdown_tables, make_uuid,
                         normalize_markdown_links, parse_target)
from feishu_bridge.core.guard import (MAX_ACTION_CARD_JSON_BYTES,
                                    ensure_mentions_allowed,
                                    ensure_outbound_target,
                                    read_guarded_text_file)
from feishu_bridge.tools.mention import (MentionTarget, attach_mentions_first_chunk_only,
                     format_mention_all_for_card,
                     format_mention_all_for_text)

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

TEXT_LIMIT = 500          # auto 模式下走文本消息的字数上限
CARD_CHUNK = 3000         # 单个卡片 markdown 元素的内容上限（字）

HEADING_RE = re.compile(r"(?m)^#{1,6}\s+\S")
LIST_RE = re.compile(r"(?m)^(\s*[-*+]\s+\S|\s*\d+[.)]\s+\S)")


def parse_mention_args(values) -> list:
    """解析 --mention 参数：``open_id`` 或 ``open_id:名字``。"""
    targets = []
    for v in values or []:
        if ":" in v:
            open_id, name = v.split(":", 1)
        else:
            open_id, name = v, ""
        open_id = open_id.strip()
        if not open_id:
            continue
        targets.append(MentionTarget(open_id=open_id, name=name.strip()))
    return targets


def needs_card(content: str) -> bool:
    """auto 规则：长文本，或含标题/列表/代码围栏，走卡片。"""
    if len(content) > TEXT_LIMIT:
        return True
    if "```" in content:
        return True
    if HEADING_RE.search(content) or LIST_RE.search(content):
        return True
    return False


def build_card(title: str, content: str, targets=None) -> dict:
    """把内容按段落分块，拼成 schema 2.0 的卡片 JSON；@ 只挂首个元素。"""
    content = convert_markdown_tables(content or "", mode="list")
    elements = []
    current = ""
    for para in content.split("\n\n"):
        para = para.strip("\n")
        if not para.strip():
            continue
        piece = para if not current else current + "\n\n" + para
        if len(piece) > CARD_CHUNK:
            if current:
                elements.append({"tag": "markdown", "content": current})
            # 单段本身超长时按行切
            current = ""
            for line in para.splitlines():
                if len(current) + len(line) + 1 > CARD_CHUNK and current:
                    elements.append({"tag": "markdown", "content": current})
                    current = line
                else:
                    current = f"{current}\n{line}" if current else line
        else:
            current = piece
    if current:
        elements.append({"tag": "markdown", "content": current})
    if not elements:
        elements = [{"tag": "markdown", "content": "(空内容)"}]
    if targets:
        first = attach_mentions_first_chunk_only(
            [e["content"] for e in elements], targets, card=True)
        for e, c in zip(elements, first):
            e["content"] = c
    if (title or "").strip():
        elements.insert(0, {"tag": "markdown",
                            "content": f"**{title.strip()}**"})
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "body": {"elements": elements},
    }


def build_action_card(summary: str, due=None, remind_minutes_before=None,
                      assignee=None, followers=None, action_id=None,
                      trigger_message_id=None, assignee_name=None) -> dict:
    """确认建任务卡片（P5，D-F5-04/D-F5-06）：schema 2.0，按钮在
    body.elements；behaviors callback 的 value 只放小数据（动作名 +
    业务 id），绝不放全文；两个按钮共享同一个 action_id（同一
    action_key），去重表保证确认后再点取消不会重复执行。
    action_id 默认 uuid4 hex；assignee_name 只用于卡片显示，不进 value。
    """
    action_id = action_id or uuid.uuid4().hex
    value = {
        "kind": "confirm_create_task",
        "action_id": action_id,
        "trigger_message_id": trigger_message_id or "",
        "summary": summary,
        "due": due or "",
        "remind_minutes_before": remind_minutes_before if remind_minutes_before is not None else "",
        "assignee": assignee or "",
        "followers": list(followers or []),
    }
    cancel_value = {
        "kind": "cancel",
        "action_id": action_id,
        "decision": "cancel",
    }
    value["decision"] = "confirm"
    due_text = due or "未指定"
    if remind_minutes_before:
        remind_text = f"提前 {remind_minutes_before} 分钟"
    else:
        remind_text = "不提醒"
    executor_text = assignee_name or (assignee or "未指定")
    elements = [
        {"tag": "markdown", "content": "**确认创建任务？**"},
        {"tag": "markdown",
         "content": f"**任务**：{summary}\n**执行人**：{executor_text}\n"
                    f"**截止**：{due_text}\n**提醒**：{remind_text}"},
        {"tag": "button",
         "text": {"tag": "plain_text", "content": "确认创建"},
         "type": "primary",
         "behaviors": [{"type": "callback", "value": value}]},
        {"tag": "button",
         "text": {"tag": "plain_text", "content": "取消"},
         "type": "default",
         "behaviors": [{"type": "callback", "value": cancel_value}]},
        {"tag": "markdown", "content": "点了没反应请再点一次"},
    ]
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "body": {"elements": elements},
    }


def build_choice_card(title: str, question: str, options,
                      action_id=None) -> dict:
    """选择卡（2026-12-13 标蓝形态）：未选全 default，点选后
    fast_path PATCH 同卡被选 primary 蓝、其余禁用。构造统一
    走 core.card_kit，value 带 options 供终态重建。"""
    from feishu_bridge.core.card_kit import (
        build_choice_card as _build)
    return _build(question, options, action_id=action_id,
                  title=title if title and title not in (question or "")
                  else "")

def send_message(token: str, receive_id: str, receive_id_type: str,
                 msg_type: str, content: dict, uuid: str | None = None,
                 reply_to: str = "") -> str:
    """发一条消息（文本/卡片），返回 message_id。

    ``uuid`` 为可选幂等键（A2）：传了就放进请求体，飞书 1 小时内对
    同一 ``uuid`` 只成功一次；不传则不带，不改变默认行为。
    """
    # 出站引用：有 reply_to 先走 reply 接口，失败回落普通发送。
    if reply_to:
        try:
            return reply_message(
                token, reply_to, msg_type,
                json.dumps(content, ensure_ascii=False), uuid=uuid)
        except Exception:  # noqa: BLE001（回落普通发送）
            pass
    body = {"receive_id": receive_id, "msg_type": msg_type,
            "content": json.dumps(content, ensure_ascii=False)}
    if uuid:
        body["uuid"] = uuid
    try:
        data = api_request(
            "POST", f"/im/v1/messages?receive_id_type={receive_id_type}",
            token, "send message",
            body=body,
        )
    except FeishuError as e:
        fail_error(e, "send message")
    return data["message_id"]


def _cache_sent(message_id, card_or_text):
    """发出的卡片/文本落本地缓存，引用时还原正文。失败静默。"""
    try:
        from feishu_bridge.core.gateway import (cache_sent_message,
                                                extract_card_text)
        text = (card_or_text if isinstance(card_or_text, str)
                else extract_card_text(card_or_text))
        cache_sent_message(message_id, text)
    except Exception:  # noqa: BLE001
        pass


def main() -> None:
    parser = argparse.ArgumentParser(description="发飞书卡片消息（auto 模式）")
    parser.add_argument("chat_id", help="会话 id（oc_/ou_/chat: 等形式均可）")
    parser.add_argument("--title", default="",
                        help="卡片标题（文本模式下不用；确认卡模式固定标题，不用填）")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--content-file", default="")
    group.add_argument("--content", default="")
    group.add_argument("--action-card-json", default="",
                       help="确认建任务卡片：JSON 文件（summary/due/"
                            "remind_minutes_before/assignee/followers/"
                            "trigger_message_id/assignee_name），P5")
    parser.add_argument("--form", default="",
                        help="表单卡：reminder（建提醒）")
    parser.add_argument("--chart-json", default="",
                        help="chart 卡 JSON 文件 {title,type,points,intro}")
    parser.add_argument("--table-json", default="",
                        help="原生 table 卡 JSON {title,columns,rows}（≤3列）")
    parser.add_argument("--images", default="",
                        help="多图卡：本地图片路径逗号分隔（2-9 张）")
    parser.add_argument("--options", default="",
                        help="可点击选择卡片：选项用 | 分隔（2-6 个），"
                             "配合 --title 与 --content（问题）")
    parser.add_argument("--mode", choices=["auto", "text", "card"], default="auto",
                        help="auto：短文本走文本消息，长/结构化内容走卡片（默认）")
    parser.add_argument("--mention", action="append", default=[],
                        help="要 @ 的人：open_id 或 open_id:名字，可重复")
    parser.add_argument("--mention-all", action="store_true",
                        help="@所有人（只在群聊有效）")
    parser.add_argument("--reply-to", default="",
                        help="引用回复的原 message_id（失败回落普通发送）")
    parser.add_argument("--uuid", default="",
                        help="可选幂等键（A2）：同一 uuid 1 小时内只成功一次；"
                             "不传则不带。文本多块时按块派生。")
    args = parser.parse_args()

    # Marley P0-2/P1-2：文件入参过 path_guard+大小上限，目标与
    # mention 过白名单，全部在取 token/发送之前拦截。
    try:
        ensure_mentions_allowed(
            [t.open_id for t in parse_mention_args(args.mention)],
            mention_all=args.mention_all)
        receive_id_type, receive_id = ensure_outbound_target(args.chat_id)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    content = ""
    try:
        if args.content_file:
            content = read_guarded_text_file(args.content_file)
        elif args.content:
            content = args.content
        elif args.action_card_json:
            params = json.loads(read_guarded_text_file(
                args.action_card_json,
                max_bytes=MAX_ACTION_CARD_JSON_BYTES))
    except (ValueError, FileNotFoundError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    if args.action_card_json:
        if not (params.get("summary") or "").strip():
            print("error: 确认卡缺少 summary", file=sys.stderr)
            sys.exit(1)
        try:
            token = get_tenant_access_token()
        except FeishuError as e:
            fail_error(e, "get tenant_access_token")
        card = build_action_card(
            summary=params["summary"], due=params.get("due"),
            remind_minutes_before=params.get("remind_minutes_before"),
            assignee=params.get("assignee"),
            followers=params.get("followers"),
            action_id=params.get("action_id"),
            trigger_message_id=params.get("trigger_message_id"),
            assignee_name=params.get("assignee_name"))
        message_id = send_message(token, receive_id, receive_id_type,
                                  "interactive", card,
                                  uuid=(args.uuid or None),
                                  reply_to=args.reply_to)
        _cache_sent(message_id, card)
        print(f"mode=action-card message_id={message_id}")
        return
    if args.form or args.chart_json or args.table_json or args.images:
        from feishu_bridge.core import card_kit
        try:
            if args.form:
                if args.form != "reminder":
                    raise ValueError("只支持 --form reminder")
                card = card_kit.build_reminder_form_card(
                    title=args.title or "建提醒",
                    default_title=content.strip())
                mode = "form-card"
            elif args.chart_json:
                spec = json.loads(read_guarded_text_file(
                    args.chart_json,
                    max_bytes=MAX_ACTION_CARD_JSON_BYTES))
                charts = spec.get("charts") or [spec]
                elements = [card_kit.build_chart_element(
                    c.get("title", ""), c.get("points") or [],
                    c.get("type", "line"),
                    c.get("series_name", "值")) for c in charts]
                card = card_kit.build_chart_card(
                    spec.get("title", ""), elements,
                    intro=spec.get("intro", ""))
                mode = "chart-card"
            elif args.table_json:
                spec = json.loads(read_guarded_text_file(
                    args.table_json,
                    max_bytes=MAX_ACTION_CARD_JSON_BYTES))
                card = card_kit.build_table_card(
                    spec.get("title", ""), spec.get("columns") or [],
                    spec.get("rows") or [])
                mode = "table-card"
            else:
                from feishu_bridge.core.guard import ensure_sendable
                paths = [x.strip() for x in args.images.split(",")
                         if x.strip()]
                paths = [ensure_sendable(x) for x in paths]
                token = get_tenant_access_token()
                keys = []
                for path in paths[:9]:
                    with open(path, "rb") as fh:
                        data = api_request(
                            "POST", "/im/v1/images", token,
                            "upload card image",
                            files={"image_type": (None, "message"),
                                   "image": (os.path.basename(path),
                                             fh.read())})
                    keys.append(data["image_key"])
                card = card_kit.build_images_card(
                    keys, caption=content.strip())
                mode = "images-card"
                message_id = send_message(
                    token, receive_id, receive_id_type,
                    "interactive", card, uuid=(args.uuid or None),
                    reply_to=args.reply_to)
                _cache_sent(message_id, card)
                print(f"mode={mode} message_id={message_id}")
                return
        except (ValueError, FileNotFoundError, KeyError) as e:
            print(f"error: {e}", file=sys.stderr)
            sys.exit(1)
        try:
            token = get_tenant_access_token()
        except FeishuError as e:
            fail_error(e, "get tenant_access_token")
        message_id = send_message(token, receive_id, receive_id_type,
                                  "interactive", card,
                                  uuid=(args.uuid or None),
                                  reply_to=args.reply_to)
        _cache_sent(message_id, card)
        print(f"mode={mode} message_id={message_id}")
        return
    if args.options:
        if not args.title or not content.strip():
            print("error: 选择卡片需要 --title 和 --content（问题）",
                  file=sys.stderr)
            sys.exit(1)
        try:
            card = build_choice_card(args.title, content.strip(),
                                     args.options.split("|"))
        except ValueError as e:
            print(f"error: {e}", file=sys.stderr)
            sys.exit(1)
        try:
            token = get_tenant_access_token()
        except FeishuError as e:
            fail_error(e, "get tenant_access_token")
        message_id = send_message(token, receive_id, receive_id_type,
                                  "interactive", card,
                                  uuid=(args.uuid or None),
                                  reply_to=args.reply_to)
        _cache_sent(message_id, card)
        print(f"mode=choice-card message_id={message_id}")
        return
    if not content.strip():
        print("error: 内容为空，请用 --content 或 --content-file 提供内容", file=sys.stderr)
        sys.exit(1)
    if not args.title:
        print("error: 缺少 --title（确认卡模式除外）", file=sys.stderr)
        sys.exit(1)

    targets = parse_mention_args(args.mention)

    # 链接规范化（发送前统一过一遍；代码块/行内代码不动）
    content = normalize_markdown_links(content)

    if args.mode == "text":
        use_card = False
    elif args.mode == "card":
        use_card = True
    else:
        use_card = needs_card(content)

    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")

    if use_card:
        if args.mention_all:
            content = format_mention_all_for_card() + " " + content
        message_id = send_message(token, receive_id, receive_id_type,
                                  "interactive",
                                  build_card(args.title, content, targets),
                                  uuid=(args.uuid or None),
                                  reply_to=args.reply_to)
        _cache_sent(message_id, content)
        print(f"mode=card message_id={message_id}")
    else:
        if args.mention_all:
            content = format_mention_all_for_text() + " " + content
        chunks = attach_mentions_first_chunk_only(
            chunk_text(content, limit=DEFAULT_TEXT_CHUNK_LIMIT, mode="newline"),
            targets, card=False)
        # 多块文本：同一 --uuid 不能复用于各块（会互相去重），按块派生。
        ids = [send_message(token, receive_id, receive_id_type, "text",
                            {"text": c},
                            uuid=(make_uuid(args.uuid, i, c)
                                  if args.uuid else None),
                            reply_to=args.reply_to if i == 0 else "")
               for i, c in enumerate(chunks)]
        print(f"mode=text chunks={len(ids)} message_id={','.join(ids)}")


if __name__ == "__main__":
    main()
