"""飞书多维表格（Bitable）操作。

用法：
    .venv/bin/python -m feishu_bridge.tools.bitable parse <链接>
        解析 /base/ 或 /wiki/ 链接得 app_token / table_id。
        wiki 链接需先调 GET /wiki/v2/spaces/get_node 换成真正的 app_token。
    .venv/bin/python -m feishu_bridge.tools.bitable meta <app_token>
        列出该多维表格下的表清单。
    .venv/bin/python -m feishu_bridge.tools.bitable fields <app_token> <table_id>
        列字段（字段名、类型 id、field_id、是否主键）。
    .venv/bin/python -m feishu_bridge.tools.bitable records <app_token> <table_id>
        [--limit N] [--page-token X]
        列记录（分页；--limit 为单页 page_size，默认 20）。
    .venv/bin/python -m feishu_bridge.tools.bitable get-record <app_token> <table_id> <record_id>
    .venv/bin/python -m feishu_bridge.tools.bitable add-record <app_token> <table_id>
        --fields '{"字段名": 值}'
    .venv/bin/python -m feishu_bridge.tools.bitable update-record <app_token> <table_id> <record_id>
        --fields '{"字段名": 值}'
    .venv/bin/python -m feishu_bridge.tools.bitable delete-record <app_token> <table_id> <record_id>
        --confirm
    .venv/bin/python -m feishu_bridge.tools.bitable batch-delete <app_token> <table_id> <id1,id2>
        --confirm   （一次最多 500 条）
    .venv/bin/python -m feishu_bridge.tools.bitable create-app --name "名称"
        [--chat-id <chat_id>] [--desc "记录数/字段摘要"]
        新建一个多维表格（返回 app_token 与默认表 id）；
        带 --chat-id 时建完直接发原生预览卡（表名+前几行+打开按钮）。
    .venv/bin/python -m feishu_bridge.tools.bitable send-link <app_token>
        --chat-id <chat_id> [--desc "记录数/字段摘要"] [--title 标题]
        把登记册里已有表发原生预览卡到机主 DM（表名+table前几行+打开按钮）。
    .venv/bin/python -m feishu_bridge.tools.bitable create-table <app_token> --name "表名"
        --fields '[{"field_name": "名称", "type": 1}, {"field_name": "数量", "type": 2}]'
        在已有表格应用里新建一张表。
    .venv/bin/python -m feishu_bridge.tools.bitable add-field <app_token> <table_id>
        --name "字段名" --type 1 [--property '{}']
    .venv/bin/python -m feishu_bridge.tools.bitable batch-add <app_token> <table_id>
        --records '[{"名称": "a"}, {"名称": "b"}]'   （一次最多 500 条）
    .venv/bin/python -m feishu_bridge.tools.bitable list-apps
        列出本桥创建并登记的多维表格（本地登记册）。
    .venv/bin/python -m feishu_bridge.tools.bitable cleanup <app_token> --confirm
        源头清理默认脚手架：删全空行、删全空默认字段（单选/日期/附件），
        默认「数据表」在已有命名表且其数据为空或与命名表重复时整表删除。
        create-app / create-table 后自动执行，不靠预览过滤遮丑。

守卫：写操作（建表/加字段/增删改记录）只允许对本地登记册里的 app_token
执行（create-app 自动登记）；机主亲自给的已有表链接先 parse 后用
`register <app_token> [--name 名称] [--url 链接]` 登记再写。读操作不限。
登记册 bitable_registry.json 在桥目录，0600，不外发。

字段值格式（按 clawdbot-feishu 提取报告第 10 节）：
    文本="字符串"、数字=123、单选="选项"、多选=["A","B"]、
    日期时间=毫秒时间戳、人员=[{"id": "ou_xxx"}]、URL={"text": ..., "link": ...}。
字段类型 id：1 文本、2 数字、3 单选、4 多选、5 日期时间、7 复选框、
11 人员、13 电话、15 URL、17 附件、18 单向关联、19 查找引用、20 公式、
21 双向关联、22 位置、23 群组、1001 创建时间、1002 修改时间、1003 创建人、
1004 修改人、1005 自动编号。

接口路径与字段已按 .venv 里 lark-oapi SDK（bitable v1 / wiki v2）核对：
    GET  /bitable/v1/apps/:app_token/tables
    GET  /bitable/v1/apps/:app_token/tables/:table_id/fields
    GET  /bitable/v1/apps/:app_token/tables/:table_id/records
    GET  /bitable/v1/apps/:app_token/tables/:table_id/records/:record_id
    POST /bitable/v1/apps/:app_token/tables/:table_id/records
    PUT  /bitable/v1/apps/:app_token/tables/:table_id/records/:record_id
    DELETE /bitable/v1/apps/:app_token/tables/:table_id/records/:record_id
    POST /bitable/v1/apps/:app_token/tables/:table_id/records/batch_delete
    POST /bitable/v1/apps
    POST /bitable/v1/apps/:app_token/tables
    GET  /wiki/v2/spaces/get_node?token=<node_token>&obj_type=bitable

注意：没有按条件筛选/排序记录、批量新建/批量更新的接口，本脚本不假装有。
可重试错误码（按提取报告）：1254607（数据未就绪）、1255040（超时）、
1254290（限流）、1254291（写冲突），退避 350/900/1800ms，最多重试 3 次。

凭证只从 .env 读（FEISHU_APP_ID / FEISHU_APP_SECRET），不打印。
失败时打印飞书返回的 code/msg/log_id 并以非零退出；99991672 表示缺权限，
脚本会同时提示可能缺的 scope，不反复重试。
"""
import argparse
import json
import time
import os
import re
import sys
from urllib.parse import parse_qs, urlparse

from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import (BASE, FeishuError, api_request as _feishu_api_request,
                        fail_error, get_tenant_access_token)
from feishu_bridge.core.share_owner import grant_owner_full_access

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

# 可重试的飞书错误码（bitable 模块白名单，见提取报告第 22 节）
RETRY_CODES = {1254607, 1255040, 1254290, 1254291}
RETRY_BACKOFF_MS = [350, 900, 1800]

# 各操作可能需要的权限（99991672 时如实提示，不猜测其它 scope）
SCOPE_HINTS = {
    "parse": "wiki:wiki:readonly（仅 wiki 链接解析需要）",
    "meta": "bitable:app:readonly 或 bitable:app",
    "fields": "bitable:app:readonly 或 bitable:app",
    "records": "bitable:app:readonly 或 bitable:app",
    "get-record": "bitable:app:readonly 或 bitable:app",
    "add-record": "bitable:app",
    "update-record": "bitable:app",
    "delete-record": "bitable:app",
    "batch-delete": "bitable:app",
    "create-app": "bitable:app",
    "create-table": "bitable:app",
    "add-field": "bitable:app",
    "batch-add": "bitable:app",
    "cleanup": "bitable:app",
}

BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
REGISTRY_PATH = os.environ.get(
    "FEISHU_BITABLE_REGISTRY",
    os.path.join(BRIDGE_DIR, "bitable_registry.json"))


def load_registry() -> dict:
    try:
        with open(REGISTRY_PATH, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_registry(reg: dict) -> None:
    tmp = REGISTRY_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(reg, f, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, REGISTRY_PATH)


def register_app(app_token: str, name: str = "", url: str = "") -> None:
    if not app_token:
        return
    reg = load_registry()
    entry = reg.get(app_token) or {}
    entry.update({"name": name or entry.get("name", ""),
                  "url": url or entry.get("url", ""),
                  "registered_at": entry.get("registered_at") or int(time.time())})
    reg[app_token] = entry
    save_registry(reg)


def guard_write(app_token: str) -> None:
    """写守卫：只写本桥登记过的表，防误写他人/未知表格。"""
    if app_token not in load_registry():
        print(f"refusing to write unregistered app_token={app_token}："
              "先 create-app（自动登记），或机主给的链接 parse 后 "
              "register 登记再写", file=sys.stderr)
        sys.exit(1)


def api_request(method: str, path: str, token: str, action: str,
                scope_hint: str = "", params=None, body=None) -> dict:
    """feishu_api.api_request 的薄封装：只对 bitable 白名单码按
    350/900/1800ms 退避（最多 3 次），失败时按统一格式打印并退出。"""
    try:
        return _feishu_api_request(method, path, token, action,
                                   scope_hint=scope_hint, params=params,
                                   body=body, retry_codes=RETRY_CODES,
                                   max_retries=len(RETRY_BACKOFF_MS),
                                   backoff_ms=RETRY_BACKOFF_MS)
    except FeishuError as e:
        fail_error(e, action, scope_hint)


def parse_fields_arg(raw: str) -> dict:
    try:
        fields = json.loads(raw)
    except json.JSONDecodeError as e:
        print(f"invalid --fields JSON: {e}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(fields, dict):
        print("invalid --fields: must be a JSON object like '{\"字段名\": 值}'",
              file=sys.stderr)
        sys.exit(1)
    return fields


def cmd_parse(args, token: str) -> None:
    link = args.link.strip()
    parsed = urlparse(link)
    path = parsed.path.rstrip("/")
    query = parse_qs(parsed.query)

    base_m = re.search(r"/base/([A-Za-z0-9]+)", path)
    if base_m:
        app_token = base_m.group(1)
        table_id = query.get("table", [None])[0]
        print(f"app_token={app_token}")
        print(f"table_id={table_id or ''}")
        if not table_id:
            print("note: 链接里没有 table 参数（只有 app_token），"
                  "可用 `meta <app_token>` 列出表清单再选 table_id")
        return

    wiki_m = re.search(r"/wiki/([A-Za-z0-9]+)", path)
    if wiki_m:
        node_token = wiki_m.group(1)
        # wiki.space.getNode：GET /wiki/v2/spaces/get_node
        data = api_request(
            "GET", "/wiki/v2/spaces/get_node", token, "wiki get_node",
            scope_hint=SCOPE_HINTS["parse"],
            params={"token": node_token, "obj_type": "bitable"},
        )
        node = data.get("node") or {}
        print(f"node_token={node_token}")
        print(f"obj_type={node.get('obj_type')}")
        print(f"app_token={node.get('obj_token')}")
        print(f"title={node.get('title')}")
        if node.get("obj_type") != "bitable":
            print("note: 该 wiki 节点不是多维表格（obj_type 不是 bitable），"
                  "换回的 obj_token 不是 app_token", file=sys.stderr)
        else:
            print("note: wiki 链接本身不含 table_id，"
                  "可用 `meta <app_token>` 列出表清单再选 table_id")
        return

    print(f"cannot parse link: {link!r}（仅支持 /base/ 或 /wiki/ 链接）",
          file=sys.stderr)
    sys.exit(1)


def cmd_meta(args, token: str) -> None:
    data = api_request(
        "GET", f"/bitable/v1/apps/{args.app_token}/tables", token,
        "list tables", scope_hint=SCOPE_HINTS["meta"],
        params={"page_size": 100},
    )
    items = data.get("items") or []
    print(f"total={data.get('total')} app_token={args.app_token}")
    for t in items:
        print(f"table_id={t.get('table_id')} name={t.get('name')} "
              f"revision={t.get('revision')}")


def cmd_fields(args, token: str) -> None:
    data = api_request(
        "GET",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/fields",
        token, "list fields", scope_hint=SCOPE_HINTS["fields"],
        params={"page_size": 100},
    )
    items = data.get("items") or []
    print(f"total={data.get('total')} table_id={args.table_id}")
    for f in items:
        print(f"field_id={f.get('field_id')} field_name={f.get('field_name')} "
              f"type={f.get('type')} ui_type={f.get('ui_type')} "
              f"is_primary={f.get('is_primary')}")


def cmd_records(args, token: str) -> None:
    params = {"page_size": args.limit, "user_id_type": "open_id"}
    if args.page_token:
        params["page_token"] = args.page_token
    data = api_request(
        "GET",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records",
        token, "list records", scope_hint=SCOPE_HINTS["records"],
        params=params,
    )
    items = data.get("items") or []
    print(f"total={data.get('total')} returned={len(items)} "
          f"has_more={data.get('has_more')} "
          f"page_token={data.get('page_token') or ''}")
    for r in items:
        print(f"record_id={r.get('record_id')} "
              f"fields={json.dumps(r.get('fields') or {}, ensure_ascii=False)}")


def cmd_get_record(args, token: str) -> None:
    data = api_request(
        "GET",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records/{args.record_id}",
        token, "get record", scope_hint=SCOPE_HINTS["get-record"],
        params={"user_id_type": "open_id"},
    )
    rec = data.get("record") or {}
    print(f"record_id={rec.get('record_id')}")
    print(f"fields={json.dumps(rec.get('fields') or {}, ensure_ascii=False)}")
    print(f"created_time={rec.get('created_time')} "
          f"last_modified_time={rec.get('last_modified_time')}")
    if rec.get("record_url"):
        print(f"record_url={rec['record_url']}")


def cmd_add_record(args, token: str) -> None:
    guard_write(args.app_token)
    fields = parse_fields_arg(args.fields)
    data = api_request(
        "POST",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records",
        token, "create record", scope_hint=SCOPE_HINTS["add-record"],
        params={"user_id_type": "open_id"},
        body={"fields": fields},
    )
    rec = data.get("record") or {}
    print(f"record_id={rec.get('record_id')}")
    print(f"fields={json.dumps(rec.get('fields') or {}, ensure_ascii=False)}")
    if rec.get("record_url"):
        print(f"record_url={rec['record_url']}")


def cmd_update_record(args, token: str) -> None:
    guard_write(args.app_token)
    fields = parse_fields_arg(args.fields)
    data = api_request(
        "PUT",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records/{args.record_id}",
        token, "update record", scope_hint=SCOPE_HINTS["update-record"],
        params={"user_id_type": "open_id"},
        body={"fields": fields},
    )
    rec = data.get("record") or {}
    print(f"record_id={rec.get('record_id')}")
    print(f"fields={json.dumps(rec.get('fields') or {}, ensure_ascii=False)}")


def cmd_delete_record(args, token: str) -> None:
    guard_write(args.app_token)
    if not args.confirm:
        print("refusing to delete record without --confirm", file=sys.stderr)
        sys.exit(1)
    api_request(
        "DELETE",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records/{args.record_id}",
        token, "delete record", scope_hint=SCOPE_HINTS["delete-record"],
    )
    print(f"deleted record_id={args.record_id}")


def cmd_batch_delete(args, token: str) -> None:
    guard_write(args.app_token)
    if not args.confirm:
        print("refusing to batch-delete records without --confirm", file=sys.stderr)
        sys.exit(1)
    ids = [i.strip() for i in args.ids.split(",") if i.strip()]
    if not ids:
        print("no record ids given", file=sys.stderr)
        sys.exit(1)
    if len(ids) > 500:
        print(f"too many record ids: {len(ids)} (max 500)", file=sys.stderr)
        sys.exit(1)
    api_request(
        "POST",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records/batch_delete",
        token, "batch delete records", scope_hint=SCOPE_HINTS["batch-delete"],
        body={"records": ids},
    )
    print(f"deleted {len(ids)} record(s): {','.join(ids)}")


def _cell_text(value, field_type=None) -> str:
    """bitable 字段值转预览文本（文本段/多选/人员/链接/日期等）。

    field_type=5 日期是毫秒时间戳，格式化为 YYYY-MM-DD，
    不把 13 位数字塞进预览；type=15 超链接只显示标题文本。
    """
    if value is None:
        return ""
    if isinstance(value, bool):
        return "✓" if value else ""
    if field_type == 5 and isinstance(value, (int, float)):
        from datetime import datetime, timezone, timedelta
        tz = timezone(timedelta(hours=8))
        return datetime.fromtimestamp(
            value / 1000, tz).strftime("%Y-%m-%d")
    if isinstance(value, (int, float)):
        return str(int(value)) if float(value).is_integer() \
            else str(value)
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        if value.get("text"):
            return str(value["text"])
        if value.get("name"):
            return str(value["name"])
        if value.get("link"):
            return "打开链接"
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        parts = [_cell_text(v) for v in value]
        return "、".join(p for p in parts if p)
    return str(value)


# 新建多维表格自带的脚手架表名/字段名：常含空行与空字段，
# 预览直取首表前 3 列会全是 --（2026-12-13 用户截图）。
_DEFAULT_TABLE_NAMES = {"数据表", "Table", "table"}
_DEFAULT_FIELD_NAMES = {"文本", "单选", "日期", "附件"}


def _pick_preview_table(tables, table_id=""):
    """选预览的数据表：指定优先；否则避开默认脚手架表
    （有命名表时取第一张命名表），只有默认表才用它。"""
    if table_id:
        hit = next((t for t in tables
                    if t.get("table_id") == table_id), None)
        if hit:
            return hit
    named = [t for t in tables
             if (t.get("name") or "") not in _DEFAULT_TABLE_NAMES]
    return (named or tables)[0] if tables else None


def _select_preview_columns(fields, rows):
    """按非空率选关键列（移动端 ≤3 列）。

    rows=[{字段名: 文本}] 样本。规则：全空字段跳过（默认
    空字段全 -- 的根源）；主键列必选且排第一；其余按
    非空率降序、同率偏好短值与日期/数字/单选、链接/附件
    垫底；长文本列占宽，选中列平均长度大时只展示 2 列。
    返回 (columns, total_cols)。
    """
    stats = []
    for idx, f in enumerate(fields):
        name = f.get("field_name") or ""
        if not name:
            continue
        vals = [r.get(name, "") for r in rows]
        filled = [v for v in vals if str(v).strip()]
        if rows and not filled:
            continue  # 全空字段不进预览
        avg_len = (sum(len(str(v)) for v in filled) / len(filled)
                   if filled else 0)
        ftype = f.get("type")
        type_rank = {5: 0, 2: 0, 3: 1, 4: 1, 1: 2}.get(ftype, 3)
        if name in _DEFAULT_FIELD_NAMES and not f.get("is_primary"):
            type_rank += 2
        stats.append({
            "name": name, "idx": idx,
            "primary": bool(f.get("is_primary")),
            "fill": len(filled) / len(rows) if rows else 0,
            "avg_len": avg_len, "type_rank": type_rank})
    if not stats:
        return [], len(fields)
    primary = [s for s in stats if s["primary"]][:1]
    rest = sorted((s for s in stats if not s["primary"]),
                  key=lambda s: (-s["fill"], s["type_rank"],
                                 s["idx"]))
    picked = primary + rest[:2]
    # 长文本占宽：非主键列平均超 24 字时收成 2 列保移动端可读
    if len(picked) == 3 and any(s["avg_len"] > 24
                                for s in picked[1:]):
        picked = picked[:2]
    # 保持字段原序（主键除外排首），读起来与原表一致
    head, tail = picked[:1], sorted(picked[1:],
                                    key=lambda s: s["idx"])
    cols = [{"name": s["name"], "display_name": s["name"]}
            for s in head + tail]
    return cols, len([f for f in fields if f.get("field_name")])


def _fetch_preview(app_token: str, token: str,
                   table_id: str = "") -> dict:
    """拉主表样本（≤100 行）选关键列+非空行，供预览卡。"""
    tables = api_request(
        "GET", f"/bitable/v1/apps/{app_token}/tables", token,
        "list tables", scope_hint=SCOPE_HINTS["meta"],
        params={"page_size": 100}).get("items") or []
    if not tables:
        return {"columns": [], "rows": [], "total": 0,
                "table_name": "", "total_cols": 0}
    table = _pick_preview_table(tables, table_id)
    tid = table.get("table_id")
    fields = api_request(
        "GET",
        f"/bitable/v1/apps/{app_token}/tables/{tid}/fields",
        token, "list fields", scope_hint=SCOPE_HINTS["fields"],
        params={"page_size": 100}).get("items") or []
    type_by_name = {f.get("field_name"): f.get("type")
                    for f in fields}
    data = api_request(
        "GET",
        f"/bitable/v1/apps/{app_token}/tables/{tid}/records",
        token, "list records", scope_hint=SCOPE_HINTS["records"],
        params={"page_size": 100, "user_id_type": "open_id"})
    rows = [{k: _cell_text(v, type_by_name.get(k))
             for k, v in (r.get("fields") or {}).items()}
            for r in data.get("items") or []]
    columns, total_cols = _select_preview_columns(fields, rows)
    names = [c["name"] for c in columns]
    shown = [r for r in rows
             if any(str(r.get(n, "")).strip() for n in names)][:5]
    return {"columns": columns, "rows": shown,
            "total": data.get("total"),
            "table_name": table.get("name") or "",
            "total_cols": total_cols}


def _list_all_records(app_token: str, table_id: str, token: str):
    recs, page_token = [], None
    while True:
        params = {"page_size": 500, "user_id_type": "open_id"}
        if page_token:
            params["page_token"] = page_token
        data = api_request(
            "GET",
            f"/bitable/v1/apps/{app_token}/tables/{table_id}/records",
            token, "list records", scope_hint=SCOPE_HINTS["records"],
            params=params)
        recs += data.get("items") or []
        if not data.get("has_more"):
            return recs
        page_token = data.get("page_token")


def _filled_values(record) -> set:
    """一条记录的非空单元格文本集合（判空/判重复用）。"""
    vals = set()
    for v in (record.get("fields") or {}).values():
        text = _cell_text(v).strip()
        if text:
            vals.add(text)
    return vals


def _is_empty_record(record) -> bool:
    return not _filled_values(record)


def cleanup_scaffold(app_token: str, token: str) -> dict:
    """源头清理新建多维表格的默认脚手架（2026-12-13 用户定版：
    不靠预览过滤，空行/空表/空字段直接移除再写数据）。

    规则（删除前逐项确认空/重复，只动登记册内表由调用方守卫）：
    - 默认名表（数据表/Table）：已有命名表时，若其记录全空，
      或每条非空记录的单元格值都是某条命名表记录的子集
      （数据已复制到命名主表），整表删除；
    - 保留的表：删全空行；删全空的默认字段（单选/日期/附件，
      非主键）。有数据的字段/行一律不动。
    返回 {deleted_tables, deleted_rows, deleted_fields} 计数。
    """
    summary = {"deleted_tables": 0, "deleted_rows": 0,
               "deleted_fields": 0}
    tables = api_request(
        "GET", f"/bitable/v1/apps/{app_token}/tables", token,
        "list tables", scope_hint=SCOPE_HINTS["meta"],
        params={"page_size": 100}).get("items") or []
    if not tables:
        return summary
    named = [t for t in tables
             if (t.get("name") or "") not in _DEFAULT_TABLE_NAMES]
    named_value_sets = []
    records_by_table = {}
    for t in tables:
        recs = _list_all_records(app_token, t["table_id"], token)
        records_by_table[t["table_id"]] = recs
        if t in named:
            named_value_sets += [_filled_values(r) for r in recs
                                 if _filled_values(r)]
    for t in tables:
        tid = t["table_id"]
        recs = records_by_table[tid]
        nonempty = [r for r in recs if not _is_empty_record(r)]
        if (t.get("name") or "") in _DEFAULT_TABLE_NAMES and named:
            duplicated = all(
                any(_filled_values(r) <= vs
                    for vs in named_value_sets)
                for r in nonempty)
            if not nonempty or duplicated:
                api_request(
                    "DELETE",
                    f"/bitable/v1/apps/{app_token}/tables/{tid}",
                    token, "delete default table",
                    scope_hint=SCOPE_HINTS["cleanup"])
                summary["deleted_tables"] += 1
                continue
        empty_ids = [r["record_id"] for r in recs
                     if _is_empty_record(r) and r.get("record_id")]
        for i in range(0, len(empty_ids), 500):
            api_request(
                "POST",
                f"/bitable/v1/apps/{app_token}/tables/{tid}"
                "/records/batch_delete",
                token, "delete empty records",
                scope_hint=SCOPE_HINTS["cleanup"],
                body={"records": empty_ids[i:i + 500]})
            summary["deleted_rows"] += len(empty_ids[i:i + 500])
        fields = api_request(
            "GET",
            f"/bitable/v1/apps/{app_token}/tables/{tid}/fields",
            token, "list fields", scope_hint=SCOPE_HINTS["fields"],
            params={"page_size": 100}).get("items") or []
        for f in fields:
            name = f.get("field_name") or ""
            if (f.get("is_primary")
                    or name not in _DEFAULT_FIELD_NAMES):
                continue
            filled = sum(
                1 for r in nonempty
                if _cell_text((r.get("fields") or {}).get(name)).strip())
            if filled == 0 and f.get("field_id"):
                api_request(
                    "DELETE",
                    f"/bitable/v1/apps/{app_token}/tables/{tid}"
                    f"/fields/{f['field_id']}",
                    token, "delete empty default field",
                    scope_hint=SCOPE_HINTS["cleanup"])
                summary["deleted_fields"] += 1
    return summary


def cmd_cleanup(args, token: str) -> None:
    guard_write(args.app_token)
    if not args.confirm:
        print("refusing to cleanup without --confirm", file=sys.stderr)
        sys.exit(1)
    s = cleanup_scaffold(args.app_token, token)
    print(f"cleanup deleted_tables={s['deleted_tables']} "
          f"deleted_rows={s['deleted_rows']} "
          f"deleted_fields={s['deleted_fields']}")


def _send_table_card(chat_id: str, url: str, name: str,
                     desc: str = "", reply_to: str = "",
                     preview: dict = None) -> str:
    """发原生预览卡：表名+table 前几行+打开按钮，不裸链接。"""
    import json as _json

    from feishu_bridge.core.card_kit import \
        build_bitable_preview_card
    from feishu_bridge.core.feishu_api import reply_message
    from feishu_bridge.core.guard import ensure_outbound_target
    preview = preview or {}
    tname = preview.get("table_name") or ""
    if tname and tname not in (name or "") and tname not in desc:
        desc = f"数据表「{tname}」" + (f" · {desc}" if desc else "")
    card = build_bitable_preview_card(
        name or "飞书多维表格",
        preview.get("columns") or [], preview.get("rows") or [],
        url, total=preview.get("total"), desc=desc,
        total_cols=preview.get("total_cols"))
    content = _json.dumps(card, ensure_ascii=False)
    rtype, rid = ensure_outbound_target(chat_id)
    token = get_tenant_access_token()
    if reply_to:
        try:
            return reply_message(token, reply_to, "interactive",
                                 content)
        except Exception:  # noqa: BLE001（回落普通发送）
            pass
    data = _feishu_api_request(
        "POST", f"/im/v1/messages?receive_id_type={rtype}", token,
        "send bitable preview card",
        body={"receive_id": rid, "msg_type": "interactive",
              "content": content})
    return data["message_id"]


def cmd_send_link(args, token: str) -> None:
    entry = load_registry().get(args.app_token) or {}
    url = entry.get("url") or ""
    if not url:
        print("登记册里没有这个表的链接，先 create-app 或 register --url",
              file=sys.stderr)
        sys.exit(1)
    preview = None
    if not getattr(args, "no_preview", False):
        try:
            preview = _fetch_preview(
                args.app_token, token,
                getattr(args, "table_id", "") or "")
        except (SystemExit, Exception) as e:  # noqa: BLE001（预览失败仍发卡）
            print(f"warning: 预览数据拉取失败，只发标题卡：{e}",
                  file=sys.stderr)
    mid = _send_table_card(
        args.chat_id, url,
        getattr(args, "title", "") or entry.get("name") or "",
        desc=getattr(args, "desc", "") or "",
        reply_to=getattr(args, "reply_to", "") or "",
        preview=preview)
    print(f"mode=bitable-preview message_id={mid}")


def cmd_create_app(args, token: str) -> None:
    data = api_request(
        "POST", "/bitable/v1/apps", token, "create app",
        scope_hint=SCOPE_HINTS["create-app"],
        body={"name": args.name, "time_zone": "Asia/Shanghai"},
    )
    app = data.get("app") or {}
    register_app(app.get("app_token") or "", app.get("name") or args.name,
                 app.get("url") or "")
    # 机主 full_access：机器人建的表默认机主无编辑权限，必须授权
    if app.get("app_token"):
        print(f"owner_full_access={grant_owner_full_access(token, app['app_token'], 'bitable')}")
    # 源头清理默认脚手架（10 空行+单选/日期/附件空字段），再写数据；
    # 此时只有默认表，保留它作干净空表，create-table 后整表移除。
    if app.get("app_token"):
        try:
            s = cleanup_scaffold(app["app_token"], token)
            print(f"cleanup deleted_tables={s['deleted_tables']} "
                  f"deleted_rows={s['deleted_rows']} "
                  f"deleted_fields={s['deleted_fields']}")
        except (SystemExit, Exception) as e:  # noqa: BLE001（清理失败不回滚建表）
            print(f"warning: 默认脚手架清理失败：{e}", file=sys.stderr)
    print(f"app_token={app.get('app_token')}")
    print(f"name={app.get('name')}")
    print(f"default_table_id={app.get('default_table_id')}")
    if app.get("url"):
        print(f"url={app['url']}")
    chat_id = getattr(args, "chat_id", "") or ""
    if chat_id and app.get("url"):
        try:
            mid = _send_table_card(
                chat_id, app["url"],
                app.get("name") or args.name,
                desc=getattr(args, "desc", "") or
                "新建多维表格 · 点击打开查看")
            print(f"mode=bitable-preview message_id={mid}")
        except Exception as e:  # noqa: BLE001（表已建好，发卡失败不回滚）
            print(f"warning: 表已创建但预览卡发送失败：{e}",
                  file=sys.stderr)


def cmd_create_table(args, token: str) -> None:
    guard_write(args.app_token)
    try:
        fields = json.loads(args.fields) if args.fields else []
    except json.JSONDecodeError as e:
        print(f"invalid --fields JSON: {e}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(fields, list) or not all(
            isinstance(f, dict) and "field_name" in f and "type" in f
            for f in fields):
        print("invalid --fields: must be a JSON list like "
              "'[{\"field_name\": \"名称\", \"type\": 1}]'", file=sys.stderr)
        sys.exit(1)
    data = api_request(
        "POST", f"/bitable/v1/apps/{args.app_token}/tables", token,
        "create table", scope_hint=SCOPE_HINTS["create-table"],
        body={"table": {"name": args.name, "fields": fields}},
    )
    # 创建表接口的返回体 data 里直接是 table_id（无 "table" 包装、也无 name）：
    # {"table_id": ..., "default_view_id": ..., "field_id_list": [...]}
    print(f"table_id={data.get('table_id')}")
    print(f"name={args.name}")
    # 已有命名表：默认「数据表」若为空/数据已重复，整表移除；
    # 有独有数据时只清空行空字段，不误删。
    try:
        s = cleanup_scaffold(args.app_token, token)
        if any(s.values()):
            print(f"cleanup deleted_tables={s['deleted_tables']} "
                  f"deleted_rows={s['deleted_rows']} "
                  f"deleted_fields={s['deleted_fields']}")
    except (SystemExit, Exception) as e:  # noqa: BLE001
        print(f"warning: 默认脚手架清理失败：{e}", file=sys.stderr)


def cmd_add_field(args, token: str) -> None:
    guard_write(args.app_token)
    body = {"field_name": args.name, "type": args.type}
    if args.property:
        try:
            body["property"] = json.loads(args.property)
        except json.JSONDecodeError as e:
            print(f"invalid --property JSON: {e}", file=sys.stderr)
            sys.exit(1)
    data = api_request(
        "POST",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/fields",
        token, "create field", scope_hint=SCOPE_HINTS["add-field"],
        body=body,
    )
    field = data.get("field") or {}
    print(f"field_id={field.get('field_id')} field_name={args.name} type={args.type}")


def cmd_batch_add(args, token: str) -> None:
    guard_write(args.app_token)
    try:
        rows = json.loads(args.records)
    except json.JSONDecodeError as e:
        print(f"invalid --records JSON: {e}", file=sys.stderr)
        sys.exit(1)
    if not isinstance(rows, list) or not rows or not all(
            isinstance(r, dict) for r in rows):
        print("invalid --records: must be a non-empty JSON list of objects",
              file=sys.stderr)
        sys.exit(1)
    if len(rows) > 500:
        print(f"too many records: {len(rows)} (max 500)", file=sys.stderr)
        sys.exit(1)
    data = api_request(
        "POST",
        f"/bitable/v1/apps/{args.app_token}/tables/{args.table_id}/records/batch_create",
        token, "batch create records", scope_hint=SCOPE_HINTS["batch-add"],
        params={"user_id_type": "open_id"},
        body={"records": [{"fields": r} for r in rows]},
    )
    recs = data.get("records") or []
    print(f"created={len(recs)}")
    for r in recs:
        print(f"record_id={r.get('record_id')}")


def cmd_register(args, token: str) -> None:
    register_app(args.app_token, args.name, args.url)
    print(f"registered app_token={args.app_token} name={args.name}")


def cmd_list_apps(args, token: str) -> None:
    reg = load_registry()
    print(f"total={len(reg)}")
    for tok, entry in sorted(reg.items()):
        print(f"app_token={tok} name={entry.get('name','')} url={entry.get('url','')}")


def main() -> None:
    parser = argparse.ArgumentParser(description="飞书多维表格操作")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("parse", help="解析 /base/ 或 /wiki/ 链接")
    p.add_argument("link")
    p.set_defaults(func=cmd_parse)

    p = sub.add_parser("meta", help="列出表清单")
    p.add_argument("app_token")
    p.set_defaults(func=cmd_meta)

    p = sub.add_parser("fields", help="列字段")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.set_defaults(func=cmd_fields)

    p = sub.add_parser("records", help="列记录（分页）")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--page-token", default="")
    p.set_defaults(func=cmd_records)

    p = sub.add_parser("get-record", help="查单条记录")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("record_id")
    p.set_defaults(func=cmd_get_record)

    p = sub.add_parser("add-record", help="创建记录")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("--fields", required=True, help="JSON 对象，如 '{\"名称\": \"a\"}'")
    p.set_defaults(func=cmd_add_record)

    p = sub.add_parser("update-record", help="更新记录")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("record_id")
    p.add_argument("--fields", required=True, help="JSON 对象，如 '{\"数量\": 2}'")
    p.set_defaults(func=cmd_update_record)

    p = sub.add_parser("delete-record", help="删除单条记录（需 --confirm）")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("record_id")
    p.add_argument("--confirm", action="store_true")
    p.set_defaults(func=cmd_delete_record)

    p = sub.add_parser("batch-delete", help="批量删除记录（≤500，需 --confirm）")
    p.add_argument("app_token")
    p.add_argument("table_id")
    p.add_argument("ids", help="逗号分隔的 record_id 列表")
    p.add_argument("--confirm", action="store_true")
    p.set_defaults(func=cmd_batch_delete)

    p = sub.add_parser("create-app", help="新建多维表格")
    p.add_argument("--name", required=True)
    p.add_argument("--chat-id", default="",
                   help="建完把原生预览卡发到这个 chat")
    p.add_argument("--desc", default="",
                   help="预览卡说明（记录数/字段摘要）")
    p.set_defaults(func=cmd_create_app)

    p = sub.add_parser("send-link", help="发已有表的原生预览卡到机主 DM")
    p.add_argument("app_token")
    p.add_argument("--chat-id", required=True)
    p.add_argument("--title", default="", help="默认用登记的表名")
    p.add_argument("--desc", default="",
                   help="预览卡说明（记录数/字段摘要）")
    p.add_argument("--reply-to", default="")
    p.add_argument("--table-id", default="",
                   help="预览哪张数据表（默认第一张）")
    p.add_argument("--no-preview", action="store_true",
                   help="只发标题+按钮，不拉数据预览")
    p.set_defaults(func=cmd_send_link)

    p = sub.add_parser("create-table", help="在应用里新建一张表（测试用）")
    p.add_argument("app_token")
    p.add_argument("--name", required=True)
    p.add_argument("--fields", default="",
                   help="JSON 列表，如 '[{\"field_name\": \"名称\", \"type\": 1}]'")
    p.set_defaults(func=cmd_create_table)

    p = sub.add_parser("add-field", help="新建字段")
    p.add_argument("app_token"); p.add_argument("table_id")
    p.add_argument("--name", required=True)
    p.add_argument("--type", type=int, required=True, help="1文本 2数字 3单选 4多选 5日期 7复选框 15URL")
    p.add_argument("--property", default="")
    p.set_defaults(func=cmd_add_field)

    p = sub.add_parser("batch-add", help="批量创建记录（≤500）")
    p.add_argument("app_token"); p.add_argument("table_id")
    p.add_argument("--records", required=True, help="JSON 列表，每项是字段对象")
    p.set_defaults(func=cmd_batch_add)

    p = sub.add_parser("register", help="登记机主给的已有表格（写守卫）")
    p.add_argument("app_token")
    p.add_argument("--name", default=""); p.add_argument("--url", default="")
    p.set_defaults(func=cmd_register)

    p = sub.add_parser("list-apps", help="列出本地登记的多维表格")
    p.set_defaults(func=cmd_list_apps)

    p = sub.add_parser("cleanup", help="清理默认空行/空表/空字段（需 --confirm）")
    p.add_argument("app_token")
    p.add_argument("--confirm", action="store_true")
    p.set_defaults(func=cmd_cleanup)

    args = parser.parse_args()
    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")
    args.func(args, token)


if __name__ == "__main__":
    main()
