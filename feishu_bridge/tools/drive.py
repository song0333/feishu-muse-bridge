"""飞书云盘（Drive）操作。

用法：
    .venv/bin/python -m feishu_bridge.tools.drive list [--folder-token X]
        列文件夹内容。不给 --folder-token 时列根目录：机器人用
        tenant token、没有自己的“我的空间”，根目录通常为空或
        报错；要列内容需先由用户在飞书建文件夹并分享给机器人，
        再用该文件夹的 folder_token。
    .venv/bin/python -m feishu_bridge.tools.drive info <file_token> [--type T]
        查文件元数据（调 POST /drive/v1/metas/batch_query）。
        不给 --type 时按常见类型逐个试，直到拿到元数据为止。
    .venv/bin/python -m feishu_bridge.tools.drive mkdir <文件夹名> [--folder-token X]
        创建文件夹。无 --folder-token 时因机器人没有个人空间，
        飞书大概率返回 400（见提取报告第 9 节）。
    .venv/bin/python -m feishu_bridge.tools.drive upload <本地文件路径>
        [--folder-token X] [--import-docx]
        上传任意文件到云盘（POST /drive/v1/files/upload_all，
        multipart，parent_type=explorer；单文件 ≤20MB，超限请
        走分片上传，本脚本不支持）。--import-docx 仅用于
        .md/.markdown/.txt 等可导入文件：上传后立即创建导入
        任务（POST /drive/v1/import_tasks），把内容转成一个
        新 docx（import 的 doc_type 参数被忽略、恒为 docx，
        见提取报告第 9 节），并轮询结果。
        注意：上传得到的 file_token 用于导入时 5 分钟内有效，
        本脚本上传后立即导入，不会过期。
    .venv/bin/python -m feishu_bridge.tools.drive move <file_token> --folder-token X [--type T]
        移动文件/文件夹到目标文件夹（--type 不给时先调 info
        自动识别：file / docx / folder / sheet / bitable 等）。
    .venv/bin/python -m feishu_bridge.tools.drive delete <file_token> --confirm [--type T]
        删除文件。没有 --confirm 时拒绝执行并提示（防误删）。

接口核对（lark-oapi SDK + 飞书开放平台文档）：
    list    GET    /drive/v1/files?folder_token=&page_size=
    info    POST   /drive/v1/metas/batch_query
                   {"request_docs":[{"doc_token","doc_type"}],"with_url":true}
    mkdir   POST   /drive/v1/files/create_folder {"name","folder_token"}
    upload  POST   /drive/v1/files/upload_all（multipart）
                   {file_name, parent_type:"explorer", parent_node, size, file}
    import  POST   /drive/v1/import_tasks
                   {"file_extension","file_token","type":"docx",
                    "point":{"mount_type":1,"mount_key":folder_token}}
            GET    /drive/v1/import_tasks/:ticket
                   job_status：0 成功，1/2 处理中，3 失败
    move    POST   /drive/v1/files/:file_token/move {"type","folder_token"}
    delete  DELETE /drive/v1/files/:file_token?type=

凭证只从 .env 读（FEISHU_APP_ID / FEISHU_APP_SECRET），不打印。
失败时打印飞书返回的 code/msg/log_id 并以非零退出；99991672
时把缺的权限名（如 permission_violations 里的 scope）一并打印，
不反复重试。
"""
import argparse
import os
import sys
import time

import requests
from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import (BASE, FeishuError, api_request as _feishu_api_request,
                        fail_error, get_tenant_access_token)
from feishu_bridge.core.path_guard import ensure_sendable
from feishu_bridge.core.share_owner import grant_owner_full_access

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

MAX_UPLOAD_BYTES = 20 * 1024 * 1024  # upload_all 单文件上限 20MB
# info 未给 --type 时的尝试顺序
TYPE_CANDIDATES = ["docx", "folder", "file", "sheet", "bitable",
                   "doc", "slides", "mindnote", "wiki", "shortcut"]
IMPORT_EXTS = {".md", ".markdown", ".txt", ".docx", ".doc", ".xlsx", ".xls",
               ".pptx", ".ppt", ".csv"}


def fail(what: str, data: dict) -> None:
    """打印飞书错误并以非零退出；99991672 时把缺的权限名写出来。"""
    fail_error(FeishuError(msg=(data.get("msg") or ""),
                           code=data.get("code"),
                           log_id=data.get("log_id"), raw=data), what)


def api(token: str, method: str, path: str, params: dict | None = None,
        body: dict | None = None, what: str = "request") -> dict:
    """feishu_api.api_request 的薄封装：失败时按统一格式打印并退出（原 CLI 行为）。"""
    try:
        return _feishu_api_request(method, path, token, what,
                                   params=params, body=body, timeout=60)
    except FeishuError as e:
        fail_error(e, what)


def query_meta(token: str, file_token: str, doc_type: str) -> dict | None:
    """调一次 batch_query_meta；拿到元数据返回它，否则返回 None。"""
    resp = requests.post(
        f"{BASE}/drive/v1/metas/batch_query",
        params={"user_id_type": "open_id"},
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json; charset=utf-8",
        },
        json={"request_docs": [{"doc_token": file_token, "doc_type": doc_type}],
              "with_url": True},
        timeout=60,
    )
    data = resp.json()
    if data.get("code") != 0:
        return None
    payload = data.get("data") or {}
    metas = payload.get("metas") or []
    return metas[0] if metas else None


def get_meta(token: str, file_token: str, doc_type: str = "") -> dict:
    """取文件元数据；未指定类型时按候选类型逐个试。失败则退出。"""
    candidates = [doc_type] if doc_type else TYPE_CANDIDATES
    for cand in candidates:
        meta = query_meta(token, file_token, cand)
        if meta:
            return meta
    print(f"error: 查不到 file_token={file_token} 的元数据"
          + (f"（类型 {doc_type} 不匹配或文件不存在/无权访问）" if doc_type
             else "（试过常见类型均无结果：文件不存在或机器人无权访问）"),
          file=sys.stderr)
    sys.exit(1)


def print_file(f: dict) -> None:
    print(f"token={f.get('token') or f.get('doc_token')}")
    print(f"  name={f.get('name') or f.get('title')}")
    print(f"  type={f.get('type') or f.get('doc_type')}")
    if f.get("parent_token"):
        print(f"  parent_token={f.get('parent_token')}")
    if f.get("url"):
        print(f"  url={f.get('url')}")


def cmd_list(token: str, args) -> None:
    params = {"page_size": 50}
    if args.folder_token:
        params["folder_token"] = args.folder_token
    data = api(token, "GET", "/drive/v1/files", params=params, what="list files")
    files = data.get("files") or []
    where = f"文件夹 {args.folder_token}" if args.folder_token else "根目录"
    if not files:
        print(f"{where}下没有文件（0 个）。")
        if not args.folder_token:
            print("说明：机器人用 tenant token、没有自己的“我的空间”，"
                  "根目录为空是预期现象；要操作文件，需用户先在飞书"
                  "建文件夹并分享给机器人，再用 --folder-token 指定它。")
        return
    print(f"{where}下共 {len(files)} 个文件/文件夹：")
    for f in files:
        print_file(f)


def cmd_info(token: str, args) -> None:
    meta = get_meta(token, args.file_token, args.type)
    print(f"doc_token={meta.get('doc_token')}")
    print(f"  doc_type={meta.get('doc_type')}")
    print(f"  title={meta.get('title')}")
    print(f"  owner_id={meta.get('owner_id')}")
    if meta.get("create_time"):
        print(f"  create_time={meta.get('create_time')}")
    if meta.get("latest_modify_time"):
        print(f"  latest_modify_time={meta.get('latest_modify_time')}")
    if meta.get("url"):
        print(f"  url={meta.get('url')}")


def cmd_mkdir(token: str, args) -> None:
    # folder_token 在接口上是必填字段，空字符串表示根目录；
    # 机器人没有个人空间，根目录建文件夹的结果以飞书返回为准。
    body = {"name": args.name, "folder_token": args.folder_token or ""}
    data = api(token, "POST", "/drive/v1/files/create_folder",
               body=body, what="create folder")
    print(f"folder_token={data.get('token')}")
    print(f"owner_full_access={grant_owner_full_access(token, data.get('token') or '', 'folder')}")
    print(f"  name={args.name}")
    if data.get("url"):
        print(f"  url={data.get('url')}")


def upload_file(token: str, path: str, folder_token: str) -> str:
    """调 upload_all 上传任意文件，返回 file_token。"""
    size = os.path.getsize(path)
    if size > MAX_UPLOAD_BYTES:
        print(f"error: 文件 {size} 字节超过 upload_all 单文件上限"
              f" {MAX_UPLOAD_BYTES} 字节（20MB），请走分片上传。",
              file=sys.stderr)
        sys.exit(1)
    file_name = os.path.basename(path)
    with open(path, "rb") as f:
        resp = requests.post(
            f"{BASE}/drive/v1/files/upload_all",
            headers={"Authorization": f"Bearer {token}"},
            data={
                "file_name": file_name,
                "parent_type": "explorer",
                "parent_node": folder_token or "",
                "size": str(size),
            },
            files={"file": (file_name, f)},
            timeout=300,
        )
    data = resp.json()
    if data.get("code") != 0:
        fail("upload file", data)
    return (data.get("data") or {}).get("file_token", "")


def import_as_docx(token: str, file_token: str, file_name: str,
                   folder_token: str) -> dict:
    """把已上传文件导入为新 docx；轮询直到成功/失败，返回结果。"""
    ext = os.path.splitext(file_name)[1].lstrip(".").lower()
    body = {
        "file_extension": ext,
        "file_token": file_token,
        "type": "docx",
        "point": {"mount_type": 1, "mount_key": folder_token or ""},
    }
    data = api(token, "POST", "/drive/v1/import_tasks",
               body=body, what="create import task")
    ticket = (data.get("ticket") or "")
    print(f"import ticket={ticket}（file_token 仅 5 分钟有效，已立即发起导入）")
    for _ in range(30):  # 最多轮询约 60 秒
        time.sleep(2)
        result = api(token, "GET", f"/drive/v1/import_tasks/{ticket}",
                     what="get import task")
        result = result.get("result") or result
        status = result.get("job_status")
        if status == 0:
            return result
        if status == 3:
            print(f"import failed: job_error_msg={result.get('job_error_msg')}",
                  file=sys.stderr)
            sys.exit(1)
        # 1/2 为处理中，继续等
    print("error: 导入 60 秒未完成（job_status 仍为处理中），"
          f"ticket={ticket}，可稍后用 GET /drive/v1/import_tasks/{ticket} 再查。",
          file=sys.stderr)
    sys.exit(1)


def cmd_upload(token: str, args) -> None:
    if not os.path.isfile(args.path):
        print(f"error: file not found: {args.path}", file=sys.stderr)
        sys.exit(1)
    # A1：外发路径白名单（拒绝 .env、messages.db 等敏感路径与硬链接）。
    try:
        ensure_sendable(args.path)
    except (ValueError, FileNotFoundError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    file_token = upload_file(token, args.path, args.folder_token)
    print(f"uploaded file_token={file_token}")
    print(f"  file={os.path.basename(args.path)}"
          f" folder_token={args.folder_token or '(根目录)'}")
    print("  注意：这里的 file_token 是上传凭证，不是云盘文档 token；"
          "要对它做 info/move/delete，先用 drive.py list 拿到它在"
          "云盘里的 token（本例中 list 显示的 token）。")
    if args.import_docx:
        ext = os.path.splitext(args.path)[1].lower()
        if ext not in IMPORT_EXTS:
            print(f"error: --import-docx 不支持 {ext} 后缀，"
                  f"可导入的后缀如 {sorted(IMPORT_EXTS)}；"
                  "文件本身已上传，file_token 见上。", file=sys.stderr)
            sys.exit(1)
        result = import_as_docx(token, file_token, args.path, args.folder_token)
        print(f"imported doc_token={result.get('token')}")
        print(f"owner_full_access={grant_owner_full_access(token, result.get('token') or '', 'docx')}")
        if result.get("url"):
            print(f"  url={result.get('url')}")
        print("说明：import 是新建 docx 再写内容（doc_type 参数被"
              "忽略、恒为 docx），原上传文件仍以原格式留在云盘。")


def cmd_move(token: str, args) -> None:
    doc_type = args.type
    if not doc_type:
        meta = get_meta(token, args.file_token)
        doc_type = meta.get("doc_type") or "file"
        print(f"自动识别类型：{doc_type}", file=sys.stderr)
    api(token, "POST", f"/drive/v1/files/{args.file_token}/move",
        body={"type": doc_type, "folder_token": args.folder_token},
        what="move file")
    print(f"moved file_token={args.file_token} type={doc_type}"
          f" to folder {args.folder_token}")


def cmd_delete(token: str, args) -> None:
    if not args.confirm:
        print(f"error: 拒绝删除 file_token={args.file_token}："
              "删除不可逆，请确认后加 --confirm 再执行。",
              file=sys.stderr)
        sys.exit(1)
    doc_type = args.type
    if not doc_type:
        meta = get_meta(token, args.file_token)
        doc_type = meta.get("doc_type") or "file"
        print(f"自动识别类型：{doc_type}", file=sys.stderr)
    api(token, "DELETE", f"/drive/v1/files/{args.file_token}",
        params={"type": doc_type}, what="delete file")
    print(f"deleted file_token={args.file_token} type={doc_type}")


def main() -> None:
    parser = argparse.ArgumentParser(description="飞书云盘（Drive）操作")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("list", help="列文件夹内容")
    p.add_argument("--folder-token", default="")
    p = sub.add_parser("info", help="查文件元数据")
    p.add_argument("file_token")
    p.add_argument("--type", default="", help="文件类型，不给则自动识别")
    p = sub.add_parser("mkdir", help="创建文件夹")
    p.add_argument("name")
    p.add_argument("--folder-token", default="")
    p = sub.add_parser("upload", help="上传文件到云盘")
    p.add_argument("path")
    p.add_argument("--folder-token", default="")
    p.add_argument("--import-docx", action="store_true",
                   help="上传后立即导入为新 docx（仅 .md/.txt/.docx/.xlsx 等）")
    p = sub.add_parser("move", help="移动文件/文件夹")
    p.add_argument("file_token")
    p.add_argument("--folder-token", required=True)
    p.add_argument("--type", default="")
    p = sub.add_parser("delete", help="删除文件（需 --confirm）")
    p.add_argument("file_token")
    p.add_argument("--confirm", action="store_true")
    p.add_argument("--type", default="")
    args = parser.parse_args()

    if args.cmd == "upload":
        # A1：先校验路径再取 token——被拒绝时不发任何网络请求。
        #（cmd_upload 里还有一道同样的检查，供直接调用时兜底。）
        if not os.path.isfile(args.path):
            print(f"error: file not found: {args.path}", file=sys.stderr)
            sys.exit(1)
        try:
            ensure_sendable(args.path)
        except (ValueError, FileNotFoundError) as e:
            print(f"error: {e}", file=sys.stderr)
            sys.exit(1)

    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")
    if args.cmd == "list":
        cmd_list(token, args)
    elif args.cmd == "info":
        cmd_info(token, args)
    elif args.cmd == "mkdir":
        cmd_mkdir(token, args)
    elif args.cmd == "upload":
        cmd_upload(token, args)
    elif args.cmd == "move":
        cmd_move(token, args)
    elif args.cmd == "delete":
        cmd_delete(token, args)


if __name__ == "__main__":
    main()
