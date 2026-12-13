"""给机器人建的文件加机主 full_access（lark-cli 建文件后必须跑）。

用法：
    .venv/bin/python -m feishu_bridge.tools.share_owner grant <file_token> --type docx|sheet|bitable|file|folder
    .venv/bin/python -m feishu_bridge.tools.share_owner grant-all
        列机器人云盘全部文件逐个授权并核成员列表。
    .venv/bin/python -m feishu_bridge.tools.share_owner check <file_token> --type T
"""
import argparse
import os
import sys

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__)))), ".env"))

from feishu_bridge.core.feishu_api import api_request, get_tenant_access_token  # noqa: E402
from feishu_bridge.core.share_owner import (  # noqa: E402
    grant_owner_full_access, owner_perm)


def main() -> None:
    p = argparse.ArgumentParser(description="机主 full_access 授权")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("grant")
    g.add_argument("file_token")
    g.add_argument("--type", required=True)
    sub.add_parser("grant-all")
    c = sub.add_parser("check")
    c.add_argument("file_token")
    c.add_argument("--type", required=True)
    args = p.parse_args()
    token = get_tenant_access_token()
    if args.cmd == "grant-all":
        data = api_request("GET", "/drive/v1/files", token, "list files",
                           params={"page_size": 100})
        ok = 0
        for f in data.get("files") or []:
            granted = grant_owner_full_access(token, f["token"], f["type"])
            perm = owner_perm(token, f["token"], f["type"])
            ok += perm == "full_access"
            print(f"{f.get('name')} type={f['type']} grant={granted} owner_perm={perm or 'none'}")
        print(f"full_access {ok}/{len(data.get('files') or [])}")
        return
    if args.cmd == "grant":
        granted = grant_owner_full_access(token, args.file_token, args.type)
        perm = owner_perm(token, args.file_token, args.type)
        print(f"grant={granted} owner_perm={perm or 'none'}")
        sys.exit(0 if perm == "full_access" else 1)
    perm = owner_perm(token, args.file_token, args.type)
    print(f"owner_perm={perm or 'none'}")
    sys.exit(0 if perm == "full_access" else 1)


if __name__ == "__main__":
    main()
