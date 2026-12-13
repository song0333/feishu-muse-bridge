#!/usr/bin/env python3
"""飞书对话本地镜像导出：messages.db 最近问答 -> markdown+html。

只写 workspace 本地（默认 ~/workspace/feishu-mirror/），不外发。
跳过 card_action 行与 callback_token 等敏感字段；正文原样导出
（本机文件，权限 0600）。构建逻辑在 feishu_bridge/core/mirror.py，
gateway 入队/queue_api 回复后会自动刷新 feishu-mirror-latest.*
（开关 FEISHU_MIRROR_AUTO，默认开，=0 关）；本脚本是手动入口：
默认写带时间戳的快照，--latest 刷新固定名 latest 文件。
用法：.venv/bin/python tools_local/export_mirror.py [--limit 200]
      .venv/bin/python tools_local/export_mirror.py --latest
"""
import argparse
import os
import sys
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
if BRIDGE_DIR not in sys.path:
    sys.path.insert(0, BRIDGE_DIR)

from feishu_bridge.core import mirror  # noqa: E402

DB_PATH = mirror.DEFAULT_DB_PATH
OUT_DIR = mirror.DEFAULT_OUT_DIR

# 兼容旧引用：构建/取数统一走 core.mirror。
fetch_rows = mirror.fetch_rows
build_markdown = mirror.build_markdown
build_html = mirror.build_html


def export(db_path=DB_PATH, out_dir=OUT_DIR, limit=200):
    """带时间戳快照（原子写 0600）。"""
    rows = fetch_rows(db_path, limit)
    os.makedirs(out_dir, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M")
    paths = []
    for name, text in ((f"feishu-mirror-{stamp}.md",
                        build_markdown(rows)),
                       (f"feishu-mirror-{stamp}.html",
                        build_html(rows))):
        path = os.path.join(out_dir, name)
        mirror._atomic_write_0600(path, text)
        paths.append(path)
    return paths


def main(argv=None):
    parser = argparse.ArgumentParser(description="飞书对话镜像导出")
    parser.add_argument("--limit", type=int, default=200)
    parser.add_argument("--db", default=DB_PATH)
    parser.add_argument("--out-dir", default=OUT_DIR)
    parser.add_argument("--latest", action="store_true",
                        help="刷新固定名 feishu-mirror-latest.md/.html"
                             "（同自动刷新）")
    args = parser.parse_args(argv)
    if args.latest:
        paths = mirror.refresh(args.db, args.out_dir, args.limit)
        if not paths:
            return 1
    else:
        paths = export(args.db, args.out_dir, args.limit)
    for path in paths:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
