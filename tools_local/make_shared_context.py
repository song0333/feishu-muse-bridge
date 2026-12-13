#!/usr/bin/env python3
"""生成冷启动上下文快照 shared-context.md（手动入口）。

实现已移入 feishu_bridge.core.shared_context，gateway 入队/
启动/每小时自动 ensure_fresh；本脚本保留手动强制刷新。
用法：.venv/bin/python tools_local/make_shared_context.py
      [--date YYYY-MM-DD] [--out 路径]
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))

from feishu_bridge.core.shared_context import (  # noqa: E402,F401
    BRIDGE_DIR, HOME, KEYWORDS, MAX_CHARS, MAX_LINES, OUT_PATH,
    SECRET_RE, ensure_fresh)
from feishu_bridge.core import shared_context as _sc


def build(date_str=None, now=None, home=None):
    return _sc.build(date_str, now=now, home=home or HOME)


def main(argv=None):
    parser = argparse.ArgumentParser(description="生成 shared-context 快照")
    parser.add_argument("--date", default=None)
    parser.add_argument("--out", default=OUT_PATH)
    args = parser.parse_args(argv)
    # 测试可 patch 本模块 HOME 后 build 指定日期；build 的
    # home 参数默认取 core 模块 HOME，这里显式传本模块的。
    text = build(args.date, home=HOME)
    tmp = args.out + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, args.out)
    print(f"shared-context written: {args.out} ({len(text)} chars)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
