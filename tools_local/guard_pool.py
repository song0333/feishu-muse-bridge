#!/usr/bin/env python3
"""守窗池负载均衡（2026-12-13）：2 个常驻旁聊守窗，
队列 claim 天然均衡——谁空闲谁认领，claim 围栏防双发。

槽位标签（软路由，不硬隔离）：
- 槽1「快答」：优先 simple 短问答；长活行等槽2，
  但行龄超 10s 仍无人接时槽1兜底认领（防槽2死了长活饿死）。
- 槽2「干活」：优先非 simple/媒体长任务；simple 行
  行龄超 5s 才接（槽1忙时分担，不抢快答）。
长活/等授权派单隔离在守则层：守窗轮次阻塞上限 60s，
等人工/长工具转后台或派另一槽，不同步堵守窗。

用法：guard_pool.py status  -> JSON 池状态（心跳/轮次/chat 配置）
"""
import json
import os
import sys
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))

ROLES = {1: "fast", 2: "work"}
FAST_FALLBACK_MS = 10_000   # 槽1兜底接长活的行龄阈值
WORK_SIMPLE_MS = 5_000      # 槽2分担 simple 的行龄阈值


def route_rows(rows, slot, now_ms=None):
    """按槽位标签过滤本轮可认领行。返回子集（保持原序）；
    空集表示本槽本轮不接（继续守，等另一槽/行龄到期）。"""
    if slot not in ROLES or not rows:
        return list(rows)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)

    def age(r):
        c = r.get("create_time_ms") or 0
        return now_ms - c if c else 0

    if slot == 1:
        picked = [r for r in rows if r.get("simple")
                  or age(r) >= FAST_FALLBACK_MS]
        return picked
    picked = [r for r in rows if not r.get("simple")
              or age(r) >= WORK_SIMPLE_MS]
    return picked


def _read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _env():
    env = {}
    try:
        with open(os.path.join(BRIDGE_DIR, ".env"),
                  encoding="utf-8") as fh:
            for line in fh:
                if "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    env[k.strip()] = v.strip()
    except OSError:
        pass
    return env


def pool_status(now=None):
    now = int(now if now is not None else time.time())
    env = _env()
    slots = []
    for slot in (1, 2):
        suffix = "" if slot == 1 else str(slot)
        hb = _read_json(os.path.join(
            BRIDGE_DIR, f"worker_heartbeat{suffix}.json"))
        sess = _read_json(os.path.join(
            BRIDGE_DIR, f"guard_session{suffix}.json"))
        updated = int(hb.get("updated_at") or 0)
        chat_key = ("FEISHU_GUARD_CHAT_ID" if slot == 1
                    else "FEISHU_GUARD2_CHAT_ID")
        slots.append({
            "slot": slot, "role": ROLES[slot],
            "chat_configured": bool(env.get(chat_key)),
            "heartbeat_state": hb.get("state", ""),
            "heartbeat_age_s": (now - updated) if updated else None,
            "fresh": bool(updated and 0 <= now - updated <= 20),
            "rounds": sess.get("rounds", 0),
        })
    return {"slots": slots,
            "fresh_count": sum(1 for s in slots if s["fresh"])}


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    if argv and argv[0] == "status":
        print(json.dumps(pool_status(), ensure_ascii=False))
        return 0
    print("usage: guard_pool.py status", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
