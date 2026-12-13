#!/usr/bin/env python3
"""守窗覆盖检查（速度第九轮：覆盖保障）。

输出 JSON：槽1/槽2 heartbeat 年龄与新鲜度、守窗 chat id
是否已配置（不打印 id 本身与任何凭证）。供定时复活任务
判定：白天（8-23 点）槽1 不新鲜即拉起守窗，避免机主
第一条消息吃冷启动（实测冷启动中位 162.9s vs 守窗
11.7s）。
"""
import json
import os
import sys
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
sys.path.insert(0, BRIDGE_DIR)

from feishu_bridge.core import worker_heartbeat  # noqa: E402


def _slot_status(path, now):
    data = worker_heartbeat.read(path)
    if not data:
        return {"fresh": False, "age_secs": None, "state": None}
    age = now - int(data.get("updated_at") or 0)
    return {"fresh": age <= worker_heartbeat.FRESH_SECS,
            "age_secs": age, "state": data.get("state")}


def _guard_chat_configured():
    try:
        with open(os.path.join(BRIDGE_DIR, ".env"),
                  encoding="utf-8") as f:
            for line in f:
                if line.startswith("FEISHU_GUARD_CHAT_ID="):
                    return bool(line.split("=", 1)[1].strip())
    except OSError:
        pass
    return False


def coverage(now=None):
    now = int(now if now is not None else time.time())
    slot1 = _slot_status(None, now)
    slot2 = _slot_status(
        os.path.join(BRIDGE_DIR, "worker_heartbeat2.json"), now)
    hour = time.localtime(now).tm_hour
    daytime = 8 <= hour < 23
    return {
        "slot1": slot1, "slot2": slot2,
        "guard_chat_configured": _guard_chat_configured(),
        "daytime": daytime,
        "needs_revive": daytime and not slot1["fresh"],
    }


def main():
    print(json.dumps(coverage(), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
