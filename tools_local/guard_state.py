#!/usr/bin/env python3
"""旁聊常驻守窗会话状态（速度第六轮：上下文防膨胀）。

守窗会话上下文随轮次累积，越长生成越慢。wait_next 每次命中
在此计数；达到轮次/时长上限时输出 rollover=true，守窗 agent
按 prompt 滚动流程交接（写摘要→新旁聊接守→更新 guard chat
id→旧会话退出）。状态文件只记计数与时间，不记正文/凭证。
上限可调：FEISHU_GUARD_MAX_ROUNDS（默认 200）、
FEISHU_GUARD_MAX_HOURS（默认 12）。
"""
import json
import os
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))


def state_path(slot=1):
    suffix = "" if slot == 1 else str(slot)
    return os.environ.get("FEISHU_GUARD_STATE") or os.path.join(
        BRIDGE_DIR, f"guard_session{suffix}.json")


def _limits():
    try:
        rounds = int(os.environ.get("FEISHU_GUARD_MAX_ROUNDS", "200"))
    except ValueError:
        rounds = 200
    try:
        hours = float(os.environ.get("FEISHU_GUARD_MAX_HOURS", "12"))
    except ValueError:
        hours = 12.0
    return max(1, rounds), max(0.1, hours)


def record_hit(slot=1, now=None, path=None):
    """记一轮命中，返回 {rounds, age_hours, rollover}。"""
    path = path or state_path(slot)
    now = int(now if now is not None else time.time())
    data = {}
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        data = {}
    if not isinstance(data, dict) or not data.get("started_at"):
        data = {"started_at": now, "rounds": 0}
    data["rounds"] = int(data.get("rounds") or 0) + 1
    data["last_hit_at"] = now
    try:
        tmp = f"{path}.tmp{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except OSError:
        pass
    max_rounds, max_hours = _limits()
    age_hours = (now - int(data["started_at"])) / 3600
    rollover = (data["rounds"] >= max_rounds
                or age_hours >= max_hours)
    try:  # 探针事件（仅真实状态文件，测试临时路径不记）
        if path != state_path(slot):
            raise ValueError('test path')
        import sys as _sys
        _sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core import probe as _probe
        _db = os.path.join(BRIDGE_DIR, "messages.db")
        _probe.record_path(_db, 0, "heartbeat",
                           f"slot{slot} rounds{data['rounds']}")
        if rollover:
            _probe.record_path(_db, 0, "rollover",
                               f"slot{slot} rounds{data['rounds']}")
    except Exception:  # noqa: BLE001 探针不阻塞守窗
        pass
    return {"rounds": data["rounds"],
            "age_hours": round(age_hours, 2),
            "rollover": rollover}


def reset(slot=1, path=None):
    """滚动交接完成后清计数（新会话重新计时）。"""
    try:
        os.unlink(path or state_path(slot))
    except OSError:
        pass
