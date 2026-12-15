#!/usr/bin/env python3
"""旁聊常驻守窗会话状态（速度第六轮：上下文防膨胀）。

守窗会话上下文随轮次累积，越长生成越慢。wait_next 每次命中
在此计数；达到轮次/时长上限时输出 rollover=true，守窗 agent
按 prompt 滚动流程交接（写摘要→新旁聊接守→更新 guard chat
id→归档旧旁聊→旧会话退出）。

防旁聊增殖（2026-12-15）：rollover 每代只信号一次。状态带
generation（代次）与 rollover_signaled_at（本代信号时刻）：
达阈值首次命中信号并落盘，之后每轮 rollover=false，交接
延迟/失败也不会每轮再建一个新旁聊；信号后满重信号间隔
（默认 30 分钟）仍未交接（未 reset）才重信号防丢，之后
每满一个间隔再信号一次。交接完成调 reset() 进入下一代
（generation+1、计数清零），新一代达阈值才可再信号。

上限可调：FEISHU_GUARD_MAX_ROUNDS（默认 400）、
FEISHU_GUARD_MAX_HOURS（默认 24）——旁聊自带 compaction，
阈值不必太勤，太勤只增殖旁聊。重信号间隔可调：
FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS（默认 1800，下限 60）。
状态文件只记计数与时间，不记正文/凭证；双槽各一份独立。

夜间边界轮换（2026-12-15 机主定版，业界共识：压缩+外部
记忆为主、轮换只在固定边界）：夜间休眠开启时（默认），
白天 08-23 与夜里永不信号 rollover，超标只标
rollover_due 待交接、靠 compaction+共享上下文继续守；
只在晨间窗口 08:00-09:00 Asia/Shanghai（休眠结束醒来时）
检查，达阈值才信号，且每槽每天至多信号一次——晨窗错过
不补信号，次日晨窗再检；信号后未交接也不在当天重信号，
次日晨窗才可再信号。夜间休眠关闭
（FEISHU_NIGHT_SLEEP=0）时回落随时信号：达阈值即信号，
信号后满重信号间隔未交接才重信号（每代只信号一次机制
不变）。/new 手动换话题不受此限（桥侧控制命令）。

上下文用量自检（2026-12-15 追加）：平台自动压缩阈值不可
配，这层是提前留档。每 50 轮 record_hit 标
context_check_due，守窗用 session_status 查本会话上下文
占比后调 record_context_usage（或 CLI context 子命令）记录：
占比 >=80% 标 context_pending_morning 待晨间轮换（不受
400 轮/24h 阈值限制，晨窗即信号；白天不立即换），
>=95% 返回 immediate_handoff 立即交接防强制压缩丢细节；
占比回落 <80%（压缩已发生）清待轮换标记。占比记探针
context_usage 事件（detail 只记槽号与百分比）。
"""
import json
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")
MORNING_START_HOUR = 8   # 晨间轮换窗口 [08:00, 09:00)
MORNING_END_HOUR = 9

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))

DEFAULT_MAX_ROUNDS = 400
DEFAULT_MAX_HOURS = 24.0
DEFAULT_RESIGNAL_SECONDS = 1800
CONTEXT_CHECK_EVERY_ROUNDS = 50
CONTEXT_PENDING_PCT = 80.0    # >=80% 提前留档、待晨间轮换
CONTEXT_IMMEDIATE_PCT = 95.0  # >=95% 立即交接


def state_path(slot=1):
    base = os.environ.get("FEISHU_GUARD_STATE")
    if base:
        if slot == 1:
            return base
        root, ext = os.path.splitext(base)
        return f"{root}{slot}{ext}"
    suffix = "" if slot == 1 else str(slot)
    return os.path.join(BRIDGE_DIR, f"guard_session{suffix}.json")


def _limits():
    try:
        rounds = int(os.environ.get(
            "FEISHU_GUARD_MAX_ROUNDS", str(DEFAULT_MAX_ROUNDS)))
    except ValueError:
        rounds = DEFAULT_MAX_ROUNDS
    try:
        hours = float(os.environ.get(
            "FEISHU_GUARD_MAX_HOURS", str(DEFAULT_MAX_HOURS)))
    except ValueError:
        hours = DEFAULT_MAX_HOURS
    return max(1, rounds), max(0.1, hours)


def _resignal_seconds():
    try:
        seconds = int(os.environ.get(
            "FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS",
            str(DEFAULT_RESIGNAL_SECONDS)))
    except ValueError:
        seconds = DEFAULT_RESIGNAL_SECONDS
    return max(60, seconds)


def _load(path):
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _save(path, data):
    try:
        tmp = f"{path}.tmp{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)
    except OSError:
        pass


def _night_sleep_enabled():
    return str(os.environ.get(
        "FEISHU_NIGHT_SLEEP", "1")).strip() != "0"


def _shanghai_dt(ts):
    return datetime.fromtimestamp(ts, TZ)


def _in_morning_window(now):
    """晨间轮换窗口 [08:00, 09:00) Asia/Shanghai。"""
    return MORNING_START_HOUR <= _shanghai_dt(now).hour \
        < MORNING_END_HOUR


def _signal_allowed(now, signaled_at):
    """此刻可否信号 rollover（已确认达阈值时调用）。

    休眠开启：只在晨窗内、且今天（上海日期）还没信号过
    ——每槽每天至多一次，晨窗外不补、次日晨窗再检。
    休眠关闭：随时可信号，信号后满重信号间隔才可重信号。
    """
    if not _night_sleep_enabled():
        return (signaled_at is None
                or now - signaled_at >= _resignal_seconds())
    if not _in_morning_window(now):
        return False
    if signaled_at is None:
        return True
    return (_shanghai_dt(signaled_at).date()
            != _shanghai_dt(now).date())


def _generation(data):
    try:
        return max(1, int(data.get("generation") or 1))
    except (TypeError, ValueError):
        return 1


def record_hit(slot=1, now=None, path=None):
    """记一轮命中，返回 {rounds, age_hours, rollover, ...}。

    rollover 只在信号时机到时为 true：休眠开启时仅晨窗
    08:00-09:00 且今天未信号过（白天/夜里超标只标
    rollover_due 待交接、rollover_deferred=true，不信号）；
    休眠关闭时达阈值即信号、满重信号间隔未交接才重信号。
    其余轮次（含已信号待交接）为 false。
    """
    path = path or state_path(slot)
    now = int(now if now is not None else time.time())
    data = _load(path)
    generation = _generation(data)
    if not data.get("started_at"):
        data = {"started_at": now, "rounds": 0,
                "generation": generation}
    data["generation"] = generation
    data["rounds"] = int(data.get("rounds") or 0) + 1
    data["last_hit_at"] = now
    max_rounds, max_hours = _limits()
    age_hours = (now - int(data["started_at"])) / 3600
    due = (data["rounds"] >= max_rounds
           or age_hours >= max_hours
           or bool(data.get("context_pending_morning")))
    signaled_at = data.get("rollover_signaled_at")
    try:
        signaled_at = int(signaled_at) if signaled_at else None
    except (TypeError, ValueError):
        signaled_at = None
    rollover = False
    if due and _signal_allowed(now, signaled_at):
        rollover = True
        signaled_at = now
        data["rollover_signaled_at"] = now
        data["rollover_signaled_generation"] = generation
    _save(path, data)
    try:  # 探针事件（仅真实状态文件，测试临时路径不记）
        if path != state_path(slot):
            raise ValueError('test path')
        import sys as _sys
        _sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core import probe as _probe
        _db = os.path.join(BRIDGE_DIR, "messages.db")
        _probe.record_path(_db, 0, "heartbeat",
                           f"slot{slot} rounds{data['rounds']}")
        if rollover:  # 只在真信号时记，不再每轮刷 rollover
            _probe.record_path(
                _db, 0, "rollover",
                f"slot{slot} gen{generation} "
                f"rounds{data['rounds']}")
    except Exception:  # noqa: BLE001 探针不阻塞守窗
        pass
    return {"rounds": data["rounds"],
            "age_hours": round(age_hours, 2),
            "rollover": rollover,
            "rollover_due": due,
            # 休眠开启且不在晨窗：超标也推迟到次日晨窗再检
            "rollover_deferred": bool(
                due and not rollover
                and _night_sleep_enabled()
                and not _in_morning_window(now)),
            "generation": generation,
            "rollover_signaled_at": signaled_at,
            # 每 50 轮提醒守窗自检上下文占比（session_status）
            "context_check_due": bool(
                data["rounds"] % CONTEXT_CHECK_EVERY_ROUNDS == 0),
            "context_pct": data.get("context_pct"),
            "context_pending_morning": bool(
                data.get("context_pending_morning"))}


def reset(slot=1, path=None, now=None):
    """滚动交接完成后进入下一代：计数清零、generation+1。

    不删文件——代次要留痕，下一代达阈值才可再信号；旧代
    的 signaled 状态随清零失效。返回新一代状态。
    """
    path = path or state_path(slot)
    now = int(now if now is not None else time.time())
    data = {"started_at": now, "rounds": 0,
            "generation": _generation(_load(path)) + 1}
    _save(path, data)
    return data


def record_context_usage(slot=1, pct=None, path=None, now=None):
    """记录守窗自检的上下文占比，返回处置动作。

    pct 为 session_status 查到的本会话上下文占比（0-100）。
    >=95: immediate_handoff（立即交接，防强制压缩丢细节）；
    >=80: pending_morning（标待晨间轮换，晨窗信号、白天
    不立即换）；<80: none 并清待轮换标记（压缩已回落）。
    占比落状态文件 + 探针 context_usage 事件。
    """
    try:
        pct = float(pct)
    except (TypeError, ValueError):
        raise ValueError(f"context pct invalid: {pct!r}")
    if not 0 <= pct <= 100:
        raise ValueError(f"context pct out of range: {pct}")
    path = path or state_path(slot)
    now = int(now if now is not None else time.time())
    data = _load(path)
    if not data.get("started_at"):
        data = {"started_at": now, "rounds": 0,
                "generation": _generation(data)}
    data["context_pct"] = round(pct, 1)
    data["context_checked_at"] = now
    if pct >= CONTEXT_PENDING_PCT:
        data["context_pending_morning"] = True
    else:
        data.pop("context_pending_morning", None)
    _save(path, data)
    try:  # 探针事件（仅真实状态文件，测试临时路径不记）
        if path != state_path(slot):
            raise ValueError('test path')
        import sys as _sys
        _sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core import probe as _probe
        _probe.record_path(
            os.path.join(BRIDGE_DIR, "messages.db"), 0,
            "context_usage",
            f"slot{slot} pct{round(pct, 1)}")
    except Exception:  # noqa: BLE001 探针不阻塞守窗
        pass
    if pct >= CONTEXT_IMMEDIATE_PCT:
        action = "immediate_handoff"
    elif pct >= CONTEXT_PENDING_PCT:
        action = "pending_morning"
    else:
        action = "none"
    return {"slot": slot, "context_pct": round(pct, 1),
            "action": action,
            "context_pending_morning": bool(
                data.get("context_pending_morning"))}


def main(argv=None):
    """守窗 CLI：context <slot> <pct> 记录自检占比；
    reset <slot> 交接完成进入下一代。输出 JSON 一行。"""
    import argparse
    import json as _json
    parser = argparse.ArgumentParser(description="守窗会话状态")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_ctx = sub.add_parser("context", help="记录上下文占比自检")
    p_ctx.add_argument("slot", type=int)
    p_ctx.add_argument("pct", type=float)
    p_reset = sub.add_parser("reset", help="交接完成进入下一代")
    p_reset.add_argument("slot", type=int)
    args = parser.parse_args(argv)
    if args.cmd == "context":
        result = record_context_usage(slot=args.slot, pct=args.pct)
    else:
        result = reset(slot=args.slot)
    print(_json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
