"""无人接治理（2026-12-14）：心跳过期自动拉起、双槽忙积压
临时槽唤醒、探针 no_receiver 事件。

背景：探针实测「你好」排队认领 1258s。旧逻辑三处会把行晾住：
① waiting 心跳新鲜就无条件抑制唤醒——守窗活着但不认领
（路由过滤/卡在工具）时行一直等；② 唤醒退避 90s 起步，
守窗已死还要等满退避才重唤；③ 并发上限 2 满了新行 defer，
双槽长任务时简单问题陪等。本模块给纯判定，hook/queue 共用；
夜间休眠一律不拉起（机主定版 23:00-08:00 静默）。
"""
import sqlite3
import sys

from feishu_bridge.core import probe as _probe

FRESH_SECS = 20            # 心跳新鲜阈值（与 hook 同口径）
WAITING_STALE_SECS = 15    # waiting 却不认领超此值 = 假活
TEMP_WAKE_AGE_SECS = 30    # 双槽忙积压超此值开临时槽
CAP_BYPASS_AGE_SECS = 60   # 并发上限满但行龄超此值临时槽绕 cap
BACKOFF_OVERRIDE_SECS = 30  # 无新鲜心跳时退避上限


def assess(heartbeats, unclaimed_count, oldest_age_s,
           processing_count=0, night=False):
    """判定无人接处置。heartbeats: [{slot,state,age_s|None,
    configured}]。返回 dict：
    action: none|revive|temp_wake；revive_slots: [槽号]；
    no_receiver: 是否记探针事件；reason: 短标签。"""
    out = {"action": "none", "revive_slots": [],
           "no_receiver": False, "reason": ""}
    if night or not unclaimed_count:
        return out
    age = max(0.0, float(oldest_age_s or 0))
    fresh = [h for h in heartbeats
             if h.get("age_s") is not None
             and 0 <= h["age_s"] <= FRESH_SECS]
    expired = [h["slot"] for h in heartbeats
               if h.get("configured")
               and h not in fresh]
    waiting = [h for h in fresh if h.get("state") == "waiting"]
    if waiting and age <= WAITING_STALE_SECS:
        return out  # 真有空闲守窗，0.5s 轮询会认领
    if waiting and age > WAITING_STALE_SECS:
        # 假活：心跳在跳但行没人认领，临时唤醒接管本行，
        # 同时拉起过期槽恢复池子。
        return {"action": "temp_wake", "revive_slots": expired,
                "no_receiver": True,
                "reason": f"waiting_stale age{int(age)}s"}
    if not fresh:
        # 全池心跳过期：拉起已配置槽；本行不等守窗复活，
        # 唤醒 worker 直接处理（revive payload 语义）。
        return {"action": "revive", "revive_slots": expired,
                "no_receiver": age > WAITING_STALE_SECS,
                "reason": f"all_expired age{int(age)}s"}
    # 有新鲜心跳但都在 processing（双槽忙）
    if age >= TEMP_WAKE_AGE_SECS:
        return {"action": "temp_wake", "revive_slots": expired,
                "no_receiver": True,
                "reason": f"pool_busy age{int(age)}s "
                          f"proc{processing_count}"}
    if expired:
        return {"action": "revive", "revive_slots": expired,
                "no_receiver": False,
                "reason": "slot_expired"}
    return out


def cap_bypass(oldest_age_s, night=False):
    """并发上限满时是否允许临时槽绕 cap 接最旧行。"""
    return (not night
            and float(oldest_age_s or 0) >= CAP_BYPASS_AGE_SECS)


def backoff_override(has_fresh_heartbeat, since_last_wake_s,
                     night=False):
    """无新鲜心跳时退避封顶 30s：守窗已死别等满 90-600s。"""
    return (not night and not has_fresh_heartbeat
            and float(since_last_wake_s or 0)
            >= BACKOFF_OVERRIDE_SECS)


def record_no_receiver(conn, row_id, detail=""):
    """记 no_receiver 探针事件，同行去重（只记首次）。"""
    _probe.ensure_table(conn)
    seen = conn.execute(
        "SELECT 1 FROM probe_events WHERE row_id=? "
        "AND event='no_receiver' LIMIT 1", (int(row_id),)
    ).fetchone()
    if seen:
        return False
    return _probe.record(conn, row_id, "no_receiver", detail)


def main(argv=None):
    """hook 调用：guard_health.py record <db> <row_id> <detail>"""
    argv = argv if argv is not None else sys.argv[1:]
    if len(argv) >= 3 and argv[0] == "record":
        try:
            conn = sqlite3.connect(argv[1], timeout=5)
            try:
                ok = record_no_receiver(
                    conn, int(argv[2]),
                    argv[3] if len(argv) > 3 else "")
                conn.commit()
                return 0 if ok else 1
            finally:
                conn.close()
        except (sqlite3.Error, ValueError):
            return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
