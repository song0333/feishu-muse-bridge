"""夜间休眠（2026-12-14 机主定版）：23:00-08:00 Asia/Shanghai。

时段内守窗停守、hook 不唤醒、主动推送静默（审批/真找回等
紧急例外由调用方保留），入队照常；08:00 自动恢复，积压
由正常 hook/守窗处理，并发一句早安汇报积压数（只在有
夜间积压时发，不每日打扰）。开关 FEISHU_NIGHT_SLEEP=0 关闭，
默认开。状态落 night_sleep_state.json（原子写、0600），
探针记 sleep_start/sleep_end/wake_greeting，不算阻塞。
"""
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Shanghai")
START_HOUR = 23
END_HOUR = 8
BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))


def enabled(env=None):
    env = os.environ if env is None else env
    return str(env.get("FEISHU_NIGHT_SLEEP", "1")).strip() != "0"


def _dt(now=None):
    if isinstance(now, datetime):
        return now.astimezone(TZ)
    ts = time.time() if now is None else float(now)
    return datetime.fromtimestamp(ts, TZ)


def is_night(now=None, env=None):
    if not enabled(env):
        return False
    hour = _dt(now).hour
    return hour >= START_HOUR or hour < END_HOUR


def period_key(now=None):
    """休眠期标识：以醒来日期为键（23 点后归次日）。"""
    dt = _dt(now)
    if dt.hour >= START_HOUR:
        dt += timedelta(days=1)
    return dt.strftime("%Y-%m-%d")


def wake_at(now=None):
    dt = _dt(now)
    wake = dt.replace(hour=END_HOUR, minute=0, second=0,
                      microsecond=0)
    if dt.hour >= START_HOUR:
        wake += timedelta(days=1)
    elif dt >= wake:
        wake += timedelta(days=1)
    return wake


def seconds_until_wake(now=None):
    dt = _dt(now)
    return max(0, int((wake_at(dt) - dt).total_seconds()))


def sleep_overlap_secs(start_ms, end_ms, env=None):
    """[start,end] 与夜间休眠窗口重叠秒数（探针扣阻塞用）。"""
    if not enabled(env) or not start_ms or not end_ms \
            or end_ms <= start_ms:
        return 0.0
    start = datetime.fromtimestamp(start_ms / 1000, TZ)
    end = datetime.fromtimestamp(end_ms / 1000, TZ)
    total = 0.0
    day = (start - timedelta(days=1)).date()
    while day <= end.date():
        win_start = datetime(day.year, day.month, day.day,
                             START_HOUR, tzinfo=TZ)
        win_end = win_start + timedelta(hours=9)
        lo, hi = max(start, win_start), min(end, win_end)
        if hi > lo:
            total += (hi - lo).total_seconds()
        day += timedelta(days=1)
    return total


def state_path():
    return os.environ.get("FEISHU_NIGHT_SLEEP_STATE") or os.path.join(
        BRIDGE_DIR, "night_sleep_state.json")


def _load_state(path=None):
    try:
        with open(path or state_path(), encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_state(state, path=None):
    path = path or state_path()
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def db_path():
    raw = os.environ.get("QUEUE_DB", "")
    if raw and os.path.isabs(raw):
        return raw
    return os.path.join(BRIDGE_DIR, raw or "messages.db")


def backlog_count(conn=None, now=None):
    """夜间积压：未处理行数（new/send_failed）。"""
    own = conn is None
    if own:
        conn = sqlite3.connect(db_path(), timeout=5)
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM messages "
            "WHERE status IN ('new','send_failed')").fetchone()
        return int(row[0] or 0)
    except sqlite3.Error:
        return 0
    finally:
        if own:
            conn.close()


def _probe(event, detail, now=None):
    try:
        from feishu_bridge.core import probe as _p
        ts = int((_dt(now).timestamp()) * 1000)
        _p.record_path(db_path(), 0, event, detail, ts_ms=ts)
    except Exception:  # noqa: BLE001 探针不阻塞主流程
        pass


def _send_text(text, uuid):
    """普通文本气泡，不建卡。"""
    chat_id = (os.environ.get("FEISHU_DM_CHAT_ID", "") or "").strip()
    if not chat_id:
        return False
    from feishu_bridge.core.feishu_api import (
        get_tenant_access_token, send_text_message)
    send_text_message(get_tenant_access_token(), chat_id, text,
                      receive_id_type="chat_id", uuid=uuid)
    return True


def _send_greeting(count):
    text = (f"早安。夜间积压 {count} 条消息，我开始处理了。"
            if count else "早安。")
    return _send_text(text, f"night-wake-{period_key()}")


def _send_goodnight():
    return _send_text("晚安。", f"night-sleep-{period_key()}")


def tick(now=None, send_fn=None, path=None, count_fn=None):
    """状态机一拍（hook 每轮调用，幂等）。

    返回 dict：{sleeping, transition, backlog, greeted}。
    夜里：首次记 sleep_start；白天：若上一期睡过/有积压且
    本期未问候，发早安并记 sleep_end/wake_greeting。
    """
    dt = _dt(now)
    if not enabled():
        return {"sleeping": False, "transition": None,
                "backlog": 0, "greeted": False}
    state = _load_state(path)
    key = period_key(dt)
    if is_night(dt):
        transition = None
        if state.get("sleeping_period") != key:
            state = {**state, "sleeping_period": key,
                     "sleep_started_at": int(dt.timestamp())}
            _save_state(state, path)
            _probe("sleep_start", f"period {key}", dt)
            transition = "sleep_start"
        greeted = False
        # 晚安只在 23 点档发（半夜重启不补发吵人），每期一次。
        if dt.hour == START_HOUR \
                and state.get("goodnight_period") != key:
            state = {**state, "goodnight_period": key}
            _save_state(state, path)
            try:
                greeted = bool((send_fn or (lambda t: _send_goodnight()))("晚安。"))
            except Exception:  # noqa: BLE001 失败下轮重试
                greeted = False
            if not greeted:
                state = {**state, "goodnight_period": ""}
                _save_state(state, path)
        return {"sleeping": True, "transition": transition,
                "backlog": (count_fn or backlog_count)(),
                "greeted": greeted, "wake_at": wake_at(dt).isoformat()}
    # 白天：醒来处理。只在睡过本期或有积压时问候一次。
    count = (count_fn or backlog_count)()
    greeted = False
    transition = None
    was_sleeping = state.get("sleeping_period") == key
    if state.get("greeted_period") != key and (was_sleeping or count):
        # 先占位防 hook 并发双发，发送失败回滚下轮重试。
        state = {**state, "greeted_period": key}
        _save_state(state, path)
        try:
            _text = (f"早安。夜间积压 {count} 条消息，我开始处理了。"
                     if count else "早安。")
            greeted = bool((send_fn or (lambda t: _send_greeting(count)))(_text))
        except Exception:  # noqa: BLE001
            greeted = False
        if greeted:
            _probe("wake_greeting", f"backlog {count}", dt)
            _probe("sleep_end", f"period {key} backlog {count}", dt)
            transition = "sleep_end"
            state = {**state, "sleeping_period": "",
                     "last_wake_at": int(dt.timestamp()),
                     "last_backlog": count}
            _save_state(state, path)
        else:
            state = {**state, "greeted_period": ""}
            _save_state(state, path)
    return {"sleeping": False, "transition": transition,
            "backlog": count, "greeted": greeted}


def main(argv=None):
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.join(BRIDGE_DIR, ".env"))
    except ImportError:
        pass
    result = tick()
    print(json.dumps(result, ensure_ascii=False))
    return 4 if result["sleeping"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
