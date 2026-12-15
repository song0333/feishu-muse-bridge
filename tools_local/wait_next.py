#!/usr/bin/env python3
"""守窗轮询（2026-12-13 速度优化；A 批加 heartbeat+日志）：
worker 处理完不退出，跑本脚本 sleep 轮询队列等新消息，
避免连发每条都冷启动分身。

用法：
    .venv/bin/python tools_local/wait_next.py [--timeout 900]
        [--interval 0.5] [--exclude-id N ...]

有待处理行（status new/send_failed）时打印 JSON
{"rows": [{id, message_type, content, source, status}, ...]}
并退出 0；超时打印 {"rows": []} 退出 3。轮询在脚本内 sleep，
模型不空转、不烧 token。DB 路径相对值按桥目录解析（与
fast_path 同款，防 cwd 漂移连空库）。

A 批（守窗验证+修复）：等待期每轮 touch worker heartbeat
（hook 看到新鲜心跳不唤醒新分身，连发由本 worker 直接
claim）；进出写 logs/wait_next.log（只记时间/pid/行数/耗时，
不记正文），供判读守窗是否命中；超时退出 clear 自己写的
heartbeat。守窗滚动续期：timeout 是空闲窗口，处理完新消息
再跑一轮即续满，总时长上限由 prompt 约束（约 60 分钟）。
"""
import argparse
import json
import os
import sqlite3
import sys
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BRIDGE_DIR)

from feishu_bridge.core import worker_heartbeat  # noqa: E402
from feishu_bridge.core.task_kind import media_kind  # noqa: E402,F401
from feishu_bridge.core import night_sleep  # noqa: E402
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import guard_state  # noqa: E402
import guard_pool  # noqa: E402

LONG_KEYWORDS = ("语音", "视频", "生成", "调研", "文件", "生图",
                 "图片", "讲故事", "TTS", "下载")


def is_simple(message_type, content):
    """简单问题标记（与 hook payload simple 同口径）：
    短文本、无长任务关键词。守窗拿到即零工具直答。"""
    text = (content or "").strip()
    return (message_type == "text" and 0 < len(text) <= 60
            and media_kind(text) is None
            and not any(k in text for k in LONG_KEYWORDS))


TASK_KEYWORDS = ("查", "整理", "生成", "分析", "文档", "报告",
                 "执行", "优化", "评估", "做", "改", "写",
                 "收集", "对比", "总结", "画", "发我")
_MEDIA_INTERIM = {"image": "收到，在画了，好了发你。",
                  "video": "收到，在生成视频了，好了发你。",
                  "audio": "收到，在合成语音了，好了发你。"}


def needs_auto_interim(row):
    """回执覆盖机械化（第九轮）：interim 覆盖实测只有
    31%，靠 agent 自觉不可靠。守窗预认领后、唤醒 agent
    前，对预计超 20 秒的行先自动发一句普通文本回执。
    simple 短问答、send_failed 重发、控制命令不发。
    开关 FEISHU_AUTO_INTERIM=0 关闭。"""
    if os.environ.get("FEISHU_AUTO_INTERIM", "1") == "0":
        return False
    if row.get("status") != "new":
        return False
    if row.get("media_long"):
        return True
    content = row.get("content") or ""
    if row.get("message_type") == "card_action":
        return any(k in content for k in TASK_KEYWORDS)
    if row.get("simple"):
        return False
    return (len(content) > 60
            or any(k in content for k in TASK_KEYWORDS))


def auto_interim_text(row):
    return _MEDIA_INTERIM.get(
        row.get("media_kind"), "收到，我来处理，好了发你。")


def send_auto_interim(rows, interim_fn=None):
    """只对批次最新一行发回执（连发合并口径），成功在
    该行标 auto_interim=true，agent 不必重复回执。失败
    静默（agent 仍按守则自发）。"""
    if not rows:
        return rows
    row = rows[-1]
    if not row.get("claim_token") or not needs_auto_interim(row):
        return rows
    if interim_fn is None:
        from queue_cli import api as _api
        def interim_fn(row_id, token, text):
            status, _body = _api(
                "POST", f"/queue/{row_id}/interim",
                {"reply_text": text, "claim_token": token})
            return status == 200
    try:
        if interim_fn(row["id"], row["claim_token"],
                      auto_interim_text(row)):
            rows[-1] = {**row, "auto_interim": True}
            _log("auto_interim", rows=1)
    except Exception:  # noqa: BLE001 回执失败不阻塞处理
        pass
    return rows


def heartbeat_path_for(slot=1):
    """双守窗槽位：槽1用原心跳文件，槽2用 worker_heartbeat2.json，
    hook 任一新鲜即抑制唤醒；claim 围栏防双守窗重复处理。"""
    if slot == 1:
        return None
    return os.path.join(BRIDGE_DIR, f"worker_heartbeat{slot}.json")


def auto_claim(rows, claim_fn=None):
    """命中即认领（第六轮手续再砍）：wait_next 返回时行已
    claim、带 claim_token，守窗 agent 生成后一条 reply 命令
    完成，省一轮工具往返。claim 失败（409 已被另一守窗/
    worker 抢走）的行剔除；全失败返回空表继续守。
    token 只进 stdout 给守窗 agent，不进日志。"""
    if claim_fn is None:
        from queue_cli import api as _api
        def claim_fn(row_id):
            status, body = _api("POST", f"/queue/{row_id}/claim", {})
            return body.get("claim_token") if status == 200 else None
    out = []
    for row in rows:
        try:
            token = claim_fn(row["id"])
        except Exception:  # noqa: BLE001 认领失败不丢行，下轮再试
            token = None
        if token:
            out.append({**row, "claim_token": token})
    return out

LOG_PATH = os.environ.get("FEISHU_WAIT_LOG") or os.path.join(
    BRIDGE_DIR, "logs", "wait_next.log")


def db_path():
    raw = os.environ.get("QUEUE_DB", "")
    if raw and os.path.isabs(raw):
        return raw
    return os.path.join(BRIDGE_DIR, raw or "messages.db")


def pending_rows(conn, exclude_ids=()):
    # 列容错：旧结构 DB 缺 message_id/create_time_ms 时用
    # 默认值代替，绝不因缺列整轮失败（盲区事故教训）。
    cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)")}
    mid = "message_id" if "message_id" in cols else "'' AS message_id"
    ctm = ("create_time_ms" if "create_time_ms" in cols
           else "0 AS create_time_ms")
    rows = conn.execute(
        "SELECT id, message_type, content, source, status, "
        f"{mid}, {ctm} FROM messages "
        "WHERE status IN ('new', 'send_failed') "
        "ORDER BY id ASC LIMIT 50").fetchall()
    return [
        {"id": r[0], "message_type": r[1], "content": r[2],
         "source": r[3], "status": r[4], "message_id": r[5],
         "create_time_ms": r[6],
         "simple": is_simple(r[1], r[2]),
         "media_kind": media_kind(r[2]),
         "media_long": media_kind(r[2]) is not None}
        for r in rows if r[0] not in set(exclude_ids)
    ]


def _log(event, **fields):
    """守窗进出日志：判读守窗命中用，不记正文/凭证。"""
    try:
        os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
        stamp = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        parts = " ".join(f"{k}={v}" for k, v in fields.items())
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(f"{stamp} event={event} pid={os.getpid()} {parts}\n")
    except OSError:
        pass


def fast_eligible(row):
    """第七轮快路径优先：守窗预认领会抢走快路径行（实测
    「在吗」被守窗 claim、没走 1 秒快路径），故命中行先判
    资格——text/new/非回补且命中快路径命令、控制命令或
    interim 触发词的，先内联走 fast_path handle，处理完
    继续守窗不唤醒 agent；回落（rc2）才预认领交 agent。"""
    if row.get("message_type") != "text":
        return False
    if row.get("status") != "new" or row.get("source") == "backfill":
        return False
    try:
        from feishu_bridge.tools.fast_path import (
            match_command, match_interim)
        from feishu_bridge.tools.intent_classifier import (
            normalize_text)
    except Exception:  # noqa: BLE001 导入失败不阻塞守窗
        return False
    content = row.get("content") or ""
    control = normalize_text(content)
    control = {"新话题": "/new", "停止": "/stop"}.get(
        control, control)
    if control in ("/stop", "/new"):
        return True
    return bool(match_interim(content) or match_command(content))


def run_fast_path(row):
    """内联执行 fast_path handle。True=已处理（rc0，继续守窗）；
    False=回落 agent（rc2 已 release / 出错）。环境与 hook
    同款：天气异步 + 答案缓存。"""
    # 环境开关只在本次调用内生效、调用后恢复原值：setdefault
    # 永久写入会泄漏到同进程后续逻辑（离线测试实测：天气
    # 异步/缓存开关串扰后续用例、mock 答案写进真实缓存文件）。
    # 显式设过的值（含 "0" 关闭）一律尊重、不覆盖。
    added = [k for k in ("FEISHU_FAST_ASYNC_WEATHER",
                         "FEISHU_FAST_CACHE")
             if k not in os.environ]
    for k in added:
        os.environ[k] = "1"
    try:
        from feishu_bridge.tools.fast_path import cmd_handle
        return cmd_handle(row["id"]) == 0
    except Exception:  # noqa: BLE001 快路径出错不丢行，交 agent
        return False
    finally:
        for k in added:
            os.environ.pop(k, None)


def wait(timeout=900, interval=0.5, exclude_ids=(), path=None,
         sleep=time.sleep, clock=time.monotonic,
         heartbeat_path=None, touch_fn=None, clear_fn=None,
         slot=1, claim=False, claim_fn=None, guard_fn=None,
         fast_fn=None, interim_fn=None, night_fn=None):
    """轮询直到有行或超时。返回 (rows, timed_out)。

    等待期持续 touch heartbeat（state=waiting）；命中行时
    touch state=processing 交给 worker 继续续租；超时 clear
    自己写的 heartbeat。touch/clear 可注入便于离线测试。
    """
    path = path or db_path()
    if heartbeat_path is None:
        heartbeat_path = heartbeat_path_for(slot)
    touch = touch_fn or (
        lambda state: worker_heartbeat.touch(
            state=state, path=heartbeat_path))
    clear = clear_fn or (
        lambda: worker_heartbeat.clear(
            pid=os.getpid(), path=heartbeat_path))
    deadline = clock() + timeout
    started = clock()
    night = night_fn or night_sleep.is_night
    _log("enter", timeout=int(timeout))
    last_touch = None
    fast_tried = set()
    fast_done = set()
    while True:
        # 夜间休眠 23:00-08:00：守窗停守，不认领不快路径，
        # 入队照常积压，08:00 hook 恢复唤醒。返回超时形态，
        # main 据 night 状态输出 sleep 并退出码 4。
        if night():
            try:
                night_sleep.tick()
            except Exception:  # noqa: BLE001
                pass
            clear()
            _log("sleep", waited_s=int(clock() - started))
            return [], True
        # 分层目标③：轮询 0.5s 降守窗命中延迟；heartbeat 文件
        # 写节流到 5s 一次（新鲜阈值 20s，足够），不刷盘。
        if last_touch is None or clock() - last_touch >= 5:
            touch("waiting")
            last_touch = clock()
        try:
            conn = sqlite3.connect(path, timeout=5)
            try:
                rows = pending_rows(
                    conn, tuple(exclude_ids) + tuple(fast_done))
            finally:
                conn.close()
        except sqlite3.Error:
            rows = []
        if rows:
            # 第七轮：快路径优先于预认领，处理完的行不唤醒
            # agent；回落的行照常走下面的预认领。
            rest = []
            for row in rows:
                if row["id"] not in fast_tried \
                        and fast_eligible(row):
                    fast_tried.add(row["id"])
                    touch("processing")
                    if (fast_fn or run_fast_path)(row):
                        fast_done.add(row["id"])
                        _log("fast", rows=1,
                             waited_s=int(clock() - started))
                        continue
                rest.append(row)
            rows = rest
            if not rows:
                if deadline - clock() <= 0:
                    clear()
                    _log("timeout",
                         waited_s=int(clock() - started))
                    return [], True
                sleep(min(interval, deadline - clock()))
                continue
            if claim:
                # 守窗池软路由：槽1快答/槽2干活，行龄兜底防饿死；
                # 本槽不接的行留给另一槽，继续守不空转返回。
                routed = guard_pool.route_rows(rows, slot)
                if not routed:
                    if deadline - clock() <= 0:
                        clear()
                        _log("timeout", waited_s=int(clock() - started))
                        return [], True
                    sleep(min(interval, deadline - clock()))
                    continue
                rows = routed
                rows = auto_claim(rows, claim_fn)
                if not rows:
                    # 全被另一守窗/worker 抢走：继续守，不空转返回；
                    # 但必须先查 deadline，否则超时后死循环。
                    if deadline - clock() <= 0:
                        clear()
                        _log("timeout", waited_s=int(clock() - started))
                        return [], True
                    sleep(min(interval, deadline - clock()))
                    continue
            touch("processing")
            _log("hit", rows=len(rows),
                 waited_s=int(clock() - started))
            if claim:
                rows = send_auto_interim(rows, interim_fn)
            # 异常探针：send_failed 行带总结+重发选项，
            # agent 回复时附总结并弹卡让机主点选重发。
            for i, r in enumerate(rows):
                if r.get("status") == "send_failed":
                    try:
                        import anomaly_probe
                        text, options = anomaly_probe.record(
                            "send_failed", f"row {r['id']}")
                        rows[i] = {**r, "anomaly_summary": text,
                                   "resend_options": options}
                    except Exception:  # noqa: BLE001
                        pass
            # 上下文防膨胀计数：达到上限在首行标 rollover，
            # 守窗 agent 处理完本轮后按 prompt 滚动交接。
            try:
                state = (guard_fn or guard_state.record_hit)(slot)
                if state.get("rollover"):
                    rows[0] = {**rows[0], "rollover": True,
                               "guard_rounds": state["rounds"],
                               "guard_generation":
                                   state.get("generation")}
                if state.get("context_check_due"):
                    # 每 50 轮：守窗本轮后自检上下文占比
                    rows[0] = {**rows[0], "context_check": True,
                               "guard_rounds": state["rounds"]}
            except Exception:  # noqa: BLE001 计数失败不阻塞处理
                pass
            return rows, False
        remaining = deadline - clock()
        if remaining <= 0:
            clear()
            _log("timeout", waited_s=int(clock() - started))
            return [], True
        sleep(min(interval, remaining))


def main(argv=None):
    parser = argparse.ArgumentParser(description="守窗等新消息")
    parser.add_argument("--timeout", type=float, default=900)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--exclude-id", type=int, action="append",
                        default=[])
    parser.add_argument("--slot", type=int, default=1,
                        help="双守窗槽位（1=主守窗，2=并行守窗）")
    parser.add_argument("--claim", action="store_true",
                        help="命中即认领，rows 带 claim_token")
    args = parser.parse_args(argv)
    rows, timed_out = wait(timeout=args.timeout,
                           interval=args.interval,
                           exclude_ids=args.exclude_id,
                           slot=args.slot, claim=args.claim)
    if timed_out and night_sleep.is_night():
        print(json.dumps(
            {"rows": [], "sleep": True,
             "wake_at": night_sleep.wake_at().isoformat(),
             "seconds_until_wake": night_sleep.seconds_until_wake()},
            ensure_ascii=False))
        return 4
    print(json.dumps({"rows": rows}, ensure_ascii=False))
    return 3 if timed_out else 0


if __name__ == "__main__":
    sys.exit(main())
