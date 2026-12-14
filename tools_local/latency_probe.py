#!/usr/bin/env python3
"""延迟探针：最近 N 轮分段统计 + 慢轮 Top + 卡住行告警。

分段（毫秒时间戳列，旧行缺列自动跳过该段）：
入队(create_time_ms) -> 唤醒(last_wake_at) -> 首次认领
(first_claimed_at) -> worker 首动作/工具/生成完成
(worker_*_at) -> 回复开始(reply_started_at) -> 首帧
(first_frame_at) -> 定稿(replied_at)。
分类：fast-path（handled_by 前缀）/ 守窗命中（认领延迟
<=20s）/ 冷启动（其余）。卡住：processing/sending 且
认领后超 180s 未定稿（租约 300s，提前告警）。

用法：.venv/bin/python tools_local/latency_probe.py [--limit 30]
只读 DB，不发消息、不改状态。
"""
import argparse
import os
import re
import sqlite3
import statistics
import sys
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
DB_PATH = os.path.join(BRIDGE_DIR, "messages.db")

SEGMENTS = [
    ("回复开始→发送回执", "reply_started_at", "send_receipt_at_ms"),
    ("入队→Typing确认", "create_time_ms", "ack_reaction_at_ms"),
    ("入队→interim回执", "create_time_ms", "interim_last_at_ms"),
    ("入队→唤醒", "create_time_ms", "last_wake_ms"),
    ("唤醒→认领", "last_wake_ms", "first_claimed_at"),
    ("入队→认领", "create_time_ms", "first_claimed_at"),
    ("认领→首动作", "first_claimed_at", "worker_first_action_at"),
    ("首动作→工具", "worker_first_action_at", "worker_tool_at"),
    ("工具→生成完", "worker_tool_at", "worker_gen_done_at"),
    ("认领→生成完", "first_claimed_at", "worker_gen_done_at"),
    ("认领→回复开始", "first_claimed_at", "reply_started_at"),
    ("回复开始→首帧", "reply_started_at", "first_frame_at"),
    ("首帧→定稿", "first_frame_at", "replied_at"),
    ("端到端", "create_time_ms", "replied_at"),
]


def _ms(row, key):
    v = row.get(key) or 0
    return int(v) if v else 0


def normalize(row):
    r = dict(row)
    # last_wake_at / claimed_at 是 epoch 秒，其余是毫秒。
    r["last_wake_ms"] = int(r.get("last_wake_at") or 0) * 1000
    if not r.get("first_claimed_at") and r.get("claimed_at"):
        # 旧行无 first_claimed_at：claimed_at 被续租覆盖，
        # 只能作下界参考，标 legacy 不进认领段统计。
        r["legacy_claim"] = True
    return r


def classify(row):
    if (row.get("handled_by") or "").startswith("fast-path"):
        return "fast-path"
    if (row.get("handled_by") or "").startswith("guard"):
        # 旁聊常驻守窗（第六轮）：热会话认领回复，单独统计
        # 与冷启动 worker 对比，不混进守窗命中口径。
        return "旁聊守窗"
    create, claim = _ms(row, "create_time_ms"), _ms(
        row, "first_claimed_at")
    if create and claim and claim - create <= 20_000:
        return "守窗命中"
    return "冷启动"


def segment_values(rows, start_key, end_key):
    out = []
    for r in rows:
        if r.get("legacy_claim") and "first_claimed_at" in (
                start_key, end_key):
            continue
        a, b = _ms(r, start_key), _ms(r, end_key)
        if a and b and b >= a:
            out.append((b - a) / 1000)
    return out


def _pct(values, q):
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, int(round(q * (len(s) - 1))))
    return s[idx]


def summarize(rows):
    lines = []
    for label, a, b in SEGMENTS:
        vals = segment_values(rows, a, b)
        if not vals:
            lines.append(f"| {label} | - | - | 0 |")
            continue
        lines.append(
            f"| {label} | {statistics.median(vals):.1f}s | "
            f"{_pct(vals, 0.9):.1f}s | {len(vals)} |")
    return lines



def _rate(rows, start_key, end_key, limit_s):
    vals = segment_values(rows, start_key, end_key)
    if not vals:
        return "无样本"
    ok = sum(1 for v in vals if v <= limit_s)
    return f"{ok}/{len(vals)}（{ok * 100 // len(vals)}%）中位{statistics.median(vals):.1f}s"


def tier_lines(done):
    """分层目标达标率（2026-12-13 用户：尽量 1 秒内）。
    ①确认反馈 Typing <=1s；②快路径缓存命中端到端 <=1s；
    ③守窗命中首帧 <=5s、完整 <=15s；④冷启动首帧 <=15s。
    模型生成与冷启动装载是物理下限，达不到如实显示。"""
    guard = [r for r in done if classify(r) == "守窗命中"]
    side_guard = [r for r in done if classify(r) == "旁聊守窗"]
    cold = [r for r in done if classify(r) == "冷启动"]
    cache = [r for r in done
             if (r.get("handled_by") or "").endswith(":cache")]
    return [
        "",
        "分层达标率：",
        f"- ① Typing确认<=1s：{_rate(done, 'create_time_ms', 'ack_reaction_at_ms', 1)}",
        f"- ② 缓存命中完整<=1s：{_rate(cache, 'create_time_ms', 'replied_at', 1)}",
        f"- ③ 守窗首帧<=5s：{_rate(guard, 'create_time_ms', 'first_frame_at', 5)}；完整<=15s：{_rate(guard, 'create_time_ms', 'replied_at', 15)}",
        f"- ④ 冷启动首帧<=15s：{_rate(cold, 'create_time_ms', 'first_frame_at', 15)}",
        f"- ⑤ 旁聊守窗首帧<=5s：{_rate(side_guard, 'create_time_ms', 'first_frame_at', 5)}；完整<=15s：{_rate(side_guard, 'create_time_ms', 'replied_at', 15)}；认领<=2s：{_rate(side_guard, 'create_time_ms', 'first_claimed_at', 2)}",
    ]

_LONG_KEYWORDS = ("语音", "视频", "生成", "调研", "文件", "生图",
                  "图片", "讲故事", "TTS", "下载")


def _is_simple(row):
    """与 wait_next.is_simple / hook payload simple 同口径。"""
    text = (row.get("content") or "").strip()
    return (row.get("message_type") == "text"
            and 0 < len(text) <= 60
            and not any(k in text for k in _LONG_KEYWORDS))


def _sentences(text):
    return len([s for s in re.split(r"[。！？!?；;\n]+", text or "")
                if s.strip()])


def execution_lines(done):
    """生成段执行率：simple 短答、interim 覆盖、守窗长度。

    口径：agent 文本行（非 fast-path、非合并占位回复）；
    应发 interim = 认领→回复开始 >20s（工具埋点 worker_tool_at
    目前无样本，不进分母）；simple 应 ≤3 句。早期行缺埋点
    自动不进生成段分母，样本数随行标注。"""
    agent = [r for r in done
             if r.get("message_type") == "text"
             and not (r.get("handled_by") or "").startswith(
                 "fast-path")
             and (r.get("reply_text") or "").strip()
             not in ("(已合并回复)", "")]
    simple = [r for r in agent if _is_simple(r)]
    guard = [r for r in done
             if (r.get("handled_by") or "").startswith("guard")
             and (r.get("reply_text") or "").strip()
             not in ("(已合并回复)", "")]
    slow = [r for r in agent
            if _ms(r, "reply_started_at")
            and _ms(r, "first_claimed_at")
            and _ms(r, "reply_started_at")
            - _ms(r, "first_claimed_at") > 20_000]

    def _len_stat(rows):
        if not rows:
            return "无样本"
        chars = [len(r.get("reply_text") or "") for r in rows]
        sents = [_sentences(r.get("reply_text")) for r in rows]
        short = sum(1 for s in sents if s <= 3)
        return (f"{len(rows)} 行，字数中位 "
                f"{statistics.median(chars):.0f}、句数中位 "
                f"{statistics.median(sents):.0f}、≤3句 "
                f"{short}/{len(rows)}"
                f"（{short * 100 // len(rows)}%）")

    interim_slow = sum(1 for r in slow
                       if (r.get("interim_count") or 0) > 0)
    interim_all = sum(1 for r in agent
                      if (r.get("interim_count") or 0) > 0)
    return [
        "",
        "生成段执行率：",
        f"- simple 行短答：{_len_stat(simple)}",
        f"- interim 覆盖：生成段>20s 的 {len(slow)} 行中发了 "
        f"{interim_slow} 行"
        + (f"（{interim_slow * 100 // len(slow)}%）"
           if slow else "")
        + f"；agent 行 interim 总使用 {interim_all}/{len(agent)}",
        f"- 守窗（guard）回复长度：{_len_stat(guard)}",
    ] + pool_lines(done)


def pool_lines(done):
    """守窗池维度：每槽轮次/占比/simple 占比/端到端中位 +
    均衡判定（handled_by guard:slotN；旧 guard 计 slot1）。"""
    lines = ["", "守窗池（负载均衡）："]
    slot_rows = {}
    for slot in (1, 2):
        marks = {f"guard:slot{slot}"} | ({"guard"} if slot == 1 else set())
        slot_rows[slot] = [r for r in done
                           if (r.get("handled_by") or "") in marks]
    try:
        sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core.pool_balance import balance_metrics
        metrics = balance_metrics({
            slot: [{**r, "simple": _is_simple(r)} for r in rows]
            for slot, rows in slot_rows.items()})
    except Exception:  # noqa: BLE001
        metrics = None
    for slot in (1, 2):
        rows = slot_rows[slot]
        vals = segment_values(rows, "create_time_ms", "replied_at")
        med = f"端到端中位{statistics.median(vals):.1f}s" if vals else "无样本"
        role = "快答" if slot == 1 else "干活"
        extra = ""
        if metrics and metrics["total"]:
            m = metrics["slots"][slot]
            extra = (f"，占比{m['share'] * 100:.0f}%"
                     f"，simple占{m['simple_share'] * 100:.0f}%")
        lines.append(f"- 槽{slot}（{role}）：{len(rows)} 轮{extra}，{med}")
    if metrics and metrics["imbalanced"]:
        lines.append("- 均衡判定：不均衡（总轮次≥10 且有槽占比<25%），"
                     "查路由/心跳，快答槽应优先吃 simple")
    elif metrics and metrics["total"] >= 10:
        lines.append("- 均衡判定：均衡")
    return lines


# ---- 异常自动诊断（2026-12-13 可定位升级）----
# 阈值（秒）：超限即分类。根因六类：排队/冷启动/生成长/
# 工具慢/发送重试/卡住未收尾。每条诊断给耗时+优化建议，
# 守则要求异常时主动向机主报这三件。
THRESHOLDS = {"queue": 5, "cold_claim": 20, "gen": 20,
              "tool": 15, "send": 5, "total": 30, "stuck": 300}

_ADVICE = {
    "排队": "守窗未命中或被长任务堵：查心跳新鲜度，必要时开槽2并行",
    "冷启动": "分身冷启动装载：保活守窗/预热，别让心跳过期",
    "生成长": "生成段长：simple短答、长任务先interim、查资料一次并行",
    "工具慢": "工具本身慢：先interim回执，长工具异步化或换快路径缓存",
    "发送重试": "发送失败重试：查send_error与接口限频，原文续发不改措辞",
    "卡住未收尾": "processing孤儿：清扫器已自动收尾/放回，查worker为何没reply",
    "审批等待": "等机主在 Muse App 批准：飞书已推通知卡，批准后结果推回；长等转后台不堵守窗",
    "守窗阻塞": "守窗被长阻塞占住：等授权/长工具转后台不堵守窗，并行槽放宽自动开槽2，看门狗60s进度/120s异常卡",
    "无人接": "无人接：心跳过期自动拉起守窗、双槽忙积压开临时槽、退避封顶30s；查守窗心跳与 hook 是否在跑",
}


def _seg(row, a, b):
    x, y = _ms(row, a), _ms(row, b)
    return (y - x) / 1000 if x and y and y >= x else None


def diagnose(row, events=None, now_ms=None):
    """单行诊断。返回 None（正常）或 dict：
    {id,total,cause,segments{名:秒},tools,advice}。
    触发：端到端>30s 或任一分段超阈值 或卡住。"""
    events = events or []
    now_ms = now_ms or int(time.time() * 1000)
    create = _ms(row, "create_time_ms")
    replied = _ms(row, "replied_at")
    total = ((replied - create) / 1000 if create and replied
             else (now_ms - create) / 1000 if create else 0)
    segs = {}
    for label, a, b in (("排队认领", "create_time_ms",
                         "first_claimed_at"),
                        ("生成", "first_claimed_at",
                         "reply_started_at"),
                        ("发送", "reply_started_at",
                         "send_receipt_at_ms")):
        v = _seg(row, a, b)
        if v is not None:
            segs[label] = round(v, 1)
    # 工具耗时：事件配对优先，旧行回落 worker_tool_at 段
    tools = []
    try:
        import sys as _sys
        _sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core.probe import tool_durations
        tools = [(n, round(d, 1))
                 for n, d in tool_durations(events)]
    except Exception:  # noqa: BLE001
        pass
    tool_total = sum(d for _n, d in tools)
    stuck = (row.get("status") in ("processing", "sending")
             and create and total > THRESHOLDS["stuck"])
    cause = None
    # 夜间休眠不算阻塞：排队认领扣掉休眠重叠，扣完不超阈值
    # 且无其它异常时不报（sleep 事件在 probe_events 可查）。
    _sleep_secs = 0.0
    try:
        sys.path.insert(0, BRIDGE_DIR)
        from feishu_bridge.core.night_sleep import sleep_overlap_secs
        _claim = _ms(row, "first_claimed_at") or now_ms
        _sleep_secs = sleep_overlap_secs(create, _claim)
    except Exception:  # noqa: BLE001
        pass
    if _sleep_secs:
        segs["夜间休眠"] = round(_sleep_secs, 1)
        if "排队认领" in segs:
            segs["排队认领"] = round(
                max(0.0, segs["排队认领"] - _sleep_secs), 1)
        total = max(0.0, total - _sleep_secs)
    _ap_wait = _ms(row, "approval_wait_at_ms")
    _ap_done = _ms(row, "approval_resolved_at_ms")
    _ap_secs = ((_ap_done - _ap_wait) / 1000 if _ap_wait and _ap_done
                else (now_ms - _ap_wait) / 1000 if _ap_wait else 0)
    if _ap_secs > 30:
        segs["审批等待"] = round(_ap_secs, 1)
        cause = "审批等待"
    elif any(e.get("event") == "no_receiver" for e in events):
        cause = "无人接"
    elif any(e.get("event") == "guard_blocked" for e in events) or (
            segs.get("排队认领", 0) > 60):
        cause = "守窗阻塞"
    elif stuck:
        cause = "卡住未收尾"
    elif (row.get("send_attempts") or 0) > 0 or any(
            e.get("event") == "send_retry" for e in events):
        if total > THRESHOLDS["total"] or segs.get("发送", 0) > THRESHOLDS["send"]:
            cause = "发送重试"
    if cause is None and tools and max(d for _n, d in tools) > THRESHOLDS["tool"]:
        cause = "工具慢"
    if cause is None and segs.get("生成", 0) > THRESHOLDS["gen"] \
            and tool_total < segs["生成"] * 0.5:
        cause = "生成长"
    if cause is None and segs.get("排队认领", 0) > THRESHOLDS["cold_claim"]:
        cause = "冷启动"
    if cause is None and segs.get("排队认领", 0) > THRESHOLDS["queue"]:
        cause = "排队"
    if cause is None and total > THRESHOLDS["total"]:
        if (row.get("reply_text") or "").strip() == "(已合并回复)":
            cause = "卡住未收尾"  # 合并行久等才被收尾
        elif segs.get("排队认领", 0) <= THRESHOLDS["queue"]:
            cause = "生成长"  # 认领快、慢在认领后
        else:
            cause = "生成长" if segs.get("生成", 0) >= segs.get(
                "排队认领", 0) else "排队"
    if cause is None:
        return None
    return {"id": row.get("id"), "total_s": round(total, 1),
            "cause": cause, "segments": segs, "tools": tools,
            "status": row.get("status"),
            "advice": _ADVICE[cause],
            "content": (row.get("content") or "")[:40]}


def anomaly_lines(db_path=DB_PATH, limit=30, now_ms=None):
    """最近异常清单（一键）：逐行诊断+事件时间线摘要。"""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        rows = [normalize(dict(r)) for r in conn.execute(
            "SELECT * FROM messages WHERE message_type!='card_action' "
            "ORDER BY id DESC LIMIT ?", (limit,))]
        events_by_row = {}
        try:
            for r in conn.execute(
                    "SELECT row_id,event,ts_ms,detail "
                    "FROM probe_events ORDER BY ts_ms"):
                events_by_row.setdefault(r[0], []).append(
                    {"event": r[1], "ts_ms": r[2],
                     "detail": r[3]})
        except sqlite3.Error:
            pass
        guard_events = events_by_row.get(0, [])[-5:]
    finally:
        conn.close()
    out = [f"## 异常清单（最近 {limit} 行）"]
    found = 0
    for row in rows:
        d = diagnose(row, events_by_row.get(row["id"], []),
                      now_ms)
        if not d:
            continue
        found += 1
        seg = " ".join(f"{k}{v}s" for k, v in d["segments"].items())
        tool = " ".join(f"{n}:{v}s" for n, v in d["tools"][:3])
        out.append(
            f"- id{d['id']} [{d['cause']}] 总{d['total_s']}s "
            f"{seg}" + (f" 工具[{tool}]" if tool else "")
            + f" | {d['content']}")
        out.append(f"  优化：{d['advice']}")
    if not found:
        out.append("- 无异常（端到端与分段均在阈值内）")
    if guard_events:
        out.append("守窗事件：" + " ".join(
            f"{e['event']}({e['detail']})" for e in guard_events))
    return out


def stuck_rows(rows, now_ms=None, threshold_s=180):
    now_ms = now_ms or int(time.time() * 1000)
    out = []
    for r in rows:
        if r.get("status") not in ("processing", "sending"):
            continue
        claim = _ms(r, "first_claimed_at") or int(
            r.get("claimed_at") or 0) * 1000
        age = (now_ms - claim) / 1000 if claim else None
        if age is not None and age > threshold_s:
            out.append((r["id"], r.get("message_type"),
                        r.get("status"), round(age)))
    return out


def build_report(db_path=DB_PATH, limit=30, now_ms=None):
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        cols = {r[1] for r in conn.execute(
            "PRAGMA table_info(messages)")}
        rows = [normalize(dict(r)) for r in conn.execute(
            "SELECT * FROM messages ORDER BY id DESC LIMIT ?",
            (limit,))]
        all_rows = [normalize(dict(r)) for r in conn.execute(
            "SELECT * FROM messages WHERE status IN "
            "('processing','sending','new') ORDER BY id")]
    finally:
        conn.close()
    done = [r for r in rows if r.get("status") == "done"
            and r.get("message_type") != "card_action"]
    lines = [f"## 延迟探针（最近 {limit} 行，主回复 done "
             f"{len(done)} 轮）", "",
             "| 分段 | 中位 | P90 | 样本 |", "|---|---|---|---|"]
    lines += summarize(done)
    lines += tier_lines(done)
    lines += execution_lines(done)
    for cls in ("旁聊守窗", "守窗命中", "冷启动", "fast-path"):
        sub = [r for r in done if classify(r) == cls]
        if not sub:
            continue
        total = segment_values(sub, "create_time_ms", "replied_at")
        gen = segment_values(
            sub, "first_claimed_at", "reply_started_at")
        lines.append(
            f"- {cls}：{len(sub)} 轮，端到端中位 "
            f"{statistics.median(total):.1f}s" if total else
            f"- {cls}：{len(sub)} 轮")
        if gen:
            lines.append(
                f"  认领→回复开始中位 {statistics.median(gen):.1f}s"
                f" / P90 {_pct(gen, 0.9):.1f}s")
    slow = sorted(
        done,
        key=lambda r: (_ms(r, "replied_at")
                       - _ms(r, "create_time_ms")),
        reverse=True)[:5]
    lines += ["", "慢轮 Top（端到端）："]
    for r in slow:
        total = (_ms(r, "replied_at")
                 - _ms(r, "create_time_ms")) / 1000
        claim = (_ms(r, "first_claimed_at")
                 - _ms(r, "create_time_ms")) / 1000 \
            if _ms(r, "first_claimed_at") else -1
        gen = (_ms(r, "reply_started_at")
               - _ms(r, "first_claimed_at")) / 1000 \
            if _ms(r, "reply_started_at") and _ms(
                r, "first_claimed_at") else -1
        lines.append(
            f"- id{r['id']} {r.get('message_type')} "
            f"总{total:.0f}s 认领前{claim:.0f}s 生成段{gen:.0f}s "
            f"{(r.get('content') or '')[:40]}")
    stuck = stuck_rows(all_rows, now_ms)
    lines += ["", f"卡住行告警（processing/sending 超 180s）："
              f"{len(stuck)}"]
    for sid, mtype, status, age in stuck:
        lines.append(f"- id{sid} {mtype} {status} 已 {age}s")
    lines += [""] + anomaly_lines(db_path, limit, now_ms)
    if "worker_first_action_at" not in cols:
        lines.append("注：worker 内部分段列尚未迁移，"
                     "重启服务后生效。")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="飞书桥延迟探针")
    parser.add_argument("--limit", type=int, default=30)
    parser.add_argument("--db", default=DB_PATH)
    parser.add_argument("--anomalies", action="store_true",
                        help="只输出最近异常清单")
    args = parser.parse_args(argv)
    if args.anomalies:
        print("\n".join(anomaly_lines(args.db, args.limit)))
    else:
        print(build_report(args.db, args.limit))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
