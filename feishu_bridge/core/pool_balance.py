"""池路由均衡（2026-12-14）：快答槽优先吃 simple。

探针实测槽2 接 50 轮、槽1 只 11 轮——旧软路由只过滤不排序，
槽2 行龄 5s 就抢 simple，快答槽反而闲。改法：
- 槽1：simple 排最前（行龄旧优先），长活行龄超 10s 兜底
  排 simple 之后（防槽2 死长活饿死，但不抢快答）。
- 槽2：长活排最前；simple 积压 ≥3 条或行龄超 15s 才分担
  （给槽1 留足窗口），分担时排长活之后。
- 槽3 临时槽（无人接治理开）：全接，simple 优先。
均衡指标 balance_metrics 供探针：每槽轮次/占比/simple 占比，
总轮次 ≥10 且任一槽占比 <25% 标不均衡。
"""
import time

FAST_FALLBACK_MS = 10_000    # 槽1兜底接长活的行龄阈值
WORK_SIMPLE_MS = 15_000      # 槽2分担 simple 的行龄阈值（原 5s）
WORK_SIMPLE_BACKLOG = 3      # simple 积压达此数槽2分担
IMBALANCE_MIN_TOTAL = 10
IMBALANCE_SHARE = 0.25


def _age(row, now_ms):
    c = row.get("create_time_ms") or 0
    return now_ms - c if c else 0


def route_rows(rows, slot, now_ms=None):
    """按槽过滤+排序本轮可认领行。空集=本槽不接继续守。"""
    if not rows:
        return []
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    simple = sorted((r for r in rows if r.get("simple")),
                    key=lambda r: -_age(r, now_ms))
    work = sorted((r for r in rows if not r.get("simple")),
                  key=lambda r: -_age(r, now_ms))
    if slot == 1:
        fallback = [r for r in work
                    if _age(r, now_ms) >= FAST_FALLBACK_MS]
        return simple + fallback
    if slot == 2:
        share = []
        if len(simple) >= WORK_SIMPLE_BACKLOG:
            share = simple
        else:
            share = [r for r in simple
                     if _age(r, now_ms) >= WORK_SIMPLE_MS]
        return work + share
    if slot == 3:
        return simple + work
    return list(rows)


def balance_metrics(slot_rows):
    """slot_rows: {slot: [row,...]}，row 带 simple 标记。
    返回 {total, slots:{slot:{rounds,share,simple_share}},
    imbalanced: bool}。"""
    total = sum(len(v) for v in slot_rows.values())
    slots = {}
    for slot, rows in sorted(slot_rows.items()):
        n = len(rows)
        simple_n = sum(1 for r in rows if r.get("simple"))
        slots[slot] = {
            "rounds": n,
            "share": (n / total) if total else 0.0,
            "simple_share": (simple_n / n) if n else 0.0,
        }
    imbalanced = (
        total >= IMBALANCE_MIN_TOTAL
        and any(s["share"] < IMBALANCE_SHARE
                for s in slots.values()))
    return {"total": total, "slots": slots,
            "imbalanced": imbalanced}
