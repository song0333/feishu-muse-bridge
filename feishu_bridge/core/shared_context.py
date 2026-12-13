"""冷启动上下文快照 shared-context.md：生成 + 自动刷新。

来源：~/memory/<日期>.md（默认今天）+ ~/MEMORY.md 中与飞书/
通道/Marley 近况相关的行。飞书 worker 冷启动只读本快照 +
队列上下文，不读全量记忆；快照 6 小时新鲜，过期才读全量；
与长期记忆冲突时记忆赢（prompt 已写明）。

自动刷新（交互第二批）：ensure_fresh() 在快照缺失、超过
6 小时、或源记忆文件比快照新时原子重写；gateway 入队时
maybe_refresh_async() 节流触发（后台线程，不阻塞入队），
启动时与每小时维护线程也调用。密钥行整行跳过。
"""
import datetime
import os
import re
import threading
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))
HOME = os.path.expanduser("~")
OUT_PATH = os.path.join(BRIDGE_DIR, "shared-context.md")
KEYWORDS = ("飞书", "feishu", "通道", "桥", "Marley", "守窗",
            "流式", "快路径", "额度")
SECRET_RE = re.compile(
    r"(?i)(secret|token|api[_-]?key|password|passwd)\s*[:=]\s*\S+")
MAX_LINES = 80
MAX_CHARS = 6000
FRESH_SECS = 6 * 3600
# 入队触发节流：两次检查至少间隔这么久（stat 很便宜，但
# 避免每条消息都走一遍源文件 mtime 比较的无谓开销）。
CHECK_INTERVAL_SECS = 300

_lock = threading.Lock()
_last_check = 0.0


def _pick(path, limit):
    try:
        with open(path, encoding="utf-8") as f:
            lines = f.read().splitlines()
    except OSError:
        return []
    out = []
    for line in lines:
        s = line.strip()
        if not s or SECRET_RE.search(s):
            continue
        if any(k in s for k in KEYWORDS):
            out.append(s[:220])
    return out[-limit:]


def build(date_str=None, now=None, home=None):
    home = home or HOME
    now = now or datetime.datetime.now(
        datetime.timezone(datetime.timedelta(hours=8)))
    date_str = date_str or now.strftime("%Y-%m-%d")
    daily = _pick(os.path.join(home, "memory", f"{date_str}.md"), 40)
    memory = _pick(os.path.join(home, "MEMORY.md"), 10)
    stamp = now.strftime("%Y-%m-%d %H:%M %z")

    def render(daily_lines):
        return "\n".join([
            "# 飞书冷启动上下文快照（shared-context）",
            f"生成时间：{stamp}（Asia/Shanghai）；6 小时内新鲜，"
            "过期请读全量记忆；与长期记忆冲突时记忆赢。",
            "",
            f"## 近期决策与飞书近况（~/memory/{date_str}.md 相关行）",
            *(daily_lines or ["（当日无相关记录）"]),
            "",
            "## 长期记忆相关段（~/MEMORY.md）",
            *(memory or ["（无相关记录）"]),
            "",
        ])

    while len(render(daily)) > MAX_CHARS and len(daily) > 5:
        daily.pop(0)
    return render(daily)[:MAX_CHARS] + "\n"


def _source_paths(home=None, now=None):
    home = home or HOME
    now = now or datetime.datetime.now(
        datetime.timezone(datetime.timedelta(hours=8)))
    return [os.path.join(home, "memory",
                         f"{now.strftime('%Y-%m-%d')}.md"),
            os.path.join(home, "MEMORY.md")]


def needs_refresh(out_path=None, home=None, now_ts=None):
    """快照缺失 / 超 6 小时 / 源文件更新 -> True。"""
    out_path = out_path or OUT_PATH
    now_ts = time.time() if now_ts is None else now_ts
    try:
        out_mtime = os.path.getmtime(out_path)
    except OSError:
        return True
    if now_ts - out_mtime > FRESH_SECS:
        return True
    for src in _source_paths(home):
        try:
            if os.path.getmtime(src) > out_mtime:
                return True
        except OSError:
            continue
    return False


def ensure_fresh(out_path=None, home=None, now_ts=None):
    """需要时原子重写快照。返回是否重写。失败静默 False。"""
    out_path = out_path or OUT_PATH
    with _lock:
        if not needs_refresh(out_path, home, now_ts):
            return False
        try:
            text = build(home=home)
            tmp = out_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(text)
            os.replace(tmp, out_path)
            return True
        except OSError:
            return False


def maybe_refresh_async(out_path=None, home=None):
    """入队时节流触发后台刷新，不阻塞调用方。"""
    global _last_check
    now = time.time()
    if now - _last_check < CHECK_INTERVAL_SECS:
        return False
    _last_check = now
    threading.Thread(
        target=ensure_fresh, kwargs={"out_path": out_path,
                                     "home": home},
        daemon=True, name="shared-context-refresh").start()
    return True
