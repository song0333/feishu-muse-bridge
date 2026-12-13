#!/usr/bin/env python3
"""快路径命令与确定性执行器（phase 2，P3a/P3b）。

用法（被 hook 调用，见 feishu-new-message.sh；progress 由 worker 调）：
    fast_path.py interim <row_id>       # 可能触发的 interim 回复（不 claim 行）
    fast_path.py card-action <row_id>   # 确定性执行卡片动作
    fast_path.py handle <row_id>        # 快路径命令：分类 → claim → 执行 → 回复
    fast_path.py progress <row_id> "<text>"  # 长任务进度（不 claim 行；
       # 5 分钟内最多发一次，每行最多 6 次；行已 done 时不发）
    fast_path.py stuck <row_id>         # 卡死告知（不 claim 行；每行只发一次）

退出码：
    0  已处理（interim 已发或无需发；卡片动作已完成终态，含失败态卡片；
       快路径命令已回复；progress/stuck 已发或无需发）
    1  出错（hook 静默，行由 claim 超时或下次轮询处理）
    2  未走快路径 / 未知动作类型（hook 回落唤醒 agent；仅 handle/card-action）

命令注册表（D-F3-04，表驱动）：P3a 首版只注册查天气；其余 4 个命令
（记一条、查状态、帮助、现在几点）在 P3a 扩容复核通过后加行。匹配用
锚定正则（D-F3-02），关键词包含不算匹配。

设计要点（开发文档 D-F3-09/D-F3-10/D-F3-11，R-F3-01）：
- interim：不 claim 行，行仍为 new；同一 message_id 只发一次
  （interim_sent 表去重）；失败不影响后续 worker 正常唤醒。
- 确定性执行器：先 claim（409 静默退出），再读 card_actions 表
  （done+result 直接复用，不重跑 CLI）；已知动作同步执行，全程硬
  上限 20 秒，超时即失败态、不回落 agent；未知动作类型返回 2。
- 幂等：confirm_create_task 用 trigger_message_id 作 client_token；
  失败 60 秒内不重跑 CLI（updated_at_ms 节流），防卡片 PATCH 失败
  时的重试风暴；CLI 失败只重试卡片更新，不重跑 CLI。
- 日志：每次处理写一行到 logs/fast_path.log（D-F3-06）。
"""

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.request
import urllib.error


try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))
except ImportError:
    pass

BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _resolve_db_path(raw=None):
    """QUEUE_DB 相对路径按桥目录解析，不按 cwd（2026-12-13 实测：
    .env 里 QUEUE_DB=messages.db，hook cwd 在 ~/workspace 时连到
    空库、card-action 每轮 rc1 被当已处理，行永远唤不醒）。"""
    raw = raw if raw is not None else os.environ.get("QUEUE_DB", "")
    if not raw:
        return os.path.join(BRIDGE_DIR, "messages.db")
    if os.path.isabs(raw):
        return raw
    return os.path.join(BRIDGE_DIR, raw)


DB_PATH = _resolve_db_path()
HOST = os.environ.get("QUEUE_API_HOST", "127.0.0.1")
PORT = int(os.environ.get("QUEUE_API_PORT", "8765"))
API_KEY = os.environ.get("QUEUE_API_KEY", "")
LOG_PATH = os.path.join(BRIDGE_DIR, "logs", "fast_path.log")


def _subprocess_env():
    """子进程环境：PYTHONPATH 指向桥根（-m 形式解析包用），其余继承当前环境。"""
    env = dict(os.environ)
    env["PYTHONPATH"] = BRIDGE_DIR + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    return env

# 执行器全程硬上限（秒）；create_task 子进程留 15 秒，余量给卡片更新。
EXECUTOR_TIMEOUT_SECS = 20
CLI_TIMEOUT_SECS = 15
# 同一卡片动作失败后，60 秒内不重跑 CLI（只重试卡片更新）。
FAILED_RETRY_BACKOFF_SECS = 60


# ---------------------------------------------------------------------------
# 基础：DB / queue_api HTTP / 日志
# ---------------------------------------------------------------------------
def _connect():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def _api(method, path, body=None):
    """调 queue_api，返回 (status, parsed_json)。"""
    req = urllib.request.Request(
        f"http://{HOST}:{PORT}{path}",
        method=method,
        data=json.dumps(body or {}).encode("utf-8") if body is not None else None,
        headers={
            "Content-Type": "application/json",
            "X-Api-Key": API_KEY,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8") or "{}")
        except (ValueError, UnicodeDecodeError):
            return e.code, {}
    except Exception as e:  # noqa: BLE001（连接失败等）
        return 0, {"error": str(e)}


def _claim(row_id):
    """认领并返回 (status, claim_token)；令牌须带回 reply/release。"""
    status, body = _api("POST", f"/queue/{row_id}/claim")
    return status, (body or {}).get("claim_token", "")


def _release(row_id, reason=None, claim_token=""):
    body = {"claim_token": claim_token}
    if reason:
        body["reason"] = reason
    status, _ = _api("POST", f"/queue/{row_id}/release", body)
    return status


def _card_done(row_id, card=None, claim_token=""):
    payload = {"claim_token": claim_token}
    if card is not None:
        payload["card"] = card
    status, body = _api("POST", f"/queue/{row_id}/card-done", payload)
    return status, body


def _reply(row_id, text, handled_by="", claim_token=""):
    """调 /reply 发回复；成功时写 handled_by（R-F3-12）。"""
    status, body = _api(
        "POST", f"/queue/{row_id}/reply",
        {"reply_text": text, "handled_by": handled_by,
         "claim_token": claim_token},
    )
    return status, body


# ---------------------------------------------------------------------------
# 快路径命令注册表（D-F3-04；P3a 首版只注册查天气，R-F3-15）
# ---------------------------------------------------------------------------
WEATHER_PATTERNS = [
    re.compile(r"^(?:查一下|查下|查|看一下|看看)?天气"
               r"(?:[：:\s](?P<city>.+?))?[？?。!！]*$"),
    # 「今天天气怎么样」「北京天气如何」「上海的天气呢」——
    # A 批扩围：此前只认锚定「查天气/天气」，日常问法全落空
    # （实测 hits=0）。城市组限 2-6 字且不含疑问词，防误命中
    # 「为什么天气这么热」这类真问题。
    re.compile(r"^(?:今天|明天|后天|现在)?"
               r"(?P<city>[\u4e00-\u9fff]{2,6}?)?的?天气"
               r"(?:怎么样|如何|咋样|呢)?[？?。!！]*$"),
    re.compile(r"^(?:今天|明天|后天|现在)(?:的)?天气"
               r"(?:怎么样|如何|咋样|呢)?[？?。!！]*$"),
    # 第五轮变体：下雨/带伞/冷热（天气回复含预报可答）
    re.compile(r"^(?:今天|明天|后天)?(?:会下雨吗|下雨吗|要带伞吗|需要带伞吗|冷不冷|热不热|多少度|气温多少)[？?。!！]*$"),
    re.compile(r"^(?:查一下|查下|看看)?(?:今天|明天|后天)?(?:的)?气温[？?。!！]*$"),
]
# 城市组出现这些词说明不是城市名（疑问/时间词），不命中。
_CITY_STOPWORDS = ("为什么", "怎么", "什么", "今天", "明天",
                   "后天", "现在", "外面", "这里", "那边")
# 城市名限长 20 字（R-F3-03）；超长视为参数无效，回落 agent。
MAX_CITY_LEN = 20

# 确定性查询白名单（A 批）：只扩不需要记忆/工具的查询——
# 时间/日期、桥状态、在吗。需要上下文的问题一律不命中。
TIME_PATTERNS = [
    re.compile(r"^(?:现在)?(?:几点|几点了|几点啦|什么时间|几点钟|报时|报个时)[？?。!！]*$"),
    re.compile(r"^(?:今天)?(?:几号|几月几号了?|星期几|周几|什么日期|哪天)"
               r"[？?。!！]*$"),
    re.compile(r"^(?:今天)?(?:几号星期几|星期几几号|几月几号星期几)"
               r"[？?。!！]*$"),
    re.compile(r"^现在几点几分[？?。!！]*$"),
]
# 速度第二轮扩围：明/后天日期（确定性计算）+ 简单寒暄确认。
# 全部锚定整句，带上下文/追问的一律不命中回落 worker。
DATE_OFFSET_PATTERNS = [
    (re.compile(r"^明天(?:是)?(?:几号|几月几号|星期几|周几)[？?。!！]*$"), 1),
    (re.compile(r"^后天(?:是)?(?:几号|几月几号|星期几|周几)[？?。!！]*$"), 2),
]
GREETING_PATTERNS = [
    (re.compile(r"^(?:你好|您好|hi|hello|哈喽)[呀啊。!！~～]*$",
                re.IGNORECASE), "你好，我在。有什么要我做的？"),
    (re.compile(r"^早上好[呀啊。!！~～]*$"), "早上好，今天有什么安排？"),
    (re.compile(r"^(?:中午好|下午好|晚上好)[呀啊。!！~～]*$"),
     "你好，我在。有什么要我做的？"),
    (re.compile(r"^(?:在干嘛|忙什么呢|睡了吗)[？?。!！~～]*$"),
     "在的，没睡。有什么要我做的？"),
    (re.compile(r"^(?:哈哈+|呵呵|嘿嘿)[。!！~～]*$"), "哈哈。"),
    (re.compile(r"^晚安[啦。!！~～]*$"), "晚安，早点休息。"),
    (re.compile(r"^(?:谢谢|感谢|辛苦了)[你啦啊。!！~～]*$"),
     "不客气。"),
    (re.compile(r"^(?:好的|好|收到|知道了|嗯|ok|OK)[。!！~～]*$"),
     "好。"),
]
# 简单计算（速度第三轮）：锚定整句的四则表达式，AST 白名单
# 安全求值（数字 + - * / // % ** 括号），不 eval、不调函数。
CALC_PATTERNS = [
    re.compile(r"^(?:计算|算一下|算算)?\s*"
               r"(?P<expr>[0-9(][0-9+\-*/().%\s]*[0-9)])"
               r"\s*(?:等于几|等于多少|是多少|=?)[？?。!！]*$"),
]
# 语义缓存/常见问答（精确匹配版）：只认整句锚定的身份/
# 能力/帮助类问题，答案确定性文案；不做近似匹配（近似
# 误命中会答非所问），带追问的一律回落 worker。
FAQ_PATTERNS = [
    (re.compile(r"^(?:你是谁|你叫什么|介绍一下你自己)[？?。!！]*$"),
     "我是 Marley，你的个人助理，飞书这边也是我。"),
    (re.compile(r"^(?:你能做什么|你有什么功能|帮助|help)[？?。!！]*$",
                re.IGNORECASE),
     "聊天、查资料、写东西、发语音/图片/文件、提醒和日报都可以找我；直接说要做什么就行。"),
]
STATUS_PATTERNS = [
    re.compile(r"^(?:桥|飞书桥)?(?:状态|运行状态|还活着吗|正常吗)"
               r"[？?。!！]*$"),
    re.compile(r"^(?:在吗|在不在|ping)[？?。!！]*$", re.IGNORECASE),
    re.compile(r"^(?:系统|桥|飞书桥)(?:还)?(?:正常吗|还好吗|没事吧)[？?。!！]*$"),
    re.compile(r"^(?:你还好吗|你没事吧)[？?。!！]*$"),
]
# 第七轮扩围（2026-12-13 机主在飞书选「扩大快路径」）：
# 只加确定性、无上下文依赖的整句锚定查询——中文数字四则、
# 百分比/打折、单位换算、周几日期、随机小工具、桥延迟。
# 带追问/指代（「西安呢」「刚才那个」）一律不命中。
LATENCY_PATTERNS = [
    re.compile(r"^(?:桥|飞书桥)?(?:延迟|延迟探针|回复速度|速度探针)"
               r"(?:怎么样|如何)?[？?。!！]*$"),
]
EXTRA_GREETING_PATTERNS = [
    (re.compile(r"^(?:吃了吗|吃饭了吗)[？?。!！~～]*$"),
     "我不用吃饭，你吃好就行。有什么要我做的？"),
    (re.compile(r"^(?:干嘛呢|忙不忙|累不累)[？?。!！~～]*$"),
     "在守着呢，不忙。有什么要我做的？"),
    (re.compile(r"^(?:拜拜|再见|回头聊)[啦。!！~～]*$"),
     "拜拜，有事随时喊我。"),
    (re.compile(r"^(?:你几岁了|你多大了)[？?。!！]*$"),
     "我没有年龄，刚上线不久，状态正好。"),
]
CN_CALC_PATTERN = re.compile(
    r"^(?P<a>[零一二三四五六七八九十百千两]+)"
    r"(?P<op>加|减|乘以|乘|除以|除)"
    r"(?P<b>[零一二三四五六七八九十百千两]+)"
    r"(?:等于几|等于多少|是多少)?[？?。!！]*$")
PERCENT_PATTERNS = [
    re.compile(r"^(?P<base>\d+(?:\.\d+)?)的"
               r"(?P<p>\d+(?:\.\d+)?)%(?:是多少)?[？?。!！]*$"),
    re.compile(r"^(?P<p>\d+(?:\.\d+)?)%的"
               r"(?P<base>\d+(?:\.\d+)?)(?:是多少)?[？?。!！]*$"),
]
DISCOUNT_PATTERN = re.compile(
    r"^(?P<price>\d+(?:\.\d+)?)元?打"
    r"(?P<z>[一二三四五六七八九]|\d+(?:\.\d+)?)折"
    r"(?:多少钱|是多少|后多少钱)?[？?。!！]*$")
UNIT_PATTERN = re.compile(
    r"^(?P<v>\d+(?:\.\d+)?)"
    r"(?P<u>公里|千米|米|公斤|千克|斤|小时|分钟|秒|摄氏度|华氏度)"
    r"(?:等于|是)多少"
    r"(?P<to>公里|千米|米|公斤|千克|斤|小时|分钟|秒|摄氏度|华氏度)"
    r"[？?。!！]*$")
WEEKDAY_DATE_PATTERN = re.compile(
    r"^(?P<which>下周|这周|本周)(?P<wd>[一二三四五六日天])"
    r"(?:是)?(?:几号|几月几号)?[？?。!！]*$")
YEAR_PATTERNS = [
    (re.compile(r"^今年(?:是)?第几天[？?。!！]*$"), "day_of_year"),
    (re.compile(r"^今年(?:还剩|还有)多少天[？?。!！]*$"), "year_left"),
    (re.compile(r"^(?:距离|离)元旦(?:还有)?多少天[？?。!！]*$"),
     "to_new_year"),
    (re.compile(r"^这个月(?:还剩|还有)多少天[？?。!！]*$"),
     "month_left"),
]
RANDOM_PATTERNS = [
    (re.compile(r"^(?:抛个?硬币|扔个?硬币)[吧。!！~～]*$"), "coin"),
    (re.compile(r"^(?:掷个?骰子|扔个?骰子|摇个?骰子)[吧。!！~～]*$"),
     "dice"),
    (re.compile(r"^(?:来个?|给我个?)?随机数[吧。!！~～]*$"), "number"),
]


def match_command(text):
    """锚定正则匹配。命中返回 (命令名, 参数 dict)，否则 None。

    归一化复用 intent_classifier.normalize_text（剥引用前缀与 @ 占位符）。
    """
    from feishu_bridge.tools.intent_classifier import normalize_text

    text = normalize_text(text)
    for pat in WEATHER_PATTERNS:
        m = pat.match(text)
        if m:
            city = (m.groupdict().get("city") or "").strip()
            if len(city) > MAX_CITY_LEN or \
                    any(w in city for w in _CITY_STOPWORDS):
                continue
            return ("weather", {"city": city or "上海"})
    for pat in TIME_PATTERNS:
        if pat.match(text):
            return ("time", {})
    for pat, offset in DATE_OFFSET_PATTERNS:
        if pat.match(text):
            return ("date_offset", {"offset": offset})
    for pat, reply in GREETING_PATTERNS:
        if pat.match(text):
            return ("greeting", {"reply": reply})
    for pat, reply in FAQ_PATTERNS:
        if pat.match(text):
            return ("greeting", {"reply": reply})
    for pat in STATUS_PATTERNS:
        if pat.match(text):
            return ("status", {})
    for pat in LATENCY_PATTERNS:
        if pat.match(text):
            return ("latency", {})
    for pat, reply in EXTRA_GREETING_PATTERNS:
        if pat.match(text):
            return ("greeting", {"reply": reply})
    m = CN_CALC_PATTERN.match(text)
    if m:
        return ("cn_calc", m.groupdict())
    for pat in PERCENT_PATTERNS:
        m = pat.match(text)
        if m:
            return ("percent", m.groupdict())
    m = DISCOUNT_PATTERN.match(text)
    if m:
        return ("discount", m.groupdict())
    m = UNIT_PATTERN.match(text)
    if m:
        return ("unit", m.groupdict())
    m = WEEKDAY_DATE_PATTERN.match(text)
    if m:
        return ("weekday_date", m.groupdict())
    for pat, kind in YEAR_PATTERNS:
        if pat.match(text):
            return ("year_info", {"kind": kind})
    for pat, kind in RANDOM_PATTERNS:
        if pat.match(text):
            return ("random", {"kind": kind})
    for pat in CALC_PATTERNS:
        m = pat.match(text)
        if m and any(op in m.group("expr") for op in "+-*/%"):
            return ("calc", {"expr": m.group("expr").strip()})
    return None


def _time_reply():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    week = "一二三四五六日"[now.weekday()]
    return (f"现在是 {now:%Y-%m-%d} 星期{week} {now:%H:%M}"
            f"（Asia/Shanghai）。")


def _date_offset_reply(offset):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    day = datetime.now(ZoneInfo("Asia/Shanghai")) + timedelta(days=offset)
    week = "一二三四五六日"[day.weekday()]
    label = "明天" if offset == 1 else "后天"
    return f"{label}是 {day:%Y-%m-%d} 星期{week}。"


def _status_reply():
    """桥状态：长连接 + 队列积压 + 守窗心跳，纯本地读。"""
    lines = ["飞书桥状态："]
    try:
        with open(os.path.join(BRIDGE_DIR, "wss_status.json"),
                  encoding="utf-8") as f:
            wss = json.load(f)
        lines.append("长连接：" + ("已连接" if wss.get("connected")
                                   else "未连接"))
    except (OSError, ValueError):
        lines.append("长连接：状态文件读不到")
    try:
        conn = _connect()
        try:
            counts = dict(conn.execute(
                "SELECT status, COUNT(*) FROM messages "
                "WHERE status IN ('new','processing','send_failed') "
                "GROUP BY status").fetchall())
        finally:
            conn.close()
        lines.append(
            f"队列：待处理 {counts.get('new', 0)}、"
            f"处理中 {counts.get('processing', 0)}、"
            f"发送失败待重试 {counts.get('send_failed', 0)}")
    except Exception:  # noqa: BLE001（状态查询失败如实说）
        lines.append("队列：读不到")
    from feishu_bridge.core import worker_heartbeat
    lines.append("守窗 worker：" + (
        "在守（连发秒接）" if worker_heartbeat.is_fresh()
        else "未守窗（下一条冷启动）"))
    return "\n".join(lines)


def _calc_reply(expr):
    """安全求值：AST 只允许数字常量与四则/取模/乘方/一元正负，
    长度/节点/指数/结果全设上限，非法抛 ValueError 回落 worker。"""
    import ast
    expr = (expr or "").strip()
    if not expr or len(expr) > 60:
        raise ValueError("expr too long")
    tree = ast.parse(expr, mode="eval")
    if sum(1 for _ in ast.walk(tree)) > 40:
        raise ValueError("expr too complex")
    ops = {ast.Add: lambda a, b: a + b, ast.Sub: lambda a, b: a - b,
           ast.Mult: lambda a, b: a * b, ast.Div: lambda a, b: a / b,
           ast.FloorDiv: lambda a, b: a // b,
           ast.Mod: lambda a, b: a % b, ast.Pow: lambda a, b: a ** b}

    def ev(node):
        if isinstance(node, ast.Expression):
            return ev(node.body)
        if isinstance(node, ast.Constant) and \
                isinstance(node.value, (int, float)):
            return node.value
        if isinstance(node, ast.UnaryOp) and isinstance(
                node.op, (ast.UAdd, ast.USub)):
            v = ev(node.operand)
            return v if isinstance(node.op, ast.UAdd) else -v
        if isinstance(node, ast.BinOp) and type(node.op) in ops:
            a, b = ev(node.left), ev(node.right)
            if isinstance(node.op, ast.Pow) and (
                    abs(b) > 10 or abs(a) > 10000):
                raise ValueError("pow too big")
            return ops[type(node.op)](a, b)
        raise ValueError(f"disallowed node {type(node).__name__}")

    try:
        result = ev(tree)
    except ZeroDivisionError:
        raise ValueError('division by zero')
    if isinstance(result, float) and result.is_integer():
        result = int(result)
    if isinstance(result, float):
        result = round(result, 10)
    return f"{expr} = {result}"



# ---------------------------------------------------------------------------
# 快路径答案缓存（速度第四轮，分层目标②：命中 <1s）
# fast_path 是短命进程，缓存必须落文件。仅 hook 传
# FEISHU_FAST_CACHE=1 时启用（离线测试默认关，防串扰）；
# 天气 TTL 600s（按城市）、桥状态 TTL 30s。命中回复标注
# 数据时间；过期/损坏/键不符一律当未命中重新取，绝不拿
# 旧城市/旧状态冒充。缓存文件 0600、原子替换、不含凭证。
# ---------------------------------------------------------------------------
FAST_CACHE_TTLS = {"weather": 600, "status": 30}


def _fast_cache_path():
    return os.environ.get("FEISHU_FAST_CACHE_PATH") or os.path.join(
        BRIDGE_DIR, "fast_path_cache.json")


def _fast_cache_enabled():
    return os.environ.get("FEISHU_FAST_CACHE") == "1"


def _cache_key(name, params):
    if name == "weather":
        city = ((params or {}).get("city") or "上海").strip() or "上海"
        return f"weather:{city}"
    return name


def _cache_read(name, params, now=None):
    """命中返回 (text, fetched_at_epoch)；未命中/过期/损坏 None。"""
    if not _fast_cache_enabled() or name not in FAST_CACHE_TTLS:
        return None
    now = time.time() if now is None else now
    try:
        with open(_fast_cache_path(), encoding="utf-8") as f:
            data = json.load(f)
        entry = data[_cache_key(name, params)]
        fetched_at = float(entry["fetched_at"])
        text = entry["text"]
        if not isinstance(text, str) or not text:
            return None
        if now - fetched_at > FAST_CACHE_TTLS[name] or fetched_at > now:
            return None
        return text, fetched_at
    except Exception:  # noqa: BLE001（缓存损坏当未命中）
        return None


def _cache_write(name, params, text, now=None):
    if not _fast_cache_enabled() or name not in FAST_CACHE_TTLS:
        return
    now = time.time() if now is None else now
    path = _fast_cache_path()
    try:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                data = {}
        except Exception:  # noqa: BLE001
            data = {}
        # 顺手清过期条目，防文件无限长。
        data = {k: v for k, v in data.items()
                if isinstance(v, dict)
                and now - float(v.get("fetched_at") or 0) <= 600}
        data[_cache_key(name, params)] = {
            "text": text, "fetched_at": now}
        tmp = f"{path}.tmp{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except Exception:  # noqa: BLE001（写缓存失败不阻塞回复）
        pass


def _freshness_suffix(fetched_at, hit):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    stamp = datetime.fromtimestamp(
        fetched_at, ZoneInfo("Asia/Shanghai")).strftime("%H:%M")
    return f"\n（数据时间 {stamp}，{'缓存' if hit else '刚更新'}）"


_CN_DIGITS = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3,
              "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}
_CN_UNITS = {"十": 10, "百": 100, "千": 1000}


def _cn_number(text):
    """中文数字（千以内）转 int；非法抛 ValueError 回落 worker。"""
    if not text or len(text) > 8:
        raise ValueError("cn number too long")
    total, current = 0, 0
    for ch in text:
        if ch in _CN_DIGITS:
            current = _CN_DIGITS[ch]
        elif ch in _CN_UNITS:
            total += (current or 1) * _CN_UNITS[ch]
            current = 0
        else:
            raise ValueError(f"bad cn digit {ch}")
    return total + current


def _fmt_num(v):
    if isinstance(v, float):
        if v.is_integer():
            return str(int(v))
        return str(round(v, 6)).rstrip("0").rstrip(".")
    return str(v)


def _cn_calc_reply(params):
    a, b = _cn_number(params["a"]), _cn_number(params["b"])
    op = params["op"]
    if op == "加":
        r, sym = a + b, "+"
    elif op == "减":
        r, sym = a - b, "-"
    elif op in ("乘", "乘以"):
        r, sym = a * b, "×"
    else:
        if b == 0:
            raise ValueError("division by zero")
        r, sym = a / b, "÷"
    return f"{a} {sym} {b} = {_fmt_num(r)}"


def _percent_reply(params):
    base, p = float(params["base"]), float(params["p"])
    return (f"{_fmt_num(base)} 的 {_fmt_num(p)}% = "
            f"{_fmt_num(base * p / 100)}")


def _discount_reply(params):
    price = float(params["price"])
    z_raw = params["z"]
    z = _CN_DIGITS[z_raw] if z_raw in _CN_DIGITS else float(z_raw)
    if not 0 < z <= 10:
        raise ValueError("discount out of range")
    return (f"{_fmt_num(price)} 元打 {_fmt_num(z)} 折 = "
            f"{_fmt_num(price * z / 10)} 元")


_UNIT_FACTORS = {  # 归一到基准单位：米 / 斤 / 秒
    "公里": ("len", 1000.0), "千米": ("len", 1000.0),
    "米": ("len", 1.0),
    "公斤": ("weight", 2.0), "千克": ("weight", 2.0),
    "斤": ("weight", 1.0),
    "小时": ("time", 3600.0), "分钟": ("time", 60.0),
    "秒": ("time", 1.0),
}


def _unit_reply(params):
    v, u, to = float(params["v"]), params["u"], params["to"]
    if u in ("摄氏度", "华氏度") or to in ("摄氏度", "华氏度"):
        if u == "摄氏度" and to == "华氏度":
            r = v * 9 / 5 + 32
        elif u == "华氏度" and to == "摄氏度":
            r = (v - 32) * 5 / 9
        elif u == to:
            r = v
        else:
            raise ValueError("unit mismatch")
        return f"{_fmt_num(v)}{u} = {_fmt_num(r)}{to}"
    kind_u, f_u = _UNIT_FACTORS[u]
    kind_to, f_to = _UNIT_FACTORS[to]
    if kind_u != kind_to:
        raise ValueError("unit mismatch")
    return f"{_fmt_num(v)}{u} = {_fmt_num(v * f_u / f_to)}{to}"


def _weekday_date_reply(params):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    now = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    target = "一二三四五六日".index(
        "日" if params["wd"] == "天" else params["wd"])
    monday = now - timedelta(days=now.weekday())
    if params["which"] == "下周":
        monday += timedelta(days=7)
    day = monday + timedelta(days=target)
    return (f"{params['which']}{params['wd']}是 "
            f"{day:%Y-%m-%d}。")


def _year_info_reply(kind):
    import calendar
    from datetime import date, datetime
    from zoneinfo import ZoneInfo
    today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    if kind == "day_of_year":
        return (f"今天是 {today.year} 年的第 "
                f"{today.timetuple().tm_yday} 天。")
    if kind == "year_left":
        last = date(today.year, 12, 31)
        return (f"{today.year} 年还剩 {(last - today).days} 天"
                f"（不含今天）。")
    if kind == "to_new_year":
        nxt = date(today.year + 1, 1, 1)
        return f"距离元旦还有 {(nxt - today).days} 天。"
    last_day = calendar.monthrange(today.year, today.month)[1]
    return (f"这个月还剩 {last_day - today.day} 天（不含今天）。")


def _random_reply(kind):
    import random
    if kind == "coin":
        return f"抛出来是：{random.choice(['正面', '反面'])}。"
    if kind == "dice":
        return f"掷出来是：{random.randint(1, 6)} 点。"
    return f"随机数（1-100）：{random.randint(1, 100)}。"


def _latency_reply():
    """桥延迟速览：最近 30 条 done 的端到端中位 + 通道分布，
    纯本地读；列缺失/无样本如实说。"""
    import statistics
    try:
        conn = _connect()
        try:
            rows = conn.execute(
                "SELECT handled_by, create_time_ms, replied_at "
                "FROM messages WHERE status='done' "
                "AND message_type='text' ORDER BY id DESC "
                "LIMIT 30").fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return "延迟数据暂时读不到。"
    totals = [(r[2] - r[1]) / 1000 for r in rows
              if r[1] and r[2] and r[2] >= r[1]]
    if not totals:
        return "最近还没有可统计的回复样本。"
    fast = sum(1 for r in rows
               if (r[0] or "").startswith("fast-path"))
    guard = sum(1 for r in rows if r[0] == "guard")
    return (f"最近 {len(totals)} 条回复端到端中位 "
            f"{statistics.median(totals):.1f} 秒；"
            f"其中快路径 {fast} 条、守窗 {guard} 条。")


def execute_command(name, params):
    """执行命令并返回回复文本。失败抛异常（调用方负责 release + 回落）。"""
    if name == "weather":
        hit = _cache_read(name, params)
        if hit:
            return hit[0] + _freshness_suffix(hit[1], True)
        from feishu_bridge.tools.get_weather import get_weather

        text = get_weather(params.get("city") or "上海")
        now = time.time()
        _cache_write(name, params, text, now=now)
        if _fast_cache_enabled():
            return text + _freshness_suffix(now, False)
        return text
    if name == "time":
        return _time_reply()
    if name == "date_offset":
        return _date_offset_reply(int(params.get("offset") or 1))
    if name == "greeting":
        return params.get("reply") or "你好，我在。"
    if name == "status":
        hit = _cache_read(name, params)
        if hit:
            return hit[0] + _freshness_suffix(hit[1], True)
        text = _status_reply()
        now = time.time()
        _cache_write(name, params, text, now=now)
        if _fast_cache_enabled():
            return text + _freshness_suffix(now, False)
        return text
    if name == "latency":
        return _latency_reply()
    if name == "cn_calc":
        return _cn_calc_reply(params)
    if name == "percent":
        return _percent_reply(params)
    if name == "discount":
        return _discount_reply(params)
    if name == "unit":
        return _unit_reply(params)
    if name == "weekday_date":
        return _weekday_date_reply(params)
    if name == "year_info":
        return _year_info_reply(params.get("kind") or "")
    if name == "random":
        return _random_reply(params.get("kind") or "")
    if name == "calc":
        return _calc_reply(params.get("expr") or "")
    raise ValueError(f"unknown fast-path command: {name}")


def _cmd_control(row_id, row, control, elapsed_ms):
    """控制命令 /stop、/new。

    先 claim 本行（409 静默退出），再执行、再 /reply；任一步失败都
    release 回落 worker，不留半截状态。
    - /stop：把同一会话里正在处理（processing）的行置为 cancelled——
      它们的 worker 随后 /reply 会拿 409，等于停掉了；残留的 Typing
      由 maintenance.sweep_ack_reactions 定期清理。
    - /new：把 chat_context_cutoff 写到本行 id（与 /clear 同款），
      之后 read_context 只读本行之后的记录。
    """
    status, claim_token = _claim(row_id)
    if status == 409:
        _log("handle", row_id, "skipped", "claim 409", ms=elapsed_ms())
        return 0
    if status != 200:
        _log("handle", row_id, "error", f"claim {status}", ms=elapsed_ms())
        return 1
    chat_id = row["chat_id"]
    if control == "/stop":
        conn = _connect()
        try:
            conn.execute(
                "UPDATE messages SET status='cancelled'"
                " WHERE chat_id=? AND status='processing' AND id!=?",
                (chat_id, row_id),
            )
            conn.commit()
        finally:
            conn.close()
        reply_text = "已停止当前任务。"
    else:  # /new
        conn = _connect()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO chat_context_cutoff"
                " (chat_id, cutoff_id) VALUES (?, ?)",
                (chat_id, row_id),
            )
            conn.commit()
        finally:
            conn.close()
        reply_text = "好的，已开始一段新对话，之前的上下文不再参考。"
    rstatus, body = _reply(row_id, reply_text, handled_by="fast-path:control",
                           claim_token=claim_token)
    if rstatus == 200 and (body or {}).get("sent_to_feishu"):
        _log("handle", row_id, "done", control, ms=elapsed_ms())
        return 0
    _release(row_id, reason="fast_path_failed", claim_token=claim_token)
    _log("handle", row_id, "fallback",
         f"{control}: reply {rstatus}", ms=elapsed_ms())
    return 2


def cmd_handle(row_id):
    """快路径命令处理（D-F3-05）。

    0 已回复；1 出错（hook 静默）；2 未走快路径（hook 唤醒 worker）。
    流程：资格检查（仅 new/text、非回补、未失败过）→ 匹配 → claim
    （409 静默退出）→ 执行（8 秒超时在 get_weather 内）→ /reply；
    任一步失败（参数无效、后端失败、回复失败、超时）都先 release
    （reason=fast_path_failed，写 fast_path_failed_at）再返回 2，
    由 hook 在同一轮询周期内唤醒 worker；飞书里不留失败痕迹。
    """
    t0 = time.time()

    def elapsed_ms():
        return int((time.time() - t0) * 1000)

    conn = _connect()
    try:
        row = conn.execute(
            "SELECT message_id, chat_id, open_id, message_type, content,"
            " source, fast_path_failed_at, status FROM messages WHERE id=?",
            (row_id,),
        ).fetchone()
    finally:
        conn.close()
    if not row:
        _log("handle", row_id, "error", "row not found", ms=elapsed_ms())
        return 1
    # 资格检查：只处理 status='new' 的 text 行；send_failed 的行不分类
    # （已有 agent 生成的回复，断点续发优先）；回补消息不进快路径
    # （旧消息按当前时间回答会错）；失败过的行只走 agent（D-F3-02/03）。
    if row["status"] != "new" or (row["message_type"] or "") != "text":
        return 2
    # 控制命令 /stop、/new 先于一切——它们不是查询，
    # 回补来的也照办（停掉的任务、清掉的上下文都以当前状态为准）。
    from feishu_bridge.tools.intent_classifier import normalize_text
    control = normalize_text(row["content"] or "")
    # 常驻菜单发送文本型别名（2026-12-13）：新话题/停止同
    # /new、/stop，机主校验同路。
    control = {"新话题": "/new", "停止": "/stop"}.get(control, control)
    if control in ("/stop", "/new"):
        # Marley P1-6：控制命令只认机主。非机主发送的 /stop /new
        # 直接取消本行、不执行、不回复，也不回落 worker（防注入执行）。
        from feishu_bridge.core.guard import is_owner
        if not is_owner(row["open_id"] or ""):
            conn = _connect()
            try:
                conn.execute(
                    "UPDATE messages SET status='cancelled', claim_token=''"
                    " WHERE id=? AND status='new'", (row_id,))
                conn.commit()
            finally:
                conn.close()
            _log("handle", row_id, "rejected",
                 f"{control} from non-owner", ms=elapsed_ms())
            return 0
        return _cmd_control(row_id, row, control, elapsed_ms)
    if (row["source"] or "") == "backfill":
        return 2
    if row["fast_path_failed_at"]:
        return 2
    # interim 并入 handle（hook 瘦身）：命中 interim 触发词先发
    # 一句稍等再返回 2 唤醒 worker，省一次进程 spawn。
    if match_interim(row["content"] or ""):
        cmd_interim(row_id)
        return 2
    matched = match_command(row["content"] or "")
    if not matched:
        return 2
    name, params = matched
    # 天气异步（hook 瘦身）：天气查询最长 8 秒，串行会堵同批
    # 其它行唤醒；hook 传 FEISHU_FAST_ASYNC_WEATHER=1 时脱离
    # 进程后台跑 handle 本行（claim 围栏防重复），立即返回 0。
    if name == "weather" and \
            os.environ.get("FEISHU_FAST_ASYNC_WEATHER") == "1" and \
            os.environ.get("FEISHU_FAST_ASYNC_CHILD") != "1":
        env = dict(os.environ, FEISHU_FAST_ASYNC_CHILD="1")
        subprocess.Popen(
            [sys.executable, "-m", "feishu_bridge.tools.fast_path",
             "handle", str(row_id)],
            env=env, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)
        _log("handle", row_id, "async", "weather",
             ms=elapsed_ms())
        return 0
    # 先 claim：409 表示另一实例已在处理，静默退出。
    status, claim_token = _claim(row_id)
    if status == 409:
        _log("handle", row_id, "skipped", "claim 409", ms=elapsed_ms())
        return 0
    if status != 200:
        _log("handle", row_id, "error", f"claim {status}", ms=elapsed_ms())
        return 1
    try:
        reply_text = execute_command(name, params)
    except Exception as e:  # noqa: BLE001（未知城市/接口失败/超时）
        _release(row_id, reason="fast_path_failed", claim_token=claim_token)
        _log("handle", row_id, "fallback", f"{name}: {e}", ms=elapsed_ms())
        return 2
    if elapsed_ms() > (EXECUTOR_TIMEOUT_SECS - 2) * 1000:
        _release(row_id, reason="fast_path_failed", claim_token=claim_token)
        _log("handle", row_id, "fallback", f"{name}: timeout",
             ms=elapsed_ms())
        return 2
    handled = f"fast-path:{name}" + (
        ":cache" if "，缓存）" in reply_text else "")
    rstatus, body = _reply(row_id, reply_text, handled_by=handled,
                           claim_token=claim_token)
    if rstatus == 200 and (body or {}).get("sent_to_feishu"):
        _log("handle", row_id, "done", name, ms=elapsed_ms())
        return 0
    _release(row_id, reason="fast_path_failed", claim_token=claim_token)
    _log("handle", row_id, "fallback",
         f"{name}: reply {rstatus}", ms=elapsed_ms())
    return 2


def _rotate_log_if_needed():
    """日期变化时轮转日志（D-F3-06）：旧日志重命名为
    fast_path_YYYY-MM-DD.log，删 7 天前的。"""
    log_dir = os.path.dirname(LOG_PATH)
    if not os.path.exists(LOG_PATH):
        return
    try:
        with open(LOG_PATH, "r", encoding="utf-8") as f:
            lines = f.readlines()
    except OSError:
        return
    if not lines:
        return
    last_date = lines[-1].split("T", 1)[0]
    today = time.strftime("%Y-%m-%d")
    if last_date == today or not last_date:
        return
    rotated = os.path.join(log_dir, f"fast_path_{last_date}.log")
    try:
        os.rename(LOG_PATH, rotated)
    except OSError:
        return  # 另一进程已轮转
    cutoff = time.strftime(
        "%Y-%m-%d", time.localtime(time.time() - 7 * 86400))
    try:
        for name in os.listdir(log_dir):
            if name.startswith("fast_path_") and name.endswith(".log"):
                if name[len("fast_path_"):-len(".log")] < cutoff:
                    os.remove(os.path.join(log_dir, name))
    except OSError:
        pass


def _update_daily_summary():
    """按当日日志重算汇总文件 logs/fast_path_daily_YYYY-MM-DD.json
    （D-F3-06）：命中数、回落数、回落原因分类；回落率单日超过 50%
    时 alert=true。数字直接取自日志，保证一致。"""
    log_dir = os.path.dirname(LOG_PATH)
    today = time.strftime("%Y-%m-%d")
    summary = {
        "date": today, "hits": 0, "fallbacks": 0,
        "fallback_reasons": {}, "interim_sent": 0,
        "card_action_done": 0, "card_action_fallback": 0,
        "progress_sent": 0, "stuck_sent": 0,
        "alert": False,
    }
    try:
        with open(LOG_PATH, "r", encoding="utf-8") as f:
            lines = f.readlines()
    except OSError:
        lines = []
    for line in lines:
        if not line.startswith(today):
            continue
        parts = dict(
            kv.split("=", 1) for kv in line.split()
            if "=" in kv and len(kv.split("=", 1)) == 2
        )
        command = parts.get("command", "")
        result = parts.get("result", "")
        reason = parts.get("reason", "")
        if command == "handle" and result == "done":
            summary["hits"] += 1
        elif command == "handle" and result == "fallback":
            summary["fallbacks"] += 1
            key = reason.split(":", 1)[0] if reason else "unknown"
            summary["fallback_reasons"][key] = (
                summary["fallback_reasons"].get(key, 0) + 1)
        elif command == "interim" and result == "sent":
            summary["interim_sent"] += 1
        elif command == "progress" and result == "sent":
            summary["progress_sent"] += 1
        elif command == "stuck" and result == "sent":
            summary["stuck_sent"] += 1
        elif command == "card-action" and result == "done":
            summary["card_action_done"] += 1
        elif command == "card-action" and result == "fallback":
            summary["card_action_fallback"] += 1
    total = summary["hits"] + summary["fallbacks"]
    if total > 0 and summary["fallbacks"] / total > 0.5:
        summary["alert"] = True
    path = os.path.join(log_dir, f"fast_path_daily_{today}.json")
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
    except OSError:
        pass


def _log(command, row_id, result, reason="", ms=None):
    """每次处理写一行日志（D-F3-06）：时间戳、命令、行 id、结果、原因、耗时。"""
    os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
    _rotate_log_if_needed()
    line = (
        f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} command={command} "
        f"row_id={row_id} result={result} reason={reason} "
        f"ms={ms if ms is not None else ''}\n"
    )
    with open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(line)
    _update_daily_summary()


def _now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------------------
# 长任务进度与卡死告知——与 interim 同款“不 claim 行、
# 直接调 gateway.send_text 发文本”机制，区别在去重表与节流：
# - progress_sent：每行进度记录（message_id, sent_at_ms），5 分钟内
#   最多发一次，每行最多 6 次；表由本模块自建（CREATE TABLE IF NOT
#   EXISTS），不依赖 DB 迁移，hook 不读此表，无部署顺序问题。
# - stuck_sent：每行只发一次的卡死告知（message_id 主键）。
# ---------------------------------------------------------------------------
PROGRESS_MIN_INTERVAL_SECS = 60
# 新形态：无处理中卡时长任务最多一句阶段文本，且满 60 秒才发。
PROGRESS_TEXT_MIN_AGE_SECS = 60
PROGRESS_MAX_PER_ROW = 3
MAX_PROGRESS_TEXT_LEN = 200


def _ensure_notice_tables(conn):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS progress_sent ("
        " message_id TEXT NOT NULL, sent_at_ms INTEGER NOT NULL DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS stuck_sent ("
        " message_id TEXT PRIMARY KEY, sent_at_ms INTEGER NOT NULL DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS long_progress_sent ("
        " message_id TEXT NOT NULL, sent_at_ms INTEGER NOT NULL DEFAULT 0)"
    )


def _send_text_no_claim(row_id):
    """读行并返回 (chat_id, message_id, content, status)，行不存在返回 None。"""
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT chat_id, message_id, content, status, open_id "
            "FROM messages WHERE id=?",
            (row_id,),
        ).fetchone()
    finally:
        conn.close()
    if not row:
        return None
    return (row["chat_id"], row["message_id"], row["content"] or "",
            row["status"], row["open_id"] or "")


def _send_via_gateway(chat_id, text, open_id=""):
    """直接调 gateway.send_text 发文本。成功返回 True，失败返回 False。

    Marley P1-2：先过出站目标白名单；目标未配置时仅当本行来自
    白名单发送者才放行（进度/卡死告知发回原会话）。
    """
    try:
        from feishu_bridge.core.guard import (ensure_outbound_target,
                                              sender_allowed)
        try:
            ensure_outbound_target(chat_id)
        except ValueError:
            if not sender_allowed(open_id):
                return False
    except Exception:  # noqa: BLE001（guard 异常时宁可不发）
        return False
    try:
        from feishu_bridge.core.gateway import send_text
    except ImportError:
        return False
    try:
        send_text(chat_id, text)
    except Exception:  # noqa: BLE001（FeishuError 或网络错误）
        return False
    return True


def cmd_progress_card(row_id):
    """旧形态处理中卡片（默认关，FEISHU_PROGRESS_CARD=1 回滚）。

    新形态入站不发处理中卡、等待期只 Typing，答案回复时
    流式直达；本命令默认直接跳过。开关开时行为同旧版：
    发/复用处理中卡，终态 queue /reply 同卡收尾。
    """
    t0 = time.time()
    from feishu_bridge.core import progress_card
    if not progress_card.progress_card_enabled():
        _log("progress-card", row_id, "skipped", "disabled")
        return 0
    conn = _connect()
    try:
        progress_card.ensure_progress_columns(conn)
        row = conn.execute(
            "SELECT message_type, content, status FROM messages "
            "WHERE id=?", (row_id,)).fetchone()
        if not row:
            _log("progress-card", row_id, "error", "row not found",
                 ms=int((time.time() - t0) * 1000))
            return 1
        if row["message_type"] == "card_action" or \
                match_interim(row["content"] or ""):
            return 0
        try:
            card_id, action = progress_card.attach_processing_card(
                conn, row_id)
        except Exception as e:  # noqa: BLE001（发卡失败不阻塞唤醒）
            _log("progress-card", row_id, "error", str(e)[:120],
                 ms=int((time.time() - t0) * 1000))
            return 1
        _log("progress-card", row_id, action, card_id[-4:] if card_id else "",
             ms=int((time.time() - t0) * 1000))
        return 0
    finally:
        conn.close()


def cmd_progress(row_id, text):
    """发长任务阶段说明（不 claim 行）：普通文本气泡。

    2026-12-13 用户反馈阶段卡片不如直接文本：不再建阶段卡、
    不 PATCH 处理中卡、不带引用框。行龄满 60 秒才发，
    每行至多 3 句、间隔 >=60 秒。返回 0，行不存在 1。
    """
    t0 = time.time()
    try:
        from feishu_bridge.core import worker_heartbeat
        worker_heartbeat.touch(state="processing")
    except Exception:  # noqa: BLE001（续租失败不阻塞进度）
        pass
    text = (text or "").strip()
    if len(text) > MAX_PROGRESS_TEXT_LEN:
        text = text[:MAX_PROGRESS_TEXT_LEN]
    got = _send_text_no_claim(row_id)
    if got is None:
        _log("progress", row_id, "error", "row not found",
             ms=int((time.time() - t0) * 1000))
        return 1
    chat_id, message_id, _, status, row_open_id = got
    if not text or status == "done":
        return 0
    conn = _connect()
    try:
        _ensure_notice_tables(conn)
        age = conn.execute(
            "SELECT CAST(strftime('%s','now') AS INTEGER) - "
            "CAST(strftime('%s', created_at) AS INTEGER) "
            "FROM messages WHERE id=?", (row_id,)).fetchone()
        if age and age[0] is not None and \
                age[0] < PROGRESS_TEXT_MIN_AGE_SECS:
            _log("progress", row_id, "throttled",
                 f"age {age[0]}s < {PROGRESS_TEXT_MIN_AGE_SECS}s")
            return 0
        rows = conn.execute(
            "SELECT sent_at_ms FROM progress_sent WHERE message_id=?"
            " ORDER BY sent_at_ms DESC",
            (message_id,),
        ).fetchall()
        if len(rows) >= PROGRESS_MAX_PER_ROW:
            return 0
        if rows and _now_ms() - rows[0][0] < PROGRESS_MIN_INTERVAL_SECS * 1000:
            return 0
    finally:
        conn.close()
    from feishu_bridge.core.feishu_util import strip_markdown
    if not _send_via_gateway(chat_id, strip_markdown(text), row_open_id):
        _log("progress", row_id, "error", "send failed",
             ms=int((time.time() - t0) * 1000))
        return 1
    conn = _connect()
    try:
        conn.execute(
            "INSERT INTO progress_sent (message_id, sent_at_ms)"
            " VALUES (?, ?)",
            (message_id, _now_ms()),
        )
        conn.commit()
    finally:
        conn.close()
    _log("progress", row_id, "sent", text[:40],
         ms=int((time.time() - t0) * 1000))
    return 0


# 卡住告警阈值（2026-12-13 误报修复）：此前 processing 满
# 180 秒无条件告警，生四张图生成 382 秒必误报，用户反馈
# 「经常返回正在重试」。新口径：媒体/长任务 15 分钟、普通
# 10 分钟才可能告警；期间有活跃证据（心跳/interim/进度/
# 首帧）一律抑制；媒体/长任务满 5 分钟无新进展先发进度
# interim 说明还在生成，而不是卡住告警。
STUCK_LONG_SECS = 900
STUCK_NORMAL_SECS = 600
STUCK_PROGRESS_SECS = 300
STUCK_ACTIVE_WINDOW_SECS = 300
STUCK_HEARTBEAT_FRESH_SECS = 180


def _heartbeat_fresh(now):
    """任一守窗心跳文件在新鲜窗口内（worker 还活着）。"""
    env_path = os.environ.get("FEISHU_HEARTBEAT_PATH")
    if env_path:
        # 测试隔离：显式路径时只看它，不碰真实心跳文件。
        paths = [env_path]
    else:
        paths = [os.path.join(BRIDGE_DIR, "worker_heartbeat.json"),
                 os.path.join(BRIDGE_DIR, "worker_heartbeat2.json")]
    for path in paths:
        try:
            with open(path, encoding="utf-8") as f:
                data = json.load(f)
            age = now - int(data.get("updated_at") or 0)
            if 0 <= age <= STUCK_HEARTBEAT_FRESH_SECS:
                return True
        except (OSError, ValueError, TypeError):
            continue
    return False


def _stuck_decision(row, now, heartbeat_fresh):
    """返回 (action, reason)：suppress/progress/stuck。

    row 为 dict（列缺失容错）。age 口径：processing/sending
    从首次认领算，new/send_failed 从入队算。
    """
    from feishu_bridge.core.task_kind import is_long_task, media_kind
    content = row.get("content") or ""
    kind = media_kind(content)
    long_task = is_long_task(content)
    threshold = STUCK_LONG_SECS if long_task else STUCK_NORMAL_SECS
    status = row.get("status") or ""
    if status in ("processing", "sending"):
        start_ms = row.get("first_claimed_at") or 0
        start = start_ms / 1000 if start_ms else (row.get("claimed_at") or now)
    else:
        start_ms = row.get("create_time_ms") or 0
        start = start_ms / 1000 if start_ms else now
    age = max(0, now - start)
    # 活跃证据：最近 interim/进度/首帧/工具里程碑任一新鲜，
    # 说明 worker 在推进，不是卡住。
    activity_ms = max(
        row.get("interim_last_at_ms") or 0,
        row.get("progress_last_at_ms") or 0,
        row.get("first_frame_at") or 0,
        row.get("worker_tool_at") or 0)
    activity_age = now - activity_ms / 1000 if activity_ms else None
    if activity_age is not None and activity_age <= STUCK_ACTIVE_WINDOW_SECS:
        return "suppress", f"active {int(activity_age)}s ago"
    if age < threshold:
        if (long_task and status in ("processing", "sending")
                and age >= STUCK_PROGRESS_SECS):
            return "progress", f"long task {int(age)}s"
        return "suppress", f"age {int(age)}s < {threshold}s"
    # 超阈值：心跳新鲜说明 worker 活着（可能在长工具里），
    # 再给一倍阈值；双倍仍无活跃证据才真告警。
    if heartbeat_fresh and age < threshold * 2:
        if long_task:
            return "progress", f"heartbeat fresh age {int(age)}s"
        return "suppress", f"heartbeat fresh age {int(age)}s"
    return "stuck", f"age {int(age)}s >= {threshold}s no activity"


def cmd_stuck(row_id, now=None):
    """卡住检查（不 claim 行）：真卡住才告警，长任务先发
    进度 interim。告警/进度各自去重。返回 0，行不存在 1。"""
    t0 = time.time()
    now = int(now if now is not None else time.time())
    conn = _connect()
    try:
        _ensure_notice_tables(conn)
        cur = conn.execute("SELECT * FROM messages WHERE id=?", (row_id,))
        fetched = cur.fetchone()
        if not fetched:
            _log("stuck", row_id, "error", "row not found",
                 ms=int((time.time() - t0) * 1000))
            return 1
        row = dict(fetched)
        conn.commit()
    finally:
        conn.close()
    if row.get("status") == "done":
        return 0
    action, reason = _stuck_decision(row, now, _heartbeat_fresh(now))
    if action == "suppress":
        _log("stuck", row_id, "suppressed", reason,
             ms=int((time.time() - t0) * 1000))
        return 0
    chat_id = row.get("chat_id") or ""
    message_id = row.get("message_id") or ""
    row_open_id = row.get("open_id") or ""
    snippet = (row.get("content") or "").strip().replace("\n", " ")[:40]
    if action == "progress":
        from feishu_bridge.core.task_kind import media_kind
        kind = media_kind(row.get("content") or "")
        label = {"image": "图片", "video": "视频", "tts": "语音"}.get(kind)
        if label:
            text = f"还在生成{label}中，生成比较慢，不是卡住，好了马上发你。"
        else:
            text = "还在处理中，内容比较多，不是卡住，好了马上发你。"
        conn = _connect()
        try:
            _ensure_notice_tables(conn)
            rows = conn.execute(
                "SELECT sent_at_ms FROM long_progress_sent "
                "WHERE message_id=? ORDER BY sent_at_ms DESC",
                (message_id,)).fetchall()
            if len(rows) >= 3 or (
                    rows and now * 1000 - rows[0][0]
                    < STUCK_PROGRESS_SECS * 1000):
                _log("stuck", row_id, "progress-throttled", reason,
                     ms=int((time.time() - t0) * 1000))
                return 0
        finally:
            conn.close()
        if not _send_via_gateway(chat_id, text, row_open_id):
            _log("stuck", row_id, "error", "progress send failed",
                 ms=int((time.time() - t0) * 1000))
            return 1
        conn = _connect()
        try:
            conn.execute(
                "INSERT INTO long_progress_sent (message_id, sent_at_ms) "
                "VALUES (?, ?)", (message_id, now * 1000))
            conn.commit()
        finally:
            conn.close()
        _log("stuck", row_id, "progress", reason,
             ms=int((time.time() - t0) * 1000))
        return 0
    # 真卡住：每行只发一次。
    conn = _connect()
    try:
        _ensure_notice_tables(conn)
        sent = conn.execute(
            "SELECT 1 FROM stuck_sent WHERE message_id=?", (message_id,)
        ).fetchone()
        if sent:
            return 0
    finally:
        conn.close()
    text = "这条消息处理时间异常长，正在重新尝试；如果着急可以重发一次。"
    if snippet:
        text = f"这条消息处理时间异常长：{snippet}……正在重新尝试；如果着急可以重发一次。"
    if not _send_via_gateway(chat_id, text, row_open_id):
        _log("stuck", row_id, "error", "send failed",
             ms=int((time.time() - t0) * 1000))
        return 1
    conn = _connect()
    try:
        conn.execute(
            "INSERT OR IGNORE INTO stuck_sent (message_id, sent_at_ms) "
            "VALUES (?, ?)", (message_id, now * 1000))
        conn.commit()
    finally:
        conn.close()
    _log("stuck", row_id, "sent", reason,
         ms=int((time.time() - t0) * 1000))
    return 0


# ---------------------------------------------------------------------------
# interim 回复（D-F3-09）
# ---------------------------------------------------------------------------
# 预设文本 → interim 文案。菜单预设与手输同款文本都走这里；
# P4 菜单的“查天气”不走 interim（快路径直接出结果，见 D-F3-08）。
INTERIM_TRIGGERS = [
    (re.compile(r"^(查)?今日\s*(大盘|A\s?股\s?大盘)$"), "market", "正在查今日大盘，稍等"),
    (re.compile(r"^(给我一份)?今日简报$"), "briefing", "正在准备今日简报，稍等"),
    (re.compile(r"^今日日报$"), "daily", "正在准备今日日报，稍等"),
]


def match_interim(text):
    """命中则返回 (kind, interim_text)，否则 None。"""
    text = (text or "").strip()
    for pattern, kind, reply in INTERIM_TRIGGERS:
        if pattern.match(text):
            return kind, reply
    return None


def cmd_interim(row_id):
    """发 interim（不 claim 行）。返回 0。"""
    t0 = time.time()
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT chat_id, message_id, content, open_id FROM messages WHERE id=?",
            (row_id,),
        ).fetchone()
    finally:
        conn.close()
    if not row:
        _log("interim", row_id, "error", "row not found",
             ms=int((time.time() - t0) * 1000))
        return 1
    matched = match_interim(row["content"] or "")
    if not matched:
        return 0
    kind, reply = matched
    message_id = row["message_id"]
    conn = _connect()
    try:
        sent = conn.execute(
            "SELECT 1 FROM interim_sent WHERE message_id=?", (message_id,)
        ).fetchone()
        if sent:
            return 0
    finally:
        conn.close()
    # 发 interim 文本（直接调飞书，不走 /reply，避免改行状态）。
    # Marley P1-2：经 _send_via_gateway 过出站目标白名单。
    if not _send_via_gateway(row["chat_id"], reply, row["open_id"] or ""):
        _log("interim", row_id, "error", "send failed or target rejected",
             ms=int((time.time() - t0) * 1000))
        return 1
    conn = _connect()
    try:
        conn.execute(
            "INSERT OR IGNORE INTO interim_sent (message_id, sent_at_ms)"
            " VALUES (?, ?)",
            (message_id, _now_ms()),
        )
        conn.commit()
    finally:
        conn.close()
    _log("interim", row_id, "sent", kind,
         ms=int((time.time() - t0) * 1000))
    return 0


# ---------------------------------------------------------------------------
# 确定性执行器（D-F3-10）
# ---------------------------------------------------------------------------
def _operator_label(content, open_id):
    """卡片署名：有名字用名字，否则写 open_id 后四位（R-F5-13）。"""
    name = (content or {}).get("operator_name", "")
    if name:
        return name
    if open_id:
        return f"…{open_id[-4:]}"
    return "用户"


def _time_str():
    return time.strftime("%H:%M", time.localtime())


def _simple_card(title, content, template="blue"):
    """schema 2.0 简单卡片：无 header 标题栏，标题作正文首行。"""
    body = f"**{title}**\n{content}" if (title or "").strip() else content
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "body": {"elements": [{"tag": "markdown", "content": body}]},
    }


def build_final_card(kind, result, operator_label):
    """终态卡片：无按钮，写清结果 + 确认人 + 时间。"""
    if kind == "confirm_create_task":
        return _simple_card(
            "任务已创建",
            f"任务：{result.get('summary', '')}\n"
            f"链接：{result.get('url', '')}\n"
            f"由 {operator_label} 确认 · {_time_str()}",
            template="green",
        )
    if kind == "answer_action":
        return _simple_card(
            "已选择",
            f"由 {operator_label} 选择 · {_time_str()}",
            template="green")
    if kind in ("answer_action", "form_submit"):
        prev_result = {}
        if prev and prev["result"]:
            try:
                prev_result = json.loads(prev["result"]) or {}
            except (ValueError, TypeError):
                prev_result = {}
        handler = (_handle_answer_action if kind == "answer_action"
                   else _handle_form_submit)
        return handler(
            row_id, row, value, action_key, open_message_id,
            action_id, claim_token, prev_result, elapsed_ms,
            content=content)
    if kind == "cancel":
        return _simple_card(
            "已取消",
            f"由 {operator_label} 确认 · {_time_str()}",
        )
    if kind == "choice":
        question = (result.get("question") or "").strip()
        decision = (result.get("decision") or "").strip()
        lines = []
        if question:
            lines.append(question)
        lines.append(f"**已选择：{decision}**")
        lines.append(f"由 {operator_label} 选择 · {_time_str()}")
        return _simple_card("已选择", "\n".join(lines), template="green")
    return _simple_card(
        "已处理",
        f"由 {operator_label} 确认 · {_time_str()}",
    )


def build_failure_card(kind, error, operator_label):
    """失败态卡片：写清失败原因 + 重试指引，不回落 agent。"""
    return _simple_card(
        "处理失败",
        f"原因：{error}\n请直接发消息重试，或再点一次。"
        f"由 {operator_label} 确认 · {_time_str()}",
        template="red",
    )


def _run_create_task(value):
    """调 create_task.py 建任务。返回 (ok, result_dict)。"""
    summary = (value or {}).get("summary", "")
    if not summary:
        return False, {"error": "卡片缺少任务标题"}
    cmd = [
        sys.executable, "-m", "feishu_bridge.tools.create_task",
        "--summary", summary,
    ]
    due = value.get("due")
    if due:
        cmd += ["--due", str(due)]
    remind = value.get("remind_minutes_before")
    if remind is not None:
        cmd += ["--remind", str(remind)]
    assignee = value.get("assignee")
    if assignee:
        cmd += ["--assignee", str(assignee)]
    for follower in value.get("followers") or []:
        cmd += ["--follower", str(follower)]
    client_token = value.get("trigger_message_id") or ""
    if client_token:
        cmd += ["--client_token", str(client_token)]
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, timeout=CLI_TIMEOUT_SECS,
            env=_subprocess_env(),
        )
    except subprocess.TimeoutExpired:
        return False, {"error": "创建任务超时"}
    except Exception as e:  # noqa: BLE001（进程启动失败等）
        return False, {"error": f"创建任务失败：{e}"}
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip().splitlines()
        return False, {"error": err[-1] if err else "创建任务失败"}
    guid = url = ""
    for line in (proc.stdout or "").splitlines():
        if line.startswith("task_guid="):
            guid = line.split("=", 1)[1].strip()
        elif line.startswith("url="):
            url = line.split("=", 1)[1].strip()
    if not guid:
        return False, {"error": "创建任务未返回 task_guid"}
    return True, {"task_guid": guid, "url": url, "summary": summary}


def _record_action(action_key, open_message_id, action_id, kind,
                   operator_open_id, status, result, row_id=None):
    """写 card_actions（INSERT ... ON CONFLICT DO UPDATE）。
    row_id：最近一次执行该动作的队列行 id（P5：失败后同行重试 60 秒内
    不重跑 CLI；用户重点击产生新行时重跑 CLI）。"""
    conn = _connect()
    try:
        now = _now_ms()
        conn.execute(
            "INSERT INTO card_actions (action_key, open_message_id, action_id,"
            " kind, status, operator_open_id, result, created_at_ms,"
            " updated_at_ms, last_row_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(action_key) DO UPDATE SET status=excluded.status,"
            " result=excluded.result, updated_at_ms=excluded.updated_at_ms,"
            " last_row_id=excluded.last_row_id",
            (action_key, open_message_id, action_id, kind, status,
             operator_open_id, json.dumps(result, ensure_ascii=False),
             now, now, row_id),
        )
        conn.commit()
    finally:
        conn.close()


def _patch_card(open_message_id, card):
    """PATCH 更新原卡片为终态（best-effort）。成功 True，失败 False。
    不走 queue card-done：那会把行标 done 吞掉 agent 处理。"""
    try:
        from feishu_bridge.core.feishu_api import (api_request,
                                                   get_tenant_access_token)
        token = get_tenant_access_token()
        api_request("PATCH", f"/im/v1/messages/{open_message_id}", token,
                    "update choice card",
                    body={"content": json.dumps(card, ensure_ascii=False)})
        return True
    except Exception:  # noqa: BLE001（缺 scope/网络都只记失败，不阻塞唤醒）
        return False


def _mark_handed_off(row_id):
    """标记行已交接 worker（复用 fast_path_failed_at 列语义：
    执行器已处理完、只等 worker）。A 批修空转：此前 choice
    处理完 release 回 new，hook 每 5 秒无条件重跑执行器
    claim/release 循环 10-13 次、阻塞后续文本。标记后 hook
    跳过执行器、cmd_card_action 入口直接 return 2 不 claim，
    只按退避唤醒 worker；worker claim 后不 release 即终结。"""
    conn = _connect()
    try:
        conn.execute(
            "UPDATE messages SET fast_path_failed_at=? WHERE id=?",
            (int(time.time()), row_id))
        conn.commit()
    finally:
        conn.close()


# choice 回显/PATCH 失败时允许执行器重跑重试的上限；超限
# 照样交接 worker（best-effort 耗尽，不无限循环）。
CHOICE_HANDOFF_MAX_ATTEMPTS = 3


def _handle_choice(row_id, row, content, value, action_key,
                   open_message_id, action_id, operator_label,
                   claim_token, prev_result, elapsed_ms):
    """选择卡片点选回显（2026-12-13，参考 Muse App 选项卡）：
    发一条可见回显「你选择了：X」+ 原卡片更新终态，然后 release
    回落唤醒 agent 按选择继续（return 2）。幂等靠 card_actions
    result 里的 echo_sent/card_updated：已回显绝不重发，卡片没
    更新成功才在重跑时只重试 PATCH。回显/PATCH 失败 best-effort，
    不阻塞 agent 唤醒。交接标记：回显+终态都成功（或重试
    耗尽）即 _mark_handed_off，hook 不再重跑执行器（防空转）。"""
    decision = str(value.get("decision") or "").strip()
    question = str(value.get("question") or "").strip()
    options = value.get("options") or []
    result = dict(prev_result or {})
    result.setdefault("decision", decision)
    result.setdefault("question", question)
    result.setdefault("options", options)
    import os as _os
    if decision and not result.get("echo_sent") and \
            _os.environ.get("FEISHU_CHOICE_ECHO", "0") == "1":
        # 先记意图再发：发后崩溃重跑也不会重复回显（宁可漏一条
        # 回显，不可刷屏；agent 回复仍会确认选择）。
        result["echo_sent"] = True
        result["echo_attempted"] = True
        _record_action(action_key, open_message_id, action_id, "choice",
                       row["open_id"] or "", "processing", result,
                       row_id=row_id)
        sent = _send_via_gateway(row["chat_id"], f"你选择了：{decision}",
                                 row["open_id"] or "")
        result["echo_delivered"] = bool(sent)
    if not result.get("echo_sent"):
        result["echo_sent"] = True
        result["echo_delivered"] = True  # 默认不回显，标蓝即反馈
    if not result.get("card_updated"):
        card = None
        # 旧答案卡底部选项（choice 按钮嵌在答案卡里）：按卡片
        # message_id 反查原答案，整卡重建标蓝，不丢正文。
        try:
            conn = _connect()
            try:
                orig = conn.execute(
                    "SELECT id, reply_text FROM messages WHERE "
                    "progress_card_message_id=? AND reply_text "
                    "LIKE '%选项：%' ORDER BY id DESC LIMIT 1",
                    (open_message_id,)).fetchone()
            finally:
                conn.close()
            if orig and orig[1]:
                from feishu_bridge.core.progress_card import (
                    build_final_answer_card)
                card = build_final_answer_card(
                    orig[1], int(orig[0]), selected_option=decision)
        except Exception:
            card = None
        if card is None:
            if options:
                from feishu_bridge.core.card_kit import build_choice_card
                card = build_choice_card(question, options,
                                         selected=decision)
            else:
                card = build_final_card("choice", result, operator_label)
        result["card_updated"] = _patch_card(open_message_id, card)
    result["handoff_attempts"] = \
        int(result.get("handoff_attempts") or 0) + 1
    _record_action(action_key, open_message_id, action_id, "choice",
                   row["open_id"] or "", "done", result, row_id=row_id)
    handed_off = bool(result.get("echo_delivered")
                      and result.get("card_updated")) or \
        result["handoff_attempts"] >= CHOICE_HANDOFF_MAX_ATTEMPTS
    if handed_off:
        _mark_handed_off(row_id)
    _release(row_id, claim_token=claim_token)
    _log("card-action", row_id, "fallback",
         f"choice echo={result.get('echo_delivered')} "
         f"card={result.get('card_updated')} "
         f"handed_off={handed_off}",
         ms=elapsed_ms())
    return 2


ANSWER_ACTION_LABELS = {
    "rephrase": "换个说法", "expand": "展开全文", "save": "存下来",
    "regenerate": "重新生成", "copy": "复制全文",
    "good": "好", "bad": "不好", "stop": "停止",
}
ANSWER_ACTION_PROMPTS = {
    "rephrase": "换个说法重新回答上一条（更口语、更简洁）",
    "expand": "展开全文：把上一条答案讲得更详细",
    "save": "存下来：把上一条答案的要点整理保存（涉及改记忆按守则回主聊天确认）",
    "regenerate": "重新生成上一条答案（换个角度，不要复述原文）",
}


def _handle_answer_action(row_id, row, value, action_key,
                          open_message_id, action_id, claim_token,
                          prev_result, elapsed_ms, content=None):
    """答案卡动作（交互第一批）：回显「你选择了：X」幂等；
    rephrase/expand/save/regenerate/followup 入队新文本行唤醒
    worker；copy 把原答案全文发文本气泡；good/bad 只记录回谢；
    stop 取消同会话 processing/new 行（同 /stop 路）。原答案卡
    不 PATCH 终态（动作可重复点），card_action 行标 done。"""
    import uuid as _uuid
    action = str(value.get("action") or "")
    question = str(value.get("question") or "").strip()
    decision = str(value.get("decision") or "").strip()
    label = decision if action == "option" else (
        question if action == "followup" else
        ANSWER_ACTION_LABELS.get(action, action))
    result = dict(prev_result or {})
    result.setdefault("action", action)
    import os as _os
    if not result.get("echo_sent") and \
            _os.environ.get("FEISHU_CHOICE_ECHO", "0") == "1":
        result["echo_sent"] = True
        _record_action(action_key, open_message_id, action_id,
                       "answer_action", row["open_id"] or "",
                       "processing", result, row_id=row_id)
        _send_via_gateway(row["chat_id"], f"你选择了：{label}",
                          row["open_id"] or "")
    if not result.get("echo_sent"):
        result["echo_sent"] = True
    if action != "stop" and not result.get("card_updated"):
        # 原卡标蓝：被选 primary、其余禁用，保留卡片不刷屏。
        try:
            conn = _connect()
            try:
                orig = conn.execute(
                    "SELECT reply_text FROM messages WHERE id=?",
                    (int(value.get("row_id") or 0),)).fetchone()
            finally:
                conn.close()
            if orig and orig[0]:
                from feishu_bridge.core.progress_card import (
                    build_final_answer_card, build_options_only_card,
                    extract_answer_markers_v2)
                sel = (f"followup:{question}"
                       if action == "followup" else action)
                if action == "option" and value.get("minimal"):
                    # 普通文本+极简选项卡：只重建按钮卡标蓝，
                    # 正文已在上方气泡，不重复塞回卡里。
                    opts = value.get("options") or \
                        extract_answer_markers_v2(
                            orig[0])["options"]
                    card = build_options_only_card(
                        opts, int(value.get("row_id") or 0),
                        selected_option=decision)
                else:
                    card = build_final_answer_card(
                        orig[0], int(value.get("row_id") or 0),
                        selected_action=None if action == "option"
                        else sel,
                        selected_option=decision
                        if action == "option" else None)
                result["card_updated"] = _patch_card(
                    open_message_id, card)
        except Exception:
            result["card_updated"] = False
    if not result.get("enqueued"):
        result["enqueued"] = True
        conn = _connect()
        try:
            if action == "stop":
                conn.execute(
                    "UPDATE messages SET status='done', "
                    "reply_text='(已停止)' WHERE chat_id=? AND id<>? "
                    "AND status IN ('new','processing')",
                    (row["chat_id"], row_id))
            elif action == "copy":
                orig = conn.execute(
                    "SELECT reply_text FROM messages WHERE id=?",
                    (int(value.get("row_id") or 0),)).fetchone()
                if orig and orig[0]:
                    from feishu_bridge.core.progress_card import \
                        extract_answer_markers
                    body, _f, _t = extract_answer_markers(orig[0])
                    _send_via_gateway(row["chat_id"], body[:4000],
                                      row["open_id"] or "")
            elif action in ("good", "bad"):
                _send_via_gateway(
                    row["chat_id"],
                    "收到，谢谢反馈。" if action == "good"
                    else "收到，我会改进。",
                    row["open_id"] or "")
            else:
                prompt = decision if action == "option" else (
                    question if action == "followup" else
                    ANSWER_ACTION_PROMPTS.get(action, ""))
                if prompt:
                    conn.execute(
                        "INSERT OR IGNORE INTO messages "
                        "(message_id, chat_id, open_id, message_type,"
                        " content, create_time_ms, source) VALUES "
                        "(?,?,?,?,?,?,?)",
                        (f"cardact-{_uuid.uuid4().hex}",
                         row["chat_id"], row["open_id"] or "",
                         "text", prompt, _now_ms(), "card_action"))
            conn.commit()
        finally:
            conn.close()
    _record_action(action_key, open_message_id, action_id,
                   "answer_action", row["open_id"] or "", "done",
                   result, row_id=row_id)
    conn = _connect()
    try:
        conn.execute(
            "UPDATE messages SET status='done', claim_token=NULL,"
            " reply_text=? WHERE id=? AND claim_token=?",
            (f"answer_action {action}", row_id, claim_token))
        conn.commit()
    finally:
        conn.close()
    _log("card-action", row_id, "done", f"answer_action {action}",
         ms=elapsed_ms())
    return 0


def _handle_form_submit(row_id, row, value, action_key,
                        open_message_id, action_id, claim_token,
                        prev_result, elapsed_ms, content=None):
    """表单提交（第二批）：form_value 结构化摘要入队唤醒
    worker，卡片 PATCH 为已提交终态，幂等。"""
    import uuid as _uuid
    form_value = {}
    if isinstance(content, dict):
        form_value = content.get("form_value") or {}
    form = str(value.get("form") or "form")
    result = dict(prev_result or {})
    result.setdefault("form", form)
    result.setdefault("form_value", form_value)
    if not result.get("enqueued"):
        result["enqueued"] = True
        lines = [f"[表单提交:{form}]"]
        labels = {"title": "提醒内容", "remind_at": "提醒时间",
                  "note": "备注"}
        for k, v in form_value.items():
            if str(v).strip():
                lines.append(f"{labels.get(k, k)}：{v}")
        conn = _connect()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO messages "
                "(message_id, chat_id, open_id, message_type,"
                " content, create_time_ms, source) VALUES "
                "(?,?,?,?,?,?,?)",
                (f"form-{_uuid.uuid4().hex}", row["chat_id"],
                 row["open_id"] or "", "text", "\n".join(lines),
                 _now_ms(), "card_action"))
            conn.commit()
        finally:
            conn.close()
    if not result.get("card_updated"):
        summary = "；".join(
            f"{k}：{v}" for k, v in form_value.items()
            if str(v).strip())
        result["card_updated"] = _patch_card(
            open_message_id,
            _simple_card("已提交", summary or "表单已提交",
                         template="green"))
    _record_action(action_key, open_message_id, action_id,
                   "form_submit", row["open_id"] or "", "done",
                   result, row_id=row_id)
    conn = _connect()
    try:
        conn.execute(
            "UPDATE messages SET status='done', claim_token='',"
            " reply_text=? WHERE id=? AND claim_token=?",
            (f"form_submit {form}", row_id, claim_token))
        conn.commit()
    finally:
        conn.close()
    _log("card-action", row_id, "done", f"form_submit {form}",
         ms=elapsed_ms())
    return 0


def cmd_card_action(row_id):
    """确定性执行卡片动作。0 已处理；1 出错；2 未知动作（回落 agent）。"""
    t0 = time.time()

    def elapsed_ms():
        return int((time.time() - t0) * 1000)

    conn = _connect()
    try:
        row = conn.execute(
            "SELECT message_id, chat_id, open_id, content,"
            " fast_path_failed_at FROM messages WHERE id=?",
            (row_id,),
        ).fetchone()
    finally:
        conn.close()
    if not row:
        _log("card-action", row_id, "error", "row not found",
             ms=elapsed_ms())
        return 1
    if row["fast_path_failed_at"]:
        # 已交接 worker（A 批防空转）：不 claim、不重跑执行器，
        # 直接 return 2 让 hook 按退避唤醒 worker。
        _log("card-action", row_id, "fallback",
             "already handed off to worker", ms=elapsed_ms())
        return 2
    try:
        content = json.loads(row["content"] or "{}")
    except (ValueError, TypeError):
        content = {}
    open_message_id = content.get("open_message_id", "")
    action_id = content.get("action_id", "")
    value = content.get("value") or {}
    if isinstance(value, str):  # overflow value 是 JSON 字符串
        try:
            value = json.loads(value) or {}
        except ValueError:
            value = {}
    kind = value.get("kind", "")
    if not open_message_id or not action_id:
        # 畸形行：无卡片可更新，直接标 done 防无限重试。
        conn = _connect()
        try:
            conn.execute(
                "UPDATE messages SET status='done', claim_token='',"
                " reply_text='malformed card_action row' WHERE id=? "
                "AND status IN ('new', 'send_failed')",
                (row_id,),
            )
            conn.commit()
        finally:
            conn.close()
        _log("card-action", row_id, "done", "malformed row, marked done",
             ms=elapsed_ms())
        return 0
    action_key = f"{open_message_id}:{action_id}"
    operator_label = _operator_label(content, row["open_id"] or "")

    # 1) 先 claim：409 表示另一执行器已在处理，静默退出。
    status, claim_token = _claim(row_id)
    if status == 409:
        _log("card-action", row_id, "skipped", "claim 409",
             ms=elapsed_ms())
        return 0
    if status != 200:
        _log("card-action", row_id, "error", f"claim {status}",
             ms=elapsed_ms())
        return 1

    # 2) 查 card_actions：done+result 直接复用，不重跑 CLI。
    conn = _connect()
    try:
        prev = conn.execute(
            "SELECT status, result, updated_at_ms, last_row_id FROM card_actions"
            " WHERE action_key=?",
            (action_key,),
        ).fetchone()
    finally:
        conn.close()
    if prev and prev["status"] == "done" and prev["result"]:
        result = json.loads(prev["result"])
        if kind in ("answer_action", "form_submit"):
            handler = (_handle_answer_action
                       if kind == "answer_action"
                       else _handle_form_submit)
            return handler(row_id, row, value, action_key,
                           open_message_id, action_id, claim_token,
                           result, elapsed_ms, content=content)
        if kind == "choice":
            # 已回显过：不重发、不 card-done 吞行，只补 PATCH 后
            # release 回落唤醒 agent（hook 重跑/重复点击都走这里）。
            return _handle_choice(
                row_id, row, content, value, action_key,
                open_message_id, action_id, operator_label,
                claim_token, result, elapsed_ms)
        card_status, _ = _card_done(row_id, build_final_card(kind, result, operator_label),
                   claim_token=claim_token)
        if card_status == 200:
            _log("card-action", row_id, "done", "reused result",
                 ms=elapsed_ms())
            return 0
        _log("card-action", row_id, "error",
             f"card-done {card_status} on reuse", ms=elapsed_ms())
        return 1
    if prev and prev["status"] == "failed" and prev["updated_at_ms"]:
        # 失败 60 秒内：同行重试（card-done 失败导致行 send_failed）只
        # 重试卡片更新，不重跑 CLI；用户重点击产生新行时重跑 CLI（P5）。
        if (_now_ms() - prev["updated_at_ms"] < FAILED_RETRY_BACKOFF_SECS * 1000
                and prev["last_row_id"] == row_id):
            prev_result = json.loads(prev["result"] or "{}")
            card_status, _ = _card_done(
                row_id,
                build_failure_card(
                    kind, prev_result.get("error", "处理失败"),
                    operator_label),
                claim_token=claim_token)
            if card_status == 200:
                _log("card-action", row_id, "done", "failure card retried",
                     ms=elapsed_ms())
                return 0
            _log("card-action", row_id, "error",
                 f"card-done {card_status} on failure retry",
                 ms=elapsed_ms())
            return 1

    # 3) 分发已知动作；未知动作回落 agent（hook 唤醒 worker）。
    if kind == "choice":
        prev_result = {}
        if prev and prev["result"]:
            try:
                prev_result = json.loads(prev["result"]) or {}
            except (ValueError, TypeError):
                prev_result = {}
        return _handle_choice(
            row_id, row, content, value, action_key,
            open_message_id, action_id, operator_label,
            claim_token, prev_result, elapsed_ms)
    if kind == "cancel":
        result = {"cancelled": True}
        _record_action(action_key, open_message_id, action_id, kind,
                       row["open_id"] or "", "done", result, row_id=row_id)
        card_status, _ = _card_done(row_id, build_final_card(kind, result, operator_label),
                   claim_token=claim_token)
        if card_status == 200:
            _log("card-action", row_id, "done", "cancel", ms=elapsed_ms())
            return 0
        _log("card-action", row_id, "error",
             f"card-done {card_status} on cancel", ms=elapsed_ms())
        return 1
    if kind == "confirm_create_task":
        ok, result = _run_create_task(value)
        if ok:
            _record_action(action_key, open_message_id, action_id, kind,
                           row["open_id"] or "", "done", result,
                           row_id=row_id)
            card_status, _ = _card_done(row_id, build_final_card(kind, result, operator_label),
                   claim_token=claim_token)
            if card_status == 200:
                _log("card-action", row_id, "done", "task created",
                     ms=elapsed_ms())
                return 0
            _log("card-action", row_id, "error",
                 f"card-done {card_status} after task created",
                 ms=elapsed_ms())
            return 1
        _record_action(action_key, open_message_id, action_id, kind,
                       row["open_id"] or "", "failed", result, row_id=row_id)
        card_status, _ = _card_done(
            row_id,
            build_failure_card(kind, result.get("error", "创建任务失败"),
                               operator_label),
            claim_token=claim_token)
        if card_status == 200:
            _log("card-action", row_id, "done", "failure card sent",
                 ms=elapsed_ms())
            return 0
        _log("card-action", row_id, "error",
             f"card-done {card_status} after task failed", ms=elapsed_ms())
        return 1
    # 未知动作：标记交接后释放行，回落 agent（防每轮重跑空转）。
    _mark_handed_off(row_id)
    _release(row_id, claim_token=claim_token)
    _log("card-action", row_id, "fallback", f"unknown kind {kind!r}",
         ms=elapsed_ms())
    return 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("interim", "card-action", "handle", "stuck",
                 "progress-card"):
        p = sub.add_parser(name)
        p.add_argument("row_id", type=int)
    p = sub.add_parser("progress")
    p.add_argument("row_id", type=int)
    p.add_argument("text")
    args = parser.parse_args()
    if args.command == "interim":
        return cmd_interim(args.row_id)
    if args.command == "card-action":
        return cmd_card_action(args.row_id)
    if args.command == "progress":
        return cmd_progress(args.row_id, args.text)
    if args.command == "stuck":
        return cmd_stuck(args.row_id)
    if args.command == "progress-card":
        return cmd_progress_card(args.row_id)
    return cmd_handle(args.row_id)


if __name__ == "__main__":
    sys.exit(main())
