#!/usr/bin/env python3
"""异常探针（2026-12-13 机主要求）。

遇到异常（授权过期、发送失败、合并冲突、服务重启等）
不再沉默等待：生成「为什么发生 / 如何解决」总结，
需要机主重发/重试时附选项行，桥渲染成可点卡片。
事件落 logs/anomaly.jsonl（只记类型与结论，不记凭证）。
"""
import json
import os
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
LOG_PATH = os.path.join(BRIDGE_DIR, "logs", "anomaly.jsonl")

_KNOWN = {
    "auth_expired": (
        "授权验证码过期（15 分钟内未确认）",
        "重新生成验证码，机主在有效期内打开链接确认",
        ["重跑授权", "先不推"]),
    "send_failed": (
        "回复发送失败（接口或网络异常）",
        "原文重发，不改措辞；仍失败查桥日志",
        ["重发一次", "先不发"]),
    "merge_pending": (
        "回复时有新消息进来，合并轮次冲突",
        "认领新行后合并重组回复",
        None),
    "service_restart": (
        "运行环境或服务重启，守窗进程中断",
        "守窗自动恢复并续接队列，消息不丢",
        None),
    "guard_blocked": (
        "守窗被长阻塞操作占住（等人工授权/长工具），后续消息排队",
        "阻塞操作转后台+卡片通知，守窗立即释放；处理超 60 秒自动开并行槽",
        ["继续等", "先处理别的"]),
    "workflow_scope": (
        "推送含 workflow 文件但授权缺 workflow scope",
        "补授权后重推",
        ["补授权重推", "先不推"]),
}


def summarize(kind, detail=""):
    """返回 (总结文本, 选项列表或 None)。"""
    cause, fix, options = _KNOWN.get(
        kind, ("未分类异常", "查日志后汇报", ["重试", "先放着"]))
    text = f"异常总结：{cause}。解决办法：{fix}。"
    if detail:
        text += f"（{detail}）"
    return text, options


def record(kind, detail=""):
    text, options = summarize(kind, detail)
    try:
        os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(
                {"ts": int(time.time()), "kind": kind,
                 "summary": text}, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return text, options


def reply_with_card(kind, detail=""):
    """可直接 reply 的文本：总结 + 选项行（桥渲染卡片）。"""
    text, options = record(kind, detail)
    if options:
        text += "\n选项：" + "|".join(options)
    return text
