"""守窗 worker heartbeat（2026-12-13 A 批）。

背景：守窗 worker 处理完不退出、轮询等新消息，但 hook 每 5 秒
仍会唤醒新分身，靠 claim 409 防重复——白烧冷启动，且实测守窗
零命中（连发 claim_delay 中位 39 秒）。借 QQ/微信桥的 warm
marker：守窗/处理中的 worker 持续写 heartbeat 文件，hook 看到
heartbeat 新鲜就不再唤醒新分身，新消息由守窗 worker 直接
claim（wait_next 轮询 2 秒内可见）。

heartbeat 覆盖「处理 + 等待」全周期：claim 后 prompt 要求跑
tools_local/heartbeat.py touch processing，长任务 renew/progress
时续租（fast_path progress 自动 touch），reply 后 wait_next
等待期每轮 touch waiting，超时退出时 clear。worker 崩溃/忘
clear 时 heartbeat 20 秒后过期，hook 恢复正常唤醒，不会把
消息永久压住。

文件内容只有 pid/state/时间戳，不含消息正文与凭证。
"""
import json
import os
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))
def _default_path():
    # 测试 harness 用环境变量隔离，绝不碰真实 heartbeat。
    return os.environ.get("FEISHU_HEARTBEAT_PATH") or os.path.join(
        BRIDGE_DIR, "worker_heartbeat.json")


HEARTBEAT_PATH = _default_path()
# 新鲜阈值：wait_next 每 2 秒 touch 一次，20 秒盖住单次
# API 调用抖动；处理期靠 renew/progress 续租（约每 2 分钟
# 一次 renew 时 heartbeat 会过期——过期只是 hook 多唤醒一个
# 分身靠 409 防重，不丢消息；长任务 prompt 要求 progress
# 阶段更新顺带续租，间隔 30-60 秒仍可能过期，属可接受退化）。
FRESH_SECS = 20


def touch(state="waiting", pid=None, path=None, now=None):
    """写 heartbeat（原子替换）。失败静默返回 False，不阻塞主流程。"""
    path = path or _default_path()
    now = int(now if now is not None else time.time())
    data = {"pid": int(pid if pid is not None else os.getpid()),
            "state": state, "updated_at": now}
    try:
        tmp = f"{path}.tmp{data['pid']}"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, path)
        return True
    except OSError:
        return False


def read(path=None):
    """读 heartbeat，缺失/损坏返回 None。"""
    path = path or _default_path()
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict) or "updated_at" not in data:
            return None
        return data
    except (OSError, ValueError):
        return None


def is_fresh(path=None, now=None, max_age=FRESH_SECS):
    data = read(path)
    if not data:
        return False
    now = int(now if now is not None else time.time())
    try:
        age = now - int(data["updated_at"])
    except (TypeError, ValueError):
        return False
    return 0 <= age <= max_age


def clear(pid=None, path=None):
    """清 heartbeat。给了 pid 时只清自己写的（防清掉另一个
    守窗 worker 的心跳）；文件不存在视为成功。"""
    path = path or _default_path()
    if pid is not None:
        data = read(path)
        if data and data.get("pid") != int(pid):
            return False
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError:
        return False
    return True
