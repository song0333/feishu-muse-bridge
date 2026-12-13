"""B1：Feishu × Muse 桥只读自检（改进方案 rev3 §4）。

只读：不改任何文件、不发任何消息、不打印密钥。
每项输出 OK / WARN / FAIL；有 FAIL 时退出码为 1。
恢复手册待 B4（本文件不链接不存在的 docs/RECOVERY.md）。

用法：
    .venv/bin/python -m feishu_bridge.core.doctor [--env-file ...] [--db ...]
    [--bridge-dir ...] [--wss-file ...] [--hook-script ...]
    [--hook-last-run ...] [--hook-last-error ...] [--health-url ...]

各检查均为纯函数（check_*），可直接在单测里注入临时文件、
假 runner、假 scopes provider 调用。
"""
import argparse
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
import urllib.request

OK = "OK"
WARN = "WARN"
FAIL = "FAIL"

REQUIRED_ENV = ["FEISHU_APP_ID", "FEISHU_APP_SECRET", "QUEUE_API_KEY",
                "FEISHU_DM_CHAT_ID"]
# 桥日常运行的核心权限（tenant 身份为准）：缺 tenant 授权 → FAIL，
# 只有 user 身份 → WARN（部分接口可能被旧名 scope 顶上，以实测为准）。
REQUIRED_SCOPES = [
    "im:message",
    "im:message.p2p_msg:readonly",
    "im:message.group_at_msg:readonly",
    "im:message:send_as_bot",
    "im:message:readonly",
    "im:message.reactions:write_only",
    "im:resource",
    "docx:document",
    "docx:document.block:convert",
    "drive:drive",
    "drive:file:upload",
    "drive:file:download",
]
SERVICES = ("feishu-gateway", "feishu-queue-api")
WSS_MAX_AGE_SECS = 180
HOOK_MAX_AGE_SECS = 30
STALE_NEW_MINUTES = 10
DB_WARN_BYTES = 100 * 1024 * 1024
DISK_FAIL_BYTES = 1 * 1024 * 1024 * 1024
DISK_WARN_BYTES = 5 * 1024 * 1024 * 1024


def _parse_env_file(path):
    """读 .env 文件为 dict（不依赖 dotenv；值去引号，不打印）。"""
    values = {}
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                if line.startswith("export "):
                    line = line[len("export "):]
                key, sep, value = line.partition("=")
                if not sep:
                    continue
                value = value.strip().strip('"').strip("'")
                values[key.strip()] = value
    except OSError:
        pass
    return values


def load_env_file(path):
    """把 .env 文件的值装进 os.environ（供权限检查的 API 调用用）。"""
    try:
        from dotenv import load_dotenv
        load_dotenv(path, override=True)
    except ImportError:
        for key, value in _parse_env_file(path).items():
            os.environ[key] = value


def check_python():
    """Python ≥ 3.10 且 lark-oapi 已安装。"""
    if sys.version_info < (3, 10):
        return (FAIL, "python",
                f"版本 {sys.version.split()[0]}，要求 >= 3.10")
    if importlib.util.find_spec("lark_oapi") is None:
        return (FAIL, "python", "lark-oapi 未安装（.venv 里应有）")
    return (OK, "python",
            f"{sys.version.split()[0]}，lark-oapi 已安装")


def check_env(env_path):
    """必填项非空、.env 模式 600、ALLOWED_OPEN_IDS 为空给 WARN。"""
    results = []
    if not os.path.isfile(env_path):
        return [(FAIL, "env-file", f"缺失：{env_path}")]
    mode = stat.S_IMODE(os.stat(env_path).st_mode)
    if mode != 0o600:
        results.append((WARN, "env-mode",
                        f"{oct(mode)}（建议 600，防密钥泄露）"))
    else:
        results.append((OK, "env-mode", "600"))
    values = _parse_env_file(env_path)
    for var in REQUIRED_ENV:
        if not values.get(var):
            results.append((FAIL, f"env:{var}", "未设置或为空"))
        else:
            results.append((OK, f"env:{var}", "已设置"))
    if not values.get("ALLOWED_OPEN_IDS"):
        # Marley P0-1：白名单为空 = gateway 拒绝启动，doctor 报 FAIL；
        # 显式 ALLOW_ALL=1 时降为 WARN（全放行是已知风险配置）。
        if (values.get("ALLOW_ALL") or "").strip() == "1":
            results.append((WARN, "env:ALLOWED_OPEN_IDS",
                            "为空且 ALLOW_ALL=1：任何人都能驱动机器人（高风险）"))
        else:
            results.append((FAIL, "env:ALLOWED_OPEN_IDS",
                            "为空：gateway 将拒绝启动（fail-closed），请填机主 open_id"))
    else:
        results.append((OK, "env:ALLOWED_OPEN_IDS", "已设置"))
    return results


def _default_run(cmd):
    return subprocess.run(cmd, capture_output=True, text=True, timeout=5)


def _default_fetch_health(url):
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            data = json.loads(resp.read() or b"{}")
            return (resp.status == 200 and data.get("ok") is True,
                    f"HTTP {resp.status}")
    except Exception as exc:  # noqa: BLE001 - 健康检查失败即 FAIL
        return False, str(exc)


def check_services(service_names=SERVICES,
                   health_url="http://127.0.0.1:8765/health",
                   run=None, fetch_health=None):
    """systemctl is-active + /health 返回 ok。"""
    run = run or _default_run
    fetch_health = fetch_health or _default_fetch_health
    results = []
    for name in service_names:
        try:
            proc = run(["systemctl", "is-active", name])
            state = (proc.stdout or "").strip()
        except Exception as exc:  # noqa: BLE001 - 查不到即 FAIL
            results.append((FAIL, f"service:{name}", f"查询失败：{exc}"))
            continue
        if state == "active":
            results.append((OK, f"service:{name}", "active"))
        else:
            results.append((FAIL, f"service:{name}", f"状态：{state or '未知'}"))
    ok, detail = fetch_health(health_url)
    results.append((OK if ok else FAIL, "health",
                    f"{health_url} {detail}" if ok else
                    f"{health_url} 不可用（{detail}）"))
    return results


def check_wss(wss_file, max_age_secs=WSS_MAX_AGE_SECS, now_ms=None):
    """wss_status.json 心跳新鲜度（180 秒内）。"""
    if not os.path.isfile(wss_file):
        return (FAIL, "wss", f"缺失：{wss_file}（网关未写过心跳）")
    try:
        with open(wss_file, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as exc:
        return (FAIL, "wss", f"读失败：{exc}")
    hb = data.get("last_heartbeat_at")
    if not isinstance(hb, (int, float)):
        return (FAIL, "wss", "无 last_heartbeat_at")
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    age = (now_ms - hb) / 1000
    if age > max_age_secs:
        return (FAIL, "wss", f"心跳 {age:.0f} 秒前（超过 {max_age_secs} 秒）")
    if data.get("connected") is False:
        return (WARN, "wss", f"心跳 {age:.0f} 秒前，但 connected=false")
    return (OK, "wss", f"心跳 {age:.0f} 秒前")


def check_hook(hook_script, hook_last_run, bridge_dir,
               max_age_secs=HOOK_MAX_AGE_SECS, now=None,
               hook_last_error=None):
    """hook 脚本存在且引用 messages.db、指向本仓库、近期有轮询痕迹。

    2026-12-09 盲区事故教训：hook_last_run 只在查询成功后写；若
    hook_last_error 比 hook_last_run 新，说明最近一次查询失败了，
    即使 hook_last_run 看着新鲜也要报 FAIL。"""
    results = []
    if not os.path.isfile(hook_script):
        return [(FAIL, "hook-script", f"缺失：{hook_script}"),
                (FAIL, "hook-last-run", "hook 脚本缺失，无法判断轮询")]
    try:
        with open(hook_script, encoding="utf-8") as f:
            content = f.read()
    except OSError as exc:
        return [(FAIL, "hook-script", f"读失败：{exc}"),
                (FAIL, "hook-last-run", "hook 脚本读失败，无法判断轮询")]
    if "messages.db" not in content:
        results.append((FAIL, "hook-script", "未引用 messages.db"))
    else:
        results.append((OK, "hook-script", "存在，引用 messages.db"))
    m = re.search(r'BRIDGE_DIR="([^"]+)"', content)
    if m:
        ref = os.path.realpath(os.path.expandvars(
            m.group(1).replace("$HOME", os.path.expanduser("~"))))
        if ref != os.path.realpath(bridge_dir):
            results.append((WARN, "hook-bridge-dir",
                            f"脚本指向 {ref}，与本仓库 {bridge_dir} 不一致"))
    if not os.path.isfile(hook_last_run):
        results.append((FAIL, "hook-last-run",
                        f"缺失：{hook_last_run}（hook 未跑过或写失败）"))
        return results
    try:
        with open(hook_last_run, encoding="utf-8") as f:
            last = int(f.read().strip())
    except (OSError, ValueError):
        results.append((FAIL, "hook-last-run", "内容不是时间戳"))
        return results
    now = now if now is not None else int(time.time())
    age = now - last
    if age > max_age_secs:
        results.append((FAIL, "hook-last-run",
                        f"上次轮询 {age} 秒前（超过 {max_age_secs} 秒）"))
    else:
        results.append((OK, "hook-last-run", f"上次轮询 {age} 秒前"))
    # hook-last-error（2026-12-09 盲区事故）：错误时间戳晚于上次成功
    # 轮询 → 最近一次查询失败，hook 实际已盲，即使 hook_last_run 新鲜。
    # 文件格式：首行时间戳，其后为错误信息——只读首行。
    if hook_last_error and os.path.isfile(hook_last_error):
        try:
            with open(hook_last_error, encoding="utf-8") as f:
                err_ts = int(f.readline().strip())
        except (OSError, ValueError):
            err_ts = None
        if err_ts is not None and err_ts > last:
            results.append((FAIL, "hook-last-error",
                            f"最近一次查询失败于 {now - err_ts} 秒前"
                            f"（晚于上次成功轮询 {age} 秒前），查询可能持续失败"))
    return results


def check_queue(db_path, stale_minutes=STALE_NEW_MINUTES):
    """队列：new 超过 10 分钟 → FAIL；send_failed → WARN；24h 失败数。"""
    if not os.path.isfile(db_path):
        return [(FAIL, "queue", f"缺失：{db_path}")]
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True,
                                timeout=10)
    except sqlite3.Error as exc:
        return [(FAIL, "queue", f"打不开：{exc}")]
    try:
        # 每行退避列（2026-12-09 审计）：hook 的退避依赖 last_wake_at /
        # wake_attempts；缺失说明迁移没跑（部署顺序错了），直接报 FAIL，
        # 防止 hook 在无退避的状态下静默运行。
        cols = [r[1] for r in conn.execute(
            "PRAGMA table_info(messages)").fetchall()]
        missing = [c for c in ("last_wake_at", "wake_attempts")
                   if c not in cols]
        stale = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status='new' "
            "AND created_at < datetime('now', ?)",
            (f"-{stale_minutes} minutes",)).fetchone()[0]
        failed = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status='send_failed'"
        ).fetchone()[0]
        failed_24h = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status='send_failed' "
            "AND created_at >= datetime('now', '-24 hours')"
        ).fetchone()[0]
    except sqlite3.Error as exc:
        return [(FAIL, "queue", f"查询失败（表结构不符？）：{exc}")]
    finally:
        conn.close()
    results = []
    if missing:
        results.append((FAIL, "queue:backoff-columns",
                        f"缺少每行退避列：{', '.join(missing)}"
                        "（hook 的退避依赖它们，先重启服务跑迁移）"))
    else:
        results.append((OK, "queue:backoff-columns", "每行退避列齐全"))
    if stale > 0:
        results.append((FAIL, "queue:stale-new",
                        f"{stale} 条 new 超过 {stale_minutes} 分钟未处理"))
    else:
        results.append((OK, "queue:stale-new", "无积压"))
    if failed > 0:
        results.append((WARN, "queue:send-failed",
                        f"{failed} 条 send_failed（近 24h {failed_24h} 条）"))
    else:
        results.append((OK, "queue:send-failed", "无发送失败"))
    return results


def check_storage(db_path, bridge_dir, db_warn_bytes=DB_WARN_BYTES):
    """messages.db/-wal 大小、磁盘剩余。"""
    results = []
    if os.path.isfile(db_path):
        db_size = os.path.getsize(db_path)
        wal_size = os.path.getsize(db_path + "-wal") \
            if os.path.isfile(db_path + "-wal") else 0
        detail = (f"messages.db {db_size / 1024 / 1024:.1f}MB"
                  + (f"，-wal {wal_size / 1024:.0f}KB" if wal_size else ""))
        if db_size > db_warn_bytes:
            results.append((WARN, "storage:db", detail + "（超过 100MB）"))
        else:
            results.append((OK, "storage:db", detail))
    else:
        results.append((FAIL, "storage:db", f"缺失：{db_path}"))
    try:
        free = shutil.disk_usage(bridge_dir).free
    except OSError as exc:
        return results + [(FAIL, "storage:disk", f"查询失败：{exc}")]
    detail = f"剩余 {free / 1024 / 1024 / 1024:.1f}GB"
    if free < DISK_FAIL_BYTES:
        results.append((FAIL, "storage:disk", detail + "（不足 1GB）"))
    elif free < DISK_WARN_BYTES:
        results.append((WARN, "storage:disk", detail + "（不足 5GB）"))
    else:
        results.append((OK, "storage:disk", detail))
    return results


def _default_scopes_provider():
    from feishu_bridge.core import check_scopes

    return check_scopes.fetch_scope_maps()


def check_scopes(provider=None):
    """复用 check_scopes：必需项缺 tenant 授权 → FAIL，仅 user → WARN；
    接口调用失败 → WARN。"""
    provider = provider or _default_scopes_provider
    try:
        granted, seen = provider()
    except Exception as exc:  # noqa: BLE001 - 权限接口失败只 WARN
        return [(WARN, "scopes", f"权限接口调用失败：{exc}")]
    from feishu_bridge.core import check_scopes

    results = []
    for scope in REQUIRED_SCOPES:
        status = check_scopes.status_of(scope, granted, seen)
        if status == check_scopes.STATUS_GRANTED:
            continue
        if status == check_scopes.STATUS_USER_ONLY:
            results.append((WARN, f"scope:{scope}", "仅 user 身份授权"))
        else:
            results.append((FAIL, f"scope:{scope}", f"{status}（缺 tenant 授权）"))
    if not results:
        results.append((OK, "scopes",
                        f"核心权限 {len(REQUIRED_SCOPES)}/{len(REQUIRED_SCOPES)}"
                        " tenant 已开通"))
    return results


def run_all(opts, scopes_provider=None, service_run=None,
            fetch_health=None):
    """跑全部检查，返回结果列表。"""
    results = [check_python()]
    results += check_env(opts.env_file)
    results += check_services(health_url=opts.health_url,
                              run=service_run, fetch_health=fetch_health)
    results.append(check_wss(opts.wss_file))
    results += check_hook(opts.hook_script, opts.hook_last_run,
                          opts.bridge_dir,
                          hook_last_error=opts.hook_last_error)
    results += check_queue(opts.db)
    results += check_storage(opts.db, opts.bridge_dir)
    results += check_scopes(provider=scopes_provider)
    return results


def main(argv=None):
    parser = argparse.ArgumentParser(description="Feishu × Muse 桥只读自检")
    bridge_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    parser.add_argument("--bridge-dir", default=bridge_dir)
    parser.add_argument("--env-file", default=None)
    parser.add_argument("--db", default=None)
    parser.add_argument("--wss-file", default=None)
    parser.add_argument("--hook-script",
                        default=os.path.expanduser(
                            "~/hooks/scripts/feishu-new-message.sh"))
    parser.add_argument("--hook-last-run", default=None)
    parser.add_argument("--hook-last-error", default=None)
    parser.add_argument("--health-url",
                        default="http://127.0.0.1:8765/health")
    opts = parser.parse_args(argv)
    opts.env_file = opts.env_file or os.path.join(opts.bridge_dir, ".env")
    opts.db = opts.db or os.path.join(opts.bridge_dir, "messages.db")
    opts.wss_file = opts.wss_file or os.path.join(
        opts.bridge_dir, "wss_status.json")
    opts.hook_last_run = opts.hook_last_run or os.path.join(
        opts.bridge_dir, "hook_last_run")
    opts.hook_last_error = opts.hook_last_error or os.path.join(
        opts.bridge_dir, "hook_last_error")
    load_env_file(opts.env_file)
    results = run_all(opts)
    n_ok = n_warn = n_fail = 0
    for level, name, detail in results:
        print(f"{level:<4} {name}: {detail}")
        if level == OK:
            n_ok += 1
        elif level == WARN:
            n_warn += 1
        else:
            n_fail += 1
    print(f"doctor: {n_ok} OK，{n_warn} WARN，{n_fail} FAIL")
    if n_fail:
        print("提示：恢复手册待 B4（B4 未实施）。")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
