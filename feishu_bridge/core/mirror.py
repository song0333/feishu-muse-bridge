"""飞书对话本地镜像自动刷新（feishu-mirror-latest.md/.html）。

机制（参考 shared_context.maybe_refresh_async）：
- gateway 入队成功、queue_api 回复成功后调用
  maybe_refresh_async()：节流（默认 60 秒内只刷一次）+
  后台 daemon 线程执行，绝不阻塞消息处理；节流窗口内的
  触发会排一个尾随定时器，窗口结束自动补刷一次，保证
  最新回复最终进镜像（多次触发只排一个）。
- 固定文件名 feishu-mirror-latest.md / .html，原子写
  （同目录临时文件 + os.replace），权限 0600；只写本地
  ~/workspace/feishu-mirror/，不外发。
- 只读打开 messages.db（mode=ro），跳过 card_action 行，
  只取 id/类型/正文/回复/状态/时间，不导出 token 等字段。
- 任何失败只打一行 [mirror] 日志、静默返回，永不抛错。

开关（env，默认开）：
- FEISHU_MIRROR_AUTO=0   关闭自动刷新（手动导出不受影响）
- FEISHU_MIRROR_DIR      镜像目录（默认 ~/workspace/feishu-mirror）
- FEISHU_MIRROR_LIMIT    导出最近轮数（默认 200）
- FEISHU_MIRROR_INTERVAL_SECS  节流间隔秒（默认 60）
"""
import html
import os
import sqlite3
import tempfile
import threading
import time

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))
DEFAULT_DB_PATH = os.path.join(BRIDGE_DIR, "messages.db")
DEFAULT_OUT_DIR = os.path.expanduser("~/workspace/feishu-mirror")
LATEST_MD = "feishu-mirror-latest.md"
LATEST_HTML = "feishu-mirror-latest.html"
DEFAULT_LIMIT = 200
DEFAULT_INTERVAL_SECS = 60

_lock = threading.Lock()          # 保护节流状态
_write_lock = threading.Lock()    # 串行化实际写文件
_last_run = 0.0                   # monotonic，上次开始刷新时刻
_timer = None                     # 尾随补刷定时器（至多一个）
_pending = None                   # (db_path, out_dir) 待补刷参数


def enabled():
    """自动刷新开关：默认开，FEISHU_MIRROR_AUTO=0 关。"""
    return os.environ.get("FEISHU_MIRROR_AUTO", "1").strip() != "0"


def _out_dir(out_dir=None):
    return out_dir or os.environ.get("FEISHU_MIRROR_DIR") \
        or DEFAULT_OUT_DIR


def _limit(limit=None):
    if limit is not None:
        return int(limit)
    try:
        return max(1, int(os.environ.get("FEISHU_MIRROR_LIMIT",
                                         DEFAULT_LIMIT)))
    except (TypeError, ValueError):
        return DEFAULT_LIMIT


def _interval(interval=None):
    if interval is not None:
        return float(interval)
    try:
        return max(0.0, float(os.environ.get(
            "FEISHU_MIRROR_INTERVAL_SECS", DEFAULT_INTERVAL_SECS)))
    except (TypeError, ValueError):
        return float(DEFAULT_INTERVAL_SECS)


def fetch_rows(db_path=None, limit=None):
    """只读取最近 limit 轮（跳过 card_action），时间正序。"""
    db_path = db_path or DEFAULT_DB_PATH
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True,
                           timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, message_type, content, reply_text, status,"
            " create_time_ms, replied_at FROM messages"
            " WHERE message_type != 'card_action'"
            " ORDER BY id DESC LIMIT ?", (_limit(limit),)).fetchall()
    finally:
        conn.close()
    return [dict(r) for r in reversed(rows)]


def _fmt_ms(ms):
    if not ms:
        return ""
    return time.strftime("%Y-%m-%d %H:%M",
                         time.localtime(ms / 1000))


def build_markdown(rows):
    lines = ["# 飞书对话镜像", "",
             f"导出于 {_fmt_ms(int(time.time() * 1000))}，"
             f"共 {len(rows)} 轮（本地文件，不外发）", ""]
    for r in rows:
        lines.append(f"## #{r['id']} {_fmt_ms(r['create_time_ms'])}"
                     f" · {r['message_type']} · {r['status']}")
        lines += ["", "**你**", "", (r["content"] or "").strip(),
                  "", "**Marley**", "",
                  (r["reply_text"] or "（未回复）").strip(), ""]
    return "\n".join(lines)


def build_html(rows):
    parts = ["<!DOCTYPE html><html lang=zh><head><meta charset=utf-8>",
             "<meta name=viewport content='width=device-width,"
             "initial-scale=1'><title>飞书对话镜像</title>",
             "<style>body{font-family:system-ui;max-width:760px;"
             "margin:auto;padding:16px;line-height:1.6}"
             ".q{background:#eef4ff;border-radius:12px;padding:10px 14px}"
             ".a{background:#f6f6f6;border-radius:12px;padding:10px 14px}"
             "pre{white-space:pre-wrap;font:inherit;margin:0}"
             "h3{color:#888;font-size:13px}</style></head><body>",
             "<h1>飞书对话镜像</h1>"]
    for r in rows:
        parts.append(
            f"<h3>#{r['id']} {_fmt_ms(r['create_time_ms'])} · "
            f"{html.escape(r['message_type'] or '')} · "
            f"{html.escape(r['status'] or '')}</h3>")
        parts.append("<div class=q><pre>"
                     + html.escape(r["content"] or "")
                     + "</pre></div>")
        parts.append("<div class=a><pre>"
                     + html.escape(r["reply_text"] or "（未回复）")
                     + "</pre></div>")
    parts.append("</body></html>")
    return "\n".join(parts)


def _atomic_write_0600(path, text):
    """同目录临时文件（0600）写完再 os.replace，读者不见半成品。"""
    fd, tmp = tempfile.mkstemp(
        dir=os.path.dirname(path) or ".",
        prefix=".feishu-mirror-", suffix=".tmp")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def refresh(db_path=None, out_dir=None, limit=None):
    """同步刷新 latest 镜像；成功返回 [md, html] 路径，
    失败只记日志返回 None（永不抛错）。"""
    out_dir = _out_dir(out_dir)
    try:
        with _write_lock:
            rows = fetch_rows(db_path, limit)
            os.makedirs(out_dir, exist_ok=True)
            paths = []
            for name, text in ((LATEST_MD, build_markdown(rows)),
                               (LATEST_HTML, build_html(rows))):
                path = os.path.join(out_dir, name)
                _atomic_write_0600(path, text)
                paths.append(path)
            return paths
    except Exception as exc:  # noqa: BLE001 - 镜像失败不影响主流程
        print(f"[mirror] refresh failed: {type(exc).__name__}: {exc}")
        return None


def _run_pending():
    global _timer, _pending
    with _lock:
        _timer = None
        pending, _pending = _pending, None
    if pending:
        maybe_refresh_async(db_path=pending[0], out_dir=pending[1],
                            force=True)


def maybe_refresh_async(db_path=None, out_dir=None, interval=None,
                        force=False, runner=None):
    """入队/回复后节流触发后台刷新，不阻塞调用方。

    返回 True=已启动后台刷新；False=开关关、或节流窗口内
    （已排尾随补刷，窗口结束自动刷）。runner 可注入测试
    替身（同步执行），默认起 daemon 线程。
    """
    global _last_run, _timer, _pending
    if not enabled():
        return False
    interval = _interval(interval)
    now = time.monotonic()
    with _lock:
        wait = interval - (now - _last_run)
        if not force and _last_run and wait > 0:
            _pending = (db_path, out_dir)
            if _timer is None:
                _timer = threading.Timer(wait, _run_pending)
                _timer.daemon = True
                _timer.name = "mirror-refresh-trailing"
                _timer.start()
            return False
        _last_run = now
        _pending = None
    if runner is not None:
        runner(lambda: refresh(db_path, out_dir))
    else:
        threading.Thread(
            target=refresh, args=(db_path, out_dir), daemon=True,
            name="mirror-refresh").start()
    return True


def _reset_state_for_tests():
    global _last_run, _timer, _pending
    with _lock:
        if _timer is not None:
            _timer.cancel()
        _timer = None
        _pending = None
        _last_run = 0.0
