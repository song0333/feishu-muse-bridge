#!/usr/bin/env python3
"""扫码把飞书应用凭证直达本机 .env（Secret 不打印、不进日志）。

用法: .venv/bin/python tools_local/register_credentials.py <expected_app_id>
流程: lark.register_app(app_id=...) 生成二维码 URL -> 写 qr_url.txt/qr.png
      -> 用户飞书扫码确认 -> 结果校验 client_id 与预期一致 ->
      原子写 .env (0600)，目录收紧 0700，删除二维码文件。
"""
import os
import secrets
import sys

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ENV_PATH = os.path.join(BASE, ".env")
QR_URL_PATH = os.path.join(BASE, "qr_url.txt")
QR_PNG_PATH = os.path.join(BASE, "qr.png")


def _parse_env(text):
    pairs = []
    for line in text.splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            pairs.append((k.strip(), v.strip()))
    return pairs


def write_env(result, expected_app_id, env_path=ENV_PATH):
    client_id = (result or {}).get("client_id") or ""
    client_secret = (result or {}).get("client_secret") or ""
    user_info = (result or {}).get("user_info") or {}
    open_id = user_info.get("open_id") or ""
    if client_id != expected_app_id:
        raise SystemExit(f"ABORT client_id mismatch: got {client_id!r}")
    if not client_secret:
        raise SystemExit("ABORT empty client_secret")
    if not open_id:
        raise SystemExit("ABORT empty open_id")

    existing = {}
    order = []
    if os.path.exists(env_path):
        with open(env_path, encoding="utf-8") as f:
            for k, v in _parse_env(f.read()):
                existing[k] = v
                order.append(k)

    updates = {
        "FEISHU_APP_ID": client_id,
        "FEISHU_APP_SECRET": client_secret,
        "FEISHU_DOMAIN": "feishu",
        "ALLOWED_OPEN_IDS": open_id,
        "FEISHU_OWNER_OPEN_ID": open_id,
        "QUEUE_API_HOST": "127.0.0.1",
        "QUEUE_API_PORT": "8765",
        "QUEUE_DB": "messages.db",
        "DOWNLOAD_DIR": "./downloads",
    }
    if not existing.get("QUEUE_API_KEY"):
        updates["QUEUE_API_KEY"] = secrets.token_urlsafe(32)
    for k, v in updates.items():
        if k not in existing:
            order.append(k)
        existing[k] = v

    base_dir = os.path.dirname(env_path) or "."
    os.chmod(base_dir, 0o700)
    tmp = env_path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            for k in order:
                f.write(f"{k}={existing[k]}\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, env_path)
        os.chmod(env_path, 0o600)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)
    return open_id


def main(argv=None, register_fn=None):
    argv = argv if argv is not None else sys.argv[1:]
    if len(argv) != 1 or not argv[0].startswith("cli_"):
        print("usage: register_credentials.py <cli_app_id>", file=sys.stderr)
        return 2
    expected = argv[0]

    def on_qr_code(info):
        url = info.get("url") or ""
        expire = info.get("expire_in")
        fd = os.open(QR_URL_PATH, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(url + "\n")
        try:
            import qrcode

            qrcode.make(url).save(QR_PNG_PATH)
            os.chmod(QR_PNG_PATH, 0o600)
        except Exception as exc:  # 二维码图失败不阻塞，URL 还在
            print(f"QR_PNG_FAILED {type(exc).__name__}", flush=True)
        print(f"QR_READY expire_in={expire}", flush=True)

    def on_status(info):
        status = info.get("status") if isinstance(info, dict) else info
        print(f"STATUS {status}", flush=True)

    if register_fn is None:
        import lark_oapi as lark

        register_fn = lark.register_app
    try:
        result = register_fn(
            on_qr_code=on_qr_code,
            on_status_change=on_status,
            app_id=expected,
            source="marley-feishu-bridge",
        )
        open_id = write_env(result, expected)
        print(f"DONE app_id={expected} open_id_tail={open_id[-4:]}", flush=True)
        return 0
    finally:
        for p in (QR_URL_PATH, QR_PNG_PATH):
            try:
                os.remove(p)
            except FileNotFoundError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
