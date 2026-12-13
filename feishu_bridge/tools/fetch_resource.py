"""从飞书下载消息资源（文件/图片/视频/音频）。

用法：
    .venv/bin/python -m feishu_bridge.tools.fetch_resource <message_id> <file_key> --type file|image|video|audio [--out 路径]

凭证只从 .env 读（FEISHU_APP_ID / FEISHU_APP_SECRET），不打印。
默认存到 downloads/<file_key>，可用 --out 指定路径。
下载内容超过 30MB（MEDIA_MAX_BYTES）时先报错、不落盘（feishu_api 校验）。
流式下载：先读 Content-Length 快速拒绝，再边读边累计，超限立即断开、
不写盘；通过则边读边写临时文件，完成后 os.replace 到目标路径。
失败时打印统一格式的飞书错误（code/msg/log_id）并以非零退出。
"""
import argparse
import json
import os
import sys
import tempfile
from urllib.parse import quote

import requests
from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import (BASE, MEDIA_MAX_BYTES, FeishuError, check_media_bytes,
                        fail_error, get_tenant_access_token)
from feishu_bridge.core.guard import resolve_download_path, sanitize_file_key

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

# 流式读块大小（1MB）；JSON 错误体识别只看首块。
CHUNK_SIZE = 1024 * 1024


def main() -> None:
    parser = argparse.ArgumentParser(description="下载飞书消息资源")
    parser.add_argument("message_id")
    parser.add_argument("file_key")
    parser.add_argument("--type", dest="type", default="file",
                        choices=["file", "image", "video", "audio"])
    parser.add_argument("--out", default="")
    args = parser.parse_args()

    # Marley P1-3：file_key/message_id 净化 + 落盘路径断言在
    # downloads 内，全部在取 token/发请求之前拦截。
    bridge_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    download_dir = os.environ.get(
        "DOWNLOAD_DIR", os.path.join(bridge_dir, "downloads"))
    if not os.path.isabs(download_dir):
        download_dir = os.path.join(bridge_dir, download_dir)
    try:
        sanitize_file_key(args.file_key)
        sanitize_file_key(args.message_id)
        out = resolve_download_path(download_dir, args.file_key, args.out)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    os.makedirs(os.path.dirname(out), exist_ok=True)

    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")

    url = (f"{BASE}/im/v1/messages/{quote(args.message_id, safe='')}"
           f"/resources/{quote(args.file_key, safe='')}")
    try:
        resp = requests.get(
            url,
            params={"type": args.type},
            headers={"Authorization": f"Bearer {token}"},
            timeout=300,
            stream=True,
        )
    except requests.RequestException as e:
        print(f"download failed: request error: {e}", file=sys.stderr)
        sys.exit(1)

    # 30MB 上限：先看 Content-Length 快速拒绝（body 前），再边读边累计。
    try:
        declared = resp.headers.get("Content-Length")
        if declared is not None:
            check_media_bytes(int(declared))
    except ValueError as e:
        print(f"download failed: {e}（上限 {MEDIA_MAX_BYTES} 字节，30MB）",
              file=sys.stderr)
        sys.exit(1)

    out_dir = os.path.dirname(os.path.abspath(out))
    tmp_fd, tmp_path = tempfile.mkstemp(prefix=".fetch-", dir=out_dir)

    total = 0
    first_chunk = b""
    json_buf = None  # 疑似 JSON 错误体时累积全文；否则为 None
    try:
        with os.fdopen(tmp_fd, "wb") as f:
            for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                if not chunk:
                    continue
                if json_buf is None and total == 0 and not first_chunk:
                    # 首块：判断是否为 JSON 错误体（成功后该块即文件首块）。
                    first_chunk = chunk
                    content_type = resp.headers.get("Content-Type", "")
                    if ("application/json" in content_type
                            or chunk[:1] == b"{"):
                        json_buf = chunk
                        if len(json_buf) > MEDIA_MAX_BYTES:
                            resp.close()
                            check_media_bytes(len(json_buf))
                        continue
                if json_buf is not None:
                    json_buf += chunk
                    if len(json_buf) > MEDIA_MAX_BYTES:
                        resp.close()
                        check_media_bytes(len(json_buf))
                    continue
                total += len(chunk)
                if total > MEDIA_MAX_BYTES:
                    # 超限：立即断开，不写盘（已写部分随临时文件一起丢弃）。
                    resp.close()
                    check_media_bytes(total)
                f.write(chunk)
    except requests.RequestException as e:
        os.unlink(tmp_path)
        print(f"download failed: request error: {e}", file=sys.stderr)
        sys.exit(1)
    except ValueError as e:  # check_media_bytes 超限
        os.unlink(tmp_path)
        print(f"download failed: {e}（上限 {MEDIA_MAX_BYTES} 字节，30MB）",
              file=sys.stderr)
        sys.exit(1)

    if json_buf is not None:
        # 飞书出错时返回 JSON（含 code/msg），成功时返回二进制。
        # 流式下先读首块判断：是 JSON 错误体走现有 fail_error 路径。
        try:
            data = json.loads(json_buf.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            data = None
        if isinstance(data, dict) and data.get("code") not in (None, 0):
            os.unlink(tmp_path)
            fail_error(FeishuError(msg=data.get("msg") or "",
                                   code=data.get("code"),
                                   log_id=data.get("log_id"), raw=data),
                       "download")
        if isinstance(data, dict) and "code" in data and data["code"] == 0:
            # 极少数情况资源接口也可能包一层 JSON，视为异常
            os.unlink(tmp_path)
            print(f"download failed: unexpected json response: {data}",
                  file=sys.stderr)
            sys.exit(1)
        # 不是带 code 的 JSON（或根本不是 JSON）：按原有行为当文件内容落盘。
        total = len(json_buf)
        try:
            check_media_bytes(total)
        except ValueError as e:
            os.unlink(tmp_path)
            print(f"download failed: {e}（上限 {MEDIA_MAX_BYTES} 字节，30MB）",
                  file=sys.stderr)
            sys.exit(1)
        with open(tmp_path, "wb") as f:
            f.write(json_buf)
        first_chunk = json_buf[:500]

    if resp.status_code != 200:
        os.unlink(tmp_path)
        print(f"download failed: http={resp.status_code} "
              f"body={first_chunk[:500]!r}", file=sys.stderr)
        sys.exit(1)

    os.replace(tmp_path, out)
    print(f"saved to {out} ({total} bytes)")


if __name__ == "__main__":
    main()
