"""一次性脚本：上传图片到飞书并以图片消息发到指定会话。

用法：.venv/bin/python -m feishu_bridge.send.send_image <chat_id> <图片路径> [--uuid <幂等键>]
凭证只从 .env 读，不打印。图片超过 30MB（MEDIA_MAX_BYTES）时先报错、
不上传；空文件直接拦截。失败时打印统一格式的错误并以非零退出。
"""
import json
import os
import sys

from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import MEDIA_MAX_BYTES, MediaTooLargeError, check_media_size
from feishu_bridge.core.feishu_util import parse_target, parse_uuid_opt
from feishu_bridge.core.guard import ensure_outbound_target
from feishu_bridge.core.path_guard import ensure_sendable

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    CreateImageRequest,
    CreateImageRequestBody,
    CreateMessageRequest,
    CreateMessageRequestBody,
)

CHAT_ID = sys.argv[1]
IMAGE_PATH = sys.argv[2]
# A2：可选幂等键（同一 uuid 1 小时内只成功一次；不传则不带）。
UUID_OPT = parse_uuid_opt(sys.argv[3:])

try:
    size = check_media_size(IMAGE_PATH)
except FileNotFoundError:
    print(f"file not found: {IMAGE_PATH}", file=sys.stderr)
    sys.exit(1)
except MediaTooLargeError as e:
    print(f"error: {e}（上限 {MEDIA_MAX_BYTES} 字节，30MB）", file=sys.stderr)
    sys.exit(1)
if size == 0:
    print(f"error: 空文件，拒绝上传：{IMAGE_PATH}", file=sys.stderr)
    sys.exit(1)
# A1：外发路径白名单（拒绝 .env、messages.db 等敏感路径与硬链接）。
try:
    IMAGE_PATH = ensure_sendable(IMAGE_PATH)
    # Marley P1-2：出站目标白名单，上传之前拦截。
    receive_id_type, receive_id = ensure_outbound_target(CHAT_ID)
except (ValueError, FileNotFoundError) as e:
    print(f"error: {e}", file=sys.stderr)
    sys.exit(1)

client = lark.Client.builder().app_id(os.environ["FEISHU_APP_ID"]).app_secret(os.environ["FEISHU_APP_SECRET"]).build()

with open(IMAGE_PATH, "rb") as f:
    up_req = (
        CreateImageRequest.builder()
        .request_body(
            CreateImageRequestBody.builder().image_type("message").image(f).build()
        )
        .build()
    )
    up_resp = client.im.v1.image.create(up_req)
if not up_resp.success():
    print(f"upload failed: {up_resp.msg} code={up_resp.code} log_id={up_resp.log_id}")
    sys.exit(1)
image_key = up_resp.data.image_key
print(f"uploaded image_key={image_key}")

msg_body_builder = (
    CreateMessageRequestBody.builder()
    .receive_id(receive_id)
    .msg_type("image")
    .content(json.dumps({"image_key": image_key}, ensure_ascii=False))
)
if UUID_OPT:
    msg_body_builder = msg_body_builder.uuid(UUID_OPT)
msg_req = (
    CreateMessageRequest.builder()
    .receive_id_type(receive_id_type)
    .request_body(msg_body_builder.build())
    .build()
)
msg_resp = client.im.v1.message.create(msg_req)
if not msg_resp.success():
    print(f"send failed: {msg_resp.msg} code={msg_resp.code} log_id={msg_resp.log_id}")
    sys.exit(1)
print(f"sent image message_id={msg_resp.data.message_id}")
