"""上传文件到飞书并以文件/视频/音频消息发到指定会话。

用法：
    .venv/bin/python -m feishu_bridge.send.send_file <chat_id> <文件路径> [--uuid <幂等键>]

先 multipart POST /open-apis/im/v1/files 上传，再 POST
/open-apis/im/v1/messages 发送：mp4/mov 用 msg_type "media"
（飞书的视频消息类型，不是 "video"），opus 音频用 msg_type "audio"，
其它用 "file"，content 均为 {"file_key": key}。
音视频上传时传 duration（毫秒，ffprobe 读；读不到不阻塞上传）。

语音条原生化：飞书上传的音频 file_type 只认 opus（官方文档
server-docs/im-v1/file/create：其它格式先用
``ffmpeg -i SourceFile.mp3 -acodec libopus -ac 1 -ar 16000 TargetFile.opus``
转码；duration 为上传参数，官方标可选、不传则不显示时长，故这里
只要 ffprobe 读得到就必传）。因此 .mp3/.wav/.m4a/.ogg 等音频默认先
自动转码为单声道 16kHz / 32kbps 的 opus 临时文件，再按 audio 发送，
用户收到的是可播放语音条而不是 MP3 文件附件。转码失败（或
FEISHU_AUDIO_AUTOTRANSCODE=0 关闭）时回落为原文件按 file 发送并在
输出里写明，不静默丢掉；临时文件发送后必清理。
可选调参：FEISHU_AUDIO_OPUS_SAMPLE_RATE（默认 16000，仅认
8000/12000/16000/24000/48000）、FEISHU_AUDIO_OPUS_BITRATE_KBPS
（默认 32，8–128）；非法值回落默认。
文件超过 30MB（MEDIA_MAX_BYTES）时先报错、不上传（转码产物同样校验）。
上传/发送失败时降级为只发一条文本提示（📎 文件名 + 失败原因），
不静默丢掉；降级文本发出后退出码为 0 并在输出里写明 fallback。
凭证只从 .env 读，不打印。打印 file_key 和返回的 message_id。
"""
import json
import mimetypes
import os
import subprocess
import sys
import tempfile

import requests
from dotenv import load_dotenv

from feishu_bridge.core.feishu_api import (BASE, MEDIA_MAX_BYTES, FeishuError, MediaTooLargeError,
                        check_media_size, fail_error, format_error,
                        get_media_duration_ms, get_tenant_access_token,
                        send_text_message)
from feishu_bridge.core.feishu_util import parse_target, parse_uuid_opt
from feishu_bridge.core.guard import ensure_outbound_target
from feishu_bridge.core.path_guard import ensure_sendable

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), ".env"))

CHAT_ID = sys.argv[1] if len(sys.argv) > 1 else ""
FILE_PATH = sys.argv[2] if len(sys.argv) > 2 else ""
# A2：可选幂等键（同一 uuid 1 小时内只成功一次；不传则不带）。
UUID_OPT = parse_uuid_opt(sys.argv[3:])

VIDEO_EXTS = {".mp4", ".mov"}
AUDIO_EXTS = {".opus"}  # 飞书文件上传的音频 file_type 只认 opus
# 非 opus 音频：默认自动转码 opus 后按语音条（msg_type audio）发送。
TRANSCODABLE_AUDIO_EXTS = {
    ".mp3", ".wav", ".m4a", ".ogg", ".oga", ".aac", ".flac",
    ".amr", ".wma", ".aiff", ".aif",
}
OPUS_SAMPLE_RATES = {8000, 12000, 16000, 24000, 48000}
TRANSCODE_TIMEOUT_S = 300


class TranscodeError(RuntimeError):
    """音频转 opus 失败；调用方回落为原文件发送。"""


def audio_autotranscode_enabled(env=None) -> bool:
    """FEISHU_AUDIO_AUTOTRANSCODE 开关：默认开，0/false/no/off 关。"""
    env = os.environ if env is None else env
    raw = (env.get("FEISHU_AUDIO_AUTOTRANSCODE") or "").strip().lower()
    return raw not in {"0", "false", "no", "off"}


def _opus_params(env=None):
    """(采样率, 码率 kbps)：env 可调，非法值回落 16000 / 32。"""
    env = os.environ if env is None else env
    try:
        rate = int(env.get("FEISHU_AUDIO_OPUS_SAMPLE_RATE") or 16000)
    except (TypeError, ValueError):
        rate = 16000
    if rate not in OPUS_SAMPLE_RATES:
        rate = 16000
    try:
        kbps = int(env.get("FEISHU_AUDIO_OPUS_BITRATE_KBPS") or 32)
    except (TypeError, ValueError):
        kbps = 32
    if not 8 <= kbps <= 128:
        kbps = 32
    return rate, kbps


def needs_transcode(path: str, env=None) -> bool:
    """该文件是否应自动转 opus：非 opus 音频且开关未关。"""
    ext = os.path.splitext(path)[1].lower()
    return ext in TRANSCODABLE_AUDIO_EXTS and audio_autotranscode_enabled(env)


def transcode_to_opus(src: str, env=None) -> str:
    """ffmpeg libopus 转单声道 opus 临时文件，返回其路径。

    失败抛 TranscodeError 并清理半成品；成功时调用方负责删临时文件。
    入参 src 必须已过路径白名单（main 里 ensure_sendable 之后才调用），
    本函数不做白名单判断、也不绕过它。
    """
    rate, kbps = _opus_params(env)
    fd, tmp_path = tempfile.mkstemp(prefix="feishu-voice-", suffix=".opus")
    os.close(fd)
    cmd = ["ffmpeg", "-nostdin", "-v", "error", "-y", "-i", src,
           "-vn", "-acodec", "libopus", "-ac", "1", "-ar", str(rate),
           "-b:a", f"{kbps}k", "-application", "voip", tmp_path]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=TRANSCODE_TIMEOUT_S)
    except (OSError, subprocess.SubprocessError) as e:
        _unlink_quiet(tmp_path)
        raise TranscodeError(f"ffmpeg 不可用: {e}") from e
    if proc.returncode != 0:
        _unlink_quiet(tmp_path)
        detail = (proc.stderr or "").strip().splitlines()
        raise TranscodeError(
            f"ffmpeg 退出码 {proc.returncode}"
            + (f": {detail[-1][:200]}" if detail else ""))
    try:
        check_media_size(tmp_path)
    except (MediaTooLargeError, OSError) as e:
        _unlink_quiet(tmp_path)
        raise TranscodeError(f"转码产物不可用: {e}") from e
    if os.path.getsize(tmp_path) == 0:
        _unlink_quiet(tmp_path)
        raise TranscodeError("转码产物为空文件")
    return tmp_path


def _unlink_quiet(path) -> None:
    try:
        if path:
            os.unlink(path)
    except OSError:
        pass


def prepare_upload(file_path: str):
    """决定实际上传的文件。返回 (upload_path, upload_name, tmp_path|None)。

    非 opus 音频且开关开：转码成功用 opus 临时文件（upload_name 换
    .opus 后缀）；转码失败/开关关：回落原文件并打印说明。其它文件
    原样。tmp_path 非 None 时调用方发送后必须删除。
    """
    ext = os.path.splitext(file_path)[1].lower()
    if ext not in TRANSCODABLE_AUDIO_EXTS:
        return file_path, os.path.basename(file_path), None
    if not audio_autotranscode_enabled():
        print("transcode=disabled (FEISHU_AUDIO_AUTOTRANSCODE 关闭)，"
              "按原文件发送（不是语音条）")
        return file_path, os.path.basename(file_path), None
    try:
        tmp_path = transcode_to_opus(file_path)
    except TranscodeError as e:
        print(f"transcode=failed fallback=original-file reason={e}；"
              "按原文件发送（不是语音条）", file=sys.stderr)
        return file_path, os.path.basename(file_path), None
    stem = os.path.splitext(os.path.basename(file_path))[0]
    print(f"transcode=opus {os.path.basename(file_path)} -> {stem}.opus"
          "（语音条）")
    return tmp_path, f"{stem}.opus", tmp_path


# 飞书 file_type 仅认 7 种：opus / mp4 / pdf / doc / xls / ppt / stream。
# .mp3 映射到 stream 只能当普通文件发——那是转码失败/关闭时的回落形态；
# 正常路径先经 prepare_upload 转 opus 再按 audio 发。
FILE_TYPE_MAP = {
    ".doc": "doc", ".docx": "doc",
    ".xls": "xls", ".xlsx": "xls",
    ".ppt": "ppt", ".pptx": "ppt",
    ".ogg": "opus",
}


def file_type_for(path: str) -> str:
    ext = os.path.splitext(path)[1].lower()
    if ext == ".pdf":
        return "pdf"
    if ext in VIDEO_EXTS:
        return "mp4"
    if ext in AUDIO_EXTS:
        return "opus"
    if ext in FILE_TYPE_MAP:
        return FILE_TYPE_MAP[ext]
    return "stream"


def classify_media(path: str):
    """返回 (file_type, msg_type, needs_duration)：视频/音频需传 duration。"""
    ext = os.path.splitext(path)[1].lower()
    if ext in VIDEO_EXTS:
        return "mp4", "media", True
    if ext in AUDIO_EXTS:
        return "opus", "audio", True
    return file_type_for(path), "file", False


def build_fallback_text(file_name: str, size: int, reason: str) -> str:
    """媒体发送失败时的降级文本（报告第 20 节出站降级：只发文本提示）。"""
    return (f"📎 {file_name}（{size} 字节）媒体消息发送失败：{reason}。"
            "文件未发出，请重试或换一种方式发送。")


def send_fallback(token: str, receive_id: str, receive_id_type: str,
                  file_name: str, size: int, reason: str) -> str:
    """发降级文本提示，返回其 message_id；降级本身失败则抛 FeishuError。"""
    return send_text_message(
        token, receive_id,
        build_fallback_text(file_name, size, reason), receive_id_type)


def main() -> None:
    if not CHAT_ID or not FILE_PATH:
        print("用法: send_file.py <chat_id> <文件路径>", file=sys.stderr)
        sys.exit(1)
    if not os.path.isfile(FILE_PATH):
        print(f"file not found: {FILE_PATH}", file=sys.stderr)
        sys.exit(1)
    # A1：外发路径白名单（拒绝 .env、messages.db 等敏感路径与硬链接）。
    # Marley P1-2：目标白名单同样在上传之前拦截；后续一律用 realpath。
    try:
        file_path = ensure_sendable(FILE_PATH)
        receive_id_type, receive_id = ensure_outbound_target(CHAT_ID)
    except (ValueError, FileNotFoundError) as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
    try:
        size = check_media_size(file_path)
    except MediaTooLargeError as e:
        print(f"error: {e}（上限 {MEDIA_MAX_BYTES} 字节，30MB）", file=sys.stderr)
        sys.exit(1)

    # 白名单（路径+目标）与大小校验全部通过后才转码；转码产物是系统
    # 临时文件、只供本次上传，finally 里必删（含 sys.exit 路径）。
    upload_path, upload_name, tmp_path = prepare_upload(file_path)
    try:
        _send(receive_id, receive_id_type, file_path, size,
              upload_path, upload_name)
    finally:
        _unlink_quiet(tmp_path)


def _send(receive_id: str, receive_id_type: str, file_path: str,
          size: int, upload_path: str, upload_name: str) -> None:
    try:
        token = get_tenant_access_token()
    except FeishuError as e:
        fail_error(e, "get tenant_access_token")

    file_name = os.path.basename(file_path)  # 降级文本用原文件名
    file_type, msg_type, needs_duration = classify_media(upload_path)
    duration_ms = None
    if needs_duration:
        # duration 以实际上传文件为准（转码后 ffprobe 读 opus）；
        # 读不到再退回读原文件，仍读不到才不传（官方可选、不传不显示）。
        duration_ms = get_media_duration_ms(upload_path)
        if duration_ms is None and upload_path != file_path:
            duration_ms = get_media_duration_ms(file_path)
        print(f"duration={duration_ms}ms" if duration_ms is not None
              else "duration=unknown (ffprobe 读不到，不阻塞上传)")
    mime, _ = mimetypes.guess_type(upload_path)
    if msg_type == "audio":
        mime = "audio/ogg"
    try:
        with open(upload_path, "rb") as f:
            upload_data = {"file_name": upload_name, "file_type": file_type}
            if duration_ms is not None:
                upload_data["duration"] = str(duration_ms)
            up = requests.post(
                f"{BASE}/im/v1/files",
                headers={"Authorization": f"Bearer {token}"},
                data=upload_data,
                files={"file": (upload_name, f, mime or "application/octet-stream")},
                timeout=300,
            )
        up_data = up.json()
    except requests.RequestException as e:
        reason = f"upload request error: {e}"
        print(f"upload failed: {reason}", file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size, reason)
        return
    except ValueError:
        reason = "upload request error: non-JSON response"
        print(f"upload failed: {reason}", file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size, reason)
        return
    if up_data.get("code") != 0:
        err = FeishuError(msg=up_data.get("msg") or "",
                          code=up_data.get("code"),
                          log_id=up_data.get("log_id"), raw=up_data)
        print(format_error("upload", err), file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size,
                          f"code={err.code} msg={err.msg}")
        return
    file_key = up_data["data"]["file_key"]
    print(f"uploaded file_key={file_key}")

    try:
        send_body = {
            "receive_id": receive_id,
            "msg_type": msg_type,
            "content": json.dumps({"file_key": file_key}, ensure_ascii=False),
        }
        if UUID_OPT:
            send_body["uuid"] = UUID_OPT
        send = requests.post(
            f"{BASE}/im/v1/messages?receive_id_type={receive_id_type}",
            headers={"Authorization": f"Bearer {token}",
                     "Content-Type": "application/json; charset=utf-8"},
            json=send_body,
            timeout=30,
        )
        send_data = send.json()
    except requests.RequestException as e:
        reason = f"send request error: {e}"
        print(f"send failed: {reason}", file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size, reason)
        return
    except ValueError:
        reason = "send request error: non-JSON response"
        print(f"send failed: {reason}", file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size, reason)
        return
    if send_data.get("code") != 0:
        err = FeishuError(msg=send_data.get("msg") or "",
                          code=send_data.get("code"),
                          log_id=send_data.get("log_id"), raw=send_data)
        print(format_error("send", err), file=sys.stderr)
        _fallback_or_exit(token, receive_id, receive_id_type,
                          file_name, size,
                          f"code={err.code} msg={err.msg}")
        return
    print(f"sent message_id={send_data['data']['message_id']}")


def _fallback_or_exit(token: str, receive_id: str, receive_id_type: str,
                      file_name: str, size: int, reason: str) -> None:
    """媒体失败降级：发文本提示；发出后退出 0，降级也失败则退出 1。"""
    try:
        fallback_id = send_fallback(token, receive_id, receive_id_type,
                                    file_name, size, reason)
    except FeishuError as e:
        print(f"fallback text also failed: {format_error('send text', e)}",
              file=sys.stderr)
        sys.exit(1)
    print(f"fallback=sent text message_id={fallback_id} "
          f"（媒体未发出，已用文本提示代替）")
    sys.exit(0)


if __name__ == "__main__":
    main()
