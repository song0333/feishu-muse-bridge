"""入站语音转写（交互第二批）：下载语音条 -> 本地
faster-whisper tiny 转写 -> 文本拼进队列 content。

资源评估：VM 6GiB 配额、宿主内存紧；tiny int8 模型约
75MB 缓存、推理峰值数百 MB，隔离子进程 + 全局串行锁 +
超时杀进程，绝不与 gateway 同进程加载模型。whisper 运行时
用独立 venv（FEISHU_WHISPER_PYTHON 可覆盖），桥 .venv 不
装 ctranslate2。任何失败回落只附 [语音] 占位，不阻塞入队
之外的流程（gateway 在 chat 串行队列里同步等，超时封顶）。

开关：FEISHU_VOICE_TRANSCRIBE=0 关；模型
FEISHU_WHISPER_MODEL（tiny/base/small，默认 tiny）；
超时 FEISHU_VOICE_TIMEOUT_SECS（默认 90）。
"""
import os
import subprocess
import threading
from urllib.parse import quote

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))
HOME = os.path.expanduser("~")
DEFAULT_WHISPER_PYTHON = os.path.join(
    HOME, "workspace", "hf-models-test", "venv-whisper",
    "bin", "python")
TRANSCRIBE_SCRIPT = os.path.join(
    BRIDGE_DIR, "tools_local", "transcribe_audio.py")
MAX_AUDIO_BYTES = 30 * 1024 * 1024

_lock = threading.Lock()


def enabled():
    return os.environ.get(
        "FEISHU_VOICE_TRANSCRIBE", "1").strip() != "0"


def whisper_python():
    return os.environ.get(
        "FEISHU_WHISPER_PYTHON", DEFAULT_WHISPER_PYTHON)


def timeout_secs():
    try:
        return max(10, int(os.environ.get(
            "FEISHU_VOICE_TIMEOUT_SECS", "90")))
    except ValueError:
        return 90


def download_audio(message_id, file_key, download_dir=None):
    """下载语音资源到 downloads/voice/，返回路径。失败抛错。"""
    import requests

    from feishu_bridge.core.feishu_api import (
        BASE, get_tenant_access_token)
    from feishu_bridge.core.guard import (
        resolve_download_path, sanitize_file_key)
    download_dir = download_dir or os.path.join(
        BRIDGE_DIR, "downloads")
    voice_dir = os.path.join(download_dir, "voice")
    sanitize_file_key(file_key)
    sanitize_file_key(message_id)
    out = resolve_download_path(voice_dir, file_key, "")
    os.makedirs(voice_dir, exist_ok=True)
    token = get_tenant_access_token()
    url = (f"{BASE}/im/v1/messages/{quote(message_id, safe='')}"
           f"/resources/{quote(file_key, safe='')}")
    resp = requests.get(
        url, params={"type": "audio"},
        headers={"Authorization": f"Bearer {token}"},
        timeout=60, stream=True)
    resp.raise_for_status()
    total = 0
    tmp = out + ".tmp"
    with open(tmp, "wb") as f:
        for chunk in resp.iter_content(1024 * 256):
            total += len(chunk)
            if total > MAX_AUDIO_BYTES:
                f.close()
                os.unlink(tmp)
                raise ValueError("audio too large")
            f.write(chunk)
    os.replace(tmp, out)
    return out


def transcribe_file(path, runner=None):
    """子进程转写，返回文本（可空）。失败/超时抛错。"""
    model = os.environ.get("FEISHU_WHISPER_MODEL", "tiny")
    cmd = [whisper_python(), TRANSCRIBE_SCRIPT, path, model]
    run = runner or subprocess.run
    with _lock:  # 串行：同一时刻只跑一个推理，护内存
        proc = run(cmd, capture_output=True, text=True,
                   timeout=timeout_secs())
    if proc.returncode != 0:
        raise RuntimeError(
            f"transcribe rc={proc.returncode}: "
            f"{(proc.stderr or '')[:200]}")
    return (proc.stdout or "").strip()


def enrich_audio_text(message_id, file_key, base_text="[语音]",
                      download_fn=None, transcribe_fn=None):
    """语音入站文本增强：成功拼 [语音转写]，失败回落占位。

    永不抛错：转写是增强不是门禁，失败 worker 仍能看到
    [语音] 并请机主打字（prompt 已写明）。"""
    if not enabled() or not file_key:
        return base_text
    try:
        path = (download_fn or download_audio)(message_id, file_key)
        text = (transcribe_fn or transcribe_file)(path)
    except Exception as e:  # noqa: BLE001（回落占位）
        print(f"[voice] transcribe skipped {message_id}: {e}")
        return base_text
    if not text:
        return base_text
    return f"[语音转写] {text[:2000]}"
