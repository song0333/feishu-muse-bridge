#!/usr/bin/env python3
"""本地 faster-whisper 转写（由 whisper venv 的 python 运行）。

用法：<whisper-python> transcribe_audio.py <音频路径> [模型]
模型默认 tiny（75MB 缓存、int8、CPU 2 线程，VM 资源友好）；
只用本地缓存（local_files_only），不联网下载。输出纯文本到
stdout；失败非零退出、错误走 stderr。
"""
import os
import sys


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv:
        print("usage: transcribe_audio.py <path> [model]",
              file=sys.stderr)
        return 2
    path = argv[0]
    model_name = argv[1] if len(argv) > 1 else "tiny"
    try:
        from faster_whisper import WhisperModel
        model = WhisperModel(
            model_name, device="cpu", compute_type="int8",
            cpu_threads=2, local_files_only=True)
        segments, _info = model.transcribe(
            path, language="zh", beam_size=1, vad_filter=True)
        text = "".join(seg.text for seg in segments).strip()
    except Exception as e:  # noqa: BLE001（调用方回落）
        print(f"transcribe failed: {e}", file=sys.stderr)
        return 1
    sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
