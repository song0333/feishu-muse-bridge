"""send_file 语音出站原生化单测：非 opus 音频自动转 opus 按语音条发送。

全部离线：网络/token mock，ffmpeg 多数 mock subprocess；另有一个真
ffmpeg 小样本（本机无 ffmpeg 时 skip）。绝不真发消息。
"""
import harness  # noqa: F401  必须先于生产模块

import contextlib
import io
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

import requests

from feishu_bridge.core import feishu_api as fa
from feishu_bridge.send import send_file as sf

OUTGOING = os.path.join(harness.TMP, "outgoing")
DM = harness.DM


def write_file(path, data=b"x"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    return path


class Capture:
    def __init__(self, fn):
        self.out, self.err, self.code = "", "", None
        buf_o, buf_e = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(buf_o), \
                    contextlib.redirect_stderr(buf_e):
                fn()
        except SystemExit as e:
            self.code = e.code
        self.out, self.err = buf_o.getvalue(), buf_e.getvalue()


class FakeResp:
    def __init__(self, payload):
        self._payload = payload

    def json(self):
        return self._payload


class FakeRequests:
    RequestException = requests.RequestException

    def __init__(self, queue):
        self.queue = list(queue)
        self.calls = []

    def post(self, *a, **k):
        # files 里的文件对象在 with 退出后关闭，这里先把内容读出来留证
        files = k.get("files") or {}
        if "file" in files:
            name, fh, mime = files["file"]
            k = dict(k, files={"file": (name, fh.read(), mime)})
        self.calls.append((a, k))
        return self.queue.pop(0)


def ok_queue():
    return [FakeResp({"code": 0, "data": {"file_key": "file_fake"}}),
            FakeResp({"code": 0, "data": {"message_id": "om_sent"}})]


class TestClassifyAndSwitch(unittest.TestCase):
    def test_needs_transcode_exts(self):
        for ext in (".mp3", ".wav", ".m4a", ".ogg", ".aac", ".flac",
                    ".amr", ".MP3"):
            self.assertTrue(sf.needs_transcode(f"a{ext}", env={}), ext)
        for name in ("a.opus", "a.mp4", "a.pdf", "a.txt", "noext"):
            self.assertFalse(sf.needs_transcode(name, env={}), name)

    def test_env_switch(self):
        for off in ("0", "false", "NO", "off", " Off "):
            env = {"FEISHU_AUDIO_AUTOTRANSCODE": off}
            self.assertFalse(sf.audio_autotranscode_enabled(env), off)
            self.assertFalse(sf.needs_transcode("a.mp3", env=env), off)
        for on in ("", "1", "true", "yes", "anything"):
            env = {"FEISHU_AUDIO_AUTOTRANSCODE": on}
            self.assertTrue(sf.audio_autotranscode_enabled(env), on)

    def test_opus_params(self):
        self.assertEqual(sf._opus_params({}), (16000, 32))
        self.assertEqual(sf._opus_params(
            {"FEISHU_AUDIO_OPUS_SAMPLE_RATE": "24000",
             "FEISHU_AUDIO_OPUS_BITRATE_KBPS": "48"}), (24000, 48))
        # 非法值回落默认，不把怪参数传给 ffmpeg
        self.assertEqual(sf._opus_params(
            {"FEISHU_AUDIO_OPUS_SAMPLE_RATE": "44100",
             "FEISHU_AUDIO_OPUS_BITRATE_KBPS": "9999"}), (16000, 32))
        self.assertEqual(sf._opus_params(
            {"FEISHU_AUDIO_OPUS_SAMPLE_RATE": "abc",
             "FEISHU_AUDIO_OPUS_BITRATE_KBPS": "x"}), (16000, 32))


class TestTranscodeToOpusMock(unittest.TestCase):
    def test_cmd_and_success(self):
        seen = {}

        def fake_run(cmd, **kw):
            seen["cmd"] = cmd
            with open(cmd[-1], "wb") as f:
                f.write(b"OggS-fake-opus")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(sf.subprocess, "run", fake_run):
            tmp = sf.transcode_to_opus("/x/voice.mp3", env={})
        try:
            cmd = seen["cmd"]
            self.assertEqual(cmd[0], "ffmpeg")
            for needle in ("libopus", "-ac", "1", "-ar", "16000",
                           "-b:a", "32k"):
                self.assertIn(needle, cmd)
            self.assertTrue(tmp.endswith(".opus"))
            self.assertGreater(os.path.getsize(tmp), 0)
        finally:
            os.unlink(tmp)

    def test_failure_cleans_tmp(self):
        made = []

        def fake_run(cmd, **kw):
            made.append(cmd[-1])
            return subprocess.CompletedProcess(cmd, 1, "", "bad data\n")

        with mock.patch.object(sf.subprocess, "run", fake_run):
            with self.assertRaises(sf.TranscodeError) as cm:
                sf.transcode_to_opus("/x/voice.mp3", env={})
        self.assertIn("bad data", str(cm.exception))
        self.assertFalse(os.path.exists(made[0]))

    def test_ffmpeg_missing_and_empty_output(self):
        with mock.patch.object(sf.subprocess, "run",
                               side_effect=FileNotFoundError("ffmpeg")):
            with self.assertRaises(sf.TranscodeError):
                sf.transcode_to_opus("/x/voice.mp3", env={})

        def empty_run(cmd, **kw):  # mkstemp 已建空文件，ffmpeg 不写
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with mock.patch.object(sf.subprocess, "run", empty_run):
            with self.assertRaises(sf.TranscodeError):
                sf.transcode_to_opus("/x/voice.mp3", env={})


class TestPrepareUpload(unittest.TestCase):
    def test_non_audio_passthrough(self):
        with mock.patch.object(sf, "transcode_to_opus") as m:
            up, name, tmp = sf.prepare_upload("/x/doc.pdf")
        self.assertEqual((up, name, tmp), ("/x/doc.pdf", "doc.pdf", None))
        m.assert_not_called()

    def test_disabled_falls_back_original(self):
        with mock.patch.dict(os.environ,
                             {"FEISHU_AUDIO_AUTOTRANSCODE": "0"}), \
                mock.patch.object(sf, "transcode_to_opus") as m:
            cap = Capture(lambda: sf.prepare_upload("/x/voice.mp3"))
        m.assert_not_called()
        self.assertIn("transcode=disabled", cap.out)

    def test_failure_falls_back_original(self):
        with mock.patch.dict(os.environ, {}, clear=False), \
                mock.patch.object(
                    sf, "transcode_to_opus",
                    side_effect=sf.TranscodeError("boom")):
            os.environ.pop("FEISHU_AUDIO_AUTOTRANSCODE", None)
            result = {}
            cap = Capture(lambda: result.update(
                r=sf.prepare_upload("/x/voice.mp3")))
        self.assertEqual(result["r"], ("/x/voice.mp3", "voice.mp3", None))
        self.assertIn("transcode=failed fallback=original-file", cap.err)
        self.assertIn("boom", cap.err)


class TestMainAudio(unittest.TestCase):
    def run_main(self, file_path, chat_id=DM, env=None, duration=4321):
        fake = FakeRequests(ok_queue())
        patches = [
            mock.patch.object(sf, "CHAT_ID", chat_id),
            mock.patch.object(sf, "FILE_PATH", file_path),
            mock.patch.object(sf, "UUID_OPT", None),
            mock.patch.object(sf, "requests", fake),
            mock.patch.object(sf, "get_tenant_access_token",
                              return_value="tok"),
            mock.patch.object(sf, "get_media_duration_ms",
                              return_value=duration),
            mock.patch.object(sf, "send_text_message",
                              return_value="om_fallback"),
            mock.patch.dict(os.environ, env or {}),
        ]
        if not env or "FEISHU_AUDIO_AUTOTRANSCODE" not in env:
            patches.append(mock.patch.dict(
                os.environ, {"FEISHU_AUDIO_AUTOTRANSCODE": "1"}))
        for p in patches:
            p.start()
        try:
            cap = Capture(sf.main)
        finally:
            for p in reversed(patches):
                p.stop()
        cap.fake = fake
        return cap

    def test_mp3_transcoded_sent_as_audio_voice(self):
        mp3 = write_file(os.path.join(OUTGOING, "voice.mp3"), b"mp3data")
        made = {}

        def fake_transcode(src, env=None):
            fd, tmp = tempfile.mkstemp(suffix=".opus")
            with os.fdopen(fd, "wb") as f:
                f.write(b"OggS-opus")
            made["tmp"] = tmp
            return tmp

        with mock.patch.object(sf, "transcode_to_opus", fake_transcode):
            cap = self.run_main(mp3)
        self.assertIsNone(cap.code, cap.err)
        self.assertIn("transcode=opus voice.mp3 -> voice.opus", cap.out)
        up = cap.fake.calls[0][1]
        self.assertEqual(up["data"], {"file_name": "voice.opus",
                                      "file_type": "opus",
                                      "duration": "4321"})
        self.assertEqual(up["files"]["file"][0], "voice.opus")
        self.assertEqual(up["files"]["file"][1], b"OggS-opus")
        self.assertEqual(up["files"]["file"][2], "audio/ogg")
        send_body = cap.fake.calls[1][1]["json"]
        self.assertEqual(send_body["msg_type"], "audio")
        self.assertEqual(json.loads(send_body["content"]),
                         {"file_key": "file_fake"})
        # 临时文件已清理，原文件不动
        self.assertFalse(os.path.exists(made["tmp"]))
        self.assertTrue(os.path.exists(mp3))

    def test_mp3_transcode_failure_falls_back_to_file(self):
        mp3 = write_file(os.path.join(OUTGOING, "voice2.mp3"), b"mp3data")
        with mock.patch.object(sf, "transcode_to_opus",
                               side_effect=sf.TranscodeError("bad mp3")):
            cap = self.run_main(mp3)
        self.assertIsNone(cap.code, cap.err)
        self.assertIn("transcode=failed fallback=original-file", cap.err)
        up = cap.fake.calls[0][1]
        self.assertEqual(up["data"]["file_name"], "voice2.mp3")
        self.assertEqual(up["data"]["file_type"], "stream")
        self.assertNotIn("duration", up["data"])
        self.assertEqual(cap.fake.calls[1][1]["json"]["msg_type"], "file")

    def test_mp3_switch_off_sends_original_file(self):
        mp3 = write_file(os.path.join(OUTGOING, "voice3.mp3"), b"mp3data")
        with mock.patch.object(sf, "transcode_to_opus") as m:
            cap = self.run_main(
                mp3, env={"FEISHU_AUDIO_AUTOTRANSCODE": "0"})
        m.assert_not_called()
        self.assertIn("transcode=disabled", cap.out)
        self.assertEqual(cap.fake.calls[1][1]["json"]["msg_type"], "file")

    def test_whitelist_blocks_before_transcode(self):
        mp3 = write_file(os.path.join(OUTGOING, "voice4.mp3"), b"mp3data")
        with mock.patch.object(sf, "transcode_to_opus") as m:
            cap = self.run_main(mp3, chat_id="oc_stranger")
        self.assertEqual(cap.code, 1)
        self.assertIn("不在白名单", cap.err)
        m.assert_not_called()
        self.assertEqual(cap.fake.calls, [])

    def test_native_opus_not_transcoded(self):
        opus = write_file(os.path.join(OUTGOING, "voice5.opus"), b"opus")
        with mock.patch.object(sf, "transcode_to_opus") as m:
            cap = self.run_main(opus)
        m.assert_not_called()
        self.assertEqual(cap.fake.calls[0][1]["data"]["file_type"], "opus")
        self.assertEqual(cap.fake.calls[1][1]["json"]["msg_type"], "audio")


@unittest.skipUnless(shutil.which("ffmpeg") and shutil.which("ffprobe"),
                     "需要 ffmpeg/ffprobe")
class TestRealTranscode(unittest.TestCase):
    def test_wav_to_opus_real(self):
        wav = os.path.join(OUTGOING, "tone.wav")
        os.makedirs(OUTGOING, exist_ok=True)
        subprocess.run(
            ["ffmpeg", "-nostdin", "-v", "error", "-y", "-f", "lavfi",
             "-i", "sine=frequency=440:duration=1", "-ar", "44100",
             "-ac", "2", wav], check=True, timeout=60)
        tmp = sf.transcode_to_opus(wav, env={})
        try:
            self.assertGreater(os.path.getsize(tmp), 0)
            duration = fa.get_media_duration_ms(tmp)
            self.assertIsNotNone(duration)
            self.assertTrue(800 <= duration <= 1300, duration)
            probe = subprocess.run(
                ["ffprobe", "-v", "quiet", "-print_format", "json",
                 "-show_streams", tmp],
                capture_output=True, text=True, timeout=30)
            stream = json.loads(probe.stdout)["streams"][0]
            self.assertEqual(stream["codec_name"], "opus")
            self.assertEqual(int(stream["channels"]), 1)
            # opus 容器采样率恒为 48000（libopus 内部重采样，-ar 16000
            # 控制的是编码带宽）；官方示例命令同样如此，不按 16000 断言。
            self.assertIn(int(stream["sample_rate"]), (16000, 48000))
        finally:
            os.unlink(tmp)


if __name__ == "__main__":
    unittest.main()
