"""离线单测：feishu_api / check_scopes / doctor / send_* / fetch_resource /
create_task。全部 mock 网络与子进程，临时文件只进 harness.TMP 沙箱。"""
import harness  # noqa: F401  必须先于生产模块

import contextlib
import io
import json
import os
import runpy
import sqlite3
import subprocess
import sys
import time
import types
import unittest
from unittest import mock

import requests

from feishu_bridge.core import check_scopes as cs
from feishu_bridge.core import doctor
from feishu_bridge.core import feishu_api as fa
from feishu_bridge.send import recall_message as rm
from feishu_bridge.send import send_card as sc
from feishu_bridge.send import send_file as sf
from feishu_bridge.send import send_outage_notice as so
from feishu_bridge.send import typing_indicator as ti
from feishu_bridge.tools import create_task as ct
from feishu_bridge.tools import fetch_resource as fr

TMP = harness.TMP
OUTGOING = os.path.join(TMP, "outgoing")
DOWNLOADS = os.path.join(TMP, "downloads")
OWNER, DM, BOT = harness.OWNER, harness.DM, harness.BOT


def write_file(path, data, mode="w"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, mode) as f:
        f.write(data)
    return path


class Capture:
    """运行 fn，捕获 stdout/stderr 与 SystemExit 码。"""

    def __init__(self, fn, *a, **kw):
        self.out, self.err, self.code, self.result = "", "", None, None
        buf_o, buf_e = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(buf_o), \
                    contextlib.redirect_stderr(buf_e):
                self.result = fn(*a, **kw)
        except SystemExit as e:
            self.code = e.code
        self.out, self.err = buf_o.getvalue(), buf_e.getvalue()


class FakeRequests:
    """按队列返回 FakeResponse / 抛异常的假 requests 模块。"""

    RequestException = requests.RequestException

    def __init__(self, **queues):
        self.queues = {k: list(v) for k, v in queues.items()}
        self.calls = []

    def _next(self, kind, args, kwargs):
        self.calls.append((kind, args, kwargs))
        q = self.queues.get(kind) or []
        if not q:
            raise AssertionError(f"unexpected requests.{kind} call")
        item = q.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def post(self, *a, **k):
        return self._next("post", a, k)

    def get(self, *a, **k):
        return self._next("get", a, k)

    def delete(self, *a, **k):
        return self._next("delete", a, k)

    def request(self, *a, **k):
        return self._next("request", a, k)


def resp(data, status=200, **kw):
    return harness.FakeResponse(status_code=status, json_data=data, **kw)


def argv_patch(argv):
    return mock.patch.object(sys, "argv", argv)


# ===========================================================================
# feishu_api
# ===========================================================================
class TestFeishuApiErrors(unittest.TestCase):
    def test_is_retryable_send_error(self):
        self.assertTrue(fa.is_retryable_send_error("x code=429 y"))
        self.assertTrue(fa.is_retryable_send_error("code=1255040"))
        self.assertFalse(fa.is_retryable_send_error("code=99991672"))
        self.assertFalse(fa.is_retryable_send_error("code=230002"))
        self.assertTrue(fa.is_retryable_send_error(
            "send_text failed: 1254290 rate limited"))
        self.assertFalse(fa.is_retryable_send_error(
            "send_text failed: 230002 not in chat"))
        self.assertTrue(fa.is_retryable_send_error("boom (http 503)"))
        self.assertFalse(fa.is_retryable_send_error("boom (http 404)"))
        self.assertTrue(fa.is_retryable_send_error("connection reset"))
        self.assertTrue(fa.is_retryable_send_error(""))
        self.assertTrue(fa.is_retryable_send_error(None))

    def test_feishu_error_defaults_and_scopes(self):
        e = fa.FeishuError()
        self.assertEqual(str(e), "Feishu error code=None")
        self.assertEqual(e.permission_violations, [])
        self.assertEqual(e.scopes, [])
        raw = {"error": {"permission_violations": [
            {"scope": "im:message"}, {"permission": "im:resource"},
            {"scope": "im:message"}, {"scope": ""}, "junk", {}]}}
        e2 = fa.FeishuError(msg="no", code=99991672, log_id="l1", raw=raw)
        self.assertEqual(str(e2), "no")
        self.assertEqual(e2.scopes, ["im:message", "im:resource"])

    def test_extract_error_info_variants(self):
        self.assertEqual(fa.extract_error_info(None), (None, "", None, []))
        self.assertEqual(fa.extract_error_info("oops"),
                         (None, "oops", None, []))
        self.assertEqual(fa.extract_error_info(123), (None, "123", None, []))
        flat = {"code": 1, "msg": "m", "log_id": "l",
                "permission_violations": [{"scope": "a"}]}
        self.assertEqual(fa.extract_error_info(flat),
                         (1, "m", "l", [{"scope": "a"}]))
        nested = {"error": {"code": 2, "message": "nm", "log_id": "nl",
                            "permission_violations": [{"scope": "b"}]}}
        self.assertEqual(fa.extract_error_info(nested),
                         (2, "nm", "nl", [{"scope": "b"}]))
        nested2 = {"code": 3, "msg": "top",
                   "error": {"code": 9, "msg": "inner", "log_id": "il"}}
        self.assertEqual(fa.extract_error_info(nested2), (3, "top", "il", []))
        self.assertEqual(fa.extract_error_info({"error": "plain string"}),
                         (None, "plain string", None, []))
        self.assertEqual(fa.extract_error_info({"msg": "x",
                                                "error": "ignored"}),
                         (None, "x", None, []))
        self.assertEqual(fa.permission_scopes({}), [])
        self.assertEqual(fa.permission_scopes(
            {"permission_violations": [{"permission": "z"}, {"scope": "a"}]}),
            ["a", "z"])

    def test_format_and_hint(self):
        self.assertEqual(
            fa.format_error("send", {"code": 5, "msg": "bad",
                                     "log_id": "l9"}),
            "send failed: bad code=5 log_id=l9")
        self.assertEqual(fa.format_error("send", {}), "send failed:")
        self.assertEqual(
            fa.format_error("send", fa.FeishuError(msg="m", code=1)),
            "send failed: m code=1")
        self.assertIn("im:message",
                      fa.permission_hint_text(["im:message"], "other"))
        self.assertIn("wiki:wiki", fa.permission_hint_text([], "wiki:wiki"))
        self.assertIn("未在返回中指明", fa.permission_hint_text([]))

    def test_fail_and_fail_error(self):
        cap = Capture(fa.fail, "ctx", {"code": 99991672, "msg": "no",
                                       "log_id": "l",
                                       "permission_violations":
                                           [{"scope": "im:message"}]})
        self.assertEqual(cap.code, 1)
        self.assertIn("ctx failed: no code=99991672", cap.err)
        self.assertIn("im:message", cap.err)
        cap = Capture(fa.fail, "ctx", {"code": 1, "msg": "x"})
        self.assertEqual(cap.code, 1)
        self.assertNotIn("权限不足", cap.err)
        err = fa.FeishuError(msg="no", code=99991672,
                             raw={"permission_violations":
                                  [{"scope": "drive:drive"}]})
        cap = Capture(fa.fail_error, err, "ctx2")
        self.assertEqual(cap.code, 1)
        self.assertIn("drive:drive", cap.err)
        cap = Capture(fa.fail_error, fa.FeishuError(msg="x", code=2), "c")
        self.assertEqual(cap.code, 1)
        self.assertNotIn("权限不足", cap.err)

    def test_backoff_sleep(self):
        sleeps = []
        fa._backoff_sleep(0, [100, 200], 250, 2500, sleeps.append)
        fa._backoff_sleep(5, [100, 200], 250, 2500, sleeps.append)
        self.assertEqual(sleeps, [0.1, 0.2])  # 超出表长取最后一项
        sleeps.clear()
        with mock.patch.object(fa, "random",
                               types.SimpleNamespace(
                                   uniform=lambda a, b: 1.0)):
            fa._backoff_sleep(0, None, 250, 2500, sleeps.append)
            fa._backoff_sleep(10, None, 250, 2500, sleeps.append)
        self.assertEqual(sleeps, [0.25, 2.5])  # 指数 + 上限


class TestFeishuApiTokenAndRequest(unittest.TestCase):
    def test_token_success(self):
        fake = FakeRequests(post=[resp({"code": 0,
                                        "tenant_access_token": "tok"})])
        with mock.patch.object(fa, "requests", fake):
            self.assertEqual(fa.get_tenant_access_token(), "tok")
        kind, args, kwargs = fake.calls[0]
        self.assertIn("tenant_access_token/internal", args[0])
        self.assertEqual(kwargs["json"]["app_id"], "cli_fake")

    def test_token_api_error(self):
        fake = FakeRequests(post=[resp({"code": 99991672, "msg": "no perm",
                                        "log_id": "l"})])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.get_tenant_access_token()
        self.assertEqual(cm.exception.code, 99991672)

    def test_token_network_and_non_json(self):
        fake = FakeRequests(post=[requests.ConnectionError("down")])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.get_tenant_access_token()
        self.assertIn("request error: down", cm.exception.msg)
        fake = FakeRequests(post=[harness.FakeResponse(status_code=502)])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.get_tenant_access_token()
        self.assertIn("non-JSON", cm.exception.msg)

    def test_api_request_success_and_empty_data(self):
        fake = FakeRequests(request=[
            resp({"code": 0, "data": {"message_id": "om_1"}}),
            resp({"code": 0}),
            resp({"code": 0, "data": None}),
        ])
        with mock.patch.object(fa, "requests", fake):
            self.assertEqual(
                fa.api_request("GET", "/x", "tok", "act",
                               params={"a": 1}, body={"b": 2}),
                {"message_id": "om_1"})
            self.assertEqual(fa.api_request("GET", "/x", "tok", "act"), {})
            self.assertEqual(fa.api_request("GET", "/x", "tok", "act"), {})
        kind, args, kwargs = fake.calls[0]
        self.assertEqual(args, ("GET", fa.BASE + "/x"))
        self.assertEqual(kwargs["headers"]["Authorization"], "Bearer tok")
        self.assertEqual(kwargs["params"], {"a": 1})

    def test_api_request_retry_then_success(self):
        fake = FakeRequests(request=[
            resp({"code": 429, "msg": "slow"}),
            resp({"code": 1254291, "msg": "conflict"}),
            resp({"code": 0, "data": {"ok": True}}),
        ])
        sleeps = []
        with mock.patch.object(fa, "requests", fake):
            out = fa.api_request("POST", "/x", "tok", "act",
                                 backoff_ms=[10, 20], sleep=sleeps.append)
        self.assertEqual(out, {"ok": True})
        self.assertEqual(sleeps, [0.01, 0.02])

    def test_api_request_retry_exhausted_and_non_retryable(self):
        fake = FakeRequests(request=[resp({"code": 429, "msg": "slow"})] * 3)
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.api_request("POST", "/x", "tok", "act", max_retries=2,
                               sleep=lambda s: None)
        self.assertEqual(cm.exception.code, 429)
        self.assertEqual(len(fake.calls), 3)
        # 非白名单码不重试
        fake = FakeRequests(request=[resp({"code": 99991672, "msg": "no"})])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError):
                fa.api_request("POST", "/x", "tok", "act",
                               sleep=lambda s: None)
        self.assertEqual(len(fake.calls), 1)
        # max_retries=0 时可重试码也直接抛
        fake = FakeRequests(request=[resp({"code": 429, "msg": "slow"})])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError):
                fa.api_request("POST", "/x", "tok", "act", max_retries=0)
        self.assertEqual(len(fake.calls), 1)

    def test_api_request_custom_retry_codes(self):
        fake = FakeRequests(request=[
            resp({"code": 12345, "msg": "custom"}),
            resp({"code": 0, "data": {"ok": 1}}),
        ])
        with mock.patch.object(fa, "requests", fake):
            out = fa.api_request("POST", "/x", "tok", "act",
                                 retry_codes={12345}, sleep=lambda s: None)
        self.assertEqual(out, {"ok": 1})

    def test_api_request_network_and_non_json(self):
        fake = FakeRequests(request=[requests.Timeout("t/o")])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.api_request("GET", "/x", "tok", "list things")
        self.assertIn("list things request error", cm.exception.msg)
        fake = FakeRequests(request=[harness.FakeResponse(status_code=503)])
        with mock.patch.object(fa, "requests", fake):
            with self.assertRaises(fa.FeishuError) as cm:
                fa.api_request("GET", "/x", "tok", "list things")
        self.assertIn("(http 503)", cm.exception.msg)


class TestFeishuApiSendAndMedia(unittest.TestCase):
    def test_send_text_message(self):
        with mock.patch.object(fa, "api_request",
                               return_value={"message_id": "om_9"}) as m:
            self.assertEqual(fa.send_text_message("tok", DM, "hi"), "om_9")
            body = m.call_args.kwargs["body"]
            self.assertNotIn("uuid", body)
            self.assertEqual(json.loads(body["content"]), {"text": "hi"})
            fa.send_text_message("tok", OWNER, "hi", "open_id", uuid="u1")
            self.assertEqual(m.call_args.kwargs["body"]["uuid"], "u1")
            self.assertIn("receive_id_type=open_id", m.call_args.args[1])

    def test_typing_reaction(self):
        with mock.patch.object(fa, "api_request",
                               return_value={"reaction_id": "r1"}) as m:
            self.assertEqual(fa.add_typing_reaction("tok", "om_1"), "r1")
            self.assertEqual(m.call_args.kwargs["body"],
                             {"reaction_type": {"emoji_type": "Typing"}})
            self.assertIsNone(fa.remove_typing_reaction("tok", "om_1", "r1"))
            self.assertEqual(m.call_args.args[0], "DELETE")
            self.assertIn("/reactions/r1", m.call_args.args[1])

    def test_check_media_size_and_bytes(self):
        p = write_file(os.path.join(OUTGOING, "small.bin"), b"12345", "wb")
        self.assertEqual(fa.check_media_size(p), 5)
        with self.assertRaises(fa.MediaTooLargeError):
            fa.check_media_size(p, limit_bytes=4)
        with self.assertRaises(FileNotFoundError):
            fa.check_media_size(os.path.join(OUTGOING, "nope.bin"))
        self.assertEqual(fa.check_media_bytes(10, limit_bytes=10), 10)
        with self.assertRaises(fa.MediaTooLargeError):
            fa.check_media_bytes(11, limit_bytes=10)

    def _duration(self, run_impl):
        fake_sub = types.SimpleNamespace(
            run=run_impl, SubprocessError=subprocess.SubprocessError)
        with mock.patch.object(fa, "subprocess", fake_sub):
            return fa.get_media_duration_ms("/tmp/x.mp4")

    def test_media_duration(self):
        ok = lambda *a, **k: types.SimpleNamespace(
            returncode=0, stdout='{"format": {"duration": "12.3456"}}')
        self.assertEqual(self._duration(ok), 12346)
        rc = lambda *a, **k: types.SimpleNamespace(returncode=1, stdout="")
        self.assertIsNone(self._duration(rc))
        zero = lambda *a, **k: types.SimpleNamespace(
            returncode=0, stdout='{"format": {"duration": "0"}}')
        self.assertIsNone(self._duration(zero))
        empty = lambda *a, **k: types.SimpleNamespace(returncode=0,
                                                       stdout="")
        self.assertIsNone(self._duration(empty))
        bad = lambda *a, **k: types.SimpleNamespace(returncode=0,
                                                     stdout="not json")
        self.assertIsNone(self._duration(bad))

        def boom_os(*a, **k):
            raise OSError("no ffprobe")
        self.assertIsNone(self._duration(boom_os))

        def boom_timeout(*a, **k):
            raise subprocess.TimeoutExpired("ffprobe", 30)
        self.assertIsNone(self._duration(boom_timeout))


# ===========================================================================
# check_scopes
# ===========================================================================
class TestCheckScopes(unittest.TestCase):
    def test_fetch_scope_maps(self):
        data = {"scopes": [
            {"scope_name": "im:message", "grant_status": 1,
             "scope_type": "tenant"},
            {"scope_name": "im:message", "grant_status": 1,
             "scope_type": "user"},
            {"scope_name": "im:resource", "grant_status": 2,
             "scope_type": "tenant"},
            {"scope_name": "docx:document", "grant_status": 1,
             "scope_type": "user"},
        ]}
        with mock.patch.object(cs, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(cs, "api_request",
                                  return_value=data) as m:
            granted, seen = cs.fetch_scope_maps()
        self.assertEqual(m.call_args.args[1], "/application/v6/scopes")
        self.assertEqual(granted["im:message"], {"tenant", "user"})
        self.assertNotIn("im:resource", granted)
        self.assertEqual(seen["im:resource"], {"tenant"})
        with mock.patch.object(cs, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(cs, "api_request", return_value={}):
            self.assertEqual(cs.fetch_scope_maps(), ({}, {}))

    def test_status_of(self):
        granted = {"a": {"tenant"}, "b": {"user"}, "c": {"tenant", "user"}}
        seen = {"a": {"tenant"}, "b": {"user"}, "c": {"tenant"},
                "d": {"tenant"}}
        self.assertEqual(cs.status_of("a", granted, seen), cs.STATUS_GRANTED)
        self.assertEqual(cs.status_of("c", granted, seen), cs.STATUS_GRANTED)
        self.assertEqual(cs.status_of("b", granted, seen),
                         cs.STATUS_USER_ONLY)
        self.assertEqual(cs.status_of("d", granted, seen), cs.STATUS_PENDING)
        self.assertEqual(cs.status_of("zzz", granted, seen),
                         cs.STATUS_UNKNOWN)

    def test_main_mixed(self):
        granted = {
            "im:message": {"tenant", "user"},       # 已开通 tenant+user
            "im:message:readonly": {"tenant"},      # 已开通 tenant
            "im:resource": {"user"},                # 仅 user
            "x:extra-granted": {"tenant"},
            "x:extra-user": {"user"},
        }
        seen = {k: set(v) for k, v in granted.items()}
        seen["docx:document"] = {"tenant"}          # 未开通
        seen["x:extra-pending"] = {"tenant"}
        with mock.patch.object(cs, "fetch_scope_maps",
                               return_value=(granted, seen)):
            cap = Capture(cs.main)
        self.assertIsNone(cap.code)
        self.assertIn("汇总：清单", cap.out)
        self.assertIn("2 已开通（tenant）", cap.out)
        self.assertIn("1 仅 user 身份", cap.out)
        self.assertIn("1 未开通", cap.out)
        self.assertIn("[其他：接口返回但未列入清单]", cap.out)
        self.assertIn("x:extra-granted", cap.out)
        self.assertIn("x:extra-user", cap.out)
        self.assertIn("x:extra-pending", cap.out)
        self.assertIn("未开通 / 仅 user 身份的权限需在飞书开放平台", cap.out)

    def test_main_all_granted_no_extra(self):
        granted = {name: {"tenant"} for _, items in cs.GROUPS
                   for name, _ in items}
        seen = {k: {"tenant"} for k in granted}
        with mock.patch.object(cs, "fetch_scope_maps",
                               return_value=(granted, seen)):
            cap = Capture(cs.main)
        self.assertIn("0 未开通，0 未测", cap.out)
        self.assertNotIn("[其他", cap.out)
        self.assertNotIn("未开通 / 仅 user", cap.out)

    def test_main_fetch_failure(self):
        err = fa.FeishuError(msg="no perm", code=99991672, log_id="l")
        with mock.patch.object(cs, "fetch_scope_maps", side_effect=err):
            cap = Capture(cs.main)  # 真 fail_error -> SystemExit(1)
        self.assertEqual(cap.code, 1)
        self.assertIn("list application scopes failed", cap.err)

    def test_main_guard_runpy(self):
        granted = {"im:message": {"tenant"}}
        seen = {"im:message": {"tenant"}}
        with mock.patch.object(fa, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(
                    fa, "api_request",
                    return_value={"scopes": [
                        {"scope_name": "im:message", "grant_status": 1,
                         "scope_type": "tenant"}]}):
            sys.modules.pop("feishu_bridge.core.check_scopes", None)
            cap = Capture(runpy.run_module,
                          "feishu_bridge.core.check_scopes",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("汇总", cap.out)


# ===========================================================================
# doctor
# ===========================================================================
def doctor_env_file(name="doctor.env", mode=0o600, **overrides):
    values = {
        "FEISHU_APP_ID": "cli_fake", "FEISHU_APP_SECRET": "s",
        "QUEUE_API_KEY": "k", "FEISHU_DM_CHAT_ID": DM,
        "ALLOWED_OPEN_IDS": OWNER,
    }
    values.update(overrides)
    lines = [f"{k}={v}" for k, v in values.items() if v is not None]
    path = write_file(os.path.join(TMP, name), "\n".join(lines) + "\n")
    os.chmod(path, mode)
    return path


def levels(results):
    return {(name, level) for level, name, _ in results}


class TestDoctorEnvPython(unittest.TestCase):
    def test_parse_env_file(self):
        path = write_file(os.path.join(TMP, "parse.env"),
                          "# comment\n\n export A=1 \nB=\"two\"\nC='three'\n"
                          "NOSEP\nD = spaced \n")
        self.assertEqual(doctor._parse_env_file(path),
                         {"A": "1", "B": "two", "C": "three", "D": "spaced"})
        self.assertEqual(doctor._parse_env_file(
            os.path.join(TMP, "missing.env")), {})
        self.assertEqual(doctor._parse_env_file(TMP), {})  # 目录 -> OSError

    def test_load_env_file_with_dotenv(self):
        fake = types.ModuleType("dotenv")
        calls = []
        fake.load_dotenv = lambda p, override=False: calls.append(
            (p, override))
        with mock.patch.dict(sys.modules, {"dotenv": fake}):
            doctor.load_env_file("/tmp/x.env")
        self.assertEqual(calls, [("/tmp/x.env", True)])

    def test_load_env_file_without_dotenv(self):
        path = write_file(os.path.join(TMP, "load.env"), "DOCTOR_TEST_X=42\n")
        with mock.patch.dict(os.environ), \
                mock.patch.dict(sys.modules, {"dotenv": None}):
            os.environ.pop("DOCTOR_TEST_X", None)
            doctor.load_env_file(path)
            self.assertEqual(os.environ["DOCTOR_TEST_X"], "42")

    def test_check_python(self):
        # harness 的 lark_oapi stub 无 __spec__，find_spec 会抛 ValueError，
        # 这里直接 mock find_spec 的两种返回值。
        with mock.patch.object(doctor.importlib.util, "find_spec",
                               return_value=object()):
            level, name, _ = doctor.check_python()
        self.assertEqual((level, name), (doctor.OK, "python"))
        with mock.patch.object(doctor.importlib.util, "find_spec",
                               return_value=None):
            level, _, detail = doctor.check_python()
        self.assertEqual(level, doctor.FAIL)
        self.assertIn("lark-oapi 未安装", detail)
        with mock.patch.object(doctor.sys, "version_info", (3, 9, 0)):
            level, _, detail = doctor.check_python()
        self.assertEqual(level, doctor.FAIL)
        self.assertIn(">= 3.10", detail)

    def test_check_env_ok_and_mode_warn(self):
        results = doctor.check_env(doctor_env_file("env-ok.env"))
        self.assertTrue(all(l == doctor.OK for l, _, _ in results))
        results = doctor.check_env(doctor_env_file("env-mode.env",
                                                   mode=0o644))
        self.assertIn(("env-mode", doctor.WARN), levels(results))

    def test_check_env_missing_file_and_vars(self):
        results = doctor.check_env(os.path.join(TMP, "no.env"))
        self.assertEqual(results[0][0], doctor.FAIL)
        path = doctor_env_file("env-missing.env", FEISHU_APP_SECRET="",
                               QUEUE_API_KEY=None)
        results = doctor.check_env(path)
        self.assertIn(("env:FEISHU_APP_SECRET", doctor.FAIL), levels(results))
        self.assertIn(("env:QUEUE_API_KEY", doctor.FAIL), levels(results))
        self.assertIn(("env:FEISHU_APP_ID", doctor.OK), levels(results))

    def test_check_env_allowed_open_ids_empty(self):
        # P0：白名单为空 -> FAIL；ALLOW_ALL=1 -> WARN
        path = doctor_env_file("env-allow-empty.env", ALLOWED_OPEN_IDS="")
        results = doctor.check_env(path)
        self.assertIn(("env:ALLOWED_OPEN_IDS", doctor.FAIL), levels(results))
        path = doctor_env_file("env-allow-all.env", ALLOWED_OPEN_IDS=None,
                               ALLOW_ALL="1")
        results = doctor.check_env(path)
        self.assertIn(("env:ALLOWED_OPEN_IDS", doctor.WARN), levels(results))


class TestDoctorServicesWss(unittest.TestCase):
    def test_check_services_ok(self):
        run = lambda cmd: types.SimpleNamespace(stdout="active\n")
        results = doctor.check_services(
            run=run, fetch_health=lambda url: (True, "HTTP 200"))
        self.assertTrue(all(l == doctor.OK for l, _, _ in results))
        self.assertEqual(len(results), 3)

    def test_check_services_failures(self):
        states = iter(["inactive\n", "\n"])
        run = lambda cmd: types.SimpleNamespace(stdout=next(states))
        results = doctor.check_services(
            run=run, fetch_health=lambda url: (False, "refused"))
        self.assertIn(("service:feishu-gateway", doctor.FAIL),
                      levels(results))
        self.assertIn(("service:feishu-queue-api", doctor.FAIL),
                      levels(results))
        self.assertIn(("health", doctor.FAIL), levels(results))
        self.assertIn("未知", results[1][2])

        def boom(cmd):
            raise OSError("no systemctl")
        results = doctor.check_services(
            service_names=("svc",), run=boom,
            fetch_health=lambda url: (True, "HTTP 200"))
        self.assertEqual(results[0][0], doctor.FAIL)
        self.assertIn("查询失败", results[0][2])

    def test_check_services_defaults(self):
        with mock.patch.object(
                doctor, "_default_run",
                lambda cmd: types.SimpleNamespace(stdout="active")), \
                mock.patch.object(doctor, "_default_fetch_health",
                                  lambda url: (True, "HTTP 200")):
            results = doctor.check_services(service_names=("svc",))
        self.assertTrue(all(l == doctor.OK for l, _, _ in results))

    def test_default_run_and_fetch_health(self):
        fake_sub = types.SimpleNamespace(
            run=lambda cmd, **k: types.SimpleNamespace(stdout="active"))
        with mock.patch.object(doctor, "subprocess", fake_sub):
            self.assertEqual(doctor._default_run(["x"]).stdout, "active")

        class FakeResp:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return b'{"ok": true}'
        with mock.patch.object(doctor.urllib.request, "urlopen",
                               return_value=FakeResp()):
            self.assertEqual(doctor._default_fetch_health("http://x"),
                             (True, "HTTP 200"))

        class BadResp(FakeResp):
            status = 500

            def read(self):
                return b'{"ok": false}'
        with mock.patch.object(doctor.urllib.request, "urlopen",
                               return_value=BadResp()):
            ok, _ = doctor._default_fetch_health("http://x")
        self.assertFalse(ok)
        with mock.patch.object(doctor.urllib.request, "urlopen",
                               side_effect=OSError("refused")):
            ok, detail = doctor._default_fetch_health("http://x")
        self.assertFalse(ok)
        self.assertIn("refused", detail)

    def test_check_wss(self):
        now_ms = int(time.time() * 1000)
        self.assertEqual(
            doctor.check_wss(os.path.join(TMP, "no-wss.json"))[0],
            doctor.FAIL)
        bad = write_file(os.path.join(TMP, "wss-bad.json"), "not json")
        self.assertEqual(doctor.check_wss(bad)[0], doctor.FAIL)
        no_hb = write_file(os.path.join(TMP, "wss-nohb.json"),
                           json.dumps({"connected": True}))
        level, _, detail = doctor.check_wss(no_hb, now_ms=now_ms)
        self.assertEqual(level, doctor.FAIL)
        self.assertIn("无 last_heartbeat_at", detail)
        stale = write_file(os.path.join(TMP, "wss-stale.json"), json.dumps(
            {"last_heartbeat_at": now_ms - 999_000, "connected": True}))
        self.assertEqual(doctor.check_wss(stale, now_ms=now_ms)[0],
                         doctor.FAIL)
        disc = write_file(os.path.join(TMP, "wss-disc.json"), json.dumps(
            {"last_heartbeat_at": now_ms - 1000, "connected": False}))
        self.assertEqual(doctor.check_wss(disc, now_ms=now_ms)[0],
                         doctor.WARN)
        fresh = write_file(os.path.join(TMP, "wss-ok.json"), json.dumps(
            {"last_heartbeat_at": now_ms - 1000, "connected": True}))
        self.assertEqual(doctor.check_wss(fresh, now_ms=now_ms)[0],
                         doctor.OK)
        # now_ms 缺省走真实时钟
        self.assertEqual(doctor.check_wss(fresh)[0], doctor.OK)


class TestDoctorHookQueueStorage(unittest.TestCase):
    def _hook(self, name, content, last_run_content=None, now=1_000_000,
              last_error_content=None, bridge_dir=None):
        script = write_file(os.path.join(TMP, name), content)
        last = os.path.join(TMP, name + ".last")
        if last_run_content is not None:
            write_file(last, last_run_content)
        elif os.path.exists(last):
            os.unlink(last)
        err = None
        if last_error_content is not None:
            err = write_file(os.path.join(TMP, name + ".err"),
                             last_error_content)
        return doctor.check_hook(script, last, bridge_dir or TMP, now=now,
                                 hook_last_error=err)

    def test_check_hook_missing_script(self):
        results = doctor.check_hook(os.path.join(TMP, "no-hook.sh"),
                                    os.path.join(TMP, "x"), TMP)
        self.assertEqual([l for l, _, _ in results],
                         [doctor.FAIL, doctor.FAIL])

    def test_check_hook_read_error(self):
        script = write_file(os.path.join(TMP, "hook-unreadable.sh"), "x")
        with mock.patch("builtins.open", side_effect=OSError("denied")):
            results = doctor.check_hook(script, os.path.join(TMP, "x"), TMP)
        self.assertEqual(results[0][0], doctor.FAIL)
        self.assertIn("读失败", results[0][2])

    def test_check_hook_no_db_ref_and_no_last_run(self):
        results = self._hook("hook1.sh", "echo hi\n")
        self.assertIn(("hook-script", doctor.FAIL), levels(results))
        self.assertIn(("hook-last-run", doctor.FAIL), levels(results))

    def test_check_hook_ok_and_bridge_dir_match(self):
        content = f'BRIDGE_DIR="{TMP}"\nsqlite3 messages.db\n'
        results = self._hook("hook2.sh", content, "999990\n")
        self.assertIn(("hook-script", doctor.OK), levels(results))
        self.assertIn(("hook-last-run", doctor.OK), levels(results))
        self.assertNotIn("hook-bridge-dir", {n for _, n, _ in results})

    def test_check_hook_bridge_dir_mismatch_and_home_expand(self):
        content = 'BRIDGE_DIR="/nonexistent-bridge"\ncat messages.db\n'
        results = self._hook("hook3.sh", content, "999990\n")
        self.assertIn(("hook-bridge-dir", doctor.WARN), levels(results))
        content = 'BRIDGE_DIR="$HOME/bridge-x"\ncat messages.db\n'
        results = self._hook("hook3b.sh", content, "999990\n")
        self.assertIn(("hook-bridge-dir", doctor.WARN), levels(results))

    def test_check_hook_stale_and_bad_timestamp(self):
        content = "cat messages.db\n"
        results = self._hook("hook4.sh", content, "900000\n")
        self.assertIn(("hook-last-run", doctor.FAIL), levels(results))
        results = self._hook("hook5.sh", content, "not-a-ts\n")
        self.assertIn(("hook-last-run", doctor.FAIL), levels(results))
        self.assertIn("不是时间戳", results[-1][2])

    def test_check_hook_last_error(self):
        content = "cat messages.db\n"
        # 错误比上次成功新 -> FAIL
        results = self._hook("hook6.sh", content, "999990\n",
                             last_error_content="999995\nboom\n")
        self.assertIn(("hook-last-error", doctor.FAIL), levels(results))
        # 错误更旧 -> 无该项
        results = self._hook("hook7.sh", content, "999990\n",
                             last_error_content="999900\nold\n")
        self.assertNotIn("hook-last-error", {n for _, n, _ in results})
        # 错误文件内容非法 -> 忽略
        results = self._hook("hook8.sh", content, "999990\n",
                             last_error_content="junk\n")
        self.assertNotIn("hook-last-error", {n for _, n, _ in results})
        # now 缺省
        script = write_file(os.path.join(TMP, "hook9.sh"), content)
        last = write_file(os.path.join(TMP, "hook9.last"),
                          str(int(time.time())))
        results = doctor.check_hook(script, last, TMP)
        self.assertIn(("hook-last-run", doctor.OK), levels(results))

    def _make_db(self, name, rows=(), cols=("status", "created_at",
                                           "last_wake_at", "wake_attempts")):
        path = os.path.join(TMP, name)
        if os.path.exists(path):
            os.unlink(path)
        conn = sqlite3.connect(path)
        coldef = ", ".join(f"{c} TEXT" for c in cols)
        conn.execute(f"CREATE TABLE messages ({coldef})")
        for status, created in rows:
            vals = {"status": status, "created_at": created,
                    "last_wake_at": None, "wake_attempts": "0"}
            conn.execute(
                f"INSERT INTO messages ({', '.join(cols)}) "
                f"VALUES ({', '.join('?' * len(cols))})",
                [vals[c] for c in cols])
        conn.commit()
        conn.close()
        return path

    def test_check_queue(self):
        self.assertEqual(
            doctor.check_queue(os.path.join(TMP, "no.db"))[0][0],
            doctor.FAIL)
        ok = self._make_db("q-ok.db")
        results = doctor.check_queue(ok)
        self.assertTrue(all(l == doctor.OK for l, _, _ in results))
        stale = self._make_db("q-stale.db", rows=[
            ("new", "2000-01-01 00:00:00"),
            ("send_failed", "2999-01-01 00:00:00"),
        ])
        results = doctor.check_queue(stale)
        self.assertIn(("queue:stale-new", doctor.FAIL), levels(results))
        self.assertIn(("queue:send-failed", doctor.WARN), levels(results))
        missing_cols = self._make_db("q-cols.db",
                                     cols=("status", "created_at"))
        results = doctor.check_queue(missing_cols)
        self.assertIn(("queue:backoff-columns", doctor.FAIL),
                      levels(results))
        # 无 messages 表 -> 查询失败
        path = os.path.join(TMP, "q-notable.db")
        if os.path.exists(path):
            os.unlink(path)
        sqlite3.connect(path).close()
        results = doctor.check_queue(path)
        self.assertEqual(results[0][0], doctor.FAIL)
        self.assertIn("查询失败", results[0][2])
        # connect 本身失败
        with mock.patch.object(doctor.sqlite3, "connect",
                               side_effect=sqlite3.Error("locked")):
            results = doctor.check_queue(ok)
        self.assertEqual(results[0][0], doctor.FAIL)
        self.assertIn("打不开", results[0][2])

    def test_check_storage(self):
        db = write_file(os.path.join(TMP, "s.db"), b"x" * 2048, "wb")
        write_file(db + "-wal", b"y" * 1024, "wb")
        big_disk = lambda p: types.SimpleNamespace(free=100 * 1024 ** 3)
        with mock.patch.object(doctor.shutil, "disk_usage", big_disk):
            results = doctor.check_storage(db, TMP)
        self.assertTrue(all(l == doctor.OK for l, _, _ in results))
        self.assertIn("-wal", results[0][2])
        with mock.patch.object(doctor.shutil, "disk_usage", big_disk):
            results = doctor.check_storage(db, TMP, db_warn_bytes=100)
        self.assertIn(("storage:db", doctor.WARN), levels(results))
        with mock.patch.object(doctor.shutil, "disk_usage", big_disk):
            results = doctor.check_storage(
                os.path.join(TMP, "no-s.db"), TMP)
        self.assertIn(("storage:db", doctor.FAIL), levels(results))
        for free, expect in ((500 * 1024 ** 2, doctor.FAIL),
                             (3 * 1024 ** 3, doctor.WARN)):
            with mock.patch.object(
                    doctor.shutil, "disk_usage",
                    lambda p, f=free: types.SimpleNamespace(free=f)):
                results = doctor.check_storage(db, TMP)
            self.assertIn(("storage:disk", expect), levels(results))
        with mock.patch.object(doctor.shutil, "disk_usage",
                               side_effect=OSError("stat fail")):
            results = doctor.check_storage(db, TMP)
        self.assertIn(("storage:disk", doctor.FAIL), levels(results))


class TestDoctorScopesRunAllMain(unittest.TestCase):
    def test_check_scopes_all_granted(self):
        granted = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        seen = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        results = doctor.check_scopes(provider=lambda: (granted, seen))
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0][0], doctor.OK)

    def test_check_scopes_user_only_and_missing(self):
        granted = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        seen = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        granted["im:resource"] = {"user"}
        del granted["drive:drive"]            # seen 有 -> 未开通
        del granted["im:message"]
        del seen["im:message"]                # 未测
        results = doctor.check_scopes(provider=lambda: (granted, seen))
        self.assertIn(("scope:im:resource", doctor.WARN), levels(results))
        self.assertIn(("scope:drive:drive", doctor.FAIL), levels(results))
        self.assertIn(("scope:im:message", doctor.FAIL), levels(results))

    def test_check_scopes_provider_failure_and_default(self):
        def boom():
            raise RuntimeError("api down")
        results = doctor.check_scopes(provider=boom)
        self.assertEqual(results[0][0], doctor.WARN)
        granted = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        seen = dict(granted)
        with mock.patch.object(cs, "fetch_scope_maps",
                               return_value=(granted, seen)):
            self.assertEqual(doctor._default_scopes_provider(),
                             (granted, seen))
            results = doctor.check_scopes()  # 默认 provider
        self.assertEqual(results[0][0], doctor.OK)

    def _opts(self, **kw):
        now_ms = int(time.time() * 1000)
        env = doctor_env_file("runall.env")
        db = TestDoctorHookQueueStorage()._make_db("runall.db")
        wss = write_file(os.path.join(TMP, "runall-wss.json"), json.dumps(
            {"last_heartbeat_at": now_ms, "connected": True}))
        hook = write_file(os.path.join(TMP, "runall-hook.sh"),
                          f'BRIDGE_DIR="{TMP}"\ncat messages.db\n')
        last = write_file(os.path.join(TMP, "runall-hook.last"),
                          str(int(time.time())))
        opts = types.SimpleNamespace(
            env_file=env, db=db, wss_file=wss, hook_script=hook,
            hook_last_run=last, hook_last_error=os.path.join(TMP, "no-err"),
            bridge_dir=TMP, health_url="http://127.0.0.1:9/health")
        for k, v in kw.items():
            setattr(opts, k, v)
        return opts

    def test_run_all_ok(self):
        granted = {s: {"tenant"} for s in doctor.REQUIRED_SCOPES}
        with mock.patch.object(doctor.importlib.util, "find_spec",
                               return_value=object()), \
                mock.patch.object(
                    doctor.shutil, "disk_usage",
                    lambda p: types.SimpleNamespace(
                        free=100 * 1024 ** 3)):
            results = doctor.run_all(
                self._opts(),
                scopes_provider=lambda: (granted, dict(granted)),
                service_run=lambda cmd: types.SimpleNamespace(
                    stdout="active"),
                fetch_health=lambda url: (True, "HTTP 200"))
        fails = [r for r in results if r[0] == doctor.FAIL]
        self.assertEqual(fails, [])
        names = {n for _, n, _ in results}
        self.assertTrue({"python", "wss", "health", "scopes"} <= names)

    def test_main_ok_warn_fail(self):
        fake_results = [(doctor.OK, "a", "fine"), (doctor.WARN, "b", "meh")]
        with mock.patch.object(doctor, "load_env_file"), \
                mock.patch.object(doctor, "run_all",
                                  return_value=fake_results):
            cap = Capture(doctor.main, ["--bridge-dir", TMP])
        self.assertEqual(cap.result, 0)
        self.assertIn("doctor: 1 OK，1 WARN，0 FAIL", cap.out)
        fake_results.append((doctor.FAIL, "c", "broken"))
        with mock.patch.object(doctor, "load_env_file"), \
                mock.patch.object(doctor, "run_all",
                                  return_value=fake_results) as m:
            cap = Capture(doctor.main, [
                "--bridge-dir", TMP, "--env-file", "/tmp/e",
                "--db", "/tmp/d", "--wss-file", "/tmp/w",
                "--hook-script", "/tmp/h", "--hook-last-run", "/tmp/l",
                "--hook-last-error", "/tmp/le",
                "--health-url", "http://127.0.0.1:1/health"])
        self.assertEqual(cap.result, 1)
        self.assertIn("恢复手册待 B4", cap.out)
        opts = m.call_args.args[0]
        self.assertEqual(opts.env_file, "/tmp/e")
        self.assertEqual(opts.db, "/tmp/d")


# ===========================================================================
# send_card
# ===========================================================================
class TestSendCardUnits(unittest.TestCase):
    def test_parse_mention_args(self):
        self.assertEqual(sc.parse_mention_args(None), [])
        self.assertEqual(sc.parse_mention_args([]), [])
        targets = sc.parse_mention_args(
            [f"{OWNER}:机主", "ou_other", ":noname", "  ", " ou_x : X "])
        self.assertEqual([(t.open_id, t.name) for t in targets],
                         [(OWNER, "机主"), ("ou_other", ""), ("ou_x", "X")])

    def test_needs_card(self):
        self.assertFalse(sc.needs_card("短文本"))
        self.assertTrue(sc.needs_card("x" * 501))
        self.assertTrue(sc.needs_card("```\ncode\n```"))
        self.assertTrue(sc.needs_card("# 标题\n正文"))
        self.assertTrue(sc.needs_card("- 列表项"))
        self.assertTrue(sc.needs_card("1. 编号项"))

    def test_build_card_basic_and_empty(self):
        card = sc.build_card("标题", "第一段\n\n\n\n第二段\n")
        self.assertEqual(card["schema"], "2.0")
        self.assertNotIn("header", card)  # 无标题栏，标题作正文首行
        elements = card["body"]["elements"]
        self.assertEqual(elements[0]["content"], "**标题**")
        self.assertEqual(len(elements), 2)
        self.assertIn("第一段", elements[1]["content"])
        self.assertIn("第二段", elements[1]["content"])
        empty = sc.build_card("t", "\n\n  \n\n")
        self.assertEqual(empty["body"]["elements"][1]["content"], "(空内容)")

    def test_build_card_chunking(self):
        # 两段各 2000 字：合并超 3000 -> 第一段先 flush
        card = sc.build_card("", "a" * 2000 + "\n\n" + "b" * 2000)
        contents = [e["content"] for e in card["body"]["elements"]]
        self.assertEqual(len(contents), 2)
        self.assertTrue(all(len(c) <= sc.CARD_CHUNK for c in contents))
        # 单段多行超长：按行切
        para = "\n".join("x" * 1000 for _ in range(5))
        card = sc.build_card("", para)
        contents = [e["content"] for e in card["body"]["elements"]]
        self.assertGreaterEqual(len(contents), 2)
        self.assertTrue(all(len(c) <= sc.CARD_CHUNK for c in contents))
        # 已有 current + 超长单段
        card = sc.build_card("", "intro\n\n" + para)
        contents = [e["content"] for e in card["body"]["elements"]]
        self.assertEqual(contents[0], "intro")
        self.assertGreaterEqual(len(contents), 3)

    def test_build_card_mentions_first_only(self):
        targets = sc.parse_mention_args([f"{OWNER}:机主"])
        card = sc.build_card("", "a" * 2000 + "\n\n" + "b" * 2000,
                             targets=targets)
        elements = card["body"]["elements"]
        self.assertIn(f"<at id={OWNER}>", elements[0]["content"])
        self.assertNotIn("<at", elements[1]["content"])

    def test_build_action_card(self):
        card = sc.build_action_card("写报告")
        elements = card["body"]["elements"]
        self.assertIn("确认创建任务", elements[0]["content"])
        self.assertNotIn("header", card)
        self.assertIn("未指定", elements[1]["content"])
        self.assertIn("不提醒", elements[1]["content"])
        confirm = elements[2]["behaviors"][0]["value"]
        cancel = elements[3]["behaviors"][0]["value"]
        self.assertEqual(confirm["kind"], "confirm_create_task")
        self.assertEqual(confirm["decision"], "confirm")
        self.assertEqual(confirm["action_id"], cancel["action_id"])
        self.assertTrue(confirm["action_id"])  # 自动 uuid
        card = sc.build_action_card(
            "写报告", due="2026-12-20 15:00", remind_minutes_before=30,
            assignee=OWNER, followers=[OWNER], action_id="act1",
            trigger_message_id="om_src", assignee_name="机主")
        elements = card["body"]["elements"]
        self.assertIn("提前 30 分钟", elements[1]["content"])
        self.assertIn("机主", elements[1]["content"])
        value = elements[2]["behaviors"][0]["value"]
        self.assertEqual(value["action_id"], "act1")
        self.assertEqual(value["followers"], [OWNER])
        self.assertEqual(value["remind_minutes_before"], 30)
        self.assertNotIn("assignee_name", value)

    def test_send_message(self):
        with mock.patch.object(sc, "api_request",
                               return_value={"message_id": "om_1"}) as m:
            self.assertEqual(
                sc.send_message("tok", DM, "chat_id", "text",
                                {"text": "hi"}), "om_1")
            self.assertNotIn("uuid", m.call_args.kwargs["body"])
            sc.send_message("tok", DM, "chat_id", "interactive", {},
                            uuid="u9")
            self.assertEqual(m.call_args.kwargs["body"]["uuid"], "u9")
        err = fa.FeishuError(msg="bad", code=230002)
        with mock.patch.object(sc, "api_request", side_effect=err):
            cap = Capture(sc.send_message, "tok", DM, "chat_id", "text",
                          {"text": "hi"})
        self.assertEqual(cap.code, 1)  # 真 fail_error
        self.assertIn("send message failed", cap.err)


class TestSendCardMain(unittest.TestCase):
    def run_main(self, argv, api_side=None, token_side=None, env=None):
        calls = []

        def fake_api(method, path, token, action, body=None, **kw):
            calls.append((method, path, body))
            if api_side is not None:
                return api_side(method, path, token, action, body)
            return {"message_id": f"om_{len(calls)}"}

        token_mock = mock.Mock(return_value="tok")
        if token_side is not None:
            token_mock.side_effect = token_side
        ctx = mock.patch.dict(os.environ, env or {})
        with ctx, argv_patch(["send_card"] + argv), \
                mock.patch.object(sc, "get_tenant_access_token",
                                  token_mock), \
                mock.patch.object(sc, "api_request", fake_api):
            cap = Capture(sc.main)
        cap.calls = calls
        return cap

    def test_text_auto_short(self):
        cap = self.run_main([DM, "--title", "t", "--content", "你好"])
        self.assertIsNone(cap.code)
        self.assertIn("mode=text chunks=1 message_id=om_1", cap.out)
        body = cap.calls[0][2]
        self.assertEqual(body["msg_type"], "text")
        self.assertEqual(body["receive_id"], DM)

    def test_card_auto_and_forced_modes(self):
        cap = self.run_main([DM, "--title", "标题",
                             "--content", "# 标题\n正文"])
        self.assertIn("mode=card", cap.out)
        self.assertEqual(cap.calls[0][2]["msg_type"], "interactive")
        cap = self.run_main([DM, "--title", "t", "--mode", "card",
                             "--content", "短"])
        self.assertIn("mode=card", cap.out)
        cap = self.run_main([OWNER, "--title", "t", "--mode", "text",
                             "--content", "# 标题也走文本"])
        self.assertIn("mode=text", cap.out)
        self.assertIn("receive_id_type=open_id", cap.calls[0][1])

    def test_text_multi_chunk_with_uuid(self):
        content = "\n".join("行" * 100 for _ in range(60))  # >4000 字
        cap = self.run_main([DM, "--title", "t", "--mode", "text",
                             "--content", content, "--uuid", "base-uuid"])
        self.assertIsNone(cap.code)
        self.assertGreaterEqual(len(cap.calls), 2)
        uuids = [c[2]["uuid"] for c in cap.calls]
        self.assertEqual(len(set(uuids)), len(uuids))  # 按块派生不重复

    def test_mention_owner_text_and_card(self):
        cap = self.run_main([DM, "--title", "t", "--content", "hi",
                             "--mention", f"{OWNER}:机主"])
        self.assertIsNone(cap.code)
        self.assertIn(f'<at user_id="{OWNER}">',
                      json.loads(cap.calls[0][2]["content"])["text"])
        cap = self.run_main([DM, "--title", "t", "--mode", "card",
                             "--content", "hi", "--mention", OWNER])
        card = json.loads(cap.calls[0][2]["content"])
        self.assertIn(f"<at id={OWNER}>",
                      "".join(e.get("content", "")
                              for e in card["body"]["elements"]))

    def test_target_not_whitelisted_rejected(self):
        cap = self.run_main(["oc_stranger", "--title", "t",
                             "--content", "hi"])
        self.assertEqual(cap.code, 1)
        self.assertIn("不在白名单", cap.err)
        self.assertEqual(cap.calls, [])
        cap = self.run_main(["ou_stranger", "--title", "t",
                             "--content", "hi"])
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.calls, [])

    def test_mention_not_whitelisted_and_mention_all_rejected(self):
        cap = self.run_main([DM, "--title", "t", "--content", "hi",
                             "--mention", "ou_stranger"])
        self.assertEqual(cap.code, 1)
        self.assertIn("mention 目标不在白名单", cap.err)
        self.assertEqual(cap.calls, [])
        cap = self.run_main([DM, "--title", "t", "--content", "hi",
                             "--mention-all"])
        self.assertEqual(cap.code, 1)
        self.assertIn("@所有人默认禁用", cap.err)
        self.assertEqual(cap.calls, [])

    def test_mention_all_allowed_by_env(self):
        env = {"ALLOW_MENTION_ALL": "1"}
        cap = self.run_main([DM, "--title", "t", "--mode", "card",
                             "--content", "hi", "--mention-all"], env=env)
        self.assertIsNone(cap.code)
        card = json.loads(cap.calls[0][2]["content"])
        self.assertIn("all", "".join(
            e.get("content", "") for e in card["body"]["elements"]))
        cap = self.run_main([DM, "--title", "t", "--mode", "text",
                             "--content", "hi", "--mention-all"], env=env)
        self.assertIsNone(cap.code)
        self.assertIn("all",
                      json.loads(cap.calls[0][2]["content"])["text"])

    def test_content_file_success(self):
        path = write_file(os.path.join(OUTGOING, "card-content.txt"),
                          "文件里的内容")
        cap = self.run_main([DM, "--title", "t", "--content-file", path])
        self.assertIsNone(cap.code)
        self.assertIn("文件里的内容",
                      json.loads(cap.calls[0][2]["content"])["text"])

    def test_content_file_env_and_outside_rejected(self):
        env_path = write_file(os.path.join(OUTGOING, ".env"),
                              "FEISHU_APP_SECRET=leak")
        cap = self.run_main([DM, "--title", "t",
                             "--content-file", env_path])
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.calls, [])
        self.assertNotIn("leak", cap.out + cap.err)
        cap = self.run_main([DM, "--title", "t",
                             "--content-file", "/etc/hostname"])
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.calls, [])
        cap = self.run_main([DM, "--title", "t", "--content-file",
                             os.path.join(OUTGOING, "missing.txt")])
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.calls, [])

    def test_action_card_success(self):
        path = write_file(os.path.join(OUTGOING, "action.json"), json.dumps({
            "summary": "写报告", "due": "2026-12-20 15:00",
            "remind_minutes_before": 30, "assignee": OWNER,
            "followers": [OWNER], "trigger_message_id": "om_src",
            "assignee_name": "机主"}))
        cap = self.run_main([DM, "--action-card-json", path,
                             "--uuid", "u-act"])
        self.assertIsNone(cap.code)
        self.assertIn("mode=action-card message_id=om_1", cap.out)
        self.assertEqual(cap.calls[0][2]["uuid"], "u-act")

    def test_action_card_missing_summary_and_bad_json(self):
        path = write_file(os.path.join(OUTGOING, "action-empty.json"),
                          json.dumps({"summary": "  "}))
        cap = self.run_main([DM, "--action-card-json", path])
        self.assertEqual(cap.code, 1)
        self.assertIn("缺少 summary", cap.err)
        path = write_file(os.path.join(OUTGOING, "action-bad.json"),
                          "{not json")
        cap = self.run_main([DM, "--action-card-json", path])
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.calls, [])
        big = write_file(os.path.join(OUTGOING, "action-big.json"),
                         json.dumps({"summary": "x" * 70000}))
        cap = self.run_main([DM, "--action-card-json", big])
        self.assertEqual(cap.code, 1)  # 超 64KB 上限
        self.assertEqual(cap.calls, [])

    def test_empty_content_and_missing_title(self):
        cap = self.run_main([DM, "--title", "t"])
        self.assertEqual(cap.code, 1)
        self.assertIn("内容为空", cap.err)
        cap = self.run_main([DM, "--content", "hi"])
        self.assertEqual(cap.code, 1)
        self.assertIn("缺少 --title", cap.err)

    def test_token_failure(self):
        err = fa.FeishuError(msg="bad creds", code=10003)
        cap = self.run_main([DM, "--title", "t", "--content", "hi"],
                            token_side=err)
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)
        path = write_file(os.path.join(OUTGOING, "action2.json"),
                          json.dumps({"summary": "s"}))
        cap = self.run_main([DM, "--action-card-json", path],
                            token_side=err)
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)


# ===========================================================================
# send_file
# ===========================================================================
class TestSendFileUnits(unittest.TestCase):
    def test_file_type_and_classify(self):
        cases = {
            "a.pdf": "pdf", "a.mp4": "mp4", "a.mov": "mp4",
            "a.opus": "opus", "a.docx": "doc", "a.xlsx": "xls",
            "a.pptx": "ppt", "a.ogg": "opus", "a.mp3": "stream",
            "a.bin": "stream", "noext": "stream", "A.PDF": "pdf",
        }
        for name, expect in cases.items():
            self.assertEqual(sf.file_type_for(name), expect, name)
        self.assertEqual(sf.classify_media("a.mp4"), ("mp4", "media", True))
        self.assertEqual(sf.classify_media("a.opus"),
                         ("opus", "audio", True))
        self.assertEqual(sf.classify_media("a.pdf"), ("pdf", "file", False))

    def test_fallback_text_and_send(self):
        text = sf.build_fallback_text("a.pdf", 123, "code=1")
        self.assertIn("a.pdf（123 字节）", text)
        self.assertIn("code=1", text)
        with mock.patch.object(sf, "send_text_message",
                               return_value="om_fb") as m:
            self.assertEqual(
                sf.send_fallback("tok", DM, "chat_id", "a.pdf", 1, "r"),
                "om_fb")
            self.assertEqual(m.call_args.args[3], "chat_id")


class TestSendFileMain(unittest.TestCase):
    def run_main(self, chat_id=DM, file_path=None, uuid_opt=None,
                 post_queue=(), token_side=None, duration=1234,
                 fallback_side=None, check_size_side=None):
        if file_path is None:
            file_path = write_file(os.path.join(OUTGOING, "doc.pdf"),
                                   b"%PDF-fake", "wb")
        fake = FakeRequests(post=list(post_queue))
        patches = [
            mock.patch.object(sf, "CHAT_ID", chat_id),
            mock.patch.object(sf, "FILE_PATH", file_path),
            mock.patch.object(sf, "UUID_OPT", uuid_opt),
            mock.patch.object(sf, "requests", fake),
            mock.patch.object(sf, "get_media_duration_ms",
                              return_value=duration),
        ]
        token_mock = mock.Mock(return_value="tok")
        if token_side is not None:
            token_mock.side_effect = token_side
        patches.append(mock.patch.object(sf, "get_tenant_access_token",
                                         token_mock))
        fb_mock = mock.Mock(return_value="om_fallback")
        if fallback_side is not None:
            fb_mock.side_effect = fallback_side
        patches.append(mock.patch.object(sf, "send_text_message", fb_mock))
        if check_size_side is not None:
            patches.append(mock.patch.object(sf, "check_media_size",
                                             side_effect=check_size_side))
        for p in patches:
            p.start()
        try:
            cap = Capture(sf.main)
        finally:
            for p in reversed(patches):
                p.stop()
        cap.fake, cap.fb_mock = fake, fb_mock
        return cap

    def ok_upload(self, file_key="file_fake"):
        return resp({"code": 0, "data": {"file_key": file_key}})

    def ok_send(self, mid="om_sent"):
        return resp({"code": 0, "data": {"message_id": mid}})

    def test_usage_and_not_found(self):
        cap = self.run_main(chat_id="")
        self.assertEqual(cap.code, 1)
        self.assertIn("用法", cap.err)
        cap = self.run_main(file_path="")
        self.assertEqual(cap.code, 1)
        cap = self.run_main(file_path=os.path.join(OUTGOING, "nope.pdf"))
        self.assertEqual(cap.code, 1)
        self.assertIn("file not found", cap.err)

    def test_denied_path_and_target(self):
        env_path = write_file(os.path.join(OUTGOING, ".env"), "SECRET=1")
        cap = self.run_main(file_path=env_path)
        self.assertEqual(cap.code, 1)
        self.assertEqual(cap.fake.calls, [])
        cap = self.run_main(chat_id="oc_stranger")
        self.assertEqual(cap.code, 1)
        self.assertIn("不在白名单", cap.err)
        self.assertEqual(cap.fake.calls, [])

    def test_too_large_and_token_failure(self):
        cap = self.run_main(check_size_side=fa.MediaTooLargeError("big"))
        self.assertEqual(cap.code, 1)
        self.assertIn("30MB", cap.err)
        cap = self.run_main(token_side=fa.FeishuError(msg="bad", code=1))
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)

    def test_success_pdf(self):
        cap = self.run_main(post_queue=[self.ok_upload(), self.ok_send()])
        self.assertIsNone(cap.code)
        self.assertIn("uploaded file_key=file_fake", cap.out)
        self.assertIn("sent message_id=om_sent", cap.out)
        up_kwargs = cap.fake.calls[0][2]
        self.assertEqual(up_kwargs["data"]["file_type"], "pdf")
        self.assertNotIn("duration", up_kwargs["data"])
        send_body = cap.fake.calls[1][2]["json"]
        self.assertEqual(send_body["msg_type"], "file")
        self.assertNotIn("uuid", send_body)

    def test_success_video_audio_and_uuid(self):
        video = write_file(os.path.join(OUTGOING, "clip.mp4"), b"vid", "wb")
        cap = self.run_main(file_path=video, uuid_opt="u-file",
                            post_queue=[self.ok_upload(), self.ok_send()],
                            duration=9876)
        self.assertIsNone(cap.code)
        self.assertIn("duration=9876ms", cap.out)
        self.assertEqual(cap.fake.calls[0][2]["data"]["duration"], "9876")
        self.assertEqual(cap.fake.calls[1][2]["json"]["msg_type"], "media")
        self.assertEqual(cap.fake.calls[1][2]["json"]["uuid"], "u-file")
        audio = write_file(os.path.join(OUTGOING, "voice.opus"), b"a", "wb")
        cap = self.run_main(file_path=audio,
                            post_queue=[self.ok_upload(), self.ok_send()],
                            duration=None)
        self.assertIsNone(cap.code)
        self.assertIn("duration=unknown", cap.out)
        self.assertNotIn("duration", cap.fake.calls[0][2]["data"])
        self.assertEqual(cap.fake.calls[1][2]["json"]["msg_type"], "audio")
        weird = write_file(os.path.join(OUTGOING, "data.zzz123"), b"z",
                           "wb")
        cap = self.run_main(file_path=weird,
                            post_queue=[self.ok_upload(), self.ok_send()])
        self.assertIsNone(cap.code)
        mime = cap.fake.calls[0][2]["files"]["file"][2]
        self.assertEqual(mime, "application/octet-stream")

    def test_upload_failures_fallback(self):
        for queue, needle in (
                ([requests.ConnectionError("down")], "upload failed"),
                ([harness.FakeResponse(status_code=502)], "non-JSON"),
                ([resp({"code": 230002, "msg": "not in chat",
                        "log_id": "l"})], "upload failed")):
            cap = self.run_main(post_queue=queue)
            self.assertEqual(cap.code, 0, needle)  # 降级成功退出 0
            self.assertIn(needle, cap.err)
            self.assertIn("fallback=sent text message_id=om_fallback",
                          cap.out)
            cap.fb_mock.assert_called_once()

    def test_send_failures_fallback(self):
        for second in (requests.Timeout("t/o"),
                       harness.FakeResponse(status_code=500),
                       resp({"code": 1, "msg": "send bad", "log_id": "l"})):
            cap = self.run_main(post_queue=[self.ok_upload(), second])
            self.assertEqual(cap.code, 0)
            self.assertIn("fallback=sent", cap.out)
            self.assertIn("send failed", cap.err)

    def test_fallback_returns_when_exit_mocked(self):
        # 生产中 _fallback_or_exit 必 sys.exit，其后的 return 不可达；
        # mock 掉它验证 main 各失败分支确实走到 return。
        queues = [
            [requests.ConnectionError("down")],
            [harness.FakeResponse(status_code=502)],
            [resp({"code": 1, "msg": "up bad"})],
            [self.ok_upload(), requests.Timeout("t/o")],
            [self.ok_upload(), harness.FakeResponse(status_code=500)],
            [self.ok_upload(), resp({"code": 1, "msg": "send bad"})],
        ]
        for queue in queues:
            with mock.patch.object(sf, "_fallback_or_exit",
                                   lambda *a: None):
                cap = self.run_main(post_queue=queue)
            self.assertIsNone(cap.code)

    def test_main_guard_runpy(self):
        path = write_file(os.path.join(OUTGOING, "guard.pdf"), b"%PDF",
                          "wb")
        sys.modules.pop("feishu_bridge.send.send_file", None)
        with argv_patch(["send_file", DM, path]), \
                mock.patch.object(fa, "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch.object(requests, "post", side_effect=[
                    self.ok_upload(), self.ok_send()]):
            cap = Capture(runpy.run_module, "feishu_bridge.send.send_file",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("sent message_id=om_sent", cap.out)

    def test_fallback_also_fails(self):
        cap = self.run_main(
            post_queue=[requests.ConnectionError("down")],
            fallback_side=fa.FeishuError(msg="also bad", code=2))
        self.assertEqual(cap.code, 1)
        self.assertIn("fallback text also failed", cap.err)


# ===========================================================================
# send_image（顶层脚本，runpy）
# ===========================================================================
class TestSendImage(unittest.TestCase):
    def setUp(self):
        harness.reset_lark()
        self.img = write_file(os.path.join(OUTGOING, "pic.png"),
                              b"\x89PNG-fake", "wb")

    def run_image(self, argv):
        sys.modules.pop("feishu_bridge.send.send_image", None)
        env = {"SEND_ALLOWED_ROOTS": OUTGOING}
        with mock.patch.dict(os.environ, env), \
                argv_patch(["send_image"] + argv):
            return Capture(runpy.run_module, "feishu_bridge.send.send_image",
                           run_name="__main__")

    def test_success(self):
        cap = self.run_image([DM, self.img])
        self.assertIsNone(cap.code)
        self.assertIn("uploaded image_key=img_fake", cap.out)
        self.assertIn("sent image message_id=om_fake_sent", cap.out)
        kinds = [k for k, _ in harness.LARK_STATE["calls"]]
        self.assertEqual(kinds, ["image.create", "message.create"])

    def test_success_with_uuid(self):
        cap = self.run_image([OWNER, self.img, "--uuid", "u-img"])
        self.assertIsNone(cap.code)
        req = harness.LARK_STATE["calls"][1][1]
        self.assertEqual(req.request_body.uuid, "u-img")
        self.assertEqual(req.receive_id_type, "open_id")

    def test_upload_and_send_failure(self):
        harness.LARK_STATE["image_create"] = [
            {"code": 99991672, "msg": "no perm"}]
        cap = self.run_image([DM, self.img])
        self.assertEqual(cap.code, 1)
        self.assertIn("upload failed", cap.out)
        harness.reset_lark()
        harness.LARK_STATE["message_create"] = [
            {"code": 230002, "msg": "not in chat"}]
        cap = self.run_image([DM, self.img])
        self.assertEqual(cap.code, 1)
        self.assertIn("send failed", cap.out)

    def test_missing_empty_and_too_large(self):
        cap = self.run_image([DM, os.path.join(OUTGOING, "no.png")])
        self.assertEqual(cap.code, 1)
        self.assertIn("file not found", cap.err)
        empty = write_file(os.path.join(OUTGOING, "empty.png"), b"", "wb")
        cap = self.run_image([DM, empty])
        self.assertEqual(cap.code, 1)
        self.assertIn("空文件", cap.err)
        big = os.path.join(OUTGOING, "big.png")
        with open(big, "wb") as f:
            f.truncate(fa.MEDIA_MAX_BYTES + 1)  # 稀疏文件
        cap = self.run_image([DM, big])
        self.assertEqual(cap.code, 1)
        self.assertIn("30MB", cap.err)

    def test_denied_path_and_target(self):
        env_path = write_file(os.path.join(OUTGOING, ".env"), "SECRET=1")
        cap = self.run_image([DM, env_path])
        self.assertEqual(cap.code, 1)
        self.assertEqual(harness.LARK_STATE["calls"], [])
        cap = self.run_image(["oc_stranger", self.img])
        self.assertEqual(cap.code, 1)
        self.assertIn("不在白名单", cap.err)
        self.assertEqual(harness.LARK_STATE["calls"], [])


# ===========================================================================
# recall_message / typing_indicator
# ===========================================================================
class TestRecallMessage(unittest.TestCase):
    def test_fail_variants(self):
        cap = Capture(rm.fail, {"code": 99991672, "msg": "no",
                                "log_id": "l",
                                "error": {"permission_violations": [
                                    {"permission": "im:message:recall",
                                     "type": "tenant"}]}}, "recall om_1")
        self.assertEqual(cap.code, 1)
        self.assertIn("缺少权限: im:message:recall (tenant)", cap.err)
        cap = Capture(rm.fail, {"code": 99991672, "msg": "no"}, "recall")
        self.assertEqual(cap.code, 1)
        self.assertIn("未在返回中指明", cap.err)
        cap = Capture(rm.fail, {"code": 230009, "msg": "expired"}, "recall")
        self.assertEqual(cap.code, 1)
        self.assertNotIn("缺少权限", cap.err)

    def test_token_and_recall(self):
        fake = FakeRequests(post=[resp({"code": 0,
                                        "tenant_access_token": "tok"})],
                            delete=[resp({"code": 0})])
        with mock.patch.object(rm, "requests", fake):
            cap = Capture(rm.recall, "om_123")
        self.assertIsNone(cap.code)
        self.assertIn("recalled om_123", cap.out)
        self.assertIn("/im/v1/messages/om_123", fake.calls[1][1][0])
        fake = FakeRequests(post=[resp({"code": 1, "msg": "bad creds"})])
        with mock.patch.object(rm, "requests", fake):
            cap = Capture(rm.get_tenant_access_token)
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)
        fake = FakeRequests(
            post=[resp({"code": 0, "tenant_access_token": "tok"})],
            delete=[resp({"code": 230009, "msg": "expired",
                          "log_id": "l"})])
        with mock.patch.object(rm, "requests", fake):
            cap = Capture(rm.recall, "om_123")
        self.assertEqual(cap.code, 1)
        self.assertIn("code=230009", cap.err)

    def test_main_guard_runpy(self):
        sys.modules.pop("feishu_bridge.send.recall_message", None)
        with argv_patch(["recall_message", "bad-id"]):
            cap = Capture(runpy.run_module,
                          "feishu_bridge.send.recall_message",
                          run_name="__main__")
        self.assertEqual(cap.code, 2)
        sys.modules.pop("feishu_bridge.send.recall_message", None)
        fake_post = mock.Mock(return_value=resp(
            {"code": 0, "tenant_access_token": "tok"}))
        fake_delete = mock.Mock(return_value=resp({"code": 0}))
        with argv_patch(["recall_message", "om_999"]), \
                mock.patch.object(requests, "post", fake_post), \
                mock.patch.object(requests, "delete", fake_delete):
            cap = Capture(runpy.run_module,
                          "feishu_bridge.send.recall_message",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("recalled om_999", cap.out)


class TestTypingIndicator(unittest.TestCase):
    def run_main(self, argv, fake):
        with argv_patch(["typing_indicator"] + argv), \
                mock.patch.object(ti, "requests", fake):
            return Capture(ti.main)

    def token_ok(self):
        return resp({"code": 0, "tenant_access_token": "tok"})

    def test_usage(self):
        for argv in ([], ["add"], ["bogus", "om_1"]):
            cap = self.run_main(argv, FakeRequests())
            self.assertEqual(cap.code, 2, argv)

    def test_token_failure(self):
        fake = FakeRequests(post=[resp({"code": 1, "msg": "bad"})])
        cap = self.run_main(["add", "om_1"], fake)
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)

    def test_add_success_and_failure(self):
        fake = FakeRequests(post=[
            self.token_ok(),
            resp({"code": 0, "data": {"reaction_id": "r_1"}})])
        cap = self.run_main(["add", "om_1"], fake)
        self.assertIsNone(cap.code)
        self.assertIn("reaction_id=r_1", cap.out)
        self.assertEqual(fake.calls[1][2]["json"],
                         {"reaction_type": {"emoji_type": "Typing"}})
        fake = FakeRequests(post=[self.token_ok(),
                                  resp({"code": 99991672, "msg": "no"})])
        cap = self.run_main(["add", "om_1"], fake)
        self.assertEqual(cap.code, 1)
        self.assertIn("add Typing reaction failed", cap.err)

    def test_remove(self):
        fake = FakeRequests(post=[self.token_ok()],
                            delete=[resp({"code": 0})])
        cap = self.run_main(["remove", "om_1", "r_1"], fake)
        self.assertIsNone(cap.code)
        self.assertIn("removed=true", cap.out)
        self.assertIn("/reactions/r_1", fake.calls[1][1][0])
        fake = FakeRequests(post=[self.token_ok()],
                            delete=[resp({"code": 1, "msg": "bad"})])
        cap = self.run_main(["remove", "om_1", "r_1"], fake)
        self.assertEqual(cap.code, 1)
        self.assertIn("remove Typing reaction failed", cap.err)
        fake = FakeRequests(post=[self.token_ok()])
        cap = self.run_main(["remove", "om_1"], fake)
        self.assertEqual(cap.code, 2)
        self.assertIn("remove 需要 reaction_id", cap.err)

    def test_main_guard_runpy(self):
        sys.modules.pop("feishu_bridge.send.typing_indicator", None)
        with argv_patch(["typing_indicator", "add", "om_1"]), \
                mock.patch.object(requests, "post", side_effect=[
                    self.token_ok(),
                    resp({"code": 0, "data": {"reaction_id": "r_9"}})]):
            cap = Capture(runpy.run_module,
                          "feishu_bridge.send.typing_indicator",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("reaction_id=r_9", cap.out)


# ===========================================================================
# send_outage_notice
# ===========================================================================
class TestSendOutageNotice(unittest.TestCase):
    def setUp(self):
        self.state = os.path.join(TMP, "outage-state.json")
        if os.path.exists(self.state):
            os.unlink(self.state)
        patcher = mock.patch.object(so, "STATE_FILE", self.state)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_subprocess_env(self):
        with mock.patch.dict(os.environ, {"PYTHONPATH": "/extra"}):
            env = so._subprocess_env()
        self.assertTrue(env["PYTHONPATH"].startswith(so._BRIDGE_ROOT))
        self.assertIn("/extra", env["PYTHONPATH"])
        with mock.patch.dict(os.environ):
            os.environ.pop("PYTHONPATH", None)
            env = so._subprocess_env()
        self.assertEqual(env["PYTHONPATH"], so._BRIDGE_ROOT)

    def test_load_save_state(self):
        self.assertEqual(so.load_state(), {})  # 缺失
        write_file(self.state, "not json")
        self.assertEqual(so.load_state(), {})
        write_file(self.state, json.dumps(["list"]))
        self.assertEqual(so.load_state(), {})
        so.save_state("om_new", ["om_old", "", "om_new", None])
        self.assertEqual(so.load_state(),
                         {"message_id": "om_new",
                          "pending_recall": ["om_old"]})
        so.save_state("om_new")
        self.assertEqual(so.load_state(), {"message_id": "om_new"})
        so.save_state(None, [])
        self.assertEqual(so.load_state(), {})

    def _fake_subprocess(self, results):
        queue = list(results)
        calls = []

        def run(cmd, **kw):
            calls.append(cmd)
            item = queue.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        fake = types.SimpleNamespace(run=run)
        return fake, calls

    def proc(self, rc=0, stdout="", stderr=""):
        return types.SimpleNamespace(returncode=rc, stdout=stdout,
                                     stderr=stderr)

    def test_recall_previous(self):
        cases = [
            (self.proc(0, stdout="recalled om_old"), "ok"),
            (self.proc(1, stderr="failed: code=230009 msg=expired"),
             "expired"),
            (self.proc(1, stderr="failed: code=99991672"), "failed"),
            (self.proc(1), "failed"),
            (OSError("no python"), "failed"),
        ]
        for item, expect in cases:
            fake, calls = self._fake_subprocess([item])
            with mock.patch.object(so, "subprocess", fake):
                cap = Capture(so.recall_previous, "om_old")
            self.assertEqual(cap.result, expect, item)
            self.assertEqual(calls[0][-1], "om_old")

    def test_send_notice(self):
        fake, calls = self._fake_subprocess(
            [self.proc(0, stdout="mode=text chunks=1 message_id=om_new1")])
        with mock.patch.object(so, "subprocess", fake):
            self.assertEqual(so.send_notice(DM, "恢复了"), "om_new1")
        self.assertIn("--mode", calls[0])
        for item in (self.proc(1, stderr="boom"),
                     self.proc(0, stdout="no id here")):
            fake, _ = self._fake_subprocess([item])
            with mock.patch.object(so, "subprocess", fake):
                cap = Capture(so.send_notice, DM, "x")
            self.assertEqual(cap.code, 1)
            self.assertIn("send outage notice failed", cap.err)

    def run_main(self, argv, send_result="om_new", recall_results=None):
        recall_calls = []
        results = dict(recall_results or {})

        def fake_recall(mid):
            recall_calls.append(mid)
            return results.get(mid, "ok")
        with argv_patch(["send_outage_notice"] + argv), \
                mock.patch.object(so, "send_notice",
                                  return_value=send_result), \
                mock.patch.object(so, "recall_previous", fake_recall):
            cap = Capture(so.main)
        cap.recall_calls = recall_calls
        return cap

    def test_main_no_chat_id(self):
        cap = self.run_main(["--content", "x", "--chat-id", ""])
        self.assertEqual(cap.code, 2)
        self.assertIn("未指定会话", cap.err)

    def test_main_fresh(self):
        cap = self.run_main(["--content", "恢复了", "--chat-id", DM])
        self.assertIsNone(cap.code)
        self.assertIn("sent outage notice om_new", cap.out)
        self.assertEqual(so.load_state(), {"message_id": "om_new"})
        self.assertEqual(cap.recall_calls, [])

    def test_main_prev_recalled(self):
        so.save_state("om_prev")
        cap = self.run_main(["--content", "x", "--chat-id", DM])
        self.assertEqual(cap.recall_calls, ["om_prev"])
        self.assertEqual(so.load_state(), {"message_id": "om_new"})

    def test_main_prev_recall_fails_kept_pending(self):
        so.save_state("om_prev")
        cap = self.run_main(["--content", "x", "--chat-id", DM],
                            recall_results={"om_prev": "failed"})
        self.assertEqual(so.load_state(),
                         {"message_id": "om_new",
                          "pending_recall": ["om_prev"]})

    def test_main_pending_retry_mixed(self):
        so.save_state("om_prev", ["om_a", "om_b", "om_c", "om_prev", 123,
                                  ""])
        cap = self.run_main(
            ["--content", "x", "--chat-id", DM],
            recall_results={"om_a": "failed", "om_b": "expired",
                            "om_c": "ok", "om_prev": "ok"})
        # 先重试 pending（om_a 失败保留），发新通知后再撤 prev + om_a
        self.assertEqual(cap.recall_calls,
                         ["om_a", "om_b", "om_c", "om_prev", "om_a"])
        self.assertEqual(so.load_state(),
                         {"message_id": "om_new",
                          "pending_recall": ["om_a"]})

    def test_main_pending_not_list(self):
        write_file(self.state, json.dumps(
            {"message_id": "om_prev", "pending_recall": "junk"}))
        cap = self.run_main(["--content", "x", "--chat-id", DM])
        self.assertIsNone(cap.code)
        self.assertEqual(so.load_state(), {"message_id": "om_new"})

    def test_env_override_cmds_at_import(self):
        name = "feishu_bridge.send.send_outage_notice"
        old = sys.modules.get(name)
        env = {"SEND_OUTAGE_NOTICE_SEND_CARD": "/tmp/fake_send.py",
               "SEND_OUTAGE_NOTICE_RECALL": "/tmp/fake_recall.py"}
        try:
            with mock.patch.dict(os.environ, env):
                mod = runpy.run_module(name, run_name="not_main")
        finally:
            if old is not None:
                sys.modules[name] = old
        self.assertEqual(mod["SEND_CARD_CMD"][-1], "/tmp/fake_send.py")
        self.assertEqual(mod["RECALL_CMD"][-1], "/tmp/fake_recall.py")

    def test_main_send_failure_keeps_state(self):
        so.save_state("om_prev")
        with argv_patch(["send_outage_notice", "--content", "x",
                         "--chat-id", DM]), \
                mock.patch.object(so, "send_notice",
                                  side_effect=SystemExit(1)), \
                mock.patch.object(so, "recall_previous",
                                  return_value="ok"):
            cap = Capture(so.main)
        self.assertEqual(cap.code, 1)
        self.assertEqual(so.load_state(), {"message_id": "om_prev"})


# ===========================================================================
# fetch_resource
# ===========================================================================
class StreamErrorResponse(harness.FakeResponse):
    def iter_content(self, chunk_size=8192):
        yield b"partial"
        raise requests.ConnectionError("stream broke")


class TestFetchResource(unittest.TestCase):
    def run_fetch(self, argv, response=None, get_side=None,
                  token_side=None, env=None):
        fake = FakeRequests(get=[get_side] if get_side is not None
                            else [response])
        token_mock = mock.Mock(return_value="tok")
        if token_side is not None:
            token_mock.side_effect = token_side
        with mock.patch.dict(os.environ, env or {}), \
                argv_patch(["fetch_resource"] + argv), \
                mock.patch.object(fr, "get_tenant_access_token",
                                  token_mock), \
                mock.patch.object(fr, "requests", fake):
            cap = Capture(fr.main)
        cap.fake = fake
        return cap

    def out_path(self, name):
        return os.path.join(DOWNLOADS, name)

    def test_path_traversal_rejected(self):
        for argv in (["om_1", "../etc/passwd"],
                     ["om_1", "a/b"],
                     ["../om", "file_key1"],
                     ["om_1", ".."],
                     ["om_1", "file_key1", "--out", "/tmp/evil.bin"],
                     ["om_1", "file_key1", "--out",
                      os.path.join(DOWNLOADS, "..", "evil.bin")]):
            cap = self.run_fetch(argv, response=resp({}))
            self.assertEqual(cap.code, 1, argv)
            self.assertEqual(cap.fake.calls, [], argv)

    def test_success_binary(self):
        chunks = [b"hello ", b"", b"world"]
        cap = self.run_fetch(
            ["om_1", "file_bin1", "--type", "file"],
            response=harness.FakeResponse(
                chunks=chunks, headers={"Content-Length": "11",
                                        "Content-Type": "text/plain"}))
        self.assertIsNone(cap.code)
        self.assertIn("saved to", cap.out)
        self.assertIn("(11 bytes)", cap.out)
        with open(self.out_path("file_bin1"), "rb") as f:
            self.assertEqual(f.read(), b"hello world")
        url = cap.fake.calls[0][1][0]
        self.assertIn("/messages/om_1/resources/file_bin1", url)
        self.assertEqual(cap.fake.calls[0][2]["params"], {"type": "file"})

    def test_success_out_subdir_and_empty(self):
        cap = self.run_fetch(
            ["om_1", "img_key1", "--type", "image",
             "--out", os.path.join(DOWNLOADS, "sub", "pic.png")],
            response=harness.FakeResponse(chunks=[b"\x89PNG"]))
        self.assertIsNone(cap.code)
        self.assertTrue(os.path.isfile(
            os.path.join(DOWNLOADS, "sub", "pic.png")))
        cap = self.run_fetch(["om_1", "file_empty"],
                             response=harness.FakeResponse(chunks=[]))
        self.assertIsNone(cap.code)
        self.assertIn("(0 bytes)", cap.out)
        self.assertEqual(os.path.getsize(self.out_path("file_empty")), 0)

    def test_token_and_request_failure(self):
        cap = self.run_fetch(
            ["om_1", "file_tok"],
            token_side=fa.FeishuError(msg="bad", code=1))
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)
        cap = self.run_fetch(["om_1", "file_req"],
                             get_side=requests.ConnectionError("down"))
        self.assertEqual(cap.code, 1)
        self.assertIn("download failed: request error", cap.err)

    def test_content_length_too_large_or_invalid(self):
        cap = self.run_fetch(
            ["om_1", "file_big"],
            response=harness.FakeResponse(
                chunks=[b"x"],
                headers={"Content-Length": str(fa.MEDIA_MAX_BYTES + 1)}))
        self.assertEqual(cap.code, 1)
        self.assertIn("30MB", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_big")))
        cap = self.run_fetch(
            ["om_1", "file_badlen"],
            response=harness.FakeResponse(
                chunks=[b"x"], headers={"Content-Length": "not-a-number"}))
        self.assertEqual(cap.code, 1)
        self.assertIn("download failed", cap.err)

    def test_streaming_too_large(self):
        big = b"x" * (16 * 1024 * 1024)
        response = harness.FakeResponse(chunks=[big, big])
        cap = self.run_fetch(["om_1", "file_stream_big"], response=response)
        self.assertEqual(cap.code, 1)
        self.assertIn("30MB", cap.err)
        self.assertTrue(response.closed)
        self.assertFalse(os.path.exists(self.out_path("file_stream_big")))

    def test_json_error_body(self):
        body = json.dumps({"code": 99991672, "msg": "no perm",
                           "log_id": "l"}).encode()
        cap = self.run_fetch(
            ["om_1", "file_json_err"],
            response=harness.FakeResponse(
                chunks=[body[:10], body[10:]],
                headers={"Content-Type": "application/json"}))
        self.assertEqual(cap.code, 1)
        self.assertIn("download failed: no perm code=99991672", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_json_err")))

    def test_json_code_zero_unexpected(self):
        body = json.dumps({"code": 0, "data": {}}).encode()
        cap = self.run_fetch(["om_1", "file_json_zero"],
                             response=harness.FakeResponse(chunks=[body]))
        self.assertEqual(cap.code, 1)
        self.assertIn("unexpected json response", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_json_zero")))

    def test_json_without_code_saved_as_file(self):
        body = json.dumps({"hello": "world"}).encode()
        cap = self.run_fetch(["om_1", "file_json_plain"],
                             response=harness.FakeResponse(chunks=[body]))
        self.assertIsNone(cap.code)
        with open(self.out_path("file_json_plain"), "rb") as f:
            self.assertEqual(f.read(), body)
        # 以 { 开头但不是合法 JSON：也当文件落盘
        cap = self.run_fetch(
            ["om_1", "file_brace"],
            response=harness.FakeResponse(chunks=[b"{not json at all"]))
        self.assertIsNone(cap.code)
        with open(self.out_path("file_brace"), "rb") as f:
            self.assertEqual(f.read(), b"{not json at all")
        # Content-Type 是 json 但内容是二进制：落盘
        cap = self.run_fetch(
            ["om_1", "file_ct_json"],
            response=harness.FakeResponse(
                chunks=[b"\x00\x01\x02"],
                headers={"Content-Type": "application/json"}))
        self.assertIsNone(cap.code)
        with open(self.out_path("file_ct_json"), "rb") as f:
            self.assertEqual(f.read(), b"\x00\x01\x02")

    def test_http_error_status(self):
        cap = self.run_fetch(
            ["om_1", "file_500"],
            response=harness.FakeResponse(status_code=500,
                                          chunks=[b"server error"]))
        self.assertEqual(cap.code, 1)
        self.assertIn("http=500", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_500")))

    def test_json_body_too_large(self):
        big_json = b"{" + b"x" * (fa.MEDIA_MAX_BYTES + 1)
        response = harness.FakeResponse(chunks=[big_json])
        cap = self.run_fetch(["om_1", "file_json_big"], response=response)
        self.assertEqual(cap.code, 1)
        self.assertTrue(response.closed)
        response = harness.FakeResponse(
            chunks=[b'{"code": 1', b"x" * (fa.MEDIA_MAX_BYTES + 1)])
        cap = self.run_fetch(["om_1", "file_json_big2"], response=response)
        self.assertEqual(cap.code, 1)
        self.assertTrue(response.closed)

    def test_json_saved_size_check_failure(self):
        body = json.dumps({"hello": "world"}).encode()
        with mock.patch.object(fr, "check_media_bytes",
                               side_effect=ValueError("too big")):
            cap = self.run_fetch(["om_1", "file_json_check"],
                                 response=harness.FakeResponse(
                                     chunks=[body]))
        self.assertEqual(cap.code, 1)
        self.assertIn("too big", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_json_check")))

    def test_relative_download_dir(self):
        # DOWNLOAD_DIR 给相对路径：main 拼 bridge_dir 后 realpath
        # 仍落回沙箱 downloads。
        bridge_dir = os.path.dirname(os.path.dirname(
            os.path.dirname(os.path.abspath(fr.__file__))))
        rel = os.path.relpath(DOWNLOADS, bridge_dir)
        self.assertFalse(os.path.isabs(rel))
        cap = self.run_fetch(
            ["om_1", "file_rel"],
            response=harness.FakeResponse(chunks=[b"data"]),
            env={"DOWNLOAD_DIR": rel})
        self.assertIsNone(cap.code)
        self.assertTrue(os.path.isfile(self.out_path("file_rel")))

    def test_main_guard_runpy(self):
        sys.modules.pop("feishu_bridge.tools.fetch_resource", None)
        with argv_patch(["fetch_resource", "om_1", "file_guard"]), \
                mock.patch.object(fa, "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch.object(
                    requests, "get",
                    return_value=harness.FakeResponse(chunks=[b"data"])):
            cap = Capture(runpy.run_module,
                          "feishu_bridge.tools.fetch_resource",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("saved to", cap.out)

    def test_stream_error_midway(self):
        cap = self.run_fetch(["om_1", "file_stream_err"],
                             response=StreamErrorResponse())
        self.assertEqual(cap.code, 1)
        self.assertIn("stream broke", cap.err)
        self.assertFalse(os.path.exists(self.out_path("file_stream_err")))
        leftovers = [n for n in os.listdir(DOWNLOADS)
                     if n.startswith(".fetch-")]
        self.assertEqual(leftovers, [])


# ===========================================================================
# create_task
# ===========================================================================
class TestCreateTask(unittest.TestCase):
    def test_parse_due(self):
        due = ct.parse_due("2026-12-20 15:00")
        self.assertFalse(due["is_all_day"])
        # Asia/Shanghai 15:00 = UTC 07:00
        self.assertEqual(due["timestamp"], 1797750000000)
        due = ct.parse_due("2026-12-20")
        self.assertTrue(due["is_all_day"])
        cap = Capture(ct.parse_due, "20/12/2026")
        self.assertEqual(cap.code, 1)
        self.assertIn("invalid --due format", cap.err)

    def test_build_task_body_minimal_and_full(self):
        self.assertEqual(ct.build_task_body("标题"), {"summary": "标题"})
        body = ct.build_task_body(
            "标题", description="描述", due="2026-12-20",
            remind_minutes_before=30, assignee=OWNER,
            followers=[OWNER, "", "ou_other"], client_token="tok-1")
        self.assertEqual(body["description"], "描述")
        self.assertTrue(body["due"]["is_all_day"])
        self.assertEqual(body["members"], [
            {"id": OWNER, "type": "user", "role": "assignee"},
            {"id": OWNER, "type": "user", "role": "follower"},
            {"id": "ou_other", "type": "user", "role": "follower"},
        ])
        self.assertEqual(body["reminders"],
                         [{"relative_fire_minute": 30}])
        self.assertEqual(body["client_token"], "tok-1")
        # remind=0 也要带上（is not None）
        body = ct.build_task_body("t", due="2026-12-20",
                                  remind_minutes_before=0)
        self.assertEqual(body["reminders"], [{"relative_fire_minute": 0}])

    def run_main(self, argv, api_result=None, api_side=None,
                 token_side=None):
        token_mock = mock.Mock(return_value="tok")
        if token_side is not None:
            token_mock.side_effect = token_side
        api_mock = mock.Mock(return_value=api_result or {
            "task": {"guid": "guid-1", "summary": "标题"}})
        if api_side is not None:
            api_mock.side_effect = api_side
        with argv_patch(["create_task"] + argv), \
                mock.patch.object(ct, "get_tenant_access_token",
                                  token_mock), \
                mock.patch.object(ct, "api_request", api_mock):
            cap = Capture(ct.main)
        cap.api_mock = api_mock
        return cap

    def test_main_success_full(self):
        cap = self.run_main(
            ["--summary", "标题", "--description", "d",
             "--due", "2026-12-20 15:00", "--remind-minutes-before", "30",
             "--assignee", OWNER, "--follower", OWNER,
             "--client_token", "ct-1"],
            api_result={"task": {
                "guid": "guid-1", "summary": "标题",
                "due": {"timestamp": 1},
                "reminders": [{"relative_fire_minute": 30}],
                "url": "https://example.invalid/task"}})
        self.assertIsNone(cap.code)
        self.assertIn("task_guid=guid-1", cap.out)
        self.assertIn("due=", cap.out)
        self.assertIn("reminders=", cap.out)
        self.assertIn("url=https://example.invalid/task", cap.out)
        body = cap.api_mock.call_args.kwargs["body"]
        self.assertEqual(body["client_token"], "ct-1")
        self.assertEqual(cap.api_mock.call_args.kwargs["params"],
                         {"user_id_type": "open_id"})

    def test_main_success_minimal_default_assignee(self):
        cap = self.run_main(["--summary", "只有标题"])
        self.assertIsNone(cap.code)
        self.assertIn("task_guid=guid-1", cap.out)
        self.assertNotIn("due=", cap.out)
        body = cap.api_mock.call_args.kwargs["body"]
        # DEFAULT_ASSIGNEE 来自 harness 的 FEISHU_OWNER_OPEN_ID
        self.assertEqual(body["members"],
                         [{"id": OWNER, "type": "user",
                           "role": "assignee"}])

    def test_main_remind_without_due(self):
        cap = self.run_main(["--summary", "t",
                             "--remind-minutes-before", "30"])
        self.assertEqual(cap.code, 1)
        self.assertIn("requires --due", cap.err)
        cap.api_mock.assert_not_called()

    def test_main_token_and_api_failure(self):
        cap = self.run_main(
            ["--summary", "t"],
            token_side=fa.FeishuError(msg="bad creds", code=1))
        self.assertEqual(cap.code, 1)
        self.assertIn("get tenant_access_token failed", cap.err)
        cap = self.run_main(
            ["--summary", "t"],
            api_side=fa.FeishuError(msg="no perm", code=99991672,
                                    raw={"permission_violations": [
                                        {"scope": "task:task:write"}]}))
        self.assertEqual(cap.code, 1)
        self.assertIn("create task failed", cap.err)
        self.assertIn("task:task:write", cap.err)

    def test_main_guard_runpy(self):
        sys.modules.pop("feishu_bridge.tools.create_task", None)
        with argv_patch(["create_task", "--summary", "标题"]), \
                mock.patch.object(fa, "get_tenant_access_token",
                                  return_value="tok"), \
                mock.patch.object(
                    fa, "api_request",
                    return_value={"task": {"guid": "g1",
                                           "summary": "标题"}}):
            cap = Capture(runpy.run_module,
                          "feishu_bridge.tools.create_task",
                          run_name="__main__")
        self.assertIsNone(cap.code)
        self.assertIn("task_guid=g1", cap.out)


if __name__ == "__main__":
    unittest.main()
