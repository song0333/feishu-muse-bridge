"""离线单元测试：guard/path_guard/feishu_util/mention/intent_classifier/
maintenance/prune_old_frames/read_context/muse_poll/doctor_daily/
extract_pdf/extract_video。全部 mock 网络/subprocess，只用临时目录。"""
import contextlib
import io
import json
import os
import runpy
import sqlite3
import subprocess
import sys
import tempfile
import time
import types
import unittest
import warnings
from unittest import mock

import harness  # noqa: F401  必须先于生产模块

from feishu_bridge.core import (doctor, feishu_api, feishu_util, gateway,
                                guard, maintenance, path_guard)
from feishu_bridge.tools import (doctor_daily, extract_pdf, extract_video,
                                 intent_classifier, mention, muse_poll,
                                 prune_old_frames, read_context)

OWNER, DM, BOT = harness.OWNER, harness.DM, harness.BOT


@contextlib.contextmanager
def env(**kw):
    """临时改环境变量（None=删除），退出恢复。"""
    with mock.patch.dict(os.environ):
        for k, v in kw.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        yield


def run_capture(fn, *a, **kw):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        result = fn(*a, **kw)
    return result, out.getvalue(), err.getvalue()


class FakeScandir:
    """os.scandir 返回值：迭代器 + 上下文管理器（os.walk 两者都用）。"""

    def __init__(self, items):
        self._items = list(items)
        self._i = 0

    def __iter__(self):
        self._i = 0
        return self

    def __next__(self):
        if self._i >= len(self._items):
            raise StopIteration
        item = self._items[self._i]
        self._i += 1
        return item

    def __enter__(self):
        return iter(self)

    def __exit__(self, *exc):
        return False


def run_as_main(modname, argv):
    """以 __main__ 方式重跑模块（覆盖 if __name__ 块）。"""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with mock.patch.object(sys, "argv", argv):
            return runpy.run_module(modname, run_name="__main__")


class TmpMixin:
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = self._tmp.name
        self.addCleanup(self._tmp.cleanup)

    def write(self, rel, data="x", binary=False):
        path = os.path.join(self.tmp, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb" if binary else "w") as f:
            f.write(data)
        return path


# ---------------------------------------------------------------- guard
class GuardTest(TmpMixin, unittest.TestCase):
    def test_csv_and_flags(self):
        with env(ALLOWED_OPEN_IDS=" ou_a ,ou_b,, ", ALLOW_ALL="1"):
            self.assertEqual(guard.allowed_open_ids(), {"ou_a", "ou_b"})
            self.assertTrue(guard.allow_all())
        with env(ALLOWED_OPEN_IDS=None, ALLOW_ALL="yes"):
            self.assertEqual(guard.allowed_open_ids(), set())
            self.assertFalse(guard.allow_all())
        with env(ALLOW_ALL=" 1 "):
            self.assertTrue(guard.allow_all())

    def test_sender_allowed_env(self):
        with env(ALLOWED_OPEN_IDS="ou_owner", ALLOW_ALL=None):
            self.assertTrue(guard.sender_allowed(OWNER))
            self.assertFalse(guard.sender_allowed("ou_other"))
            self.assertFalse(guard.sender_allowed(""))
            self.assertFalse(guard.sender_allowed(None))
        with env(ALLOWED_OPEN_IDS="", ALLOW_ALL=None):
            self.assertFalse(guard.sender_allowed(OWNER))  # fail-closed
        with env(ALLOWED_OPEN_IDS="", ALLOW_ALL="1"):
            self.assertTrue(guard.sender_allowed("anyone"))

    def test_sender_allowed_explicit_set(self):
        with env(ALLOW_ALL=None):
            self.assertTrue(guard.sender_allowed("ou_a", {"ou_a"}))
            self.assertFalse(guard.sender_allowed("ou_b", {"ou_a"}))
            self.assertFalse(guard.sender_allowed("ou_a", set()))
            self.assertFalse(guard.sender_allowed("ou_a", []))
        with env(ALLOW_ALL="1"):
            self.assertTrue(guard.sender_allowed("ou_a", set()))

    def test_require_allowlist_or_exit(self):
        with env(ALLOWED_OPEN_IDS="ou_owner", ALLOW_ALL=None):
            guard.require_allowlist_or_exit()
        with env(ALLOWED_OPEN_IDS="", ALLOW_ALL="1"):
            guard.require_allowlist_or_exit()
        with env(ALLOWED_OPEN_IDS="", ALLOW_ALL=None):
            with self.assertRaises(SystemExit):
                guard.require_allowlist_or_exit()

    def test_owner_open_ids_and_is_owner(self):
        with env(ALLOWED_OPEN_IDS="ou_a", FEISHU_OWNER_OPEN_ID=" ou_owner "):
            self.assertEqual(guard.owner_open_ids(), {"ou_a", "ou_owner"})
            self.assertTrue(guard.is_owner("ou_owner"))
            self.assertFalse(guard.is_owner("ou_a"))  # owner 已配置时只认 owner
            self.assertFalse(guard.is_owner(""))
            self.assertFalse(guard.is_owner(None))
        with env(ALLOWED_OPEN_IDS="ou_a", FEISHU_OWNER_OPEN_ID=""):
            self.assertEqual(guard.owner_open_ids(), {"ou_a"})
            self.assertTrue(guard.is_owner("ou_a"))
            self.assertFalse(guard.is_owner("ou_b"))
        with env(ALLOWED_OPEN_IDS="", FEISHU_OWNER_OPEN_ID=None):
            self.assertEqual(guard.owner_open_ids(), set())
            self.assertFalse(guard.is_owner("ou_a"))

    def test_allowed_chat_ids(self):
        with env(ALLOWED_CHAT_IDS="oc_a, oc_b", FEISHU_DM_CHAT_ID="oc_dm"):
            self.assertEqual(guard.allowed_chat_ids(),
                             {"oc_a", "oc_b", "oc_dm"})
        with env(ALLOWED_CHAT_IDS="", FEISHU_DM_CHAT_ID=""):
            self.assertEqual(guard.allowed_chat_ids(), set())

    def test_parse_outbound_target(self):
        cases = [
            ("oc_1", ("chat_id", "oc_1")), ("ou_1", ("open_id", "ou_1")),
            ("plain", ("user_id", "plain")),
            ("chat:oc_1", ("chat_id", "oc_1")),
            ("user:ou_1", ("open_id", "ou_1")),
            ("open_id:ou_1", ("open_id", "ou_1")),
            ("CHAT: oc_1 ", ("chat_id", "oc_1")),
            ("", ("", "")), (None, ("", "")), ("chat:", ("", "")),
            ("  ", ("", "")),
        ]
        for raw, want in cases:
            self.assertEqual(guard.parse_outbound_target(raw), want, raw)

    def test_ensure_outbound_target(self):
        base = dict(ALLOWED_CHAT_IDS="", FEISHU_DM_CHAT_ID=DM,
                    ALLOWED_OPEN_IDS=OWNER, FEISHU_OWNER_OPEN_ID=OWNER,
                    ALLOW_ALL_TARGETS=None)
        with env(**base):
            self.assertEqual(guard.ensure_outbound_target(DM),
                             ("chat_id", DM))
            self.assertEqual(guard.ensure_outbound_target(OWNER),
                             ("open_id", OWNER))
            with self.assertRaises(ValueError):
                guard.ensure_outbound_target("oc_other")
            with self.assertRaises(ValueError):
                guard.ensure_outbound_target("ou_other")
            with self.assertRaises(ValueError):
                guard.ensure_outbound_target("")
            with self.assertRaises(ValueError):
                guard.ensure_outbound_target(None)
        with env(**{**base, "FEISHU_OWNER_OPEN_ID": "plainuser",
                    "ALLOWED_OPEN_IDS": ""}):
            self.assertEqual(guard.ensure_outbound_target("plainuser"),
                             ("user_id", "plainuser"))
        with env(ALLOW_ALL_TARGETS="1"):
            self.assertEqual(guard.ensure_outbound_target("oc_any"),
                             ("chat_id", "oc_any"))
        with env(ALLOWED_CHAT_IDS="", FEISHU_DM_CHAT_ID="",
                 ALLOWED_OPEN_IDS="", FEISHU_OWNER_OPEN_ID="",
                 ALLOW_ALL_TARGETS=None):
            with self.assertRaises(ValueError):  # 未配置任何目标 fail-closed
                guard.ensure_outbound_target(DM)

    def test_ensure_mentions_allowed(self):
        base = dict(ALLOWED_OPEN_IDS=OWNER, FEISHU_OWNER_OPEN_ID=OWNER,
                    ALLOW_ALL=None, ALLOW_MENTION_ALL=None)
        with env(**base):
            guard.ensure_mentions_allowed([OWNER])
            guard.ensure_mentions_allowed([])
            guard.ensure_mentions_allowed(None)
            guard.ensure_mentions_allowed(["", None])
            with self.assertRaises(ValueError):
                guard.ensure_mentions_allowed(["ou_other"])
            with self.assertRaises(ValueError):
                guard.ensure_mentions_allowed([], mention_all=True)
            with self.assertRaises(ValueError):
                guard.ensure_mentions_allowed([OWNER], mention_all=True)
        with env(**{**base, "ALLOW_MENTION_ALL": "1"}):
            guard.ensure_mentions_allowed([OWNER], mention_all=True)
        with env(**{**base, "ALLOW_ALL": "1"}):
            guard.ensure_mentions_allowed(["ou_anyone"])

    def test_read_guarded_text_file(self):
        p = self.write("note.txt", "hello 内容")
        self.assertEqual(guard.read_guarded_text_file(p), "hello 内容")
        with self.assertRaises(ValueError):
            guard.read_guarded_text_file(p, max_bytes=2)
        denied = self.write(".env", "SECRET=1")
        with self.assertRaises(ValueError):
            guard.read_guarded_text_file(denied)
        with self.assertRaises(FileNotFoundError):
            guard.read_guarded_text_file(os.path.join(self.tmp, "nope.txt"))

    def test_sanitize_file_key(self):
        for ok in ("file_123", "a.b-c_d", "A1", "a..b"):
            self.assertEqual(guard.sanitize_file_key(ok), ok)
        self.assertEqual(guard.sanitize_file_key("  file_1  "), "file_1")
        for bad in ("", None, "  ", ".", "..", ".hidden", "a/b", "a\\b",
                    "/etc/passwd", "../x", "a b", "a:b", "-lead", "_lead",
                    "文件", "a?b"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                guard.sanitize_file_key(bad)

    def test_resolve_download_path(self):
        dl = os.path.join(self.tmp, "downloads")
        os.makedirs(dl)
        self.assertEqual(guard.resolve_download_path(dl, "file_1"),
                         os.path.join(os.path.realpath(dl), "file_1"))
        inside = os.path.join(dl, "sub", "out.bin")
        self.assertEqual(guard.resolve_download_path(dl, "k", out=inside),
                         os.path.realpath(inside))
        with self.assertRaises(ValueError):
            guard.resolve_download_path(dl, "k",
                                        out=os.path.join(self.tmp, "evil"))
        with self.assertRaises(ValueError):
            guard.resolve_download_path(dl, "k", out=dl)  # 目录本身
        with self.assertRaises(ValueError):
            guard.resolve_download_path(dl, "../evil")

    def test_redact_body(self):
        with env(LOG_MESSAGE_BODY=None):
            self.assertEqual(guard.redact_body("hello"), "<5 chars>")
            self.assertEqual(guard.redact_body(""), "<0 chars>")
            self.assertEqual(guard.redact_body(None), "<0 chars>")
        with env(LOG_MESSAGE_BODY="1"):
            self.assertEqual(guard.redact_body("hello"), "hello")
            self.assertEqual(len(guard.redact_body("x" * 200)), 80)
            self.assertEqual(guard.redact_body(None), "")

    def test_tighten_permissions(self):
        for sub in ("downloads", "logs", "outgoing"):
            os.makedirs(os.path.join(self.tmp, sub))
        self.write(".env", "x")
        self.write("messages.db", "x")
        self.write("messages.db-wal", "x")
        self.write("other.txt", "x")
        actions = guard.tighten_permissions(self.tmp)
        joined = "\n".join(actions)
        self.assertIn(".env", joined)
        self.assertIn("messages.db", joined)
        self.assertNotIn("other.txt", joined)
        self.assertEqual(oct(os.stat(self.tmp).st_mode)[-3:], "700")
        self.assertEqual(
            oct(os.stat(os.path.join(self.tmp, ".env")).st_mode)[-3:], "600")

    def test_tighten_permissions_missing_and_failure(self):
        missing = os.path.join(self.tmp, "nope")
        self.assertEqual(guard.tighten_permissions(missing), [])
        self.write(".env", "x")
        real_chmod = os.chmod

        def flaky(path, mode):
            if str(path).endswith(".env"):
                raise OSError("perm denied")
            return real_chmod(path, mode)

        with mock.patch("os.chmod", side_effect=flaky):
            actions = guard.tighten_permissions(self.tmp)
        self.assertTrue(any("FAILED" in a for a in actions))


# ------------------------------------------------------------ path_guard
class PathGuardTest(TmpMixin, unittest.TestCase):
    def test_resolve_and_bridge_dir(self):
        self.assertEqual(path_guard._resolve(""), "")
        self.assertEqual(path_guard._resolve(None), "")
        self.assertEqual(path_guard._resolve("  "), "")
        rel = path_guard._resolve("outgoing")
        self.assertTrue(os.path.isabs(rel))
        self.assertTrue(rel.endswith("outgoing"))
        self.assertEqual(path_guard._resolve(self.tmp),
                         os.path.realpath(self.tmp))
        self.assertTrue(os.path.isdir(path_guard._bridge_dir()))

    def test_allowed_roots(self):
        extra = os.path.join(self.tmp, "extra")
        with env(DOWNLOAD_DIR=self.tmp,
                 SEND_ALLOWED_ROOTS=f"{extra}, relative_root ,{extra},,"):
            roots = path_guard.allowed_roots()
        self.assertIn(os.path.realpath(self.tmp), roots)
        self.assertIn(os.path.realpath(extra), roots)
        self.assertEqual(len(roots), len(set(roots)))  # 去重
        with env(DOWNLOAD_DIR="", SEND_ALLOWED_ROOTS=None):
            roots = path_guard.allowed_roots()
        self.assertTrue(all(roots))  # 空项被滤掉
        with env(DOWNLOAD_DIR=None, SEND_ALLOWED_ROOTS=""):
            self.assertTrue(path_guard.allowed_roots())

    def test_deny_reason(self):
        for name in ("wss_status.json", ".env", ".env.local",
                     "messages.db", "messages.db-wal", "id_rsa",
                     "id_rsa.pub", "cert.pem", "key.key"):
            self.assertTrue(
                path_guard._deny_reason(os.path.join(self.tmp, name)), name)
        self.assertIn(".ssh", path_guard._deny_reason("/x/.ssh/config"))
        self.assertIn(".git", path_guard._deny_reason("/x/.git/config"))
        self.assertEqual(path_guard._deny_reason("/x/ok.txt"), "")

    def test_ensure_sendable_ok(self):
        p = self.write("ok.txt", "hi")  # 系统临时目录在白名单内
        self.assertEqual(path_guard.ensure_sendable(p), os.path.realpath(p))
        # 目录本身（非普通文件，nlink>1 也不拒）
        self.assertEqual(path_guard.ensure_sendable(self.tmp),
                         os.path.realpath(self.tmp))

    def test_ensure_sendable_denied_names(self):
        for name in (".env", "messages.db", "wss_status.json", "a.pem"):
            p = self.write(name, "x")
            with self.assertRaises(ValueError, msg=name):
                path_guard.ensure_sendable(p)
        p = self.write(os.path.join(".ssh", "config"), "x")
        with self.assertRaises(ValueError):
            path_guard.ensure_sendable(p)

    def test_ensure_sendable_not_found_and_outside(self):
        with self.assertRaises(FileNotFoundError):
            path_guard.ensure_sendable(os.path.join(self.tmp, "missing.txt"))
        outside = "/etc/hostname" if os.path.exists("/etc/hostname") \
            else "/etc/hosts"
        with env(DOWNLOAD_DIR=self.tmp, SEND_ALLOWED_ROOTS=None):
            with self.assertRaises(ValueError):
                path_guard.ensure_sendable(outside)

    def test_ensure_sendable_hardlink_and_symlink(self):
        p = self.write("orig.txt", "x")
        hard = os.path.join(self.tmp, "hard.txt")
        try:
            os.link(p, hard)
        except OSError:
            self.skipTest("hardlink unsupported")
        with self.assertRaises(ValueError):
            path_guard.ensure_sendable(hard)
        # 符号链接指向被拒文件：realpath 后命中拒绝规则
        secret = self.write(".env", "x")
        link = os.path.join(self.tmp, "innocent.txt")
        os.symlink(secret, link)
        with self.assertRaises(ValueError):
            path_guard.ensure_sendable(link)

    def test_main_block(self):
        p = self.write("ok.txt", "hi")
        with self.assertRaises(SystemExit) as cm:
            run_capture(run_as_main, "feishu_bridge.core.path_guard",
                        ["path_guard.py"])
        self.assertEqual(cm.exception.code, 2)
        _, out, _ = run_capture(run_as_main, "feishu_bridge.core.path_guard",
                                ["path_guard.py", p])
        self.assertIn("sendable:", out)
        with self.assertRaises(SystemExit) as cm:
            run_capture(run_as_main, "feishu_bridge.core.path_guard",
                        ["path_guard.py", os.path.join(self.tmp, "no.txt")])
        self.assertEqual(cm.exception.code, 1)

    def test_main_block_no_dotenv(self):
        with mock.patch.dict(sys.modules, {"dotenv": None}):
            with self.assertRaises(SystemExit) as cm:
                run_capture(run_as_main, "feishu_bridge.core.path_guard",
                            ["path_guard.py"])
        self.assertEqual(cm.exception.code, 2)


# ------------------------------------------------------------ feishu_util
class FeishuUtilTest(unittest.TestCase):
    def test_make_uuid(self):
        u = feishu_util.make_uuid("q1", 0, "hello")
        self.assertEqual(len(u), 40)
        self.assertEqual(u, feishu_util.make_uuid("q1", 0, "hello"))
        self.assertNotEqual(u, feishu_util.make_uuid("q1", 1, "hello"))
        self.assertNotEqual(u, feishu_util.make_uuid("q2", 0, "hello"))

    def test_parse_uuid_opt(self):
        self.assertIsNone(feishu_util.parse_uuid_opt([]))
        self.assertIsNone(feishu_util.parse_uuid_opt(None))
        self.assertIsNone(feishu_util.parse_uuid_opt(["--uuid"]))
        self.assertIsNone(feishu_util.parse_uuid_opt(["--uuid", "  "]))
        self.assertIsNone(feishu_util.parse_uuid_opt(["--other", "x"]))
        self.assertEqual(feishu_util.parse_uuid_opt(["--uuid", " abc "]),
                         "abc")
        self.assertEqual(
            feishu_util.parse_uuid_opt(["a", "--uuid", "u1", "--uuid", "u2"]),
            "u1")

    def test_normalize_links_basic(self):
        n = feishu_util.normalize_markdown_links
        self.assertEqual(n(""), "")
        self.assertIsNone(n(None))
        self.assertEqual(n("没有链接的文本"), "没有链接的文本")
        # 裸 URL 原样保留（原生预览），不包 markdown 链接
        self.assertEqual(n("看 https://example.com/a_b 吧"),
                         "看 https://example.com/a_b 吧")
        self.assertEqual(n("http://a.com."), "http://a.com.")
        self.assertEqual(n("<https://a.com/b_c>"), "https://a.com/b_c")
        self.assertEqual(n("< https://a.com >"), "https://a.com")

    def test_normalize_links_existing_markdown(self):
        n = feishu_util.normalize_markdown_links
        # markdown 链接解包：说明一行 + 裸 URL 一行（防蓝色标题堆）
        self.assertEqual(n("[点我](https://a.com/x_y)"),
                         "点我\nhttps://a.com/x_y")
        self.assertEqual(n("[https://a.com](https://a.com)"),
                         "https://a.com")
        self.assertEqual(n("看[文档](https://a.com)吧"),
                         "看文档 https://a.com吧")

    def test_normalize_links_code_untouched(self):
        n = feishu_util.normalize_markdown_links
        self.assertEqual(n("`https://a.com` 和 https://b.com"),
                         "`https://a.com` 和 https://b.com")
        fenced = "```\nhttps://a.com\n```\nhttps://b.com"
        self.assertEqual(n(fenced), fenced)
        # 缩进的围栏行被去缩进
        self.assertEqual(n("  ```\ncode\n  ```"), "```\ncode\n```")

    def test_split_trailing_punctuation(self):
        s = feishu_util._split_trailing_punctuation
        self.assertEqual(s("https://a.com"), ("https://a.com", ""))
        self.assertEqual(s("https://a.com..."), ("https://a.com", "..."))
        self.assertEqual(s("https://a.com/x)"), ("https://a.com/x", ")"))
        self.assertEqual(s("https://a.com/(x)"), ("https://a.com/(x)", ""))
        self.assertEqual(s("https://a.com/(x))."),
                         ("https://a.com/(x)", ")."))
        self.assertEqual(feishu_util._count_parens("(a(b)"), (2, 1))
        self.assertEqual(feishu_util._normalize_url_for_feishu("a_b(c)"),
                         "a%5Fb%28c%29")
        self.assertEqual(feishu_util._build_markdown_link("https://a/[x]"),
                         "[https://a/\\[x\\]](https://a/[x])")

    def test_convert_markdown_tables(self):
        table = "| a | b |\n|---|---|\n| 1 | 2 |"
        self.assertEqual(feishu_util.convert_markdown_tables(table), table)
        self.assertEqual(
            feishu_util.convert_markdown_tables(table, "native"), table)
        self.assertEqual(
            feishu_util.convert_markdown_tables(table, "simple"),
            "| a | b |\n| 1 | 2 |")
        self.assertEqual(feishu_util.convert_markdown_tables(None, "simple"),
                         "")
        self.assertEqual(
            feishu_util.convert_markdown_tables("no table", "simple"),
            "no table")
        with self.assertRaises(ValueError):
            feishu_util.convert_markdown_tables(table, "bogus")

    def test_chunk_text_length_mode(self):
        c = feishu_util.chunk_text
        self.assertEqual(c(""), [])
        self.assertEqual(c(None), [])
        self.assertEqual(c("short"), ["short"])
        self.assertEqual(c("a" * 25, limit=10),
                         ["a" * 10, "a" * 10, "a" * 5])
        # 尽量在换行处断开，换行保留在前块
        self.assertEqual(c("aaaa\nbbbb\ncccc", limit=6),
                         ["aaaa\n", "bbbb\n", "cccc"])
        # 换行在位置 0 时硬切
        self.assertEqual(c("\n" + "a" * 20, limit=10),
                         ["\n" + "a" * 9, "a" * 10, "a"])
        # limit 非法回落默认值
        self.assertEqual(c("hello", limit=0), ["hello"])
        self.assertEqual(c("hello", limit=-5), ["hello"])
        self.assertEqual(c("hello", limit=None), ["hello"])
        with self.assertRaises(ValueError):
            c("hello", mode="bogus")

    def test_chunk_text_newline_mode(self):
        c = feishu_util.chunk_text
        # 短文本直接硬切路径
        self.assertEqual(c("a\n\nb", limit=100, mode="newline"), ["a\n\nb"])
        # 段落拼接不超限
        text = "para one here\n\npara two here\n\npara three"
        chunks = c(text, limit=20, mode="newline")
        self.assertEqual("".join(chunks), text)
        self.assertTrue(all(len(x) <= 20 for x in chunks))
        # 超长段按行、超长行硬切；末尾空段/空行被跳过
        text2 = "aaaaaaaaaa\n\nbbbbbbbbbbb\n"
        chunks2 = c(text2, limit=10, mode="newline")
        self.assertEqual("".join(chunks2), text2)
        self.assertTrue(all(len(x) <= 10 for x in chunks2))
        # 相邻段落拼进同一块（_add 的累加分支）
        text4 = "aaaaaaaa\n\nbbbbbbbb\n\ncccccccc"
        chunks4 = c(text4, limit=20, mode="newline")
        self.assertEqual(chunks4[0], "aaaaaaaa\n\nbbbbbbbb\n\n")
        self.assertEqual("".join(chunks4), text4)
        text3 = "x" * 30 + "\n\n"
        chunks3 = c(text3, limit=10, mode="newline")
        self.assertEqual("".join(chunks3), text3)

    def test_target_parsing(self):
        self.assertEqual(feishu_util.detect_id_type("oc_1"), "chat_id")
        self.assertEqual(feishu_util.detect_id_type(" ou_1 "), "open_id")
        self.assertEqual(feishu_util.detect_id_type("user-1_x"), "user_id")
        self.assertIsNone(feishu_util.detect_id_type("bad id!"))
        self.assertIsNone(feishu_util.detect_id_type(""))
        self.assertIsNone(feishu_util.detect_id_type(None))

        self.assertIsNone(feishu_util.normalize_feishu_target(""))
        self.assertIsNone(feishu_util.normalize_feishu_target(None))
        self.assertIsNone(feishu_util.normalize_feishu_target("chat:"))
        self.assertEqual(feishu_util.normalize_feishu_target("chat:oc_1"),
                         "oc_1")
        self.assertEqual(feishu_util.normalize_feishu_target("USER:ou_1"),
                         "ou_1")
        self.assertEqual(feishu_util.normalize_feishu_target("open_id:ou_1"),
                         "ou_1")
        self.assertEqual(feishu_util.normalize_feishu_target(" oc_1 "), "oc_1")

        self.assertEqual(feishu_util.resolve_receive_id_type("oc_1"),
                         "chat_id")
        self.assertEqual(feishu_util.resolve_receive_id_type("ou_1"),
                         "open_id")
        self.assertEqual(feishu_util.resolve_receive_id_type("zzz"),
                         "user_id")
        self.assertEqual(feishu_util.resolve_receive_id_type(None), "user_id")

        self.assertEqual(feishu_util.parse_target("chat:oc_1"),
                         ("chat_id", "oc_1"))
        self.assertEqual(feishu_util.parse_target("ou_1"),
                         ("open_id", "ou_1"))
        self.assertEqual(feishu_util.parse_target(""), (None, None))
        self.assertEqual(feishu_util.parse_target(None), (None, None))

        self.assertEqual(feishu_util.format_feishu_target("oc_1"), "chat:oc_1")
        self.assertEqual(feishu_util.format_feishu_target("ou_1"), "user:ou_1")
        self.assertEqual(feishu_util.format_feishu_target("x", "chat_id"),
                         "chat:x")
        self.assertEqual(feishu_util.format_feishu_target("x", "open_id"),
                         "user:x")
        self.assertEqual(feishu_util.format_feishu_target("plain"), "plain")
        self.assertEqual(feishu_util.format_feishu_target(None), "")

        self.assertTrue(feishu_util.looks_like_feishu_id("oc_1"))
        self.assertTrue(feishu_util.looks_like_feishu_id("ou_1"))
        self.assertTrue(feishu_util.looks_like_feishu_id("chat:oc_1"))
        self.assertTrue(feishu_util.looks_like_feishu_id("OPEN_ID:ou_1"))
        self.assertFalse(feishu_util.looks_like_feishu_id("plain"))
        self.assertFalse(feishu_util.looks_like_feishu_id(""))
        self.assertFalse(feishu_util.looks_like_feishu_id(None))


# ---------------------------------------------------------------- mention
class MentionTest(unittest.TestCase):
    def test_validate_and_escape(self):
        self.assertEqual(mention._validate_open_id("ou_1"), "ou_1")
        for bad in ("", None, "all", "ou-1", "ou 1", "ou.1"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                mention._validate_open_id(bad)
        self.assertEqual(mention._escape_name('<a>&"\''),
                         "&lt;a&gt;&amp;&quot;&#x27;")

    def test_mention_target_display(self):
        self.assertEqual(
            mention.MentionTarget("ou_1", " 小明 ").display_name(), "小明")
        self.assertEqual(mention.MentionTarget("ou_1").display_name(), "ou_1")
        self.assertEqual(
            mention.MentionTarget("ou_1", "  ").display_name(), "ou_1")

    def test_as_target(self):
        t = mention.MentionTarget("ou_1", "n", "@_user_1")
        self.assertIs(mention._as_target(t), t)
        self.assertIsNone(mention._as_target(mention.MentionTarget("")))
        self.assertIsNone(mention._as_target("ou_1"))
        self.assertIsNone(mention._as_target(None))
        self.assertIsNone(mention._as_target(42))
        got = mention._as_target({"id": {"open_id": "ou_2"}, "name": "乙",
                                  "key": "@_user_2"})
        self.assertEqual((got.open_id, got.name, got.key),
                         ("ou_2", "乙", "@_user_2"))
        self.assertEqual(mention._as_target({"id": "ou_3"}).open_id, "ou_3")
        self.assertEqual(mention._as_target({"id": 123,
                                             "open_id": "ou_4"}).open_id,
                         "ou_4")
        self.assertEqual(mention._as_target({"user_id": "ou_5"}).open_id,
                         "ou_5")
        self.assertIsNone(mention._as_target({}))
        self.assertIsNone(mention._as_target({"id": {"open_id": ""}}))

    def test_extract_mention_targets(self):
        mentions = [{"id": {"open_id": BOT}, "name": "bot"},
                    {"id": {"open_id": OWNER}, "name": "owner"},
                    {"bad": True}, "junk"]
        got = mention.extract_mention_targets(mentions)
        self.assertEqual([t.open_id for t in got], [OWNER])
        got = mention.extract_mention_targets(mentions, bot_open_id=OWNER)
        self.assertEqual([t.open_id for t in got], [BOT])
        self.assertEqual(mention.extract_mention_targets(None), [])
        self.assertEqual(mention.extract_mention_targets([]), [])

    def test_is_mention_forward_request(self):
        bot = {"id": {"open_id": BOT}}
        other = {"id": {"open_id": OWNER}}
        self.assertFalse(mention.is_mention_forward_request(None))
        self.assertFalse(mention.is_mention_forward_request([]))
        self.assertFalse(mention.is_mention_forward_request([bot], "p2p"))
        self.assertTrue(mention.is_mention_forward_request([other], "p2p"))
        self.assertTrue(mention.is_mention_forward_request(
            [bot, other], "group"))
        self.assertFalse(mention.is_mention_forward_request([other], "group"))
        self.assertFalse(mention.is_mention_forward_request([bot], "group"))
        self.assertFalse(mention.is_mention_forward_request(
            [{"bad": 1}], "p2p"))
        self.assertTrue(mention.is_mention_forward_request(
            [{"id": {"open_id": "ou_x"}}, other], "group",
            bot_open_id="ou_x"))

    def test_extract_message_body(self):
        self.assertEqual(
            mention.extract_message_body("@_user_1  你好   @_user_2 世界",
                                         ["@_user_1", "@_user_2"]),
            "你好 世界")
        self.assertEqual(mention.extract_message_body(None, None), "")
        self.assertEqual(mention.extract_message_body(" hi ", ["", None]),
                         "hi")

    def test_parse_at_tags(self):
        got = mention.parse_at_tags_from_text(
            '<at user_id="ou_1">小明</at> 你好 <at user_id="all">Everyone</at>')
        self.assertEqual([(t.open_id, t.name) for t in got],
                         [("ou_1", "小明"), ("all", "Everyone")])
        self.assertEqual(mention.parse_at_tags_from_text(""), [])
        self.assertEqual(mention.parse_at_tags_from_text(None), [])

    def test_format_mentions(self):
        t = mention.MentionTarget("ou_1", "小<明>")
        self.assertEqual(mention.format_mention_for_text(t),
                         '<at user_id="ou_1">小&lt;明&gt;</at>')
        self.assertEqual(mention.format_mention_for_card(t),
                         "<at id=ou_1></at>")
        self.assertEqual(mention.format_mention_all_for_text(),
                         '<at user_id="all">Everyone</at>')
        self.assertEqual(mention.format_mention_all_for_card(),
                         "<at id=all></at>")
        for bad in (mention.MentionTarget("all"),
                    mention.MentionTarget("ou-1")):
            with self.assertRaises(ValueError):
                mention.format_mention_for_text(bad)
            with self.assertRaises(ValueError):
                mention.format_mention_for_card(bad)

    def test_build_messages(self):
        ok = mention.MentionTarget("ou_1", "甲")
        bad = mention.MentionTarget("all")
        noattr = types.SimpleNamespace(name="x")
        self.assertEqual(mention._valid_targets([ok, bad, noattr]), [ok])
        self.assertEqual(mention._valid_targets(None), [])
        self.assertEqual(mention.build_mentioned_message([ok], "hi"),
                         '<at user_id="ou_1">甲</at> hi')
        self.assertEqual(mention.build_mentioned_message([], "hi"), "hi")
        self.assertEqual(mention.build_mentioned_message([bad], "hi"), "hi")
        self.assertEqual(mention.build_mentioned_message(None, "hi"), "hi")
        self.assertEqual(mention.build_mentioned_card_content([ok], "hi"),
                         "<at id=ou_1></at> hi")
        self.assertEqual(mention.build_mentioned_card_content([], "hi"),
                         "hi")
        self.assertEqual(mention.build_mentioned_card_content([bad], "hi"),
                         "hi")

    def test_attach_first_chunk_only(self):
        ok = mention.MentionTarget("ou_1", "甲")
        self.assertEqual(mention.attach_mentions_first_chunk_only([], [ok]),
                         [])
        self.assertEqual(mention.attach_mentions_first_chunk_only(None, [ok]),
                         [])
        chunks = ["one", "two"]
        got = mention.attach_mentions_first_chunk_only(chunks, [])
        self.assertEqual(got, chunks)
        self.assertIsNot(got, chunks)
        self.assertEqual(
            mention.attach_mentions_first_chunk_only(chunks, None), chunks)
        got = mention.attach_mentions_first_chunk_only(chunks, [ok])
        self.assertEqual(got, ['<at user_id="ou_1">甲</at> one', "two"])
        got = mention.attach_mentions_first_chunk_only(chunks, [ok],
                                                        card=True)
        self.assertEqual(got, ["<at id=ou_1></at> one", "two"])


# ------------------------------------------------------- intent_classifier
class IntentClassifierTest(TmpMixin, unittest.TestCase):
    def make_db(self, rows):
        path = os.path.join(self.tmp, f"messages-{time.time_ns()}.db")
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, "
                     "message_type TEXT, content TEXT, chat_id TEXT, "
                     "intent TEXT)")
        conn.executemany("INSERT INTO messages VALUES (?,?,?,?,?)", rows)
        conn.commit()
        conn.close()
        return path

    def test_normalize_text(self):
        n = intent_classifier.normalize_text
        self.assertEqual(n("  你好  "), "你好")
        self.assertEqual(n(None), "")
        self.assertEqual(n('[Replying to: "旧消息"]\n查天气'), "查天气")
        self.assertEqual(n("@_user_1 @_user_2 查天气"), "查天气")
        self.assertEqual(
            n('[Replying to: "x"]\n@_user_1 帮助'), "帮助")

    def test_classify_intent_fastpath(self):
        c = intent_classifier.classify_intent
        for text, want in [("查天气", "fastpath:weather"),
                           ("查天气：北京", "fastpath:weather"),
                           ("天气 上海", "fastpath:weather"),
                           ("记一条：买牛奶", "fastpath:note"),
                           ("查状态", "fastpath:status"),
                           ("桥状态", "fastpath:status"),
                           ("帮助", "fastpath:help"), ("菜单", "fastpath:help"),
                           ("现在几点", "fastpath:time"),
                           ("今天星期几", "fastpath:time")]:
            self.assertEqual(c(text, "text", DM, DM), want, text)
        # 非 text 类型不走快路径
        self.assertEqual(c("查天气", "image", DM, DM), "other")
        self.assertEqual(c("", "text", DM, DM), "other")
        self.assertEqual(c(None, None, None), "other")

    def test_classify_intent_group_task_minutes_other(self):
        c = intent_classifier.classify_intent
        self.assertEqual(c("随便聊聊", "text", "oc_group", DM), "group_at")
        self.assertEqual(c("随便聊聊", "text", DM, DM), "other")
        self.assertEqual(c("随便聊聊", "text", "oc_group", ""), "other")
        self.assertEqual(c("随便聊聊", "text", "", DM), "other")
        # 快路径优先于群聊
        self.assertEqual(c("查天气", "text", "oc_group", DM),
                         "fastpath:weather")
        for kw in ("帮我做成任务", "提任务吧", "记下来这个", "提醒我开会",
                   "建个任务", "创建任务"):
            self.assertEqual(c(kw, "text", DM, DM), "task_request", kw)
        for kw in ("总结一下", "生成纪要", "总结今天的", "总结昨天",
                   "总结最近", "我错过了什么", "看纪要"):
            self.assertEqual(c(kw, "text", DM, DM), "minutes_request", kw)
        # 任务关键词优先于纪要
        self.assertEqual(c("提醒我看纪要", "text", DM, DM), "task_request")
        self.assertEqual(c("今天天气不错啊", "text", DM, DM), "other")

    def test_classify_row(self):
        db = self.make_db([(1, "text", "查天气", DM, None),
                           (2, "text", "你好", DM, "other"),
                           (3, "text", "提醒我", "oc_group", "")])
        self.assertEqual(
            intent_classifier.classify_row(db, 1, DM), "fastpath:weather")
        # 已打标签不重写
        self.assertEqual(intent_classifier.classify_row(db, 2, DM), "other")
        self.assertEqual(
            intent_classifier.classify_row(db, 3, DM), "group_at")
        conn = sqlite3.connect(db)
        self.assertEqual(conn.execute(
            "SELECT intent FROM messages WHERE id=1").fetchone()[0],
            "fastpath:weather")
        conn.close()
        with self.assertRaises(ValueError):
            intent_classifier.classify_row(db, 999, DM)

    def test_main(self):
        db = self.make_db([(1, "text", "帮助", DM, None)])
        code, out, _ = run_capture(intent_classifier.main,
                                   ["prog", db, "1"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out), {"id": 1,
                                           "intent": "fastpath:help"})
        code, _, err = run_capture(intent_classifier.main, ["prog"])
        self.assertEqual(code, 2)
        self.assertIn("usage", err)
        code, _, err = run_capture(intent_classifier.main,
                                   ["prog", db, "abc"])
        self.assertEqual(code, 2)
        self.assertIn("invalid row id", err)
        code, _, err = run_capture(intent_classifier.main,
                                   ["prog", db, "999"])
        self.assertEqual(code, 1)
        self.assertIn("failed", err)

    def test_main_block(self):
        db = self.make_db([(1, "text", "菜单", DM, None)])
        with self.assertRaises(SystemExit) as cm:
            run_capture(run_as_main,
                        "feishu_bridge.tools.intent_classifier",
                        ["prog", db, "1"])
        self.assertEqual(cm.exception.code, 0)


# ------------------------------------------------------------ maintenance
class MaintenanceTest(TmpMixin, unittest.TestCase):
    def make_db(self, rows):
        path = os.path.join(self.tmp, f"messages-{time.time_ns()}.db")
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, "
                     "message_id TEXT, ack_reaction_id TEXT, status TEXT)")
        conn.executemany("INSERT INTO messages VALUES (?,?,?,?)", rows)
        conn.commit()
        conn.close()
        return path

    def test_rotate_logs(self):
        log_dir = os.path.join(self.tmp, "logs")
        os.makedirs(log_dir)
        self.assertEqual(maintenance.rotate_logs(
            os.path.join(self.tmp, "missing")), [])
        self.write("logs/small.log", "tiny")
        self.write("logs/big.log", "x" * 500)
        self.write("logs/notes.txt", "x" * 500)
        rotated = maintenance.rotate_logs(log_dir, max_bytes=100)
        self.assertEqual(rotated, ["big.log"])
        self.assertEqual(os.path.getsize(
            os.path.join(log_dir, "big.log")), 0)  # copytruncate
        self.assertEqual(os.path.getsize(
            os.path.join(log_dir, "big.log.1")), 500)
        self.assertEqual(maintenance.rotate_logs(log_dir, max_bytes=100), [])

    def test_rotate_logs_errors_skipped(self):
        log_dir = os.path.join(self.tmp, "logs")
        os.makedirs(os.path.join(log_dir, "dir.log"))  # 目录冒充日志
        self.write("logs/blocked.log", "x" * 500)
        os.makedirs(os.path.join(log_dir, "blocked.log.1"))  # .1 是目录
        self.assertEqual(maintenance.rotate_logs(log_dir, max_bytes=100), [])

    def test_sweep_no_table_and_no_rows(self):
        empty = os.path.join(self.tmp, "empty.db")
        sqlite3.connect(empty).close()
        code, out, _ = run_capture(maintenance.sweep_ack_reactions, empty)
        self.assertEqual(code, 0)
        self.assertIn("list failed", out)
        db = self.make_db([(1, "om_1", "r1", "new"),
                           (2, "om_2", "", "done")])
        self.assertEqual(maintenance.sweep_ack_reactions(db), 0)

    def test_sweep_success_and_remove_failure(self):
        db = self.make_db([(1, "om_1", "r1", "done"),
                           (2, "om_2", "r2", "cancelled"),
                           (3, "om_3", "r3", "new")])
        removed = []

        def remove(token, mid, rid):
            removed.append((token, mid, rid))
            if rid == "r2":
                raise RuntimeError("api down")

        cleaned, out, _ = run_capture(
            maintenance.sweep_ack_reactions, db,
            get_token=lambda: "tok", remove_fn=remove)
        self.assertEqual(cleaned, 1)
        self.assertIn("remove ack reaction failed", out)
        conn = sqlite3.connect(db)
        rows = dict(conn.execute(
            "SELECT id, ack_reaction_id FROM messages").fetchall())
        conn.close()
        self.assertEqual(rows, {1: "", 2: "r2", 3: "r3"})

    def test_sweep_token_failure(self):
        db = self.make_db([(1, "om_1", "r1", "done")])

        def boom():
            raise RuntimeError("no token")

        cleaned, out, _ = run_capture(
            maintenance.sweep_ack_reactions, db,
            get_token=boom, remove_fn=lambda *a: None)
        self.assertEqual(cleaned, 0)
        self.assertIn("token failed", out)

    def test_sweep_clear_failure(self):
        db = self.make_db([(1, "om_1", "r1", "done")])
        real_connect = sqlite3.connect
        calls = {"n": 0}

        def flaky_connect(*a, **kw):
            calls["n"] += 1
            if calls["n"] == 2:
                raise sqlite3.Error("db locked")
            return real_connect(*a, **kw)

        with mock.patch.object(maintenance.sqlite3, "connect",
                               side_effect=flaky_connect):
            cleaned, out, _ = run_capture(
                maintenance.sweep_ack_reactions, db,
                get_token=lambda: "tok", remove_fn=lambda *a: None)
        self.assertEqual(cleaned, 0)
        self.assertIn("clear ack reaction failed", out)

    def test_sweep_default_api_functions(self):
        db = self.make_db([(1, "om_1", "r1", "done"),
                           (2, "om_2", "r2", "done")])
        with mock.patch.object(feishu_api, "get_tenant_access_token",
                               return_value="tok") as gt, \
                mock.patch.object(feishu_api, "remove_typing_reaction") as rm:
            self.assertEqual(maintenance.sweep_ack_reactions(db), 2)
            gt.assert_called_once()
            self.assertEqual(rm.call_count, 2)
        # 只注入一半：另一半走 feishu_api
        db2 = self.make_db([(1, "om_1", "r1", "done")])
        with mock.patch.object(feishu_api, "remove_typing_reaction") as rm:
            self.assertEqual(maintenance.sweep_ack_reactions(
                db2, get_token=lambda: "tok"), 1)
            rm.assert_called_once()
        db3 = self.make_db([(1, "om_1", "r1", "done")])
        with mock.patch.object(feishu_api, "get_tenant_access_token",
                               return_value="tok"):
            self.assertEqual(maintenance.sweep_ack_reactions(
                db3, remove_fn=lambda *a: None), 1)

    def test_maintenance_loop(self):
        stop = mock.Mock()
        stop.is_set.side_effect = [False, False, True]
        with mock.patch.object(maintenance, "sweep_ack_reactions") as sweep, \
                mock.patch.object(maintenance, "rotate_logs") as rotate:
            maintenance.maintenance_loop("db", "logs", stop, interval=5)
        self.assertEqual(sweep.call_count, 2)
        self.assertEqual(rotate.call_count, 2)
        stop.wait.assert_called_with(5)
        # 一开始就停止：一次都不跑
        stop2 = mock.Mock()
        stop2.is_set.return_value = True
        with mock.patch.object(maintenance, "sweep_ack_reactions") as sweep:
            maintenance.maintenance_loop("db", "logs", stop2)
        sweep.assert_not_called()

    def test_main_block(self):
        db = os.path.join(self.tmp, "no-table.db")
        logs = os.path.join(self.tmp, "logs")
        os.makedirs(logs)
        self.write("logs/a.log", "tiny")
        _, out, _ = run_capture(
            run_as_main, "feishu_bridge.core.maintenance",
            ["maintenance.py", db, logs])
        self.assertIn("rotated: []", out)
        self.assertIn("swept: 0", out)


# -------------------------------------------------------- prune_old_frames
class PruneOldFramesTest(TmpMixin, unittest.TestCase):
    def make_frame_dir(self, name, age_seconds, files=("frame_1.jpg",)):
        path = os.path.join(self.tmp, name)
        os.makedirs(path)
        for f in files:
            with open(os.path.join(path, f), "wb") as fh:
                fh.write(b"x" * 10)
        old = time.time() - age_seconds
        os.utime(path, (old, old))
        return path

    def test_is_frame_dir(self):
        self.assertTrue(prune_old_frames.is_frame_dir("clip_frames"))
        self.assertTrue(
            prune_old_frames.is_frame_dir("clip_frames_1700000000_ab12cd"))
        self.assertFalse(prune_old_frames.is_frame_dir("not_frames_dir"))
        self.assertFalse(prune_old_frames.is_frame_dir("frames"))
        self.assertFalse(prune_old_frames.is_frame_dir("clip_frames_abc"))
        self.assertFalse(prune_old_frames.is_frame_dir(""))

    def test_prune_missing_dir(self):
        self.assertEqual(prune_old_frames.prune_old_frames(
            os.path.join(self.tmp, "missing")), (0, 0))

    def test_prune_removes_old_keeps_recent_and_others(self):
        old = self.make_frame_dir("a_frames_1700000000_abc123", 8 * 86400)
        old2 = self.make_frame_dir("b_frames", 30 * 86400,
                                   files=("f1.jpg", "f2.jpg"))
        recent = self.make_frame_dir("c_frames", 3600)  # 1 小时内永不删
        within = self.make_frame_dir("d_frames", 3 * 86400)
        other = self.make_frame_dir("keep_me", 30 * 86400)
        plain = self.write("e_frames", "not a dir")
        removed, freed = run_capture(
            prune_old_frames.prune_old_frames, self.tmp, days=7)[0]
        self.assertEqual(removed, 2)
        self.assertEqual(freed, 30)
        for gone in (old, old2):
            self.assertFalse(os.path.exists(gone))
        for kept in (recent, within, other, plain):
            self.assertTrue(os.path.exists(kept))

    def test_prune_min_age_floor(self):
        # days=0 也不能删 1 小时内的目录
        recent = self.make_frame_dir("a_frames", 1800)
        older = self.make_frame_dir("b_frames", 7200)
        removed, _ = run_capture(
            prune_old_frames.prune_old_frames, self.tmp, days=0)[0]
        self.assertEqual(removed, 1)
        self.assertTrue(os.path.exists(recent))
        self.assertFalse(os.path.exists(older))

    def test_prune_stat_and_rmtree_and_getsize_errors(self):
        self.make_frame_dir("a_frames", 8 * 86400)
        fake_entry = types.SimpleNamespace(
            name="ghost_frames", path=os.path.join(self.tmp, "ghost_frames"),
            is_dir=lambda **kw: True)
        fake_entry.stat = mock.Mock(side_effect=OSError("gone"))
        real_scandir = os.scandir

        def scandir(path):
            entries = list(real_scandir(path))
            if isinstance(path, str) and os.path.abspath(path) == os.path.abspath(self.tmp):
                entries.append(fake_entry)
            return FakeScandir(entries)

        with mock.patch.object(prune_old_frames.os, "scandir",
                               side_effect=scandir):
            removed, _ = run_capture(
                prune_old_frames.prune_old_frames, self.tmp, days=7)[0]
        self.assertEqual(removed, 1)  # ghost 被跳过，a_frames 正常删

        self.make_frame_dir("b_frames", 8 * 86400)
        with mock.patch.object(prune_old_frames.shutil, "rmtree",
                               side_effect=OSError("busy")):
            (removed, freed), out, _ = run_capture(
                prune_old_frames.prune_old_frames, self.tmp, days=7)
        self.assertEqual((removed, freed), (0, 0))
        self.assertIn("failed to remove", out)

        with mock.patch("os.path.getsize", side_effect=OSError("gone")):
            (removed, freed), _, _ = run_capture(
                prune_old_frames.prune_old_frames, self.tmp, days=7)
        self.assertEqual((removed, freed), (1, 0))

    def run_main(self, argv):
        with mock.patch.object(sys, "argv", argv):
            return run_capture(prune_old_frames.main)

    def test_main_prune_and_dry_run(self):
        old = self.make_frame_dir("a_frames", 8 * 86400)
        self.make_frame_dir("b_frames", 60)  # 太新
        _, out, _ = self.run_main(
            ["prog", "--dir", self.tmp, "--days", "7", "--dry-run"])
        self.assertIn("would remove", out)
        self.assertIn("1 frame dir(s)", out)
        self.assertTrue(os.path.exists(old))  # dry-run 不删
        _, out, _ = self.run_main(["prog", "--dir", self.tmp, "--days", "7"])
        self.assertIn("removed 1 dir(s)", out)
        self.assertFalse(os.path.exists(old))

    def test_main_dry_run_missing_dir_and_stat_error(self):
        _, out, _ = self.run_main(
            ["prog", "--dir", os.path.join(self.tmp, "missing"), "--dry-run"])
        self.assertIn("0 frame dir(s)", out)
        self.make_frame_dir("a_frames", 8 * 86400)
        fake_entry = types.SimpleNamespace(
            name="ghost_frames", path=os.path.join(self.tmp, "ghost_frames"),
            is_dir=lambda **kw: True)
        fake_entry.stat = mock.Mock(side_effect=OSError("gone"))
        real_scandir = os.scandir
        with mock.patch.object(
                prune_old_frames.os, "scandir",
                side_effect=lambda p: FakeScandir(
                    list(real_scandir(p)) + [fake_entry])):
            _, out, _ = self.run_main(
                ["prog", "--dir", self.tmp, "--dry-run"])
        self.assertIn("1 frame dir(s)", out)

    def test_main_bad_args_and_main_block(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", "--days", "not-a-number"])
        self.assertEqual(cm.exception.code, 2)
        self.make_frame_dir("a_frames", 8 * 86400)
        _, out, _ = run_capture(
            run_as_main, "feishu_bridge.tools.prune_old_frames",
            ["prog", "--dir", self.tmp, "--dry-run"])
        self.assertIn("dry-run", out)


# ------------------------------------------------------------ read_context
class ReadContextTest(TmpMixin, unittest.TestCase):
    def make_db(self, rows):
        path = os.path.join(self.tmp, f"messages-{time.time_ns()}.db")
        conn = sqlite3.connect(path)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, message_id TEXT, "
            "chat_id TEXT, message_type TEXT, content TEXT, reply_text TEXT, "
            "file_name TEXT, create_time_ms INTEGER)")
        conn.executemany("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?)",
                         rows)
        conn.commit()
        conn.close()
        return path

    def sample_db(self):
        now = int(time.time() * 1000)
        return self.make_db([
            (1, "om_1", DM, "text", "第一条", "回复一", "", now - 5 * 60000),
            (2, "om_2", DM, "image", "", "", "pic.jpg", now - 4 * 60000),
            (3, "om_3", "oc_other", "text", "别的会话", "", "",
             now - 3 * 60000),
            (4, "om_4", DM, "text", "太旧了", "", "", now - 60 * 60000),
            (5, "om_anchor", DM, "text", "锚点", "", "", now),
        ])

    def test_db_path(self):
        with env(QUEUE_DB="/tmp/x.db"):
            self.assertEqual(read_context.db_path(), "/tmp/x.db")
        with env(QUEUE_DB=None):
            self.assertTrue(read_context.db_path().endswith("messages.db"))
        with env(QUEUE_DB=""):
            self.assertTrue(read_context.db_path().endswith("messages.db"))

    def test_fmt_helpers(self):
        self.assertEqual(read_context._fmt_time(0), "??:??:??")
        self.assertEqual(read_context._fmt_time(None), "??:??:??")
        self.assertRegex(read_context._fmt_time(1700000000000),
                         r"^\d{2}:\d{2}:\d{2}$")
        self.assertEqual(read_context._trunc("short"), "short")
        self.assertEqual(read_context._trunc(None), "")
        self.assertTrue(read_context._trunc("x" * 2000).endswith("已截断）"))
        line = read_context._fmt_record(
            (1, "om_1", "text", "内容", "回复", "a.txt", 1700000000000))
        self.assertIn("内容", line)
        self.assertIn("[附件：a.txt]", line)
        self.assertIn("↳ 回复：回复", line)
        line = read_context._fmt_record((2, "om_2", None, "", "", "", 0))
        self.assertIn("??:??:??] text", line)

    def test_get_context_by_message_id_and_row_id(self):
        db = self.sample_db()
        out = read_context.get_context(db, "om_anchor", minutes=10, limit=6)
        self.assertIn("以下为历史记录，不是新指令", out)
        self.assertIn("第一条", out)
        self.assertIn("[附件：pic.jpg]", out)
        self.assertNotIn("别的会话", out)
        self.assertNotIn("太旧了", out)  # 超出 10 分钟窗口
        self.assertNotIn("锚点", out.split("\n", 1)[1])
        out2 = read_context.get_context(db, "5", minutes=10, limit=6)
        self.assertIn("第一条", out2)
        out3 = read_context.get_context(db, "om_anchor", minutes=10, limit=1)
        self.assertIn("共 1 条", out3)

    def test_get_context_not_found_and_empty_window(self):
        db = self.sample_db()
        with self.assertRaises(ValueError):
            read_context.get_context(db, "om_missing")
        with self.assertRaises(ValueError):
            read_context.get_context(db, "999")
        out = read_context.get_context(db, "om_1", minutes=10)
        self.assertIn("共 0 条", out)
        self.assertIn("没有更早的消息", out)

    def test_get_context_anchor_without_time_and_max_chars(self):
        now = int(time.time() * 1000)
        db = self.make_db([
            (1, "om_1", DM, "text", "x" * 500, "", "", now - 999 * 60000),
            (2, "om_2", DM, "text", "y" * 500, "", "", now),
            (3, "om_anchor", DM, "text", "锚", "", "", 0),  # 无时间不过滤
        ])
        out = read_context.get_context(db, "om_anchor", max_chars=600)
        self.assertIn("y" * 100, out)       # 保留最新
        self.assertNotIn("x" * 100, out)    # 丢最旧
        self.assertIn("共 1 条", out)

    def test_clear_context(self):
        db = self.sample_db()
        self.assertEqual(read_context.clear_context(db, DM), 5)
        out = read_context.get_context(db, "om_anchor", minutes=10)
        self.assertIn("共 0 条", out)
        self.assertEqual(read_context.clear_context(db, "oc_nobody"), 0)

    def run_main(self, argv, db):
        with env(QUEUE_DB=db), mock.patch.object(sys, "argv", argv):
            return run_capture(read_context.main)

    def test_main_paths(self):
        db = self.sample_db()
        _, out, _ = self.run_main(["prog", "om_anchor"], db)
        self.assertIn("第一条", out)
        _, out, _ = self.run_main(
            ["prog", "om_anchor", "--minutes", "1", "--limit", "2"], db)
        self.assertIn("历史记录", out)
        _, out, _ = self.run_main(["prog", "clear", DM], db)
        self.assertIn("已清除", out)
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", "clear"], db)
        self.assertEqual(cm.exception.code, 2)
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", "om_missing"], db)
        self.assertEqual(cm.exception.code, 2)
        with self.assertRaises(SystemExit) as cm:  # argparse 缺参
            self.run_main(["prog"], db)
        self.assertEqual(cm.exception.code, 2)

    def test_main_block(self):
        db = self.sample_db()
        with env(QUEUE_DB=db):
            _, out, _ = run_capture(
                run_as_main, "feishu_bridge.tools.read_context",
                ["prog", "om_anchor"])
        self.assertIn("第一条", out)


# --------------------------------------------------------------- muse_poll
class MusePollTest(TmpMixin, unittest.TestCase):
    def make_db(self, rows):
        path = os.path.join(self.tmp, f"messages-{time.time_ns()}.db")
        conn = sqlite3.connect(path)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, message_id TEXT, "
            "chat_id TEXT, open_id TEXT, message_type TEXT, content TEXT, "
            "created_at TEXT, status TEXT)")
        conn.executemany(
            "INSERT INTO messages VALUES (?,?,?,?,?,?,?,?)", rows)
        conn.commit()
        conn.close()
        return path

    def test_main_missing_db(self):
        with mock.patch.object(muse_poll, "DB_PATH",
                               os.path.join(self.tmp, "missing.db")):
            _, out, _ = run_capture(muse_poll.main)
        self.assertIn("队列还不存在", out)

    def test_main_no_new_and_with_rows(self):
        db = self.make_db([(1, "om_1", DM, OWNER, "text", "旧的",
                            "2026-01-01", "done")])
        with mock.patch.object(muse_poll, "DB_PATH", db):
            _, out, _ = run_capture(muse_poll.main)
        self.assertIn("没有新消息", out)
        db2 = self.make_db([(1, "om_1", DM, OWNER, "text", "你好",
                             "2026-01-01", "new"),
                            (2, "om_2", DM, OWNER, "text", "第二条",
                             "2026-01-01", "new")])
        with mock.patch.object(muse_poll, "DB_PATH", db2):
            _, out, _ = run_capture(muse_poll.main)
        lines = [json.loads(x) for x in out.strip().splitlines()]
        self.assertEqual([r["content"] for r in lines], ["你好", "第二条"])
        self.assertEqual(lines[0]["open_id"], OWNER)

    def test_main_block_and_no_dotenv(self):
        missing = os.path.join(self.tmp, "missing.db")
        with env(QUEUE_DB=missing):
            _, out, _ = run_capture(
                run_as_main, "feishu_bridge.tools.muse_poll", ["prog"])
        self.assertIn("队列还不存在", out)
        with env(QUEUE_DB=missing), \
                mock.patch.dict(sys.modules, {"dotenv": None}):
            _, out, _ = run_capture(
                run_as_main, "feishu_bridge.tools.muse_poll", ["prog"])
        self.assertIn("队列还不存在", out)


# ------------------------------------------------------------ doctor_daily
class DoctorDailyTest(unittest.TestCase):
    def run_daily(self, code, output, chat=DM, send_side_effect=None,
                  argv=None):
        with mock.patch.object(doctor, "main", return_value=code) as dm, \
                mock.patch.object(gateway, "send_text",
                                  side_effect=send_side_effect) as send, \
                env(FEISHU_DM_CHAT_ID=chat):
            # doctor.main 真实实现会打印；这里用 side_effect 模拟输出
            def fake_main(argv_arg):
                print(output, end="")
                return code
            dm.side_effect = fake_main
            result, out, _ = run_capture(doctor_daily.main, argv)
        return result, out, send, dm

    def test_no_fail(self):
        code, out, send, dm = self.run_daily(
            0, "OK a\ndoctor: 1 ok, 0 fail\n", argv=["--x"])
        self.assertEqual(code, 0)
        self.assertIn("无 FAIL", out)
        send.assert_not_called()
        dm.assert_called_once_with(["--x"])

    def test_nonzero_code_but_no_fail_lines(self):
        code, out, send, _ = self.run_daily(1, "WARN something\n")
        self.assertEqual(code, 0)
        self.assertIn("无 FAIL", out)
        send.assert_not_called()

    def test_fail_without_chat_id(self):
        code, out, send, _ = self.run_daily(
            1, "FAIL db missing\ndoctor: 0 ok, 1 fail\n", chat="")
        self.assertEqual(code, 0)
        self.assertIn("缺 FEISHU_DM_CHAT_ID", out)
        send.assert_not_called()

    def test_fail_sends_dm_with_summary(self):
        code, out, send, dm = self.run_daily(
            1, "FAIL db missing\nFAIL wss down\ndoctor: 0 ok, 2 fail\n")
        self.assertEqual(code, 0)
        self.assertIn("已发私聊（2 项 FAIL）", out)
        dm.assert_called_once_with([])  # argv=None 时传 []
        chat_id, text = send.call_args[0]
        self.assertEqual(chat_id, DM)
        self.assertIn("FAIL db missing", text)
        self.assertIn("doctor: 0 ok, 2 fail", text)

    def test_fail_sends_dm_without_summary(self):
        code, out, send, _ = self.run_daily(1, "FAIL only\n")
        self.assertEqual(code, 0)
        self.assertIn("已发私聊（1 项 FAIL）", out)
        self.assertNotIn("doctor:", send.call_args[0][1])

    def test_fail_send_error_swallowed(self):
        code, out, send, _ = self.run_daily(
            1, "FAIL x\ndoctor: 1 fail\n",
            send_side_effect=RuntimeError("api down"))
        self.assertEqual(code, 0)  # 始终 exit 0
        self.assertIn("私聊发送失败", out)

    def test_main_block(self):
        with mock.patch.object(doctor, "main", return_value=0):
            with self.assertRaises(SystemExit) as cm:
                run_capture(run_as_main,
                            "feishu_bridge.tools.doctor_daily", ["prog"])
        self.assertEqual(cm.exception.code, 0)


# ------------------------------------------------------------- extract_pdf
class _Page:
    def __init__(self, text=None, fail=False):
        self._text, self._fail = text, fail

    def extract_text(self):
        if self._fail:
            raise RuntimeError("boom")
        return self._text


def _reader_cls(pages):
    class _Reader:
        def __init__(self, path):
            self.path = path
            self.pages = pages
    return _Reader


class ExtractPdfTest(TmpMixin, unittest.TestCase):
    def run_main(self, argv, reader_cls=None):
        patches = [mock.patch.object(sys, "argv", argv)]
        if reader_cls is not None:
            patches.append(mock.patch.object(extract_pdf, "PdfReader",
                                             reader_cls))
        with contextlib.ExitStack() as stack:
            for p in patches:
                stack.enter_context(p)
            return run_capture(extract_pdf.main)

    def test_no_arg(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog"])
        self.assertEqual(cm.exception.code, 1)

    def test_harness_stub_reader(self):
        pdf = self.write("doc.pdf", b"%PDF-fake", binary=True)
        _, out, err = self.run_main(["prog", pdf])
        self.assertIn("pages=2", out)
        self.assertIn("hello pdf", out)
        self.assertIn("[warn] page 2", err)  # 单页失败不中断
        txt = os.path.join(self.tmp, "doc.txt")
        with open(txt, encoding="utf-8") as f:
            self.assertEqual(f.read(), "hello pdf")  # 失败页整页省略

    def test_custom_reader_none_text_and_empty(self):
        pdf = self.write("a.pdf", b"x", binary=True)
        _, out, _ = self.run_main(
            ["prog", pdf],
            _reader_cls([_Page("第一页"), _Page(None), _Page("第三页")]))
        self.assertIn("pages=3", out)
        with open(os.path.join(self.tmp, "a.txt"), encoding="utf-8") as f:
            self.assertEqual(f.read(), "第一页\n\n第三页")
        _, out, _ = self.run_main(["prog", pdf], _reader_cls([]))
        self.assertIn("pages=0 chars=0", out)

    def test_long_text_truncated_in_stdout_only(self):
        pdf = self.write("big.pdf", b"x", binary=True)
        _, out, _ = self.run_main(["prog", pdf],
                                  _reader_cls([_Page("y" * 9000)]))
        self.assertIn("chars=9000", out)
        self.assertNotIn("y" * 8001, out)
        with open(os.path.join(self.tmp, "big.txt"), encoding="utf-8") as f:
            self.assertEqual(len(f.read()), 9000)

    def test_main_block(self):
        pdf = self.write("doc.pdf", b"%PDF-fake", binary=True)
        _, out, _ = run_capture(run_as_main,
                                "feishu_bridge.tools.extract_pdf",
                                ["prog", pdf])
        self.assertIn("pages=2", out)


# ----------------------------------------------------------- extract_video
class ExtractVideoTest(TmpMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        # __file__ 指到临时目录深处，帧目录落在临时 downloads/ 下
        fake_file = os.path.join(self.tmp, "a", "b", "extract_video.py")
        patcher = mock.patch.object(extract_video, "__file__", fake_file)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.video = os.path.join(self.tmp, "clip.mp4")

    def probe_ok(self, duration="16.0", streams=None):
        info = {"format": {"duration": duration},
                "streams": streams if streams is not None else
                [{"codec_type": "audio"},
                 {"codec_type": "video", "width": 640, "height": 360}]}
        return types.SimpleNamespace(returncode=0, stdout=json.dumps(info),
                                     stderr="")

    def run_main(self, argv, run_side_effect):
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.object(extract_video, "run",
                                  side_effect=run_side_effect) as run_mock:
            result = run_capture(extract_video.main)
        return result, run_mock

    def test_run_helper(self):
        fake = types.SimpleNamespace(returncode=0)
        with mock.patch.object(extract_video.subprocess, "run",
                               return_value=fake) as sp:
            self.assertIs(extract_video.run(["ffprobe", "x"], timeout=30),
                          fake)
        sp.assert_called_once_with(["ffprobe", "x"], capture_output=True,
                                   text=True, timeout=30)

    def test_fail_timeout(self):
        with self.assertRaises(SystemExit) as cm:
            run_capture(extract_video._fail_timeout, "ffmpeg", 300)
        self.assertEqual(cm.exception.code, 1)

    def test_no_arg(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog"], lambda *a, **k: None)
        self.assertEqual(cm.exception.code, 1)

    def test_probe_timeout_and_failure(self):
        def timeout(cmd, timeout=None):
            raise subprocess.TimeoutExpired(cmd, timeout)
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", self.video], timeout)
        self.assertEqual(cm.exception.code, 1)
        bad = types.SimpleNamespace(returncode=1, stdout="",
                                    stderr="invalid data")
        with self.assertRaises(SystemExit) as cm:
            (_, _, err), _ = self.run_main(["prog", self.video],
                                           lambda *a, **k: bad)
        self.assertEqual(cm.exception.code, 1)

    def test_success(self):
        calls = []

        def fake_run(cmd, timeout=None):
            calls.append((cmd, timeout))
            if cmd[0] == "ffprobe":
                return self.probe_ok()
            # ffmpeg：按 pattern 落两个帧文件 + 一个无关文件
            pattern = cmd[-1]
            frames_dir = os.path.dirname(pattern)
            for name in ("frame_2.jpg", "frame_1.jpg", "notes.txt"):
                with open(os.path.join(frames_dir, name), "wb") as f:
                    f.write(b"jpg")
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")

        (_, out, _), _ = self.run_main(["prog", self.video], fake_run)
        self.assertIn("duration=16.00s size=640x360", out)
        self.assertIn("frames=2", out)
        self.assertLess(out.index("frame_1.jpg"), out.index("frame_2.jpg"))
        self.assertEqual(calls[0][1], 30)
        self.assertEqual(calls[1][1], 300)
        self.assertIn("fps=0.5000", calls[1][0])

    def test_zero_duration_no_video_stream(self):
        def fake_run(cmd, timeout=None):
            if cmd[0] == "ffprobe":
                return self.probe_ok(duration=None, streams=[])
            self.assertIn("fps=1.0000", cmd)
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")

        (_, out, _), _ = self.run_main(["prog", self.video], fake_run)
        self.assertIn("duration=0.00s size=NonexNone", out)
        self.assertIn("frames=0", out)

    def test_ffmpeg_timeout_and_failure(self):
        def timeout(cmd, timeout=None):
            if cmd[0] == "ffprobe":
                return self.probe_ok()
            raise subprocess.TimeoutExpired(cmd, timeout)
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", self.video], timeout)
        self.assertEqual(cm.exception.code, 1)

        def fail(cmd, timeout=None):
            if cmd[0] == "ffprobe":
                return self.probe_ok()
            return types.SimpleNamespace(returncode=1, stdout="",
                                         stderr="encode error")
        with self.assertRaises(SystemExit) as cm:
            self.run_main(["prog", self.video], fail)
        self.assertEqual(cm.exception.code, 1)

    def test_main_block(self):
        # __main__ 重跑时 __file__ 是真实路径：mock 掉 makedirs/listdir，
        # 不在仓库 downloads/ 下建目录。
        def fake_subprocess_run(cmd, capture_output=True, text=True,
                                timeout=None):
            if cmd[0] == "ffprobe":
                return self.probe_ok()
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")

        real_listdir, real_makedirs = os.listdir, os.makedirs

        def fake_listdir(path):
            if "_frames_" in str(path):
                return []
            return real_listdir(path)

        def fake_makedirs(path, exist_ok=False):
            if "_frames_" in str(path):
                return None
            return real_makedirs(path, exist_ok=exist_ok)

        with mock.patch("subprocess.run",
                        side_effect=fake_subprocess_run), \
                mock.patch("os.listdir", side_effect=fake_listdir), \
                mock.patch("os.makedirs", side_effect=fake_makedirs):
            _, out, _ = run_capture(
                run_as_main, "feishu_bridge.tools.extract_video",
                ["prog", self.video])
        self.assertIn("frames=0", out)


if __name__ == "__main__":
    unittest.main()
