"""离线单元测试：tools 下办公类模块（bitable/chat/create_doc/doc_comments/
drive/task/wiki/forward/read_history/group_assistant）。

不调用真实网络：各模块命名空间里的 _feishu_api_request / api_request /
get_tenant_access_token / requests 全部换成可编程假实现；fail_error /
format_error 保留真实实现（它们只打印 + sys.exit）。
group_assistant.DB_PATH 每个 DB 测试都 patch 到临时文件，绝不碰真实库。
"""
import harness  # noqa: F401  必须先于生产模块 import

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import ExitStack, contextmanager, redirect_stderr, redirect_stdout
from types import SimpleNamespace as NS
from unittest import mock

from feishu_bridge.core.feishu_api import FeishuError
from feishu_bridge.tools import (bitable, chat, create_doc, doc_comments,
                                 drive, forward, group_assistant,
                                 read_history, task, wiki)

OWNER, DM, BOT = harness.OWNER, harness.DM, harness.BOT
METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE"}


# ---------------------------------------------------------------------------
# 通用假实现 / 捕获工具
# ---------------------------------------------------------------------------
class Fake:
    """可编程假 api：queue 逐个弹出，或 handler(args, kwargs) 决定返回值。
    返回/弹出 Exception 实例则抛出。calls 记录每次调用。"""

    def __init__(self, handler=None, queue=None):
        self.handler, self.queue, self.calls = handler, queue, []

    def __call__(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self.queue is not None:
            value = self.queue.pop(0)
        elif self.handler is not None:
            value = self.handler(args, kwargs)
        else:
            value = {}
        if isinstance(value, BaseException):
            raise value
        return value


def _method_path(args):
    method = next((a for a in args[:2] if a in METHODS), "")
    path = next((a for a in args if isinstance(a, str) and a.startswith("/")), "")
    return method, path


def route(routes, default=None):
    """routes: [(子串, 值)]，子串匹配 "METHOD /path"；值可为 dict /
    Exception / callable(args, kwargs)。先匹配先胜，具体的放前面。"""
    def handler(args, kwargs):
        method, path = _method_path(args)
        target = f"{method} {path}"
        for key, value in routes:
            if key in target:
                return value(args, kwargs) if callable(value) else value
        if default is not None:
            return default(args, kwargs) if callable(default) else default
        raise AssertionError(f"unexpected api call: {target}")
    return handler


@contextmanager
def patched(mod, **attrs):
    with ExitStack() as stack:
        for name, value in attrs.items():
            stack.enter_context(mock.patch.object(mod, name, value))
        yield


def run(fn, *args, **kwargs):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        result = fn(*args, **kwargs)
    return result, out.getvalue(), err.getvalue()


def run_exit(fn, *args, **kwargs):
    out, err = io.StringIO(), io.StringIO()
    try:
        with redirect_stdout(out), redirect_stderr(err):
            fn(*args, **kwargs)
    except SystemExit as e:
        return e.code, out.getvalue(), err.getvalue()
    raise AssertionError("expected SystemExit")


def _main(mod, argv, api=None, api_attr="_feishu_api_request", tk="tok",
          stdin=None, extra=None):
    attrs = dict(extra or {})
    if hasattr(mod, "get_tenant_access_token"):
        if isinstance(tk, BaseException):
            def _raise():
                raise tk
            attrs["get_tenant_access_token"] = _raise
        else:
            attrs["get_tenant_access_token"] = lambda: tk
    if api is not None:
        attrs[api_attr] = api
    with ExitStack() as stack:
        stack.enter_context(patched(mod, **attrs))
        stack.enter_context(mock.patch.object(sys, "argv", ["prog"] + argv))
        if stdin is not None:
            stack.enter_context(mock.patch.object(sys, "stdin", io.StringIO(stdin)))
        out, err = io.StringIO(), io.StringIO()
        try:
            with redirect_stdout(out), redirect_stderr(err):
                mod.main()
        except SystemExit as e:
            return e.code, out.getvalue(), err.getvalue()
        return None, out.getvalue(), err.getvalue()


def main_out(mod, argv, **kw):
    code, out, err = _main(mod, argv, **kw)
    if code is not None:
        raise AssertionError(f"unexpected exit {code}: {err}")
    return out, err


def main_exit(mod, argv, **kw):
    code, out, err = _main(mod, argv, **kw)
    if code is None:
        raise AssertionError("expected SystemExit from main")
    return code, out, err


def fe(code=99991672, msg="no perm"):
    return FeishuError(msg=msg, code=code, log_id="log1")


# ---------------------------------------------------------------------------
# bitable
# ---------------------------------------------------------------------------
BIT_DATA = {
    "total": 1, "has_more": False, "page_token": "pt",
    "items": [{"table_id": "tbl1", "name": "表", "revision": 3,
               "field_id": "f1", "field_name": "名称", "type": 1,
               "ui_type": "Text", "is_primary": True,
               "record_id": "rec1", "fields": {"名称": "a"}}],
    "record": {"record_id": "rec1", "fields": {"名称": "a"},
               "created_time": 1, "last_modified_time": 2,
               "record_url": "https://x/rec1"},
    "app": {"app_token": "app1", "name": "应用", "default_table_id": "tbl1",
            "url": "https://x/app"},
    "table_id": "tbl_new",
    "node": {"obj_type": "bitable", "obj_token": "app1", "title": "标题"},
}


class TestBitable(unittest.TestCase):
    def setUp(self):
        bitable.register_app("app1", "应用", "https://x/app"); bitable.register_app("a")

    def fake(self, data=None):
        return Fake(handler=route([("", BIT_DATA if data is None else data)]))

    def test_api_request_wrapper_ok_and_error(self):
        fake = self.fake()
        with patched(bitable, _feishu_api_request=fake):
            self.assertEqual(
                bitable.api_request("GET", "/x", "t", "act", params={"a": 1}),
                BIT_DATA)
        _, kwargs = fake.calls[0]
        self.assertEqual(kwargs["retry_codes"], bitable.RETRY_CODES)
        self.assertEqual(kwargs["backoff_ms"], [350, 900, 1800])
        self.assertEqual(kwargs["max_retries"], 3)
        bad = Fake(queue=[fe()])
        with patched(bitable, _feishu_api_request=bad):
            code, _, err = run_exit(bitable.api_request, "GET", "/x", "t",
                                    "act", scope_hint="bitable:app")
        self.assertEqual(code, 1)
        self.assertIn("99991672", err)
        self.assertIn("bitable:app", err)

    def test_parse_fields_arg(self):
        self.assertEqual(bitable.parse_fields_arg('{"a": 1}'), {"a": 1})
        code, _, err = run_exit(bitable.parse_fields_arg, "{bad")
        self.assertEqual(code, 1)
        self.assertIn("invalid --fields JSON", err)
        code, _, err = run_exit(bitable.parse_fields_arg, "[1]")
        self.assertIn("must be a JSON object", err)

    def test_cmd_parse_base(self):
        _, out, _ = run(bitable.cmd_parse,
                        NS(link="https://x.feishu.cn/base/appABC?table=tbl9"), "t")
        self.assertIn("app_token=appABC", out)
        self.assertIn("table_id=tbl9", out)
        _, out, _ = run(bitable.cmd_parse,
                        NS(link="https://x.feishu.cn/base/appABC/"), "t")
        self.assertIn("没有 table 参数", out)

    def test_cmd_parse_wiki(self):
        with patched(bitable, _feishu_api_request=self.fake()):
            _, out, err = run(bitable.cmd_parse,
                              NS(link="https://x.feishu.cn/wiki/nodeABC"), "t")
        self.assertIn("node_token=nodeABC", out)
        self.assertIn("app_token=app1", out)
        self.assertIn("meta <app_token>", out)
        data = dict(BIT_DATA, node={"obj_type": "docx", "obj_token": "doc1",
                                    "title": "文"})
        with patched(bitable, _feishu_api_request=self.fake(data)):
            _, out, err = run(bitable.cmd_parse,
                              NS(link="https://x/wiki/nodeABC"), "t")
        self.assertIn("不是多维表格", err)

    def test_cmd_parse_bad_link(self):
        code, _, err = run_exit(bitable.cmd_parse, NS(link="https://x/docx/abc"), "t")
        self.assertEqual(code, 1)
        self.assertIn("cannot parse link", err)

    def test_cmds_read(self):
        fake = self.fake()
        with patched(bitable, _feishu_api_request=fake):
            _, out, _ = run(bitable.cmd_meta, NS(app_token="app1"), "t")
            self.assertIn("table_id=tbl1", out)
            _, out, _ = run(bitable.cmd_fields,
                            NS(app_token="app1", table_id="tbl1"), "t")
            self.assertIn("field_name=名称", out)
            _, out, _ = run(bitable.cmd_records,
                            NS(app_token="a", table_id="t1", limit=5,
                               page_token="pt0"), "t")
            self.assertIn("record_id=rec1", out)
            self.assertEqual(fake.calls[-1][1]["params"]["page_token"], "pt0")
            _, out, _ = run(bitable.cmd_records,
                            NS(app_token="a", table_id="t1", limit=5,
                               page_token=""), "t")
            self.assertNotIn("page_token", fake.calls[-1][1]["params"])
            _, out, _ = run(bitable.cmd_get_record,
                            NS(app_token="a", table_id="t1", record_id="r1"), "t")
            self.assertIn("record_url=https://x/rec1", out)
        no_url = dict(BIT_DATA, record={"record_id": "r2", "fields": {}})
        with patched(bitable, _feishu_api_request=self.fake(no_url)):
            _, out, _ = run(bitable.cmd_get_record,
                            NS(app_token="a", table_id="t1", record_id="r2"), "t")
            self.assertNotIn("record_url", out)
            _, out, _ = run(bitable.cmd_meta, NS(app_token="a"), "t")

    def test_cmds_write(self):
        fake = self.fake()
        with patched(bitable, _feishu_api_request=fake):
            _, out, _ = run(bitable.cmd_add_record,
                            NS(app_token="a", table_id="t1",
                               fields='{"名称": "x"}'), "t")
            self.assertIn("record_url", out)
            self.assertEqual(fake.calls[-1][1]["body"], {"fields": {"名称": "x"}})
            _, out, _ = run(bitable.cmd_update_record,
                            NS(app_token="a", table_id="t1", record_id="r1",
                               fields='{"数量": 2}'), "t")
            self.assertIn("record_id=rec1", out)
            _, out, _ = run(bitable.cmd_delete_record,
                            NS(app_token="a", table_id="t1", record_id="r1",
                               confirm=True), "t")
            self.assertIn("deleted record_id=r1", out)
            _, out, _ = run(bitable.cmd_batch_delete,
                            NS(app_token="a", table_id="t1", ids="r1, r2,,",
                               confirm=True), "t")
            self.assertIn("deleted 2 record(s): r1,r2", out)
            _, out, _ = run(bitable.cmd_create_app, NS(name="新应用"), "t")
            self.assertIn("default_table_id=tbl1", out)
            self.assertIn("url=https://x/app", out)
            _, out, _ = run(bitable.cmd_create_table,
                            NS(app_token="a", name="表2",
                               fields='[{"field_name": "名称", "type": 1}]'), "t")
            self.assertIn("table_id=tbl_new", out)
            _, out, _ = run(bitable.cmd_create_table,
                            NS(app_token="a", name="表3", fields=""), "t")
        no_url = dict(BIT_DATA, app={"app_token": "a", "name": "n",
                                     "default_table_id": "t"})
        with patched(bitable, _feishu_api_request=self.fake(no_url)):
            _, out, _ = run(bitable.cmd_create_app, NS(name="n"), "t")
            self.assertNotIn("url=", out)

    def test_cmds_write_errors(self):
        with patched(bitable, _feishu_api_request=self.fake()):
            for fn, args in [
                (bitable.cmd_delete_record,
                 NS(app_token="a", table_id="t", record_id="r", confirm=False)),
                (bitable.cmd_batch_delete,
                 NS(app_token="a", table_id="t", ids="r1", confirm=False)),
                (bitable.cmd_batch_delete,
                 NS(app_token="a", table_id="t", ids=" , ", confirm=True)),
                (bitable.cmd_batch_delete,
                 NS(app_token="a", table_id="t",
                    ids=",".join(f"r{i}" for i in range(501)), confirm=True)),
                (bitable.cmd_create_table,
                 NS(app_token="a", name="x", fields="{bad")),
                (bitable.cmd_create_table,
                 NS(app_token="a", name="x", fields='{"a": 1}')),
                (bitable.cmd_create_table,
                 NS(app_token="a", name="x", fields='[{"field_name": "a"}]')),
                (bitable.cmd_add_record,
                 NS(app_token="a", table_id="t", fields="nope")),
            ]:
                code, _, _ = run_exit(fn, args, "t")
                self.assertEqual(code, 1)

    def test_main_all_subcommands(self):
        argvs = [
            ["parse", "https://x/base/appABC?table=tbl1"],
            ["parse", "https://x/wiki/nodeABC"],
            ["meta", "app1"], ["fields", "app1", "tbl1"],
            ["records", "app1", "tbl1", "--limit", "5", "--page-token", "p"],
            ["get-record", "app1", "tbl1", "rec1"],
            ["add-record", "app1", "tbl1", "--fields", '{"a": 1}'],
            ["update-record", "app1", "tbl1", "rec1", "--fields", '{"a": 2}'],
            ["delete-record", "app1", "tbl1", "rec1", "--confirm"],
            ["batch-delete", "app1", "tbl1", "r1,r2", "--confirm"],
            ["create-app", "--name", "应用"],
            ["create-table", "app1", "--name", "表",
             "--fields", '[{"field_name": "名称", "type": 1}]'],
        ]
        for argv in argvs:
            out, _ = main_out(bitable, argv, api=self.fake())
            self.assertTrue(out, argv)

    def test_main_errors(self):
        code, _, err = main_exit(bitable, ["meta", "app1"], api=self.fake(),
                                 tk=fe(code=10003, msg="bad app"))
        self.assertEqual(code, 1)
        self.assertIn("get tenant_access_token", err)
        code, _, _ = main_exit(bitable, [], api=self.fake())
        self.assertEqual(code, 2)
        code, _, _ = main_exit(bitable, ["nope"], api=self.fake())
        self.assertEqual(code, 2)
        # api 层飞书错误经 wrapper 退出
        code, _, err = main_exit(bitable, ["meta", "app1"],
                                 api=Fake(queue=[fe()]))
        self.assertEqual(code, 1)
        self.assertIn("bitable:app:readonly", err)


# ---------------------------------------------------------------------------
# chat
# ---------------------------------------------------------------------------
def text_block(bid="b1", btype=2, text="你好", key="text"):
    return {"block_id": bid, "block_type": btype,
            key: {"elements": [{"text_run": {"content": text}}]}}


PAGE = {"block_id": "page1", "block_type": 1}


def chat_fake(atype="docx", blocks=None, extra_routes=()):
    blocks = [PAGE, text_block()] if blocks is None else blocks
    routes = list(extra_routes) + [
        ("GET /docx/v1/chats/oc1/announcement/blocks/b1",
         {"block": text_block()}),
        ("POST /docx/v1/chats/oc1/announcement/blocks/page1/children",
         {"children": [{"block_id": "new1"}]}),
        ("GET /docx/v1/chats/oc1/announcement/blocks",
         {"items": blocks, "has_more": False}),
        ("PATCH /docx/v1/chats/oc1/announcement/blocks/batch_update", {}),
        ("GET /docx/v1/chats/oc1/announcement",
         {"announcement_type": atype, "revision_id": 7, "owner_id": OWNER,
          "modifier_id": OWNER, "create_time": 1, "update_time": 2,
          "owner_id_type": "open_id", "modifier_id_type": "open_id"}),
        ("GET /im/v1/chats/oc1/announcement",
         {"content": "旧公告", "revision": 3, "create_time": 1,
          "update_time": 2}),
        ("PATCH /im/v1/chats/oc1/announcement", {}),
        ("POST /im/v1/messages", {"message_id": "om1"}),
        ("POST /im/v1/chats/oc1/members",
         {"invalid_id_list": ["ou_bad"]}),
        ("GET /im/v1/chats/oc1/members/is_in_chat", {"is_in_chat": True}),
        ("GET /im/v1/chats/oc1/members",
         {"member_total": 1, "items": [{"member_id": OWNER,
          "member_id_type": "open_id", "name": "主人"}]}),
        ("POST /im/v1/chats",
         {"chat_id": "oc_new", "name": "群", "chat_type": "group",
          "owner_id": OWNER, "owner_id_type": "open_id"}),
        ("GET /im/v1/chats/oc1",
         {"chat_id": "oc1", "name": "群", "chat_type": "group",
          "chat_mode": "group", "owner_id": OWNER,
          "owner_id_type": "open_id", "user_count": 2, "bot_count": 1,
          "description": "描述"}),
        ("DELETE /im/v1/chats/", {}),
    ]
    return Fake(handler=route(routes))


class TestChat(unittest.TestCase):
    def test_api_wrapper(self):
        with patched(chat, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(chat.api_request("GET", "/x", "t", "act"), {"a": 1})
        err90003 = fe(code=90003, msg="bot not in chat 90003")
        with patched(chat, _feishu_api_request=Fake(queue=[err90003])):
            self.assertEqual(
                chat.api_request("GET", "/x", "t", "act",
                                 allow_90003_false=True),
                {"_in_chat_false": True})
        with patched(chat, _feishu_api_request=Fake(queue=[err90003])):
            code, _, _ = run_exit(chat.api_request, "GET", "/x", "t", "act")
            self.assertEqual(code, 1)
        with patched(chat, _feishu_api_request=Fake(queue=[fe()])):
            code, _, err = run_exit(chat.api_request, "GET", "/x", "t", "act",
                                    allow_90003_false=True,
                                    scope_hint="im:chat")
            self.assertIn("im:chat", err)

    def test_block_text_and_fmt(self):
        self.assertEqual(chat.block_text(text_block()), "你好")
        self.assertEqual(chat.block_text(
            text_block(btype=3, text="标题", key="heading1")), "标题")
        multi = {"block_type": 2, "text": {"elements": [
            {"text_run": {"content": "a"}}, {"mention": {}},
            {"text_run": {"content": "b"}}]}}
        self.assertEqual(chat.block_text(multi), "ab")
        self.assertEqual(chat.block_text({"block_type": 22}), "")
        self.assertEqual(chat.block_text({"text": {"elements": []}}), "")
        self.assertIn("type=Text(2)", chat.fmt_block(text_block()))
        self.assertIn("text='你好'", chat.fmt_block(text_block()))
        self.assertIn("type=type_99(99)",
                      chat.fmt_block({"block_id": "x", "block_type": 99}))

    def test_announcement_reads(self):
        with patched(chat, _feishu_api_request=chat_fake()):
            info = chat.get_announcement_info("t", "oc1")
            self.assertEqual(info["revision_id"], 7)
            im = chat.get_announcement_im("t", "oc1")
            self.assertEqual(im["content"], "旧公告")
            result = chat.get_announcement("t", "oc1")
            self.assertEqual(result["announcement_type"], "docx")
            self.assertEqual(result["text"], "你好")
            self.assertEqual(result["block_types"], {"Page": 1, "Text": 1})
        with patched(chat, _feishu_api_request=chat_fake(atype="doc")):
            result = chat.get_announcement("t", "oc1")
            self.assertEqual(result["content"], "旧公告")
            self.assertEqual(result["revision"], 3)
        with patched(chat, _feishu_api_request=chat_fake(atype=None)):
            self.assertEqual(chat.get_announcement("t", "oc1")
                             ["announcement_type"], "docx")

    def test_list_blocks_pagination(self):
        pages = Fake(queue=[
            {"items": [PAGE], "has_more": True, "page_token": "p2"},
            {"items": [text_block()], "has_more": False}])
        with patched(chat, _feishu_api_request=pages):
            self.assertEqual(len(chat.list_announcement_blocks("t", "oc1")), 2)
        self.assertEqual(pages.calls[1][1]["params"]["page_token"], "p2")
        stuck = Fake(queue=[{"items": [PAGE], "has_more": True}])
        with patched(chat, _feishu_api_request=stuck):
            self.assertEqual(len(chat.list_announcement_blocks("t", "oc1")), 1)

    def test_find_page_root_and_append(self):
        self.assertEqual(chat.find_page_root([text_block(), PAGE]), PAGE)
        self.assertIsNone(chat.find_page_root([text_block()]))
        with patched(chat, _feishu_api_request=chat_fake()):
            data = chat.append_text_block("t", "oc1", "新内容")
            self.assertEqual(data["children"][0]["block_id"], "new1")
        with patched(chat, _feishu_api_request=chat_fake(blocks=[text_block()])):
            code, _, err = run_exit(chat.append_text_block, "t", "oc1", "x")
            self.assertIn("找不到 Page 根块", err)
        no_id = chat_fake(blocks=[{"block_type": 1}])
        with patched(chat, _feishu_api_request=no_id):
            run_exit(chat.append_text_block, "t", "oc1", "x")

    def test_write_doc_announcement(self):
        with patched(chat, _feishu_api_request=chat_fake(atype="doc")):
            self.assertEqual(chat.write_doc_announcement("t", "oc1", "新"), {})
        # 第一种 body 失败、第二种成功
        state = {"patch": 0}
        def handler(args, kwargs):
            method, path = _method_path(args)
            if method == "PATCH":
                state["patch"] += 1
                if state["patch"] == 1:
                    return fe(code=1, msg="bad body")
                return {"ok": True}
            return {"content": "旧", "revision": 3}
        with patched(chat, _feishu_api_request=Fake(handler=handler)):
            self.assertEqual(chat.write_doc_announcement("t", "oc1", "新"),
                             {"ok": True})
        # 两种都失败
        def always_fail(args, kwargs):
            method, _ = _method_path(args)
            return fe(code=1, msg="no") if method == "PATCH" else {"revision": 3}
        with patched(chat, _feishu_api_request=Fake(handler=always_fail)):
            code, _, _ = run_exit(chat.write_doc_announcement, "t", "oc1", "新")
            self.assertEqual(code, 1)
        # fail_error 正常必退出，其后的 return {} 仅防御；mock 成 no-op 验证
        with patched(chat, _feishu_api_request=Fake(handler=always_fail),
                     fail_error=lambda *a, **k: None):
            self.assertEqual(chat.write_doc_announcement("t", "oc1", "新"),
                             {})
        # 无 revision
        no_rev = Fake(handler=route([("GET", {"content": "x"})]))
        with patched(chat, _feishu_api_request=no_rev):
            code, _, err = run_exit(chat.write_doc_announcement, "t", "oc1", "新")
            self.assertIn("读不到当前公告 revision", err)

    def test_cmd_ann_read(self):
        with patched(chat, _feishu_api_request=chat_fake()):
            _, out, _ = run(chat.cmd_ann_get, NS(chat_id="oc1"), "t")
            self.assertIn("block_count=2", out)
            _, out, _ = run(chat.cmd_ann_info, NS(chat_id="oc1"), "t")
            self.assertIn("revision_id=7", out)
            _, out, _ = run(chat.cmd_ann_list,
                            NS(chat_id="oc1", page_size=10), "t")
            self.assertIn("block_count=2", out)
            _, out, _ = run(chat.cmd_ann_block,
                            NS(chat_id="oc1", block_id="b1"), "t")
            self.assertIn("raw=", out)
        with patched(chat, _feishu_api_request=chat_fake(atype="doc")):
            _, out, _ = run(chat.cmd_ann_get, NS(chat_id="oc1"), "t")
            self.assertIn("content='旧公告'", out)

    def test_content_arg(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt",
                                         delete=False) as f:
            f.write("文件内容")
            path = f.name
        self.addCleanup(os.unlink, path)
        self.assertEqual(chat._content_arg(
            NS(content_file=path, content="x")), "文件内容")
        self.assertEqual(chat._content_arg(NS(content_file="", content="x")), "x")
        self.assertEqual(chat._content_arg(NS(content_file="", content="")), "")

    def test_cmd_ann_write_append(self):
        empty = NS(chat_id="oc1", content="  ", content_file="")
        for fn in (chat.cmd_ann_write, chat.cmd_ann_append,
                   chat.cmd_ann_update_block):
            args = NS(chat_id="oc1", block_id="b1", content="",
                      content_file="")
            code, _, err = run_exit(fn, args, "t")
            self.assertIn("内容为空", err)
        with patched(chat, _feishu_api_request=chat_fake(atype="doc")):
            _, out, _ = run(chat.cmd_ann_write,
                            NS(chat_id="oc1", content="新公告",
                               content_file=""), "t")
            self.assertIn("doc format", out)
            _, out, _ = run(chat.cmd_ann_append,
                            NS(chat_id="oc1", content="追加",
                               content_file=""), "t")
            self.assertIn("append_announcement ok (doc format)", out)
        with patched(chat, _feishu_api_request=chat_fake()):
            _, out, _ = run(chat.cmd_ann_write,
                            NS(chat_id="oc1", content="新",
                               content_file=""), "t")
            self.assertIn("block_id=new1", out)
            _, out, _ = run(chat.cmd_ann_append,
                            NS(chat_id="oc1", content="新",
                               content_file=""), "t")
            self.assertIn("append_announcement ok block_id=new1", out)
        # doc 且无既有内容时 append 不加换行；docx 无 children
        def handler(args, kwargs):
            method, path = _method_path(args)
            if path.endswith("/announcement") and method == "GET" \
                    and "/docx/" in path:
                return {"announcement_type": "doc", "revision_id": 1}
            if "/im/" in path and method == "GET":
                return {"content": "", "revision": 1}
            return {}
        with patched(chat, _feishu_api_request=Fake(handler=handler)):
            _, out, _ = run(chat.cmd_ann_append,
                            NS(chat_id="oc1", content="首条",
                               content_file=""), "t")
            self.assertIn("doc format", out)

    def test_cmd_ann_update_block(self):
        with patched(chat, _feishu_api_request=chat_fake()):
            _, out, _ = run(chat.cmd_ann_update_block,
                            NS(chat_id="oc1", block_id="b1", content="改",
                               content_file=""), "t")
            self.assertIn("revision_id=7", out)
        no_rev = Fake(handler=route([("GET", {"announcement_type": "docx"})]))
        with patched(chat, _feishu_api_request=no_rev):
            code, _, err = run_exit(chat.cmd_ann_update_block,
                                    NS(chat_id="oc1", block_id="b1",
                                       content="改", content_file=""), "t")
            self.assertIn("读不到公告 revision_id", err)

    def test_group_cmds(self):
        fake = chat_fake()
        with patched(chat, _feishu_api_request=fake):
            self.assertEqual(chat.send_text_message("t", "oc1", "hi"), "om1")
            data = chat.create_chat("t", "群", [OWNER], "描述")
            self.assertEqual(data["chat_id"], "oc_new")
            chat.create_chat("t", "群", [], "")
            body = fake.calls[-1][1]["body"]
            self.assertEqual(body, {"name": "群"})
            _, out, _ = run(chat.cmd_create,
                            NS(name="群", user=[OWNER], description=""), "t")
            self.assertIn("chat_id=oc_new", out)
            _, out, _ = run(chat.cmd_add_members,
                            NS(chat_id="oc1", user_ids=[OWNER, "ou_bad"]), "t")
            self.assertIn("invalid_id_list", out)
            _, out, _ = run(chat.cmd_check, NS(chat_id="oc1"), "t")
            self.assertIn("in_chat=True", out)
            _, out, _ = run(chat.cmd_info, NS(chat_id="oc1"), "t")
            self.assertIn("description=描述", out)
            _, out, _ = run(chat.cmd_members, NS(chat_id="oc1"), "t")
            self.assertIn("member_total=1", out)
        not_in = Fake(queue=[fe(code=90003, msg="not in 90003")])
        with patched(chat, _feishu_api_request=not_in):
            _, out, _ = run(chat.cmd_check, NS(chat_id="oc1"), "t")
            self.assertIn("in_chat=false", out)
        no_desc = Fake(handler=route([("GET /im/v1/chats/oc1",
                                       {"chat_id": "oc1"})]))
        with patched(chat, _feishu_api_request=no_desc):
            _, out, _ = run(chat.cmd_info, NS(chat_id="oc1"), "t")
            self.assertNotIn("description=", out)
        clean_add = Fake(handler=route([("POST", {})]))
        with patched(chat, _feishu_api_request=clean_add):
            _, out, _ = run(chat.cmd_add_members,
                            NS(chat_id="oc1", user_ids=[OWNER]), "t")
            self.assertNotIn("invalid", out)

    def test_cmd_session(self):
        with patched(chat, _feishu_api_request=chat_fake()):
            _, out, _ = run(chat.cmd_session,
                            NS(name="群", user=[OWNER], description="",
                               greeting=""), "t")
            self.assertIn("greeting sent message_id=om1", out)
        no_id = Fake(handler=route([("POST /im/v1/chats", {})]))
        with patched(chat, _feishu_api_request=no_id):
            code, _, err = run_exit(chat.cmd_session,
                                    NS(name="群", user=[OWNER],
                                       description="", greeting="hi"), "t")
            self.assertIn("未返回 chat_id", err)
        # 问候失败分支：send_text_message 经 wrapper 时 FeishuError 会被
        # 转成 SystemExit，此 except 分支只能靠直接 mock api_request 触发
        # （见回报疑似 bug）。两种错误码都测。
        for err_obj in (fe(), fe(code=1, msg="boom")):
            def api(method, path, tk_, action, **kw):
                if path == "/im/v1/messages":
                    raise err_obj
                return {"chat_id": "oc_new"}
            with patched(chat, api_request=api):
                code, _, err = run_exit(
                    chat.cmd_session,
                    NS(name="群", user=[OWNER], description="",
                       greeting="hi"), "t")
            self.assertEqual(code, 1)
            self.assertIn("greeting failed", err)

    def test_cmd_delete(self):
        base = dict(chat_id="oc_test", confirm=True, allow_unprotected=False)
        with patched(chat, _feishu_api_request=chat_fake()):
            _, out, _ = run(chat.cmd_delete, NS(**base), "t")
            self.assertIn("deleted chat_id=oc_test", out)
            code, _, _ = run_exit(chat.cmd_delete,
                                  NS(**{**base, "confirm": False}), "t")
            self.assertEqual(code, 1)
            code, _, err = run_exit(chat.cmd_delete,
                                    NS(**{**base, "chat_id": DM}), "t")
            self.assertIn("refusing to delete the user's DM", err)
        with patched(chat, _feishu_api_request=chat_fake(),
                     PROTECTED_CHAT_ID=""):
            code, _, err = run_exit(chat.cmd_delete, NS(**base), "t")
            self.assertIn("--allow-unprotected", err)
            _, out, err = run(chat.cmd_delete,
                              NS(**{**base, "allow_unprotected": True}), "t")
            self.assertIn("deleted", out)
            self.assertIn("警告", err)

    def test_main(self):
        argvs = [
            ["announcement", "get", "oc1"],
            ["announcement", "info", "oc1"],
            ["announcement", "list", "oc1", "--page-size", "5"],
            ["announcement", "block", "oc1", "b1"],
            ["announcement", "write", "oc1", "--content", "新"],
            ["announcement", "append", "oc1", "--content", "新"],
            ["announcement", "update-block", "oc1", "b1", "--content", "改"],
            ["create", "--name", "群", "--user", OWNER],
            ["add-members", "oc1", OWNER],
            ["check", "oc1"], ["info", "oc1"], ["members", "oc1"],
            ["session", "--name", "群", "--user", OWNER],
            ["delete", "oc_test", "--confirm"],
        ]
        for argv in argvs:
            out, _ = main_out(chat, argv, api=chat_fake())
            self.assertTrue(out, argv)
        code, _, _ = main_exit(chat, ["info", "oc1"], api=chat_fake(),
                               tk=fe(code=1, msg="bad"))
        self.assertEqual(code, 1)
        code, _, _ = main_exit(chat, [], api=chat_fake())
        self.assertEqual(code, 2)
        code, _, _ = main_exit(chat, ["announcement"], api=chat_fake())
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# create_doc
# ---------------------------------------------------------------------------
def doc_block(text, btype=2, key="text"):
    return {"block_type": btype,
            key: {"elements": [{"text_run": {"content": text}}]}}


class TestCreateDocPure(unittest.TestCase):
    def test_client_tokens(self):
        self.assertEqual(create_doc._batch_client_token("d", 0),
                         create_doc._batch_client_token("d", 0))
        self.assertNotEqual(create_doc._batch_client_token("d", 0),
                            create_doc._batch_client_token("d", 1))
        self.assertNotEqual(create_doc._batch_client_token("d", 0),
                            create_doc._block_client_token("d", 1))

    def test_extract_and_normalize(self):
        obj = {"a": [{"text_run": {"content": "x"}},
                     {"text_run": {"content": 5}},
                     {"text_run": "nope"},
                     {"b": {"text_run": {"content": "y"}}}]}
        self.assertEqual(create_doc._extract_text_runs(obj), ["x", "y"])
        self.assertEqual(create_doc._extract_text_runs("s"), [])
        self.assertEqual(create_doc._extract_text_runs(
            [{"text_run": {"content": "z"}}]), ["z"])
        self.assertEqual(create_doc._normalize_text(" a\n b\t c "), "a b c")
        self.assertEqual(create_doc._normalize_text(""), "")

    def test_strip_and_prune(self):
        obj = {"block_id": "1", "keep": [{"parent_id": "2", "v": 1}],
               "comment_ids": []}
        self.assertEqual(create_doc._strip_volatile(obj),
                         {"keep": [{"v": 1}]})
        self.assertEqual(create_doc._strip_volatile(3), 3)
        self.assertEqual(
            create_doc._prune_empty({"a": {}, "b": [], "c": "", "d": None,
                                     "e": 0, "f": [1, {}, "x", None]}),
            {"e": 0, "f": [1, "x"]})
        self.assertEqual(create_doc._prune_empty("s"), "s")

    def test_fingerprint(self):
        self.assertEqual(create_doc._block_fingerprint(doc_block(" a  b ")),
                         (2, "text", "a b"))
        # 服务端形态带 block_id 指纹不变
        server = dict(doc_block("a b"), block_id="x", parent_id="y")
        self.assertEqual(create_doc._block_fingerprint(server),
                         (2, "text", "a b"))
        self.assertIsNone(create_doc._block_fingerprint(
            {"block_type": 22, "divider": {}}))
        self.assertIsNone(create_doc._block_fingerprint(
            {"block_type": 2, "text": {"elements": []}, "children": []}))
        fp = create_doc._block_fingerprint(
            {"block_type": 27, "image": {"token": "img1"}})
        self.assertEqual(fp[1], "stable")
        self.assertIn("img1", fp[2])

    def test_parse_lines_and_table(self):
        blocks = create_doc.parse_lines(
            "# 标题\n\n## 小节\n- 条目\n正文\n   \n")
        self.assertEqual([b["block_type"] for b in blocks], [3, 4, 12, 2])
        self.assertEqual(create_doc.parse_lines(""), [])
        self.assertTrue(create_doc.has_markdown_table("| a | b |\n|---|---|"))
        self.assertFalse(create_doc.has_markdown_table("a | b | c"))
        self.assertFalse(create_doc.has_markdown_table("| a |"))
        self.assertFalse(create_doc.has_markdown_table(""))

    def test_clean_block(self):
        by_id = {
            "c1": {"block_id": "c1", "block_type": 2,
                   "text": {"elements": []}},
            "t1": {"block_id": "t1", "block_type": 31},
        }
        raw = {"block_id": "p", "parent_id": "root", "comment_ids": [1],
               "block_type": 2, "children": ["c1", "missing", "t1"]}
        cleaned = create_doc._clean_block(raw, by_id)
        self.assertNotIn("block_id", cleaned)
        self.assertEqual(len(cleaned["children"]), 1)
        self.assertIsNone(create_doc._clean_block({"block_type": 31}, by_id))
        leaf = create_doc._clean_block({"block_type": 2}, by_id)
        self.assertNotIn("children", leaf)


class TestCreateDocApi(unittest.TestCase):
    def test_top_level_blocks_pagination(self):
        fake = Fake(queue=[
            {"items": [doc_block("a")], "has_more": True, "page_token": "p2"},
            {"children": [doc_block("b")], "has_more": False}])
        with patched(create_doc, api_request=fake):
            items = create_doc.get_top_level_blocks("t", "doc1")
        self.assertEqual(len(items), 2)
        self.assertEqual(fake.calls[1][1]["params"]["page_token"], "p2")
        stuck = Fake(queue=[{"items": [], "has_more": True}])
        with patched(create_doc, api_request=stuck):
            self.assertEqual(create_doc.get_top_level_block_count("t", "d"), 0)

    def test_convert_markdown(self):
        data = {"blocks": [
                    {"block_id": "b1", "block_type": 2,
                     "text": {"elements": [{"text_run": {"content": "hi"}}]},
                     "children": ["b2"]},
                    {"block_id": "b2", "block_type": 2,
                     "text": {"elements": []}},
                    {"block_id": "bt", "block_type": 31},
                    {"block_type": 2}],
                "first_level_block_ids": ["b1", "bt", "gone"]}
        with patched(create_doc, api_request=Fake(queue=[data])):
            _, out, err = run(create_doc.convert_markdown, "t", "# hi")
            blocks = _
        self.assertEqual(len(blocks), 1)
        self.assertIn("children", blocks[0])
        self.assertIn("1 个表格块", err)
        with patched(create_doc, api_request=Fake(queue=[{}])):
            self.assertEqual(create_doc.convert_markdown("t", "x"), [])

    def _write(self, handler, blocks, batch_size=None):
        fake = Fake(handler=handler)
        attrs = {"api_request": fake}
        if batch_size:
            attrs["BATCH_SIZE"] = batch_size
        with patched(create_doc, **attrs), mock.patch("time.sleep"):
            result, out, err = run(create_doc.write_blocks, "t", "doc1", blocks)
        return result, out, err, fake

    @staticmethod
    def _handler(gets, posts):
        """gets/posts 为队列：GET children / POST children 依次弹出。"""
        gets, posts = list(gets), list(posts)
        def handler(args, kwargs):
            method, _ = _method_path(args)
            return (gets if method == "GET" else posts).pop(0)
        return handler

    def test_write_success_and_multibatch(self):
        blocks = [doc_block("a"), doc_block("b"), doc_block("c")]
        result, out, _, fake = self._write(
            self._handler([{"items": []}], [{}, {}]), blocks, batch_size=2)
        self.assertEqual(result, (3, []))
        self.assertIn("batch 2", out)

    def test_write_initial_read_fail_then_resync(self):
        # 初始读失败、写成功、重新同步成功
        result, _, err, _ = self._write(
            self._handler([fe(code=1, msg="read fail"), {"items": [{}]}],
                          [{}]), [doc_block("a")])
        self.assertEqual(result, (1, []))
        self.assertIn("读回初始块数失败", err)
        # 重新同步也失败
        result, _, _, _ = self._write(
            self._handler([fe(code=1), fe(code=1)], [{}]), [doc_block("a")])
        self.assertEqual(result, (1, []))

    def test_write_batch_fail_readback_fail(self):
        result, _, err, _ = self._write(
            self._handler([{"items": []}, fe(code=1, msg="read fail")],
                          [fe(code=1, msg="write fail")]),
            [doc_block("a"), doc_block("b")])
        self.assertEqual(result, (0, [1, 2]))
        self.assertIn("不盲目重写", err)

    def test_write_batch_fail_unknown_position(self):
        result, _, err, _ = self._write(
            self._handler([fe(code=1), {"items": []}],
                          [fe(code=1)]), [doc_block("a")])
        self.assertEqual(result, (0, [1]))
        self.assertIn("无法定位本批起始位置", err)

    def test_write_batch_fail_already_written(self):
        result, _, err, _ = self._write(
            self._handler([{"items": []},
                           {"items": [doc_block("a"), doc_block("b")]}],
                          [fe(code=1255040, msg="timeout")]),
            [doc_block("a"), doc_block("b")])
        self.assertEqual(result, (2, []))
        self.assertIn("已写入", err)

    def test_write_batch_fail_server_regressed(self):
        result, _, err, _ = self._write(
            self._handler([{"items": [{}] * 5}, {"items": [{}] * 2}],
                          [fe(code=1)]), [doc_block("a")])
        self.assertEqual(result, (0, [1]))
        self.assertIn("服务端块数回退", err)

    def test_write_zero_written_rewrite_all(self):
        blocks = [doc_block("a"), {"block_type": 22, "divider": {}}]
        result, _, err, _ = self._write(
            self._handler([{"items": []}, {"items": []}], [fe(code=1), {}, {}]),
            blocks)
        self.assertEqual(result, (2, []))
        self.assertIn("未写入", err)
        # 逐个重写有一块失败
        result, _, err, _ = self._write(
            self._handler([{"items": []}, {"items": []}],
                          [fe(code=1), {}, fe(code=1, msg="no")]), blocks)
        self.assertEqual(result, (1, [2]))
        self.assertIn("写入失败", err)

    def test_write_partial_fingerprint(self):
        blocks = [doc_block("a"), doc_block("b"),
                  {"block_type": 22, "divider": {}}]
        server = [dict(doc_block("a"), block_id="s1")]
        result, _, err, _ = self._write(
            self._handler([{"items": []}, {"items": server}],
                          [fe(code=1), {}, {}]), blocks)
        self.assertEqual(result, (3, []))
        self.assertIn("不可指纹块", err)
        self.assertIn("只补缺失的 2 块", err)
        # 重复文本按数量补：[a,a] 服务端只有 1 个 a
        result, _, _, _ = self._write(
            self._handler([{"items": []}, {"items": server}],
                          [fe(code=1), {}]),
            [doc_block("a"), doc_block("a")])
        self.assertEqual(result, (2, []))
        # 部分写入且含不可指纹的服务端块（指纹 None 不进计数）
        result, _, _, _ = self._write(
            self._handler([{"items": []},
                           {"items": [{"block_type": 22, "divider": {}}]}],
                          [fe(code=1), {}]), [doc_block("a")])
        self.assertEqual(result, (1, []))

    def test_share_document(self):
        with patched(create_doc, api_request=Fake(queue=[{}])):
            _, out, _ = run(create_doc.share_document, "t", "doc1", OWNER)
            self.assertIn("shared to", out)
        with patched(create_doc, api_request=Fake(queue=[fe()])):
            _, out, err = run(create_doc.share_document, "t", "doc1", OWNER)
            self.assertIn("自动分享失败", err)


def create_doc_fake(convert=None, create=None):
    routes = [
        ("POST /docx/v1/documents/blocks/convert",
         convert if convert is not None else {
             "blocks": [{"block_id": "b1", "block_type": 2,
                         "text": {"elements": [
                             {"text_run": {"content": "hi"}}]}}],
             "first_level_block_ids": ["b1"]}),
        ("POST /docx/v1/documents/doc1/blocks/doc1/children", {}),
        ("GET /docx/v1/documents/doc1/blocks/doc1/children", {"items": []}),
        ("POST /drive/v1/permissions/doc1/members", {}),
        ("POST /docx/v1/documents",
         create if create is not None
         else {"document": {"document_id": "doc1"}}),
    ]
    return Fake(handler=route(routes))


class TestCreateDocMain(unittest.TestCase):
    def main(self, argv, fake=None, **kw):
        with mock.patch("time.sleep"):
            return main_out(create_doc, argv,
                            api=fake or create_doc_fake(),
                            api_attr="api_request", **kw)

    def main_exit(self, argv, fake=None, **kw):
        with mock.patch("time.sleep"):
            return main_exit(create_doc, argv,
                             api=fake or create_doc_fake(),
                             api_attr="api_request", **kw)

    def test_no_content_share_and_no_share(self):
        out, _ = self.main(["--title", "标题"])
        self.assertIn("document_id=doc1", out)
        self.assertIn("shared to", out)
        out, _ = self.main(["--title", "标题", "--no-share"])
        self.assertNotIn("shared", out)
        out, _ = self.main(["--title", "标题", "--content", "   ",
                            "--share-to", OWNER])
        self.assertIn("shared", out)

    def test_content_convert_ok(self):
        out, _ = self.main(["--title", "t", "--content", "hi"])
        self.assertIn("total blocks written: 1/1", out)

    def test_content_file_and_table_warning(self):
        with tempfile.NamedTemporaryFile("w", suffix=".md",
                                         delete=False) as f:
            f.write("| a | b |\n|---|---|\n正文")
            path = f.name
        self.addCleanup(os.unlink, path)
        out, err = self.main(["--title", "t", "--content-file", path])
        self.assertIn("含 Markdown 表格", err)

    def test_convert_fails_fallback(self):
        fake = create_doc_fake(convert=fe(code=1, msg="convert no"))
        out, err = self.main(["--title", "t", "--content", "# 标题\n正文"],
                             fake=fake)
        self.assertIn("回退到手拼块", err)
        self.assertIn("total blocks written: 2/2", out)

    def test_zero_blocks_exit(self):
        fake = create_doc_fake(convert={"blocks": [],
                                        "first_level_block_ids": []})
        code, _, err = self.main_exit(["--title", "t", "--content", "hi"],
                                      fake=fake)
        self.assertEqual(code, 1)
        self.assertIn("0 个块", err)

    def test_write_failed_and_zero_written(self):
        with patched(create_doc, write_blocks=lambda *a: (1, [2])):
            code, _, err = self.main_exit(["--title", "t", "--content", "hi"])
            self.assertIn("块写入失败", err)
        with patched(create_doc, write_blocks=lambda *a: (0, [])):
            code, _, err = self.main_exit(["--title", "t", "--content", "hi"])
            self.assertIn("最终插入 0 个块", err)

    def test_create_and_token_errors(self):
        fake = create_doc_fake(create=fe())
        code, _, err = self.main_exit(["--title", "t"], fake=fake)
        self.assertEqual(code, 1)
        self.assertIn("create document", err)
        code, _, _ = self.main_exit(["--title", "t"], tk=fe(code=1))
        self.assertEqual(code, 1)
        code, _, _ = self.main_exit([])
        self.assertEqual(code, 2)
        code, _, _ = self.main_exit(["--title", "t", "--content", "x",
                                     "--content-file", "y"])
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# doc_comments
# ---------------------------------------------------------------------------
COMMENT = {
    "comment_id": "c1", "is_whole": True, "is_solved": False,
    "user_id": OWNER, "create_time": 1, "update_time": 2, "quote": "引文",
    "reply_list": {"replies": [
        {"reply_id": "r1", "content": {"elements": [
            {"type": "text_run", "text_run": {"text": "评论正文"}}]}},
        {"reply_id": "r2", "content": {"elements": []}}]},
}
REPLY = {"reply_id": "r1", "user_id": OWNER, "create_time": 1,
         "update_time": 2,
         "content": {"elements": [{"type": "text_run",
                                    "text_run": {"text": "回复"}}]}}


def comments_fake():
    return Fake(handler=route([
        ("GET /drive/v1/files/doc1/comments/c1/replies",
         {"items": [REPLY], "has_more": False}),
        ("/drive/v1/files/doc1/comments/c1/replies", REPLY),
        ("GET /drive/v1/files/doc1/comments/c1", COMMENT),
        ("PATCH /drive/v1/files/doc1/comments/c1", "ok"),
        ("GET /drive/v1/files/doc1/comments",
         {"items": [COMMENT], "has_more": True, "page_token": "p2"}),
        ("POST /drive/v1/files/doc1/comments", COMMENT),
    ]))


class TestDocComments(unittest.TestCase):
    def test_api_wrapper(self):
        with patched(doc_comments, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(doc_comments.api("t", "GET", "/x"), {"a": 1})
        with patched(doc_comments, _feishu_api_request=Fake(queue=[fe()])):
            code, _, _ = run_exit(doc_comments.api, "t", "GET", "/x",
                                  what="list")
            self.assertEqual(code, 1)

    def test_text_helpers(self):
        self.assertEqual(doc_comments.text_element("x"),
                         {"type": "text_run", "text_run": {"text": "x"}})
        elements = [
            {"type": "text_run", "text_run": {"text": "a"}},
            {"type": "text", "text": "b"},
            {"type": "docs_link", "docs_link": {"url": "https://x"}},
            {"type": "person", "person": {"user_id": OWNER}},
            {"type": "image"},
        ]
        text = doc_comments.reply_content_text(elements)
        self.assertTrue(text.startswith("ab[文档链接 https://x]"))
        self.assertIn(f"[@{OWNER}]", text)
        self.assertIn("[image]", text)
        self.assertEqual(doc_comments.reply_content_text(None), "")
        self.assertEqual(doc_comments.comment_text(COMMENT), "评论正文")
        self.assertEqual(doc_comments.comment_text({}), "")

    def test_print_helpers(self):
        _, out, _ = run(doc_comments.print_comment, COMMENT)
        self.assertIn("is_whole=全文", out)
        self.assertIn("quote=引文", out)
        self.assertIn("另有 1 条回复", out)
        _, out, _ = run(doc_comments.print_comment,
                        {"comment_id": "c2", "is_whole": False})
        self.assertIn("is_whole=局部", out)
        _, out, _ = run(doc_comments.print_comment, {"comment_id": "c3"})
        self.assertIn("is_whole=未知", out)
        _, out, _ = run(doc_comments.print_reply, REPLY)
        self.assertIn("text=回复", out)

    def test_main_actions(self):
        cases = [
            (["list", "doc1"], "共 1 条评论"),
            (["list", "doc1", "--whole", "--page-token", "p",
              "--page-size", "5"], "共 1 条评论"),
            (["list", "doc1", "--block"], "共 1 条评论"),
            (["get", "doc1", "c1"], "comment_id=c1"),
            (["create", "doc1", "新评论"], "created:"),
            (["update", "doc1", "c1", "--solved"], "updated:"),
            (["update", "doc1", "c1", "--reopen"], "updated:"),
            (["list-replies", "doc1", "c1", "--page-token", "p"],
             "共 1 条回复"),
            (["create-reply", "doc1", "c1", "回复"], "created reply:"),
            (["update-reply", "doc1", "c1", "r1", "改"], "updated reply:"),
            (["delete-reply", "doc1", "c1", "r1"], "deleted reply_id=r1"),
        ]
        for argv, needle in cases:
            out, _ = main_out(doc_comments, argv, api=comments_fake())
            self.assertIn(needle, out, argv)

    def test_main_json_and_misc(self):
        for argv in (["--json", "list", "doc1"], ["--json", "get", "doc1", "c1"],
                     ["--json", "create", "doc1", "x"],
                     ["--json", "update", "doc1", "c1", "--solved"],
                     ["--json", "list-replies", "doc1", "c1"],
                     ["--json", "create-reply", "doc1", "c1", "x"],
                     ["--json", "update-reply", "doc1", "c1", "r1", "x"],
                     ["--file-type", "doc", "list", "doc1"]):
            out, _ = main_out(doc_comments, argv, api=comments_fake())
            self.assertTrue(out, argv)
        # update-reply 找不到目标回复时打印空对象
        out, _ = main_out(doc_comments,
                          ["update-reply", "doc1", "c1", "rX", "改"],
                          api=comments_fake())
        self.assertIn("reply_id=None", out)
        code, _, err = main_exit(doc_comments, ["delete", "doc1", "c1"],
                                 api=comments_fake())
        self.assertEqual(code, 1)
        self.assertIn("不支持删除", err)
        code, _, _ = main_exit(doc_comments, ["list", "doc1"],
                               api=comments_fake(), tk=fe(code=1))
        self.assertEqual(code, 1)
        code, _, _ = main_exit(doc_comments, ["update", "doc1", "c1"],
                               api=comments_fake())
        self.assertEqual(code, 2)
        code, _, _ = main_exit(doc_comments, [], api=comments_fake())
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# drive
# ---------------------------------------------------------------------------
META = {"doc_token": "ft1", "doc_type": "docx", "title": "文档",
        "owner_id": OWNER, "create_time": 1, "latest_modify_time": 2,
        "url": "https://x/doc"}


def drive_requests(meta_payloads=None, upload_payload=None):
    """假 requests 模块：post 按 URL 分发到 metas / upload_all。"""
    state = {"meta": list(meta_payloads or [])}
    def post(url, **kwargs):
        if "batch_query" in url:
            payload = state["meta"].pop(0) if state["meta"] else {
                "code": 0, "data": {"metas": [META]}}
            return harness.FakeResponse(json_data=payload)
        if "upload_all" in url:
            return harness.FakeResponse(json_data=upload_payload or {
                "code": 0, "data": {"file_token": "up1"}})
        raise AssertionError(url)
    return NS(post=post)


def drive_fake(extra_routes=()):
    routes = list(extra_routes) + [
        ("GET /drive/v1/files",
         {"files": [{"token": "ft1", "name": "文档", "type": "docx",
                     "parent_token": "fld1", "url": "https://x"}]}),
        ("POST /drive/v1/files/create_folder",
         {"token": "fld_new", "url": "https://x/folder"}),
        ("POST /drive/v1/import_tasks", {"ticket": "tk1"}),
        ("GET /drive/v1/import_tasks/tk1",
         {"result": {"job_status": 0, "token": "doc_new",
                     "url": "https://x/new"}}),
        ("POST /drive/v1/files/ft1/move", {}),
        ("DELETE /drive/v1/files/ft1", {}),
    ]
    return Fake(handler=route(routes))


class TestDrive(unittest.TestCase):
    def test_fail_and_api(self):
        code, _, err = run_exit(drive.fail, "upload",
                                {"code": 99991672, "msg": "no",
                                 "log_id": "l"})
        self.assertEqual(code, 1)
        self.assertIn("99991672", err)
        with patched(drive, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(drive.api("t", "GET", "/x"), {"a": 1})
        with patched(drive, _feishu_api_request=Fake(queue=[fe()])):
            run_exit(drive.api, "t", "GET", "/x", what="list")

    def test_query_meta(self):
        with patched(drive, requests=drive_requests()):
            self.assertEqual(drive.query_meta("t", "ft1", "docx"), META)
        with patched(drive, requests=drive_requests(
                [{"code": 99991672, "msg": "no"}])):
            self.assertIsNone(drive.query_meta("t", "ft1", "docx"))
        with patched(drive, requests=drive_requests(
                [{"code": 0, "data": {"metas": []}}])):
            self.assertIsNone(drive.query_meta("t", "ft1", "docx"))
        with patched(drive, requests=drive_requests([{"code": 0}])):
            self.assertIsNone(drive.query_meta("t", "ft1", "docx"))

    def test_get_meta(self):
        with patched(drive, requests=drive_requests()):
            self.assertEqual(drive.get_meta("t", "ft1", "docx"), META)
        # 自动识别：前两个类型无结果，第三个命中
        payloads = [{"code": 1}, {"code": 0, "data": {"metas": []}},
                    {"code": 0, "data": {"metas": [META]}}]
        with patched(drive, requests=drive_requests(payloads)):
            self.assertEqual(drive.get_meta("t", "ft1"), META)
        with patched(drive, requests=drive_requests([{"code": 1}])):
            code, _, err = run_exit(drive.get_meta, "t", "ft1", "docx")
            self.assertIn("类型 docx 不匹配", err)
        with patched(drive, requests=drive_requests(
                [{"code": 1}] * len(drive.TYPE_CANDIDATES))):
            code, _, err = run_exit(drive.get_meta, "t", "ft1")
            self.assertIn("试过常见类型均无结果", err)

    def test_print_file(self):
        _, out, _ = run(drive.print_file,
                        {"token": "a", "name": "n", "type": "docx",
                         "parent_token": "p", "url": "u"})
        self.assertIn("parent_token=p", out)
        _, out, _ = run(drive.print_file,
                        {"doc_token": "a", "title": "n", "doc_type": "file"})
        self.assertIn("token=a", out)
        self.assertNotIn("parent_token", out)

    def test_cmd_list(self):
        with patched(drive, _feishu_api_request=drive_fake()):
            _, out, _ = run(drive.cmd_list, "t", NS(folder_token="fld1"))
            self.assertIn("共 1 个文件", out)
        empty = Fake(handler=route([("GET", {"files": []})]))
        with patched(drive, _feishu_api_request=empty):
            _, out, _ = run(drive.cmd_list, "t", NS(folder_token=""))
            self.assertIn("根目录下没有文件", out)
            self.assertIn("没有自己的", out)
            _, out, _ = run(drive.cmd_list, "t", NS(folder_token="fld1"))
            self.assertIn("文件夹 fld1下没有文件", out)
            self.assertNotIn("没有自己的", out)

    def test_cmd_info_mkdir(self):
        with patched(drive, requests=drive_requests()):
            _, out, _ = run(drive.cmd_info, "t",
                            NS(file_token="ft1", type="docx"))
            self.assertIn("title=文档", out)
            self.assertIn("url=https://x/doc", out)
        bare = {"doc_token": "ft1", "doc_type": "file", "title": "f"}
        with patched(drive, get_meta=lambda *a: bare):
            _, out, _ = run(drive.cmd_info, "t", NS(file_token="ft1", type=""))
            self.assertNotIn("create_time", out)
        with patched(drive, _feishu_api_request=drive_fake()):
            _, out, _ = run(drive.cmd_mkdir, "t",
                            NS(name="新文件夹", folder_token=""))
            self.assertIn("folder_token=fld_new", out)
            self.assertIn("url=", out)
        no_url = Fake(handler=route([("POST", {"token": "fld2"})]))
        with patched(drive, _feishu_api_request=no_url):
            _, out, _ = run(drive.cmd_mkdir, "t",
                            NS(name="x", folder_token="fld1"))
            self.assertNotIn("url=", out)

    def _tmp_file(self, name="note.md", content="hello"):
        path = os.path.join(harness.TMP, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(content)
        return path

    def test_upload_file(self):
        path = self._tmp_file()
        with patched(drive, requests=drive_requests()):
            self.assertEqual(drive.upload_file("t", path, "fld1"), "up1")
            self.assertEqual(drive.upload_file("t", path, ""), "up1")
        bad = drive_requests(upload_payload={"code": 1, "msg": "too big"})
        with patched(drive, requests=bad):
            code, _, _ = run_exit(drive.upload_file, "t", path, "")
            self.assertEqual(code, 1)
        with patched(drive, MAX_UPLOAD_BYTES=1):
            code, _, err = run_exit(drive.upload_file, "t", path, "")
            self.assertIn("超过 upload_all", err)

    def test_import_as_docx(self):
        with patched(drive, _feishu_api_request=drive_fake()), \
                mock.patch("time.sleep"):
            result, out, _ = run(drive.import_as_docx, "t", "up1",
                                 "note.md", "")
            self.assertEqual(result["job_status"], 0)
            self.assertIn("import ticket=tk1", out)
        # 处理中 -> 成功（result 无嵌套层）
        seq = Fake(queue=[{"ticket": "tk1"}, {"job_status": 1},
                          {"job_status": 2},
                          {"result": {"job_status": 0, "token": "d"}}])
        with patched(drive, _feishu_api_request=seq), \
                mock.patch("time.sleep"):
            result, _, _ = run(drive.import_as_docx, "t", "up1", "a.MD",
                               "fld")
            self.assertEqual(result["token"], "d")
        failed = Fake(queue=[{"ticket": "tk1"},
                             {"result": {"job_status": 3,
                                         "job_error_msg": "bad file"}}])
        with patched(drive, _feishu_api_request=failed), \
                mock.patch("time.sleep"):
            code, _, err = run_exit(drive.import_as_docx, "t", "up1",
                                    "a.md", "")
            self.assertIn("import failed", err)
        stuck = Fake(queue=[{"ticket": "tk1"}] +
                    [{"result": {"job_status": 1}}] * 30)
        with patched(drive, _feishu_api_request=stuck), \
                mock.patch("time.sleep"):
            code, _, err = run_exit(drive.import_as_docx, "t", "up1",
                                    "a.md", "")
            self.assertIn("60 秒未完成", err)

    def test_cmd_upload(self):
        path = self._tmp_file()
        code, _, err = run_exit(drive.cmd_upload, "t",
                                NS(path="/nonexistent/x.md", folder_token="",
                                   import_docx=False))
        self.assertIn("file not found", err)
        denied = self._tmp_file(".env.secret", "x")
        code, _, err = run_exit(drive.cmd_upload, "t",
                                NS(path=denied, folder_token="",
                                   import_docx=False))
        self.assertIn("error:", err)
        with patched(drive, requests=drive_requests(),
                     _feishu_api_request=drive_fake()), \
                mock.patch("time.sleep"):
            _, out, _ = run(drive.cmd_upload, "t",
                            NS(path=path, folder_token="fld1",
                               import_docx=False))
            self.assertIn("uploaded file_token=up1", out)
            _, out, _ = run(drive.cmd_upload, "t",
                            NS(path=path, folder_token="",
                               import_docx=True))
            self.assertIn("imported doc_token=doc_new", out)
            self.assertIn("url=https://x/new", out)
        png = self._tmp_file("pic.png", "x")
        with patched(drive, requests=drive_requests()):
            code, _, err = run_exit(drive.cmd_upload, "t",
                                    NS(path=png, folder_token="",
                                       import_docx=True))
            self.assertIn("不支持 .png 后缀", err)

    def test_cmd_move_delete(self):
        with patched(drive, _feishu_api_request=drive_fake()):
            _, out, _ = run(drive.cmd_move, "t",
                            NS(file_token="ft1", folder_token="fld2",
                               type="docx"))
            self.assertIn("moved file_token=ft1", out)
            _, out, _ = run(drive.cmd_delete, "t",
                            NS(file_token="ft1", confirm=True, type="docx"))
            self.assertIn("deleted file_token=ft1", out)
            code, _, err = run_exit(drive.cmd_delete, "t",
                                    NS(file_token="ft1", confirm=False,
                                       type=""))
            self.assertIn("拒绝删除", err)
        with patched(drive, _feishu_api_request=drive_fake(),
                     get_meta=lambda *a: META):
            _, out, err = run(drive.cmd_move, "t",
                              NS(file_token="ft1", folder_token="fld2",
                                 type=""))
            self.assertIn("自动识别类型：docx", err)
            _, out, err = run(drive.cmd_delete, "t",
                              NS(file_token="ft1", confirm=True, type=""))
            self.assertIn("deleted", out)
        with patched(drive, _feishu_api_request=drive_fake(),
                     get_meta=lambda *a: {}):
            _, out, err = run(drive.cmd_move, "t",
                              NS(file_token="ft1", folder_token="fld2",
                                 type=""))
            self.assertIn("自动识别类型：file", err)

    def test_main(self):
        path = self._tmp_file()
        cases = [
            ["list"], ["list", "--folder-token", "fld1"],
            ["info", "ft1", "--type", "docx"], ["info", "ft1"],
            ["mkdir", "新文件夹"],
            ["upload", path], ["upload", path, "--import-docx"],
            ["move", "ft1", "--folder-token", "fld2", "--type", "docx"],
            ["move", "ft1", "--folder-token", "fld2"],
            ["delete", "ft1", "--confirm", "--type", "docx"],
        ]
        for argv in cases:
            with mock.patch("time.sleep"):
                out, _ = main_out(drive, argv, api=drive_fake(),
                                  extra={"requests": drive_requests()})
            self.assertTrue(out, argv)
        # upload 预检在取 token 前：文件不存在 / 被拒绝
        code, _, _ = main_exit(drive, ["upload", "/nonexistent/x.md"],
                               api=drive_fake(), tk=fe(code=1))
        self.assertEqual(code, 1)
        denied = self._tmp_file(".env.main", "x")
        code, _, _ = main_exit(drive, ["upload", denied], api=drive_fake())
        self.assertEqual(code, 1)
        code, _, _ = main_exit(drive, ["list"], api=drive_fake(),
                               tk=fe(code=1))
        self.assertEqual(code, 1)
        code, _, _ = main_exit(drive, [], api=drive_fake())
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# task
# ---------------------------------------------------------------------------
TASK_OBJ = {
    "guid": "g1", "summary": "写报告", "completed_at": "0",
    "due": {"timestamp": "1767225600000", "is_all_day": False},
    "description": "描述", "members": [{"id": OWNER, "type": "user"}],
    "creator": {"id": OWNER}, "reminders": [{"minutes": 30}],
    "parent_task_guid": "g0", "subtask_count": 2, "url": "https://x/task",
}


def task_fake(extra_routes=()):
    routes = list(extra_routes) + [
        ("GET /task/v2/tasks/g1", {"task": TASK_OBJ}),
        ("PATCH /task/v2/tasks/", {"task": TASK_OBJ}),
        ("DELETE /task/v2/tasks/", {}),
        ("POST /task/v2/tasks/g1/subtasks", {"subtask": TASK_OBJ}),
        ("GET /task/v2/tasks", {"items": [TASK_OBJ], "has_more": False}),
    ]
    return Fake(handler=route(routes))


class TestTaskPure(unittest.TestCase):
    def test_api_wrapper(self):
        with patched(task, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(task.api_request("GET", "/x", "t", "act"),
                             {"a": 1})
        with patched(task, _feishu_api_request=Fake(queue=[fe()])):
            code, _, err = run_exit(task.api_request, "GET", "/x", "t", "act",
                                    scope_hint="task:task:read")
            self.assertIn("task:task:read", err)

    def test_is_completed(self):
        self.assertFalse(task.is_completed({"completed_at": "0"}))
        self.assertFalse(task.is_completed({}))
        self.assertFalse(task.is_completed({"completed_at": "bad"}))
        self.assertTrue(task.is_completed({"completed_at": "1767225600000"}))
        self.assertTrue(task.is_completed({"completed_at": 123}))

    def test_fmt(self):
        self.assertEqual(task.fmt_due({}), "-")
        self.assertEqual(task.fmt_due({"due": {"timestamp": 0}}), "-")
        self.assertIn("(all-day)", task.fmt_due(
            {"due": {"timestamp": "1767225600000", "is_all_day": True}}))
        self.assertNotIn("all-day", task.fmt_due(TASK_OBJ))
        line = task.fmt_task_line(TASK_OBJ)
        self.assertIn("status=open", line)
        self.assertIn(f"members={OWNER}", line)
        done = dict(TASK_OBJ, completed_at="1767225600000")
        self.assertIn("status=completed", task.fmt_task_line(done))
        _, out, _ = run(task.print_task, done)
        for needle in ("completed_at=", "description=", "members=",
                       "creator=", "reminders=", "parent_task_guid=g0",
                       "subtask_count=2", "url="):
            self.assertIn(needle, out)
        _, out, _ = run(task.print_task, {"guid": "g2"})
        self.assertIn("status=open", out)
        self.assertNotIn("description=", out)


class TestTaskCmds(unittest.TestCase):
    def test_get_update_complete_delete(self):
        with patched(task, _feishu_api_request=task_fake()):
            _, out, _ = run(task.cmd_get, NS(task_guid="g1"), "t")
            self.assertIn("summary=写报告", out)
            _, out, _ = run(task.cmd_update,
                            NS(task_guid="g1", summary="新", description="d",
                               due="2026-01-02 10:00"), "t")
            self.assertIn("guid=g1", out)
            _, out, _ = run(task.cmd_update,
                            NS(task_guid="g1", summary=None,
                               description=None, due="2026-01-02"), "t")
            code, _, err = run_exit(task.cmd_update,
                                    NS(task_guid="g1", summary=None,
                                       description=None, due=""), "t")
            self.assertIn("nothing to update", err)
            _, out, _ = run(task.cmd_complete, NS(task_guid="g1"), "t", True)
            self.assertIn("result=open", out)  # 假返回未完成
            _, out, _ = run(task.cmd_complete, NS(task_guid="g1"), "t", False)
            _, out, _ = run(task.cmd_delete,
                            NS(task_guid="g1", confirm=True), "t")
            self.assertIn("deleted task_guid=g1", out)
            code, _, _ = run_exit(task.cmd_delete,
                                  NS(task_guid="g1", confirm=False), "t")
            self.assertEqual(code, 1)

    def test_list_fallback(self):
        other = dict(TASK_OBJ, guid="g2", members=[{"id": "ou_other"}],
                     creator={"id": "ou_other"})
        by_creator = dict(TASK_OBJ, guid="g3", members=[],
                          creator={"id": OWNER})
        fake = Fake(queue=[
            {"items": [other, TASK_OBJ], "has_more": True,
             "page_token": "p2"},
            {"items": [by_creator], "has_more": False}])
        with mock.patch.dict(os.environ, {}, clear=False), \
                patched(task, _feishu_api_request=fake):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            _, out, _ = run(task.cmd_list,
                            NS(limit=10, assignee=OWNER), "t")
        self.assertIn("matched=2 fetched=3", out)
        self.assertEqual(fake.calls[1][1]["params"]["page_token"], "p2")
        # 无匹配提示 + has_more 无 page_token 终止
        fake = Fake(queue=[{"items": [other], "has_more": True}])
        with mock.patch.dict(os.environ, {}, clear=False), \
                patched(task, _feishu_api_request=fake):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            _, out, _ = run(task.cmd_list, NS(limit=10, assignee=OWNER), "t")
        self.assertIn("matched=0", out)
        self.assertIn("FEISHU_USER_ACCESS_TOKEN", out)
        # limit 提前截断
        fake = Fake(queue=[{"items": [TASK_OBJ, by_creator],
                            "has_more": True, "page_token": "p"}])
        with mock.patch.dict(os.environ, {}, clear=False), \
                patched(task, _feishu_api_request=fake):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            _, out, _ = run(task.cmd_list, NS(limit=1, assignee=OWNER), "t")
        self.assertIn("matched=1", out)

    def test_list_search_with_user_token(self):
        def handler(args, kwargs):
            method, path = _method_path(args)
            if path.endswith("/search"):
                return {"items": [{"id": "g1"}, {"id": ""}, {"id": "gX"}],
                        "has_more": True, "page_token": "p2"}
            if path.endswith("/g1"):
                return {"task": TASK_OBJ}
            return {"task": {}}
        fake = Fake(handler=handler)
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "user-tok"}), \
                patched(task, _feishu_api_request=fake):
            _, out, err = run(task.cmd_list, NS(limit=10, assignee=OWNER), "t")
        # 第二页 search 同样返回，g1 再次命中后 matched 增长；
        # 用 limit=1 验证提前截断路径更确定：
        self.assertIn("search 服务端筛选", err)
        fake2 = Fake(handler=handler)
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "user-tok"}), \
                patched(task, _feishu_api_request=fake2):
            _, out, _ = run(task.cmd_list, NS(limit=1, assignee=OWNER), "t")
        self.assertIn("matched=1", out)
        # has_more 无 page_token 终止（详情为空任务不计入）
        seq = Fake(queue=[
            {"items": [{"id": "gX"}], "has_more": True},
            {"task": {}}])
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "user-tok"}), \
                patched(task, _feishu_api_request=seq):
            _, out, _ = run(task.cmd_list, NS(limit=5, assignee=OWNER), "t")
        self.assertIn("matched=0 fetched=1", out)
        # search 无下一页直接结束
        seq = Fake(queue=[{"items": [{"id": "g1"}], "has_more": False},
                          {"task": TASK_OBJ}])
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "user-tok"}), \
                patched(task, _feishu_api_request=seq):
            _, out, _ = run(task.cmd_list, NS(limit=5, assignee=OWNER), "t")
        self.assertIn("matched=1 fetched=1", out)

    def test_subtask(self):
        fake = task_fake()
        with patched(task, _feishu_api_request=fake):
            _, out, _ = run(task.cmd_subtask,
                            NS(parent_guid="g1", summary="子任务",
                               due="2026-01-02"), "t")
            self.assertIn("guid=g1", out)
            body = fake.calls[-1][1]["body"]
            self.assertEqual(body["members"][0]["id"], OWNER)
            self.assertIn("due", body)
        task_key = Fake(handler=route([("POST", {"task": TASK_OBJ})]))
        with patched(task, _feishu_api_request=task_key, DEFAULT_USER=""):
            _, out, err = run(task.cmd_subtask,
                              NS(parent_guid="g1", summary="子", due=""), "t")
            self.assertIn("未设置 FEISHU_OWNER_OPEN_ID", err)
            self.assertNotIn("members", task_key.calls[-1][1]["body"])

    def test_subprocess_env_and_create(self):
        with mock.patch.dict(os.environ, {"PYTHONPATH": "/x"}):
            env = task._subprocess_env()
            self.assertTrue(env["PYTHONPATH"].endswith(os.pathsep + "/x"))
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PYTHONPATH", None)
            env = task._subprocess_env()
            self.assertNotIn(os.pathsep, env["PYTHONPATH"])
        calls = []
        def fake_run(cmd, env=None):
            calls.append(cmd)
            return NS(returncode=3)
        with patched(task, subprocess=NS(run=fake_run)):
            code, _, _ = run_exit(task.cmd_create,
                                  NS(summary="s", description="d",
                                     due="2026-01-02",
                                     remind_minutes_before=30,
                                     assignee=OWNER), "t")
            self.assertEqual(code, 3)
            code, _, _ = run_exit(task.cmd_create,
                                  NS(summary="s", description="", due="",
                                     remind_minutes_before=None,
                                     assignee=""), "t")
        self.assertIn("--remind-minutes-before", calls[0])
        self.assertNotIn("--description", calls[1])

    def test_main(self):
        cases = [
            ["get", "g1"], ["list", "--limit", "5"],
            ["update", "g1", "--summary", "新"],
            ["complete", "g1"], ["reopen", "g1"],
            ["delete", "g1", "--confirm"],
            ["subtask", "g1", "--summary", "子"],
        ]
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            for argv in cases:
                out, _ = main_out(task, argv, api=task_fake())
                self.assertTrue(out, argv)
            with patched(task, subprocess=NS(
                    run=lambda cmd, env=None: NS(returncode=0))):
                code, _, _ = main_exit(
                    task, ["create", "--summary", "s"], api=task_fake())
                self.assertEqual(code, 0)
            code, _, _ = main_exit(task, ["get", "g1"], api=task_fake(),
                                   tk=fe(code=1))
            self.assertEqual(code, 1)
            code, _, _ = main_exit(task, [], api=task_fake())
            self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# wiki
# ---------------------------------------------------------------------------
SPACE = {"space_id": "sp1", "name": "知识库", "space_type": "team",
         "description": "说明"}
NODE = {"node_token": "n1", "title": "节点", "obj_type": "docx",
        "obj_token": "doc1", "space_id": "sp1", "parent_node_token": "",
        "has_child": True, "url": "https://x/wiki/n1"}


def wiki_fake(spaces=None, node=None, extra_routes=()):
    routes = list(extra_routes) + [
        ("GET /wiki/v2/spaces/get_node", {"node": NODE if node is None else node}),
        ("GET /wiki/v2/spaces/sp1/nodes", {"items": [NODE]}),
        ("POST /wiki/v2/spaces/sp1/nodes/n1/update_title", {}),
        ("POST /wiki/v2/spaces/sp1/nodes/n1/move", {}),
        ("POST /wiki/v2/spaces/sp1/nodes", {"node": NODE}),
        ("POST /wiki/v1/nodes/search",
         {"items": [{"node_id": "n1", "title": "节点", "obj_type": "docx",
                     "obj_token": "doc1", "space_id": "sp1",
                     "url": "https://x"}]}),
        ("GET /wiki/v2/spaces",
         {"items": [SPACE] if spaces is None else spaces}),
    ]
    return Fake(handler=route(routes))


class TestWiki(unittest.TestCase):
    def test_fail_and_api(self):
        code, _, err = run_exit(wiki.fail, "list",
                                {"code": 1, "msg": "bad", "log_id": "l"})
        self.assertEqual(code, 1)
        with patched(wiki, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(wiki.api("t", "GET", "/x"), {"a": 1})
        with patched(wiki, _feishu_api_request=Fake(queue=[fe()])):
            run_exit(wiki.api, "t", "GET", "/x", what="list")

    def test_print_helpers(self):
        _, out, _ = run(wiki.print_space, SPACE)
        self.assertIn("description=说明", out)
        _, out, _ = run(wiki.print_space, {"space_id": "s"})
        self.assertNotIn("description", out)
        _, out, _ = run(wiki.print_node, NODE)
        self.assertIn("url=https://x/wiki/n1", out)
        _, out, _ = run(wiki.print_node, {"node_token": "n"})
        self.assertNotIn("url=", out)

    def test_resolve_space_id(self):
        self.assertEqual(wiki.resolve_space_id("t", "spX"), "spX")
        with patched(wiki, _feishu_api_request=wiki_fake()):
            result, _, err = run(wiki.resolve_space_id, "t", "")
            self.assertEqual(result, "sp1")
            self.assertIn("唯一可见空间", err)
        with patched(wiki, _feishu_api_request=wiki_fake(spaces=[])):
            code, _, err = run_exit(wiki.resolve_space_id, "t", "")
            self.assertIn("没有可见的知识库空间", err)
        two = [SPACE, dict(SPACE, space_id="sp2", name="二")]
        with patched(wiki, _feishu_api_request=wiki_fake(spaces=two)):
            code, _, err = run_exit(wiki.resolve_space_id, "t", "")
            self.assertIn("多个可见空间", err)
            self.assertIn("sp2", err)

    def test_spaces_nodes_get(self):
        with patched(wiki, _feishu_api_request=wiki_fake()):
            self.assertEqual(wiki.list_spaces("t"), [SPACE])
            self.assertEqual(wiki.get_node("t", "n1"), NODE)
            _, out, _ = run(wiki.cmd_spaces, "t")
            self.assertIn("共 1 个可见空间", out)
            _, out, _ = run(wiki.cmd_nodes, "t",
                            NS(space_id="sp1", parent_node_token="n0"))
            self.assertIn("共 1 个节点", out)
            _, out, _ = run(wiki.cmd_get, "t", NS(node_token="n1"))
            self.assertIn("raw_content", out)
        with patched(wiki, _feishu_api_request=wiki_fake(spaces=[])):
            _, out, _ = run(wiki.cmd_spaces, "t")
            self.assertIn("0 个", out)
        empty_nodes = wiki_fake(extra_routes=[
            ("GET /wiki/v2/spaces/sp1/nodes", {"items": []})])
        with patched(wiki, _feishu_api_request=empty_nodes):
            _, out, _ = run(wiki.cmd_nodes, "t",
                            NS(space_id="sp1", parent_node_token="n0"))
            self.assertIn("父节点 n0 下为空", out)
            _, out, _ = run(wiki.cmd_nodes, "t",
                            NS(space_id="sp1", parent_node_token=""))
            self.assertIn("下没有节点。", out)
        with patched(wiki, _feishu_api_request=wiki_fake(node={})):
            code, _, err = run_exit(wiki.cmd_get, "t", NS(node_token="n1"))
            self.assertIn("未返回节点信息", err)
        sheet = dict(NODE, obj_type="sheet")
        with patched(wiki, _feishu_api_request=wiki_fake(node=sheet)):
            _, out, _ = run(wiki.cmd_get, "t", NS(node_token="n1"))
            self.assertIn("obj_type=sheet", out)
        no_token = dict(NODE, obj_token="")
        with patched(wiki, _feishu_api_request=wiki_fake(node=no_token)):
            _, out, _ = run(wiki.cmd_get, "t", NS(node_token="n1"))
            self.assertNotIn("读节点内容", out)

    def test_search(self):
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "ut"}), \
                patched(wiki, _feishu_api_request=wiki_fake()):
            _, out, err = run(wiki.cmd_search, "t",
                              NS(keyword="节点", space_id="sp1"))
            self.assertIn("搜到 1 个节点", out)
            self.assertIn("FEISHU_USER_ACCESS_TOKEN", err)
        empty = wiki_fake(extra_routes=[
            ("POST /wiki/v1/nodes/search", {"items": []})])
        with mock.patch.dict(os.environ, {}, clear=False), \
                patched(wiki, _feishu_api_request=empty):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            _, out, err = run(wiki.cmd_search, "t",
                              NS(keyword="x", space_id=""))
            self.assertIn("没有搜到节点", out)
            self.assertIn("tenant token", err)
        failing = Fake(queue=[fe(code=99991672, msg="no perm")])
        with mock.patch.dict(os.environ, {}, clear=False), \
                patched(wiki, _feishu_api_request=failing):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            code, _, err = run_exit(wiki.cmd_search, "t",
                                    NS(keyword="x", space_id=""))
            self.assertIn("只支持 user_access_token", err)
        with mock.patch.dict(os.environ,
                             {"FEISHU_USER_ACCESS_TOKEN": "ut"}), \
                patched(wiki, _feishu_api_request=Fake(queue=[fe(code=1)])):
            code, _, err = run_exit(wiki.cmd_search, "t",
                                    NS(keyword="x", space_id=""))
            self.assertIn("search failed", err)
            self.assertNotIn("OAuth", err)

    def test_create_rename_move(self):
        with patched(wiki, _feishu_api_request=wiki_fake()):
            _, out, _ = run(wiki.cmd_create, "t",
                            NS(space_id="sp1", title="新节点",
                               parent_node_token="n0", obj_type="docx"))
            self.assertIn("node_token=n1", out)
            _, out, _ = run(wiki.cmd_create, "t",
                            NS(space_id="sp1", title="x",
                               parent_node_token="", obj_type="sheet"))
            code, _, err = run_exit(wiki.cmd_create, "t",
                                    NS(space_id="sp1", title="x",
                                       parent_node_token="",
                                       obj_type="file"))
            self.assertIn("--obj-type 只能是", err)
            _, out, _ = run(wiki.cmd_rename, "t",
                            NS(node_token="n1", title="新名"))
            self.assertIn("renamed node_token=n1", out)
            _, out, _ = run(wiki.cmd_move, "t",
                            NS(node_token="n1", space_id="sp2",
                               parent_node_token="n9"))
            self.assertIn("parent n9", out)
            _, out, _ = run(wiki.cmd_move, "t",
                            NS(node_token="n1", space_id="sp2",
                               parent_node_token=""))
            self.assertIn("顶级", out)
        no_space = wiki_fake(node=dict(NODE, space_id=""))
        with patched(wiki, _feishu_api_request=no_space):
            code, _, err = run_exit(wiki.cmd_rename, "t",
                                    NS(node_token="n1", title="x"))
            self.assertIn("无法重命名", err)
            code, _, err = run_exit(wiki.cmd_move, "t",
                                    NS(node_token="n1", space_id="sp2",
                                       parent_node_token=""))
            self.assertIn("无法移动", err)

    def test_main(self):
        cases = [
            ["spaces"], ["nodes", "--space-id", "sp1"], ["nodes"],
            ["get", "n1"], ["search", "节点"],
            ["create", "--space-id", "sp1", "--title", "x"],
            ["rename", "n1", "新名"],
            ["move", "n1", "--space-id", "sp2"],
        ]
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("FEISHU_USER_ACCESS_TOKEN", None)
            for argv in cases:
                out, _ = main_out(wiki, argv, api=wiki_fake())
                self.assertTrue(out, argv)
            code, _, _ = main_exit(wiki, ["spaces"], api=wiki_fake(),
                                   tk=fe(code=1))
            self.assertEqual(code, 1)
            code, _, _ = main_exit(wiki, [], api=wiki_fake())
            self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# forward
# ---------------------------------------------------------------------------
MSG = {"message_id": "om_new", "chat_id": DM, "msg_type": "text",
       "root_id": "om_root", "parent_id": "om_p", "create_time": "1",
       "message_app_link": "https://x",
       "body": {"content": '{"text": "hi"}'}}


def forward_fake(extra_routes=()):
    routes = list(extra_routes) + [
        ("POST /im/v1/messages/merge_forward",
         {"message": MSG, "invalid_message_id_list": ["om_bad"]}),
        ("POST /im/v1/messages/om1/forward", MSG),
        ("GET /im/v1/messages/om1", {"items": [MSG]}),
        ("DELETE /im/v1/messages/om1", {}),
    ]
    return Fake(handler=route(routes))


class TestForward(unittest.TestCase):
    def test_api_wrapper(self):
        with patched(forward, _feishu_api_request=Fake(queue=[{"a": 1}])):
            self.assertEqual(forward.api("t", "GET", "/x"), {"a": 1})
        with patched(forward, _feishu_api_request=Fake(queue=[fe()])):
            run_exit(forward.api, "t", "GET", "/x", what="forward")

    def test_print_message(self):
        _, out, _ = run(forward.print_message, MSG)
        self.assertIn("message_id=om_new", out)
        self.assertIn("content=", out)
        _, out, _ = run(forward.print_message, {"message_id": "om2"})
        self.assertEqual(out.strip(), "message_id=om2")
        long_msg = {"message_id": "om3", "body": {"content": "x" * 500}}
        _, out, _ = run(forward.print_message, long_msg)
        self.assertLess(len(out), 400)

    def test_main_forward_merge(self):
        fake = forward_fake()
        out, _ = main_out(forward, ["forward", "om1", "--receive-id", DM,
                                    "--uuid", "u1"], api=fake)
        self.assertIn("forwarded:", out)
        self.assertEqual(fake.calls[0][1]["params"]["uuid"], "u1")
        # 默认接收方 + 自动 uuid
        fake = forward_fake()
        out, _ = main_out(forward, ["forward", "om1"], api=fake)
        self.assertTrue(fake.calls[0][1]["params"]["uuid"])
        self.assertEqual(fake.calls[0][1]["body"], {"receive_id": DM})
        out, err = main_out(forward, ["merge-forward", "om1", "om2",
                                      "--receive-id-type", "open_id",
                                      "--receive-id", OWNER],
                            api=forward_fake())
        self.assertIn("merge-forwarded:", out)
        self.assertIn("无法转发的原消息", err)
        clean = forward_fake(extra_routes=[
            ("POST /im/v1/messages/merge_forward", {"message": MSG})])
        out, err = main_out(forward, ["merge-forward", "om1"], api=clean)
        self.assertNotIn("无法转发", err)
        # 转发响应无 message_id
        bare = forward_fake(extra_routes=[
            ("POST /im/v1/messages/om1/forward", {})])
        out, _ = main_out(forward, ["forward", "om1"], api=bare)
        self.assertIn("message_id=None", out)

    def test_main_get_recall_errors(self):
        out, _ = main_out(forward, ["get", "om1"], api=forward_fake())
        self.assertIn("message_id=om_new", out)
        empty = forward_fake(extra_routes=[
            ("GET /im/v1/messages/om1", {"items": []})])
        out, _ = main_out(forward, ["get", "om1"], api=empty)
        self.assertIn('"items": []', out)
        dict_items = forward_fake(extra_routes=[
            ("GET /im/v1/messages/om1", {"items": MSG})])
        out, _ = main_out(forward, ["get", "om1"], api=dict_items)
        self.assertIn("message_id=om_new", out)
        out, _ = main_out(forward, ["recall", "om1"], api=forward_fake())
        self.assertIn("recalled message_id=om1", out)
        with patched(forward, DEFAULT_CHAT_ID=""):
            code, _, err = main_exit(forward, ["forward", "om1"],
                                     api=forward_fake())
            self.assertIn("未指定接收方", err)
        code, _, _ = main_exit(forward, ["get", "om1"], api=forward_fake(),
                               tk=fe(code=1))
        self.assertEqual(code, 1)
        code, _, _ = main_exit(forward, ["forward", "om1",
                                         "--receive-id-type", "bad"],
                               api=forward_fake())
        self.assertEqual(code, 2)
        code, _, _ = main_exit(forward, [], api=forward_fake())
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# read_history
# ---------------------------------------------------------------------------
class TestReadHistoryPure(unittest.TestCase):
    def test_parse_and_fmt_time(self):
        ts = read_history.parse_time("2026-01-01 08:00")
        self.assertEqual(read_history.fmt_time(ts * 1000),
                         "2026-01-01 08:00:00")
        self.assertEqual(read_history.fmt_time(str(ts * 1000)),
                         "2026-01-01 08:00:00")
        self.assertEqual(read_history.fmt_time("bad"), "bad")
        self.assertEqual(read_history.fmt_time(None), "None")

    def test_summarize_post(self):
        post = {"zh_cn": {"title": "标题", "content": [
            [{"tag": "text", "text": "你好"},
             {"tag": "a", "text": "链接", "href": "https://x"},
             {"tag": "at", "user_id": OWNER},
             {"tag": "img"}, {"tag": "media"}, {"tag": "unknown"}],
            [{"tag": "a", "href": "https://y"}],
            [{"tag": "text", "text": "  "}],
        ]}}
        text = read_history.summarize_post(post)
        self.assertIn("标题：标题", text)
        self.assertIn("你好链接", text)
        self.assertIn(f"@{OWNER}", text)
        self.assertIn("[图片][媒体]", text)
        self.assertIn("https://y", text)
        en = {"en_us": {"title": "", "content": [[{"tag": "text",
                                                    "text": "hi"}]]}}
        self.assertEqual(read_history.summarize_post(en), "hi")
        plain = {"content": [[{"tag": "text", "text": "plain"}]]}
        self.assertEqual(read_history.summarize_post(plain), "plain")
        self.assertEqual(read_history.summarize_post({}), "[富文本消息]")

    def test_summarize_types(self):
        cases = [
            ("text", '{"text": "hi"}', "hi"),
            ("image", '{"image_key": "k"}', "[图片 image_key=k]"),
            ("file", '{"file_name": "a.pdf", "file_key": "k"}',
             "[文件 a.pdf file_key=k]"),
            ("audio", '{"file_key": "k"}', "[语音 file_key=k]"),
            ("video", '{"file_name": "v.mp4", "file_key": "k"}',
             "[视频 v.mp4 file_key=k]"),
            ("media", '{"file_key": "k"}', "[视频 file_key=k]"),
            ("sticker", '{"file_key": "k"}', "[表情 file_key=k]"),
            ("interactive", '{"title": "卡"}', "[卡片 卡]"),
            ("interactive",
             '{"header": {"title": {"content": "头"}}}', "[卡片 头]"),
            ("interactive", "{}", "[卡片消息]"),
            ("share_chat", '{"chat_id": "oc1"}', "[分享群聊 chat_id=oc1]"),
            ("share_user", '{"user_id": "ou1"}', "[分享名片 user_id=ou1]"),
            ("unknown", '{"a": 1}', '[unknown] {"a": 1}'),
            ("text", "not json", "not json"),
            ("text", "", ""),
        ]
        for msg_type, raw, expected in cases:
            self.assertEqual(read_history.summarize(msg_type, raw), expected,
                             msg_type)
        post_raw = json.dumps({"zh_cn": {"title": "t", "content": []}})
        self.assertIn("标题：t", read_history.summarize("post", post_raw))


def history_item(mid="om1", text="你好", sender_name="主人",
                 sender_type="user", msg_type="text", create_time=1767225600000):
    return {"message_id": mid, "msg_type": msg_type,
            "create_time": create_time,
            "sender": {"id": OWNER, "sender_name": sender_name,
                       "sender_type": sender_type},
            "body": {"content": json.dumps({"text": text},
                                           ensure_ascii=False)}}


class TestReadHistoryMain(unittest.TestCase):
    def test_main_basic_and_pagination(self):
        fake = Fake(queue=[
            {"items": [history_item("om2", "第二")], "has_more": True,
             "page_token": "p2"},
            {"items": [history_item("om1", "第一")], "has_more": False}])
        out, _ = main_out(read_history,
                          ["oc1", "--limit", "2",
                           "--start", "2026-01-01 00:00",
                           "--end", "2026-01-02 00:00"],
                          api=fake, api_attr="api_request")
        self.assertIn("共 2 条", out)
        self.assertIn("主人 (user)", out)
        self.assertIn("total: 2", out)
        self.assertIn("page_token", fake.calls[1][1]["params"])
        self.assertIn("start_time", fake.calls[0][1]["params"])
        self.assertIn("end_time", fake.calls[0][1]["params"])

    def test_main_json_and_sender_variants(self):
        post = history_item("om9", msg_type="post")
        post["body"] = {"content": json.dumps(
            {"zh_cn": {"title": "标题", "content": [
                [{"tag": "text", "text": "段落"}]]}}, ensure_ascii=False)}
        no_name = history_item("om8")
        no_name["sender"] = {"id": "ou_x"}
        anon = history_item("om7")
        anon["sender"] = {}
        fake = Fake(queue=[{"items": [post, no_name, anon],
                            "has_more": False}])
        out, _ = main_out(read_history, [], api=fake, api_attr="api_request")
        self.assertIn(f"chat_id={DM}", out)
        self.assertIn("标题：标题", out)
        self.assertIn("    段落", out)
        self.assertIn("ou_x", out)
        self.assertIn("? [text]", out)
        fake = Fake(queue=[{"items": [history_item()], "has_more": False}])
        out, _ = main_out(read_history, ["oc1", "--json"], api=fake,
                          api_attr="api_request")
        self.assertEqual(json.loads(out)[0]["message_id"], "om1")

    def test_main_errors(self):
        with patched(read_history, DEFAULT_CHAT_ID=""):
            code, _, err = main_exit(read_history, [], api=Fake(),
                                     api_attr="api_request")
            self.assertIn("未指定会话", err)
        code, _, err = main_exit(read_history, ["oc1", "--limit", "0"],
                                 api=Fake(), api_attr="api_request")
        self.assertIn("--limit 须为正整数", err)
        code, _, _ = main_exit(read_history, ["oc1"], api=Fake(),
                               api_attr="api_request", tk=fe(code=1))
        self.assertEqual(code, 1)
        code, _, err = main_exit(
            read_history, ["oc1"], api=Fake(queue=[fe()]),
            api_attr="api_request")
        self.assertIn("list messages", err)
        code, _, _ = main_exit(read_history, ["oc1", "--limit", "x"],
                               api=Fake(), api_attr="api_request")
        self.assertEqual(code, 2)


# ---------------------------------------------------------------------------
# group_assistant
# ---------------------------------------------------------------------------
class GroupAssistantBase(unittest.TestCase):
    def setUp(self):
        fd, self.db_path = tempfile.mkstemp(
            prefix="ga-test-", suffix=".db", dir=harness.TMP)
        os.close(fd)
        os.unlink(self.db_path)
        patcher = mock.patch.object(group_assistant, "DB_PATH", self.db_path)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(lambda: os.path.exists(self.db_path)
                        and os.unlink(self.db_path))


def trigger_msg(parent_id=""):
    return {"message_id": "om_trig", "chat_id": "oc1", "msg_type": "text",
            "parent_id": parent_id,
            "sender": {"id": OWNER, "sender_name": "主人",
                       "sender_type": "user"},
            "mentions": [{"id": BOT, "name": "机器人"},
                         {"key": "ou_x", "name": "某人"}],
            "body": {"content": '{"text": "@机器人 做纪要"}'}}


class TestGroupAssistantDb(GroupAssistantBase):
    def test_connect_and_now(self):
        conn = group_assistant._connect()
        try:
            tables = {r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        finally:
            conn.close()
        self.assertTrue({"group_minutes_notice", "minutes_cache",
                         "task_created"} <= tables)
        self.assertGreater(group_assistant._now_ms(), 0)

    def test_notice(self):
        self.assertEqual(group_assistant.cmd_notice_check(
            NS(chat_id="oc1")), 1)
        self.assertEqual(group_assistant.cmd_notice_mark(
            NS(chat_id="oc1")), 0)
        self.assertEqual(group_assistant.cmd_notice_check(
            NS(chat_id="oc1")), 0)
        # 重复 mark 覆盖不报错
        self.assertEqual(group_assistant.cmd_notice_mark(
            NS(chat_id="oc1")), 0)

    def test_cache(self):
        self.assertEqual(group_assistant.cmd_cache_get(
            NS(chat_id="oc1", window_key="w1")), 1)
        with mock.patch.object(sys, "stdin", io.StringIO("纪要内容")):
            self.assertEqual(group_assistant.cmd_cache_put(
                NS(chat_id="oc1", window_key="w1")), 0)
        result, out, _ = run(group_assistant.cmd_cache_get,
                             NS(chat_id="oc1", window_key="w1"))
        self.assertEqual(result, 0)
        self.assertIn("纪要内容", out)
        self.assertIn("分钟前已生成", out)
        with mock.patch.object(sys, "stdin", io.StringIO("  ")):
            result, _, err = run(group_assistant.cmd_cache_put,
                                 NS(chat_id="oc1", window_key="w2"))
            self.assertEqual(result, 1)
            self.assertIn("stdin 为空", err)
        # 过期缓存
        conn = group_assistant._connect()
        conn.execute("UPDATE minutes_cache SET created_at_ms=?",
                     (group_assistant._now_ms()
                      - group_assistant.CACHE_TTL_MS - 1,))
        conn.commit()
        conn.close()
        self.assertEqual(group_assistant.cmd_cache_get(
            NS(chat_id="oc1", window_key="w1")), 1)

    def test_task_dedup(self):
        self.assertEqual(group_assistant.cmd_task_dedup_check(
            NS(message_id="om1")), 1)
        self.assertEqual(group_assistant.cmd_task_dedup_record(
            NS(message_id="om1", task_guid="g1")), 0)
        result, out, _ = run(group_assistant.cmd_task_dedup_check,
                             NS(message_id="om1"))
        self.assertEqual((result, out.strip()), (0, "g1"))


class TestGroupAssistantApi(GroupAssistantBase):
    def test_get_and_summarize(self):
        with patched(group_assistant,
                     api_request=Fake(queue=[trigger_msg()])):
            self.assertEqual(group_assistant._get_message("t", "om1")
                             ["message_id"], "om_trig")
        self.assertEqual(group_assistant._summarize_item(trigger_msg()),
                         "@机器人 做纪要")

    def test_trigger_info_no_parent(self):
        with patched(group_assistant,
                     api_request=Fake(queue=[trigger_msg()]),
                     get_tenant_access_token=lambda: "t"):
            result, out, _ = run(group_assistant.cmd_trigger_info,
                                 NS(message_id="om_trig"))
        self.assertEqual(result, 0)
        data = json.loads(out)
        self.assertEqual(data["sender_open_id"], OWNER)
        self.assertEqual(data["mentions"][0]["open_id"], BOT)
        self.assertEqual(data["mentions"][1]["open_id"], "ou_x")
        self.assertIsNone(data["parent"])

    def test_trigger_info_with_parent(self):
        parent = {"message_id": "om_parent", "msg_type": "text",
                  "sender": {"id": "ou_other"},
                  "body": {"content": '{"text": "原消息"}'}}
        fake = Fake(queue=[trigger_msg(parent_id="om_parent"), parent])
        with patched(group_assistant, api_request=fake,
                     get_tenant_access_token=lambda: "t"):
            _, out, _ = run(group_assistant.cmd_trigger_info,
                            NS(message_id="om_trig"))
        data = json.loads(out)
        self.assertEqual(data["parent"]["text"], "原消息")
        self.assertEqual(data["parent"]["sender_name"], "ou_other")

    def test_trigger_info_parent_edge(self):
        # parent 与自身相同不取
        fake = Fake(queue=[trigger_msg(parent_id="om_trig")])
        with patched(group_assistant, api_request=fake,
                     get_tenant_access_token=lambda: "t"):
            _, out, _ = run(group_assistant.cmd_trigger_info,
                            NS(message_id="om_trig"))
        self.assertIsNone(json.loads(out)["parent"])
        self.assertEqual(len(fake.calls), 1)
        # parent 取失败 / 返回空
        for second in (fe(code=1, msg="gone"), {}):
            fake = Fake(queue=[trigger_msg(parent_id="om_p"), second])
            with patched(group_assistant, api_request=fake,
                         get_tenant_access_token=lambda: "t"):
                _, out, _ = run(group_assistant.cmd_trigger_info,
                                NS(message_id="om_trig"))
            self.assertIsNone(json.loads(out)["parent"])

    def test_trigger_info_errors(self):
        def raise_tk():
            raise fe(code=1, msg="bad app")
        with patched(group_assistant, get_tenant_access_token=raise_tk):
            code, _, _ = run_exit(group_assistant.cmd_trigger_info,
                                  NS(message_id="om1"))
            self.assertEqual(code, 1)
        with patched(group_assistant,
                     api_request=Fake(queue=[fe()]),
                     get_tenant_access_token=lambda: "t"):
            code, _, err = run_exit(group_assistant.cmd_trigger_info,
                                    NS(message_id="om1"))
            self.assertIn("get message", err)

    def test_fetch_history(self):
        items_p1 = [history_item("om2", create_time=2000),
                    history_item("om3", create_time=3000)]
        items_p2 = [history_item("om1", create_time=1000)]
        fake = Fake(queue=[
            {"items": items_p1, "has_more": True, "page_token": "p2"},
            {"items": items_p2, "has_more": False}])
        with patched(group_assistant, api_request=fake,
                     get_tenant_access_token=lambda: "t"):
            items = group_assistant.fetch_history("oc1", 10, 100, 200)
        self.assertEqual([i["message_id"] for i in items],
                         ["om1", "om2", "om3"])  # 正序
        params = fake.calls[0][1]["params"]
        self.assertEqual(params["start_time"], "100")
        self.assertEqual(params["end_time"], "200")
        self.assertEqual(fake.calls[1][1]["params"]["page_token"], "p2")
        # limit 截断 + 无时间窗
        fake = Fake(queue=[{"items": items_p1, "has_more": True,
                            "page_token": "p2"}])
        with patched(group_assistant, api_request=fake,
                     get_tenant_access_token=lambda: "t"):
            items = group_assistant.fetch_history("oc1", 1)
        self.assertEqual(len(items), 1)
        self.assertNotIn("start_time", fake.calls[0][1]["params"])

    def test_cmd_history(self):
        fake = Fake(queue=[{"items": [history_item()], "has_more": False}])
        with patched(group_assistant, api_request=fake,
                     get_tenant_access_token=lambda: "t"):
            result, out, _ = run(group_assistant.cmd_history,
                                 NS(chat_id="oc1", limit=999,
                                    since="2026-01-01 00:00",
                                    until="2026-01-02 00:00"))
        self.assertEqual(result, 0)
        self.assertEqual(json.loads(out)[0]["message_id"], "om1")
        self.assertEqual(fake.calls[0][1]["params"]["page_size"], 50)
        # 默认窗口（今天 0 点）+ limit 下限
        captured = {}
        def fake_fetch(chat_id, limit, start_s, end_s):
            captured.update(limit=limit, start_s=start_s, end_s=end_s)
            return []
        with patched(group_assistant, fetch_history=fake_fetch):
            result, out, _ = run(group_assistant.cmd_history,
                                 NS(chat_id="oc1", limit=0, since="",
                                    until=""))
        self.assertEqual(captured["limit"], 1)
        self.assertIsNotNone(captured["start_s"])
        self.assertIsNone(captured["end_s"])
        with patched(group_assistant, fetch_history=Fake(queue=[fe()])):
            code, _, err = run_exit(group_assistant.cmd_history,
                                    NS(chat_id="oc1", limit=10, since="",
                                       until=""))
            self.assertIn("list messages", err)


class TestPrecompress(GroupAssistantBase):
    def item(self, **kw):
        base = history_item()
        base.update(kw)
        return base

    def test_all_kinds(self):
        items = [
            self.item(message_id="a",
                      sender={"id": BOT, "sender_type": "app"}),
            self.item(message_id="b", msg_type="system"),
            self.item(message_id="c", deleted=True),
            self.item(message_id="d", msg_type="sticker", thread_id="th1"),
            self.item(message_id="e", msg_type="image",
                      body={"content": '{"image_key": "k"}'}),
            self.item(message_id="f", msg_type="post",
                      body={"content": json.dumps(
                          {"zh_cn": {"title": "标题", "content": [
                              [{"tag": "text", "text": "首段"}],
                              [{"tag": "text", "text": "次段"}]]}},
                          ensure_ascii=False)}),
            self.item(message_id="g",
                      body={"content": json.dumps(
                          {"text": "长" * 300}, ensure_ascii=False)}),
            self.item(message_id="h", create_time="bad",
                      sender={"id": "ou_x"}),
            self.item(message_id="i", msg_type="post",
                      body={"content": "{}"}),
        ]
        lines, stats = group_assistant.precompress(items)
        self.assertEqual(stats["total"], 9)
        self.assertEqual(stats["dropped_app"], 1)
        self.assertEqual(stats["dropped_system"], 1)
        self.assertEqual(stats["dropped_deleted"], 1)
        self.assertEqual(stats["stickers"], 1)
        self.assertEqual(stats["media_placeholders"], 1)
        self.assertEqual(stats["thread_noted"], 1)
        self.assertTrue(stats["truncated"])
        self.assertEqual(stats["kept"], 6)
        joined = "\n".join(lines)
        self.assertIn("[表情]", joined)
        self.assertIn("标题：标题 首段", joined)
        self.assertNotIn("次段", joined)
        self.assertIn("…", joined)
        self.assertIn("??:??", joined)
        self.assertIn("[富文本消息]", joined)

    def test_empty_and_cmd(self):
        lines, stats = group_assistant.precompress([])
        self.assertEqual((lines, stats["kept"]), ([], 0))
        payload = json.dumps([history_item()], ensure_ascii=False)
        with mock.patch.object(sys, "stdin", io.StringIO(payload)):
            result, out, _ = run(group_assistant.cmd_precompress, NS())
        self.assertEqual(result, 0)
        self.assertIn("---STATS---", out)
        with mock.patch.object(sys, "stdin", io.StringIO("not json")):
            result, _, err = run(group_assistant.cmd_precompress, NS())
            self.assertEqual(result, 1)
            self.assertIn("不是合法 JSON", err)
        with mock.patch.object(sys, "stdin", io.StringIO('{"a": 1}')):
            result, _, err = run(group_assistant.cmd_precompress, NS())
            self.assertEqual(result, 1)
            self.assertIn("不是 JSON 数组", err)
        with mock.patch.object(sys, "stdin", io.StringIO("")):
            result, out, _ = run(group_assistant.cmd_precompress, NS())
            self.assertEqual(result, 0)


class TestGroupAssistantMain(GroupAssistantBase):
    def test_main_db_cmds(self):
        code, _, _ = main_exit(group_assistant, ["notice-check", "oc1"])
        self.assertEqual(code, 1)
        code, _, _ = main_exit(group_assistant, ["notice-mark", "oc1"])
        self.assertEqual(code, 0)
        code, _, _ = main_exit(group_assistant, ["notice-check", "oc1"])
        self.assertEqual(code, 0)
        code, _, _ = main_exit(group_assistant,
                               ["cache-put", "oc1", "w1"], stdin="纪要")
        self.assertEqual(code, 0)
        code, out, _ = main_exit(group_assistant, ["cache-get", "oc1", "w1"])
        self.assertEqual(code, 0)
        self.assertIn("纪要", out)
        code, _, _ = main_exit(group_assistant,
                               ["task-dedup-record", "om1", "g1"])
        self.assertEqual(code, 0)
        code, out, _ = main_exit(group_assistant,
                                 ["task-dedup-check", "om1"])
        self.assertEqual(out.strip(), "g1")
        payload = json.dumps([history_item()], ensure_ascii=False)
        code, out, _ = main_exit(group_assistant, ["precompress"],
                                 stdin=payload)
        self.assertEqual(code, 0)
        self.assertIn("---STATS---", out)

    def test_main_api_cmds(self):
        fake = Fake(queue=[trigger_msg()])
        code, out, _ = main_exit(group_assistant,
                                 ["trigger-info", "om_trig"],
                                 api=fake, api_attr="api_request")
        self.assertEqual(code, 0)
        self.assertIn("om_trig", out)
        fake = Fake(queue=[{"items": [history_item()], "has_more": False}])
        code, out, _ = main_exit(group_assistant,
                                 ["history", "oc1", "--limit", "5"],
                                 api=fake, api_attr="api_request")
        self.assertEqual(code, 0)
        self.assertIn("om1", out)
        code, _, _ = main_exit(group_assistant, [])
        self.assertEqual(code, 2)


if __name__ == "__main__":
    unittest.main()
