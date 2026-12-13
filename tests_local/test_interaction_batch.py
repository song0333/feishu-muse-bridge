"""交互第一批：链接卡 SSRF/og/卡结构、终卡动作/追问/折叠、
answer_action 入队与 stop、阶段说明普通文本。"""
import harness  # noqa: F401  必须先于生产模块

import json
import os
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))

from feishu_bridge.core import progress_card
from feishu_bridge.tools import fast_path, link_card


class LinkCardTest(unittest.TestCase):
    def test_ssrf_blocks(self):
        for url in ("ftp://example.com/x", "http://127.0.0.1/x",
                    "http://169.254.169.254/latest/meta-data",
                    "http://10.0.0.1/", "https://user:pw@example.com/"):
            with self.assertRaises(ValueError, msg=url):
                link_card.validate_url(url)

    def test_parse_og(self):
        html_doc = ('<html><head><title>T</title>'
                    '<meta property="og:title" content="标题">'
                    '<meta property="og:description" content="摘要">'
                    '<meta property="og:image" content="/c.png">'
                    '<meta property="og:site_name" content="站点">'
                    '</head></html>')
        meta = link_card.parse_og(html_doc, "https://example.com/a")
        self.assertEqual(meta["title"], "标题")
        self.assertEqual(meta["image"], "https://example.com/c.png")
        self.assertEqual(meta["site"], "站点")

    def test_build_cards(self):
        single = link_card.build_link_card([{
            "url": "https://e.com", "title": "题", "description": "摘",
            "image_key": "img_1", "site": "站"}])
        el = single["body"]["elements"][0]
        self.assertEqual(el["tag"], "interactive_container")
        self.assertEqual(el["behaviors"][0]["type"], "open_url")
        self.assertEqual(el["elements"][0]["tag"], "img")
        multi = link_card.build_link_card([
            {"url": "https://a.com", "title": "A", "description": "",
             "image_key": "", "site": "a"},
            {"url": "https://b.com", "title": "B", "description": "",
             "image_key": "", "site": "b"}])
        tags = [e["tag"] for e in multi["body"]["elements"]]
        self.assertEqual(tags, ["interactive_container", "hr",
                                "interactive_container"])

    def test_fetch_degrades(self):
        with mock.patch.object(
                link_card, "_fetch",
                side_effect=ValueError("x")):
            meta = link_card.fetch_link_meta(
                "https://example.com/some-article-title")
        # 回落用路径关键段做标题，绝不裸域名。
        self.assertEqual(meta["title"], "some article title")
        self.assertEqual(meta["image"], "")
        self.assertEqual(meta["site"], "example.com")
        card = link_card.build_link_card([dict(meta, image_key="")])
        contents = [e["content"] for e in
                    card["body"]["elements"][0]["elements"]]
        self.assertIn("**some article title**", contents)
        self.assertEqual(
            sum(c.count("example.com") for c in contents), 1)

    def test_github_repo_meta(self):
        api = {"description": "AI chat components",
               "stargazers_count": 1234, "language": "Vue"}
        with mock.patch.object(link_card, "_fetch_json",
                               return_value=api):
            meta = link_card.fetch_link_meta(
                "https://github.com/opentiny/tiny-robot")
        self.assertEqual(meta["title"], "opentiny/tiny-robot")
        self.assertIn("Star 1.2k", meta["description"])
        self.assertIn("AI chat components", meta["description"])
        self.assertIn("opengraph.githubassets.com", meta["image"])
        self.assertEqual(meta["site"], "GitHub")

    def test_github_pr_and_api_failure_fallback(self):
        api = {"title": "Fix streaming", "state": "open",
               "user": {"login": "song0333"}}
        with mock.patch.object(link_card, "_fetch_json",
                               return_value=api):
            meta = link_card.fetch_link_meta(
                "https://github.com/opentiny/tiny-robot/pull/42")
        self.assertEqual(meta["title"], "#42 Fix streaming")
        self.assertIn("opentiny/tiny-robot", meta["description"])
        with mock.patch.object(link_card, "_fetch_json",
                               side_effect=ValueError("rate")):
            meta = link_card.fetch_link_meta(
                "https://github.com/opentiny/tiny-robot")
        self.assertEqual(meta["title"], "opentiny/tiny-robot")
        self.assertNotEqual(meta["title"], "github.com")
        self.assertIn("opengraph", meta["image"])

    def test_feishu_link_no_og_no_domain_repeat(self):
        url = "https://ocnuqels7kjs.feishu.cn/base/abc123"
        with mock.patch.object(link_card, "_fetch",
                               side_effect=AssertionError("不该抓 og")):
            meta = link_card.fetch_link_meta(
                url, title="Marley测试表-20261213",
                desc="2 条记录 · 状态/数量")
            bare = link_card.fetch_link_meta(url)
        self.assertEqual(meta["title"], "Marley测试表-20261213")
        self.assertEqual(meta["description"], "2 条记录 · 状态/数量")
        self.assertEqual(bare["title"], "飞书多维表格")
        for m in (meta, bare):
            card = link_card.build_link_card([dict(m, image_key="")])
            content = card["body"]["elements"][0]["elements"][0]["content"]
            self.assertNotIn("feishu.cn", content)
        for path, friendly in (("docx", "飞书文档"),
                               ("wiki", "飞书知识库"),
                               ("sheets", "飞书电子表格")):
            m = link_card.fetch_link_meta(
                f"https://x.feishu.cn/{path}/abc")
            self.assertEqual(m["title"], friendly)

    def test_build_card_dedupes_lines(self):
        card = link_card.build_link_card([{
            "url": "https://e.com", "title": "e.com",
            "description": "e.com", "image_key": "", "site": "e.com"}])
        content = card["body"]["elements"][0]["elements"][0]["content"]
        self.assertEqual(content.count("e.com"), 1)

    def test_title_desc_single_only(self):
        with self.assertRaises(ValueError):
            link_card.send_link_card(
                "oc_x", ["https://a.com", "https://b.com"],
                title="题")


class FinalCardTest(unittest.TestCase):
    def test_markers_and_card(self):
        text = ("**结论**正文\n追问：为什么？|怎么做？\n"
                "思考记录：查了两处来源")
        body, followups, thinking = \
            progress_card.extract_answer_markers(text)
        self.assertNotIn("追问", body)
        self.assertEqual(followups, ["为什么？", "怎么做？"])
        self.assertEqual(thinking, "查了两处来源")
        card = progress_card.build_final_answer_card(text, 42)
        els = card["body"]["elements"]
        tags = [e["tag"] for e in els]
        self.assertIn("collapsible_panel", tags)
        self.assertNotIn("overflow", tags)  # 默认无动作行
        values = [e["behaviors"][0]["value"] for e in els
                  if e["tag"] == "button"]
        actions = [v["action"] for v in values]
        self.assertEqual(actions[:2], ["followup", "followup"])
        # 默认无动作行/overflow，只有显式追问 chips。
        self.assertEqual(actions, ["followup", "followup"])
        self.assertTrue(all(v["row_id"] == 42 for v in values))


class AnswerActionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.db = os.path.join(self.tmp, "m.db")
        conn = sqlite3.connect(self.db)
        conn.execute(
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, "
            "message_id TEXT, chat_id TEXT, open_id TEXT, "
            "message_type TEXT, content TEXT, file_key TEXT, "
            "file_name TEXT, create_time_ms INTEGER, source TEXT, "
            "status TEXT DEFAULT 'new', claim_token TEXT, "
            "reply_text TEXT, created_at TEXT)")
        conn.execute(
            "CREATE TABLE card_actions (action_key TEXT PRIMARY KEY,"
            " open_message_id TEXT, action_id TEXT, kind TEXT,"
            " operator_open_id TEXT, status TEXT, result TEXT, created_at_ms INTEGER,"
            " updated_at_ms INTEGER, last_row_id INTEGER)")
        conn.execute(
            "INSERT INTO messages (id,message_id,chat_id,open_id,"
            "message_type,content,status,claim_token) VALUES "
            "(1,'om_card','oc_dm','ou_owner','card_action','{}',"
            "'processing','tok')")
        conn.execute(
            "INSERT INTO messages (id,message_id,chat_id,open_id,"
            "message_type,content,status) VALUES "
            "(2,'om_q','oc_dm','ou_owner','text','问题','processing')")
        conn.commit(); conn.close()
        self.patches = [
            mock.patch.object(fast_path, "DB_PATH", self.db),
            mock.patch.object(fast_path, "_send_via_gateway",
                              return_value=True),
        ]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()

    def _row(self):
        conn = fast_path._connect()
        try:
            return conn.execute(
                "SELECT chat_id, open_id FROM messages WHERE id=1"
            ).fetchone()
        finally:
            conn.close()

    def test_followup_enqueues(self):
        rc = fast_path._handle_answer_action(
            1, self._row(),
            {"action": "followup", "question": "为什么？",
             "row_id": 2},
            "om_card:a1", "om_card", "a1", "tok", {}, lambda: 1)
        self.assertEqual(rc, 0)
        conn = fast_path._connect()
        rows = conn.execute(
            "SELECT content, status FROM messages WHERE id>2"
        ).fetchall()
        self.assertEqual([(r[0], r[1]) for r in rows],
                         [("为什么？", "new")])
        conn.close()

    def test_stop_cancels(self):
        rc = fast_path._handle_answer_action(
            1, self._row(), {"action": "stop", "row_id": 2},
            "om_card:a2", "om_card", "a2", "tok", {}, lambda: 1)
        self.assertEqual(rc, 0)
        conn = fast_path._connect()
        st = conn.execute(
            "SELECT status FROM messages WHERE id=2").fetchone()[0]
        conn.close()
        self.assertEqual(st, "done")


if __name__ == "__main__":
    unittest.main()
