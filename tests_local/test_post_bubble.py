"""post 富文本气泡（2026-12-13 试用）。"""
import json
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness  # noqa: F401,E402

from feishu_bridge.core import feishu_api, feishu_util, post_bubble, queue_api  # noqa: E402

MID = ("结论先行：这段中长内容走 post 气泡。\n\n"
       "## 要点\n\n- **第一**：标题和列表原生渲染\n"
       "- 第二：`code` 与 [链接](https://example.com) 都在\n\n"
       "> 引用也保留。\n\n" + "补充说明。" * 30)


class PostBubbleTest(unittest.TestCase):
    def setUp(self):
        self._env = mock.patch.dict(
            os.environ, {"FEISHU_POST_BUBBLE": "1"})
        self._env.start()

    def tearDown(self):
        self._env.stop()

    def test_classification(self):
        self.assertTrue(150 < len(MID) <= 1200)
        self.assertIsNotNone(post_bubble.post_body(MID))
        # 短答气泡 / 长文卡 / 选项 / 追问 / 动作 / 思考不走 post
        self.assertIsNone(post_bubble.post_body("短答"))
        self.assertIsNone(post_bubble.post_body("字" * 1201))
        self.assertIsNone(post_bubble.post_body(
            MID + "\n选项：A|B"))
        self.assertIsNone(post_bubble.post_body(
            MID + "\n追问：为什么"))
        self.assertIsNone(post_bubble.post_body(
            MID + "\n需要动作：save"))
        self.assertIsNone(post_bubble.post_body(
            MID + "\n思考记录：想了想"))
        # post 不渲染表格，含表格走卡片
        self.assertIsNone(post_bubble.post_body(
            MID + "\n| a | b |\n|---|---|\n| 1 | 2 |"))
        with mock.patch.dict(os.environ, {"FEISHU_POST_BUBBLE": "0"}):
            self.assertIsNone(post_bubble.post_body(MID))

    def test_build_post_content(self):
        data = json.loads(feishu_api.build_post_content("**粗**"))
        self.assertEqual(data, {"zh_cn": {
            "title": "",
            "content": [[{"tag": "md", "text": "**粗**"}]]}})

    def test_send_post_message_shape(self):
        calls = {}

        def fake_api(method, path, token, action, body=None):
            calls.update(method=method, path=path, body=body)
            return {"message_id": "om_post"}

        with mock.patch.object(feishu_api, "api_request", fake_api):
            mid = feishu_api.send_post_message(
                "tok", "oc_dm", MID, uuid="u1")
        self.assertEqual(mid, "om_post")
        self.assertEqual(calls["body"]["msg_type"], "post")
        self.assertEqual(calls["body"]["uuid"], "u1")
        content = json.loads(calls["body"]["content"])
        self.assertEqual(
            content["zh_cn"]["content"][0][0]["tag"], "md")

    def test_send_bubble_quote_then_fallback(self):
        with mock.patch.object(post_bubble, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(post_bubble, "reply_message",
                                  return_value="om_q") as reply, \
                mock.patch.object(post_bubble, "send_post_message") as send:
            mid = post_bubble.send_post_bubble(
                "oc_dm", "ou_owner", MID, reply_to="om_src", uuid="u2")
        self.assertEqual(mid, "om_q")
        self.assertEqual(reply.call_args[0][2], "post")
        send.assert_not_called()
        # 引用失败回落普通 post 发送（同 uuid）
        with mock.patch.object(post_bubble, "get_tenant_access_token",
                               return_value="tok"), \
                mock.patch.object(
                    post_bubble, "reply_message",
                    side_effect=RuntimeError("quote boom")), \
                mock.patch.object(post_bubble, "send_post_message",
                                  return_value="om_plain") as send:
            mid = post_bubble.send_post_bubble(
                "oc_dm", "ou_owner", MID, reply_to="om_src", uuid="u2")
        self.assertEqual(mid, "om_plain")
        self.assertEqual(send.call_args[1]["uuid"], "u2")

    def test_queue_try_post_and_fallback(self):
        with mock.patch.object(post_bubble, "send_post_bubble",
                               return_value="om_post") as send:
            ok, mid = queue_api._try_send_post_bubble(
                7, "oc_dm", "ou_owner", MID, [], 0,
                reply_to="om_src")
        self.assertEqual((ok, mid), (True, "om_post"))
        self.assertTrue(send.call_args[1]["uuid"])
        # 发送失败回落（False 交卡片/文本），不抛
        with mock.patch.object(
                post_bubble, "send_post_bubble",
                side_effect=RuntimeError("post boom")):
            ok, mid = queue_api._try_send_post_bubble(
                7, "oc_dm", "ou_owner", MID, [], 0)
        self.assertEqual((ok, mid), (False, ""))
        # mentions / 已发分块 / active 卡不试 post
        with mock.patch.object(post_bubble, "send_post_bubble") as send:
            for kwargs in ({"mentions": [object()]},
                           {"start": 1},
                           {"card_state": "active"}):
                args = dict(mentions=[], start=0)
                args.update(kwargs)
                ok, _ = queue_api._try_send_post_bubble(
                    7, "oc_dm", "ou_owner", MID,
                    args["mentions"], args["start"],
                    card_state=args.get("card_state", ""))
                self.assertFalse(ok)
            send.assert_not_called()

    def test_short_link_share_goes_text_not_post(self):
        # 用户截图：短说明+裸 URL 走 post md 会展开蓝色标题堆
        demo = ("链接演示：短说明加裸 URL，看原生预览\n"
                "https://github.com/opentiny/tiny-robot")
        self.assertTrue(feishu_util.is_short_link_share(demo))
        self.assertIsNone(post_bubble.post_body(demo))
        # 即使凑到 post 长度档，短说明+链接仍不走 post
        padded = "说明。" * 40 + "\nhttps://example.com/a"
        self.assertTrue(feishu_util.is_short_link_share(padded))
        self.assertIsNone(post_bubble.post_body(padded))
        # queue 文本块：裸 URL 独占一行，长标题丢弃只留 URL
        long_title = ("[GitHub - opentiny/tiny-robot: TinyRobot 是"
                      "一个 AI 对话组件库，提供了丰富的 AI 交互组件]"
                      "(https://github.com/opentiny/tiny-robot)")
        self.assertEqual(queue_api.build_reply_chunks(long_title, []),
                         ["https://github.com/opentiny/tiny-robot"])
        self.assertEqual(queue_api.build_reply_chunks(demo, []), [demo])
        # 答案卡路径对短链接分享让行给 text
        ok, _ = queue_api._try_patch_answer_card(
            7, "", "", demo, [], 0)
        self.assertFalse(ok)
        # 结构化中长文含链接仍走 post，但链接改短标签防标题展开
        body = post_bubble.post_body(MID)
        self.assertIn("[链接](https://example.com)", body)
        self.assertEqual(
            feishu_util.normalize_post_links(
                "看 https://example.com/long/path 与 "
                "[很长很长的页面标题标题标题](https://example.com/b)"),
            "看 [打开链接](https://example.com/long/path) 与 "
            "[打开链接](https://example.com/b)")


if __name__ == "__main__":
    unittest.main()
