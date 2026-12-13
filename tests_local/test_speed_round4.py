"""速度第四轮离线测试：并发分道/缓存/interim/reaction/预热/分层探针。"""
import harness  # noqa: F401

import inspect
import json
import os
import sys
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import latency_probe  # noqa: E402
import wait_next  # noqa: E402

from feishu_bridge.core import feishu_api, queue_api  # noqa: E402
from feishu_bridge.tools import fast_path, react  # noqa: E402
from test_market_weather_shell import ShellBase  # noqa: E402
from test_queue_fast import QueueBase  # noqa: E402


class TestInterimAndMilestones(QueueBase):
    def test_interim_fence_dedup_throttle_final(self):
        rid = self.insert(content="给我讲个语音故事")
        token = self.claim(rid)
        row = self.row(rid)
        # 里程碑自动推导：claim 即 first_action
        self.assertGreater(row["worker_first_action_at"], 0)
        self.assertEqual(row["worker_first_action_at"],
                         row["first_claimed_at"])
        # 围栏：错 token 409 不发送
        status, _ = self.api("POST", f"/queue/{rid}/interim",
                             {"reply_text": "收到", "claim_token": "bad"})
        self.assertEqual(status, 409)
        self.assertEqual(len(self.sender.calls), 0)
        # 正常 interim：引用发送、行保持 processing
        status, body = self.api(
            "POST", f"/queue/{rid}/interim",
            {"reply_text": "收到，正在生成，好了发你",
             "claim_token": token})
        self.assertEqual(status, 200)
        self.assertEqual(body["interim_count"], 1)
        self.assertEqual(self.row(rid)["status"], "processing")
        self.assertEqual(len(self.sender.calls), 1)
        self.assertIn("interim1", self.sender.calls[0][3])
        # 同文案重复：deduped 不双发
        status, body = self.api(
            "POST", f"/queue/{rid}/interim",
            {"reply_text": "收到，正在生成，好了发你",
             "claim_token": token})
        self.assertEqual(status, 200)
        self.assertTrue(body["deduped"])
        self.assertEqual(len(self.sender.calls), 1)
        # 不同文案立即再发：15 秒节流 409
        status, _ = self.api(
            "POST", f"/queue/{rid}/interim",
            {"reply_text": "还在生成", "claim_token": token})
        self.assertEqual(status, 409)
        self.assertEqual(len(self.sender.calls), 1)
        # 终答 reply 定稿 + gen_done 自动记
        status, body = self.api(
            "POST", f"/queue/{rid}/reply",
            {"reply_text": "故事讲完了。", "claim_token": token})
        self.assertEqual(status, 200)
        row = self.row(rid)
        self.assertEqual(row["status"], "done")
        self.assertGreater(row["worker_gen_done_at"], 0)
        self.assertEqual(row["worker_gen_done_at"],
                         row["reply_started_at"])

    def test_interim_send_fail_rolls_back_slot(self):
        rid = self.insert()
        token = self.claim(rid)
        self.sender.behavior = lambda c, ch, s: (False, 0, "down")
        status, _ = self.api("POST", f"/queue/{rid}/interim",
                             {"reply_text": "收到", "claim_token": token})
        self.assertEqual(status, 502)
        self.assertEqual(self.row(rid)["interim_count"], 0)
        self.assertEqual(self.row(rid)["status"], "processing")
        self.sender.behavior = None
        status, body = self.api("POST", f"/queue/{rid}/interim",
                                {"reply_text": "收到",
                                 "claim_token": token})
        self.assertEqual(status, 200)
        self.assertEqual(body["interim_count"], 1)

    def test_interim_validation(self):
        rid = self.insert()
        token = self.claim(rid)
        for payload in ({"reply_text": "", "claim_token": token},
                        {"reply_text": "x" * 1001,
                         "claim_token": token}):
            status, _ = self.api("POST", f"/queue/{rid}/interim", payload)
            self.assertEqual(status, 400)


class TestFastCache(unittest.TestCase):
    def setUp(self):
        import tempfile
        self.tmp = tempfile.mkdtemp(prefix="cache-test-")
        self.path = os.path.join(self.tmp, "cache.json")
        self.env = mock.patch.dict(os.environ, {
            "FEISHU_FAST_CACHE": "1",
            "FEISHU_FAST_CACHE_PATH": self.path})
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_weather_cache_hit_expiry_city_isolation(self):
        from feishu_bridge.tools import get_weather
        with mock.patch.object(get_weather, "get_weather",
                               side_effect=["上海晴", "北京晴",
                                            "上海多云"]) as gw:
            first = fast_path.execute_command("weather",
                                              {"city": "上海"})
            self.assertIn("刚更新", first)
            second = fast_path.execute_command("weather",
                                               {"city": "上海"})
            self.assertIn("上海晴", second)
            self.assertIn("缓存", second)
            self.assertEqual(gw.call_count, 1)  # 命中不外呼
            other = fast_path.execute_command("weather",
                                              {"city": "北京"})
            self.assertIn("北京晴", other)  # 城市隔离不误命中
            self.assertEqual(gw.call_count, 2)
            # 过期（改 fetched_at 到 601 秒前）重新取
            with open(self.path, encoding="utf-8") as f:
                data = json.load(f)
            data["weather:上海"]["fetched_at"] = time.time() - 601
            with open(self.path, "w", encoding="utf-8") as f:
                json.dump(data, f)
            third = fast_path.execute_command("weather",
                                              {"city": "上海"})
            self.assertIn("上海多云", third)
            self.assertEqual(gw.call_count, 3)

    def test_cache_corrupt_and_status_ttl(self):
        with open(self.path, "w", encoding="utf-8") as f:
            f.write("{broken")
        text = fast_path.execute_command("status", {})
        self.assertIn("飞书桥状态", text)
        self.assertIn("刚更新", text)
        hit = fast_path.execute_command("status", {})
        self.assertIn("缓存", hit)
        # 31 秒前写入的状态缓存过期
        with open(self.path, encoding="utf-8") as f:
            data = json.load(f)
        data["status"]["fetched_at"] = time.time() - 31
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(data, f)
        again = fast_path.execute_command("status", {})
        self.assertIn("刚更新", again)

    def test_cache_disabled_by_default(self):
        with mock.patch.dict(os.environ, {"FEISHU_FAST_CACHE": "0"}):
            text = fast_path.execute_command("status", {})
            self.assertNotIn("数据时间", text)


class TestReaction(QueueBase):
    def test_add_reaction_api_and_allowlist(self):
        with mock.patch.object(feishu_api, "api_request",
                               return_value={"reaction_id": "r9"}) as m:
            self.assertEqual(
                feishu_api.add_reaction("tok", "om_1", "HEART"), "r9")
            self.assertEqual(m.call_args.kwargs["body"],
                             {"reaction_type": {"emoji_type": "HEART"}})
            with self.assertRaises(ValueError):
                feishu_api.add_reaction("tok", "om_1", "Typing")
            with self.assertRaises(ValueError):
                feishu_api.add_reaction("tok", "om_1", "NOTREAL")
            self.assertEqual(m.call_count, 1)  # 非法不外呼
            feishu_api.remove_reaction("tok", "om_1", "r9")
            self.assertEqual(m.call_args.args[0], "DELETE")

    def test_react_tool_owner_only(self):
        rid = self.insert(content="好消息！")
        calls = []
        out = react.react(
            rid, "PARTY", db_path=self.db,
            add_fn=lambda tok, mid, emoji: calls.append(
                (tok, mid, emoji)) or "r1",
            token_fn=lambda: "tok")
        self.assertEqual(out, ("r1", "PARTY"))
        self.assertEqual(calls[0][2], "PARTY")
        other = self.insert(open_id="ou_someone_else")
        with self.assertRaises(ValueError):
            react.react(other, "HEART", db_path=self.db,
                        add_fn=lambda *a: "x", token_fn=lambda: "t")
        with self.assertRaises(ValueError):
            react.react(99999, "HEART", db_path=self.db,
                        add_fn=lambda *a: "x", token_fn=lambda: "t")
        with self.assertRaises(ValueError):
            react.react(rid, "Typing", db_path=self.db,
                        add_fn=lambda *a: "x", token_fn=lambda: "t")


class TestProbeTiers(unittest.TestCase):
    def test_tier_lines_and_wait_interval(self):
        base = {"create_time_ms": 1_000_000, "handled_by": "",
                "message_type": "text", "status": "done"}
        guard = dict(base, ack_reaction_at_ms=1_000_500,
                     first_claimed_at=1_002_000,
                     first_frame_at=1_004_000, replied_at=1_010_000)
        cold = dict(base, ack_reaction_at_ms=1_002_000,
                    first_claimed_at=1_040_000,
                    first_frame_at=1_050_000, replied_at=1_060_000)
        cache = dict(base, handled_by="fast-path:weather:cache",
                     first_claimed_at=1_000_200,
                     first_frame_at=1_000_600, replied_at=1_000_800)
        lines = "\n".join(latency_probe.tier_lines(
            [guard, cold, cache]))
        self.assertIn("① Typing确认<=1s：1/2", lines)
        self.assertIn("② 缓存命中完整<=1s：1/1", lines)
        self.assertIn("③ 守窗首帧<=5s：1/1", lines)
        self.assertIn("④ 冷启动首帧<=15s：0/1", lines)
        self.assertEqual(
            inspect.signature(wait_next.wait).parameters[
                "interval"].default, 0.5)


class TestShellLanes(ShellBase):
    SCRIPT = "feishu-new-message.sh"

    def _hb(self, state, age=3):
        self._write(os.path.join(self.bridge, "worker_heartbeat.json"),
                    json.dumps({"pid": 4242, "state": state,
                                "updated_at": self.now - age}))

    def test_parallel_wake_when_worker_busy_long(self):
        self.make_db()
        self.insert(content="帮我生成语音故事", status="processing",
                    claimed_at=self.now - 90)
        rid = self.insert(content="现在几点来着，顺便聊聊")
        self._hb("processing")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"parallel":true', out)

    def test_waiting_heartbeat_still_suppresses(self):
        self.make_db()
        self.insert(content="帮我生成语音故事", status="processing",
                    claimed_at=self.now - 90)
        self.insert(content="连发短问题")
        self._hb("waiting")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: worker heartbeat fresh", out)
        self.assertNotIn("WAKE:", out)

    def test_concurrency_cap_two_defers(self):
        self.make_db()
        self.insert(content="长任务一", status="processing",
                    claimed_at=self.now - 90)
        self.insert(content="长任务二", status="processing",
                    claimed_at=self.now - 80)
        rid = self.insert(content="短问题")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: concurrency cap", out)
        self.assertNotIn("WAKE:", out)
        self.assertEqual(self.row(rid)["wake_attempts"], 0)

    def test_card_action_stuck_recycled_120s(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}",
                          status="processing",
                          claimed_at=self.now - 150,
                          claim_token="oldtok")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=2)
        row = self.row(rid)
        # 回收回 new 后本轮执行器 rc2 回落唤醒，不再卡 processing
        self.assertIn("WAKE:", out)
        self.assertEqual(row["claim_token"], "")

    def test_prewarm_off_by_default_and_on_at_hour(self):
        self.make_db()
        self.insert(status="done")
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no new feishu message", out)
        # 开预热 + 假 date 整点 10:00 -> 唤醒守窗
        self._write(os.path.join(self.bridge, ".env"),
                    "FEISHU_PREWARM=1\nFEISHU_PREWARM_HOURS=8-23\n")
        self._write(os.path.join(self.fakebin, "date"), f"""#!/usr/bin/env bash
case "$1" in
  +%s) echo {self.now} ;;
  +%H) echo 10 ;;
  +%M) echo 00 ;;
  +%Y%m%d%H) echo 2026121310 ;;
  *) echo {self.now} ;;
esac
""", executable=True)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("WAKE: feishu prewarm guard window", out)
        self.assertIn('"prewarm":true', out)
        # 同一小时第二次不重复唤醒
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no new feishu message", out)


if __name__ == "__main__":
    unittest.main()


class TestGatewayFastPathTrigger(unittest.TestCase):
    def test_match_spawns_and_kill_switch(self):
        from feishu_bridge.core import gateway
        with mock.patch.object(gateway.subprocess, "run") as run, \
                mock.patch.object(gateway.threading, "Thread") as th:
            th.return_value.start = lambda: th.call_args.kwargs[
                "target"]()
            self.assertTrue(
                gateway._maybe_fast_path_bg(7, "今天天气怎么样"))
            run.assert_called_once()
            self.assertIn("handle", run.call_args.args[0])
            # 非确定性问题不 spawn
            self.assertFalse(gateway._maybe_fast_path_bg(
                8, "帮我分析一下这个方案的利弊"))
            with mock.patch.dict(os.environ,
                                 {"FEISHU_GATEWAY_FASTPATH": "0"}):
                self.assertFalse(
                    gateway._maybe_fast_path_bg(9, "桥状态"))


class TestPromptContract(unittest.TestCase):
    def test_feishu_confirmation_and_slim_protocol(self):
        with open(os.path.join(
                harness.BRIDGE_DIR, "hooks",
                "feishu-new-message.prompt.marley.md"),
                encoding="utf-8") as f:
            prompt = f.read()
        # 机主定版：飞书确认与主聊天同等效力，不弹回主聊天
        self.assertIn("与 Muse 主聊天同等效力", prompt)
        self.assertIn("不要因为指令来自飞书就把敏感操作打回主聊天",
                      prompt)
        self.assertNotIn("需要回 Muse 主聊天确认", prompt)
        self.assertIn("queue_cli.py claim", prompt)
        self.assertIn("interim", prompt)
        self.assertIn("parallel=true", prompt)
        self.assertIn("tools.react", prompt)
        self.assertIn("prewarm=true", prompt)


class TestQueueCli(QueueBase):
    def test_claim_reply_roundtrip_fast(self):
        import queue_cli
        rid = self.insert(content="简单问题")
        env = {"QUEUE_API_PORT": str(self.port),
               "QUEUE_API_KEY": queue_api.API_KEY}
        import io
        from contextlib import redirect_stdout
        t0 = time.time()
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = queue_cli.cmd_claim(rid, env=env, touch=lambda: None)
        self.assertEqual(rc, 0)
        token = json.loads(buf.getvalue().strip().splitlines()[-1])["claim_token"]
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = queue_cli.cmd_reply(rid, token, "直接答案", env=env)
        elapsed = time.time() - t0
        self.assertEqual(rc, 0)
        self.assertEqual(self.row(rid)["status"], "done")
        # 认领+回复脚本链本身应远低于 1 秒（慢在冷启动/生成）
        self.assertLess(elapsed, 1.0)


class TestInterimCardAndFaq(QueueBase):
    def test_interim_plain_bubble_no_card_no_quote(self):
        # 用户截图反馈：回执卡片带引用框不如直接文本。
        # card=True 也忽略，普通气泡、不引用原消息。
        from feishu_bridge.core import progress_card
        rid = self.insert(content="分析一下")
        token = self.claim(rid)
        with mock.patch.object(
                progress_card, "start_interim_card") as start:
            status, body = self.api(
                "POST", f"/queue/{rid}/interim",
                {"reply_text": "**结论**：能做。", "claim_token": token,
                 "card": True})
        self.assertEqual(status, 200)
        start.assert_not_called()
        self.assertEqual(len(self.sender.calls), 1)
        self.assertEqual(self.sender.reply_tos, [""])
        self.assertNotIn("**", self.sender.calls[0][1][0])
        self.assertEqual(self.row(rid)["status"], "processing")

    def test_faq_exact_only(self):
        self.assertEqual(fast_path.match_command("你是谁")[0],
                         "greeting")
        self.assertEqual(fast_path.match_command("你能做什么")[0],
                         "greeting")
        self.assertIsNone(fast_path.match_command(
            "你是谁的助理，顺便帮我查个东西"))
        self.assertIsNone(fast_path.match_command("帮助我写一篇作文"))


class TestShellRaceSimple(ShellBase):
    SCRIPT = "feishu-new-message.sh"

    def test_simple_flag_in_payload(self):
        self.make_db()
        rid = self.insert(content="你觉得呢")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn('"simple":true', out)

    def test_race_switch_bypasses_backoff_once(self):
        self.make_db()
        rid = self.insert(content="短问题",
                          last_wake_at=self.now - 15,
                          wake_attempts=1)
        # 默认关：退避内 silent
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: already woke", out)
        self._write(os.path.join(self.bridge, ".env"),
                    "FEISHU_RACE=1\n")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
