"""守窗 rollover 防旁聊增殖（2026-12-15）离线测试。

覆盖：每代只信号一次、信号后超时重信号、reset 后可再信号、
默认阈值 400 轮/24h 边界、env 可调、双槽独立、旧状态迁移；
夜间边界轮换：白天超标不信号、晨窗 08-09 信号一次/天/槽、
晨窗外不补信号次日再检、休眠关回落随时信号、边界时刻。
旧用例默认 FEISHU_NIGHT_SLEEP=0（回落模式语义不变），
晨窗用例显式开启休眠。
"""
import harness  # noqa: F401

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime
from unittest import mock
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.join(harness.BRIDGE_DIR, "tools_local"))
import guard_state  # noqa: E402

_ENV_KEYS = ("FEISHU_GUARD_MAX_ROUNDS", "FEISHU_GUARD_MAX_HOURS",
             "FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS",
             "FEISHU_GUARD_STATE", "FEISHU_NIGHT_SLEEP")

TZ = ZoneInfo("Asia/Shanghai")


def _ts(day=15, hour=8, minute=0, second=0):
    """2026-12-<day> <hour>:<minute>:<second> 上海时间戳。"""
    return int(datetime(2026, 12, day, hour, minute, second,
                        tzinfo=TZ).timestamp())


def _clean_env(**overrides):
    env = {k: v for k, v in os.environ.items()
           if k not in _ENV_KEYS}
    env["FEISHU_NIGHT_SLEEP"] = "0"  # 旧用例=回落模式
    env.update(overrides)
    return mock.patch.dict(os.environ, env, clear=True)


class GuardRolloverBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, "guard_session.json")

    def hit(self, now, path=None, slot=1):
        return guard_state.record_hit(
            slot=slot, now=now, path=path or self.path)

    def seed(self, path=None, **data):
        with open(path or self.path, "w", encoding="utf-8") as f:
            json.dump(data, f)


class TestSignalOnce(GuardRolloverBase):
    def test_signals_once_then_quiet_until_reset(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="3"):
            self.assertFalse(self.hit(1000)["rollover"])
            self.assertFalse(self.hit(1001)["rollover"])
            third = self.hit(1002)
            self.assertTrue(third["rollover"])
            self.assertTrue(third["rollover_due"])
            # 交接延迟期间频繁聊天：每轮都不再信号，不增殖
            for now in range(1003, 1020):
                state = self.hit(now)
                self.assertFalse(state["rollover"], now)
                self.assertTrue(state["rollover_due"], now)
            self.assertEqual(state["rounds"], 20)
            self.assertEqual(state["rollover_signaled_at"], 1002)

    def test_age_due_also_signals_once(self):
        with _clean_env(FEISHU_GUARD_MAX_HOURS="1"):
            self.seed(started_at=1000, rounds=1)
            self.assertTrue(self.hit(1000 + 3600)["rollover"])
            self.assertFalse(self.hit(1000 + 3601)["rollover"])
            # 信号后 30 分钟内不重信号，满 30 分钟才重信号
            self.assertFalse(
                self.hit(1000 + 3600 + 1799)["rollover"])
            self.assertTrue(
                self.hit(1000 + 3600 + 1800)["rollover"])


class TestResignalAfterTimeout(GuardRolloverBase):
    def test_resignal_at_30min_boundary_then_quiet_again(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="1"):
            self.assertTrue(self.hit(10000)["rollover"])
            self.assertFalse(self.hit(10000 + 1799)["rollover"])
            # 满 30 分钟未交接（未 reset）才重信号防丢
            self.assertTrue(self.hit(10000 + 1800)["rollover"])
            self.assertFalse(self.hit(10000 + 1801)["rollover"])
            self.assertFalse(
                self.hit(10000 + 1800 + 1799)["rollover"])
            self.assertTrue(
                self.hit(10000 + 1800 + 1800)["rollover"])

    def test_resignal_interval_env_tunable_with_floor(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="1",
                        FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS="120"):
            self.assertTrue(self.hit(10000)["rollover"])
            self.assertFalse(self.hit(10119)["rollover"])
            self.assertTrue(self.hit(10120)["rollover"])
        # 设太小有下限 60s，不会退化成每轮信号
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="1",
                        FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS="1"):
            self.assertTrue(self.hit(20000)["rollover"])
            self.assertFalse(self.hit(20030)["rollover"])
            self.assertTrue(self.hit(20060)["rollover"])


class TestReset(GuardRolloverBase):
    def test_reset_bumps_generation_and_allows_resignal(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="2"):
            self.hit(1000)
            first = self.hit(1001)
            self.assertTrue(first["rollover"])
            self.assertEqual(first["generation"], 1)
            new = guard_state.reset(path=self.path, now=2000)
            self.assertEqual(new["generation"], 2)
            self.assertEqual(new["rounds"], 0)
            # 新一代重新计数，达阈值才再信号
            self.assertFalse(self.hit(2001)["rollover"])
            second = self.hit(2002)
            self.assertTrue(second["rollover"])
            self.assertEqual(second["generation"], 2)
            self.assertEqual(second["rounds"], 2)
            self.assertFalse(self.hit(2003)["rollover"])

    def test_reset_clears_signaled_state_immediately(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="1"):
            self.assertTrue(self.hit(1000)["rollover"])
            guard_state.reset(path=self.path, now=1001)
            # 不等 30 分钟：新一代首轮达阈值立刻可信号
            self.assertTrue(self.hit(1002)["rollover"])


class TestThresholds(GuardRolloverBase):
    def test_default_rounds_boundary_400(self):
        with _clean_env():
            self.seed(started_at=100000, rounds=398)
            self.assertFalse(self.hit(100001)["rollover"])  # 399
            state = self.hit(100002)  # 400
            self.assertTrue(state["rollover"])
            self.assertEqual(state["rounds"], 400)

    def test_default_hours_boundary_24(self):
        with _clean_env():
            self.seed(started_at=100000, rounds=1)
            just_under = 100000 + 24 * 3600 - 1
            self.assertFalse(self.hit(just_under)["rollover"])
            self.assertTrue(
                self.hit(100000 + 24 * 3600)["rollover"])

    def test_env_overrides_and_invalid_falls_back(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="5",
                        FEISHU_GUARD_MAX_HOURS="2"):
            self.assertEqual(guard_state._limits(), (5, 2.0))
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="x",
                        FEISHU_GUARD_MAX_HOURS="y"):
            self.assertEqual(guard_state._limits(), (400, 24.0))
        with _clean_env():
            self.assertEqual(guard_state._limits(), (400, 24.0))
            self.assertEqual(guard_state._resignal_seconds(), 1800)


class TestDualSlotIndependent(GuardRolloverBase):
    def test_slots_signal_and_reset_independently(self):
        path2 = os.path.join(self.dir, "guard_session2.json")
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="2"):
            self.hit(1000)
            self.assertTrue(self.hit(1001)["rollover"])  # 槽1 信号
            # 槽2 不受槽1 信号影响，自己的计数自己的信号
            self.assertFalse(
                self.hit(1001, path=path2, slot=2)["rollover"])
            self.assertTrue(
                self.hit(1002, path=path2, slot=2)["rollover"])
            # reset 槽1 不动槽2 的已信号状态
            guard_state.reset(path=self.path, now=2000)
            self.assertFalse(
                self.hit(1003, path=path2, slot=2)["rollover"])
            self.hit(2001)
            self.assertTrue(self.hit(2002)["rollover"])

    def test_state_path_slots_distinct_even_with_env_base(self):
        with _clean_env():
            self.assertNotEqual(guard_state.state_path(1),
                                guard_state.state_path(2))
            self.assertTrue(
                guard_state.state_path(2).endswith(
                    "guard_session2.json"))
        with _clean_env(FEISHU_GUARD_STATE="/tmp/gs.json"):
            self.assertEqual(guard_state.state_path(1), "/tmp/gs.json")
            self.assertEqual(guard_state.state_path(2),
                             "/tmp/gs2.json")


class TestLegacyState(GuardRolloverBase):
    def test_legacy_state_without_generation_migrates(self):
        # 存量状态文件（无 generation/signaled）直接续用
        with _clean_env():
            self.seed(started_at=100000, rounds=151,
                      last_hit_at=100100)
            state = self.hit(100200)
            self.assertEqual(state["rounds"], 152)
            self.assertEqual(state["generation"], 1)
            self.assertFalse(state["rollover"])

    def test_corrupt_state_starts_fresh(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="2"):
            with open(self.path, "w", encoding="utf-8") as f:
                f.write("not json")
            self.assertFalse(self.hit(1000)["rollover"])
            self.assertTrue(self.hit(1001)["rollover"])


class TestNightBoundaryRollover(GuardRolloverBase):
    """夜间边界轮换：休眠开时只在晨窗 08-09 信号，一次/天/槽。"""

    def _env(self, **overrides):
        overrides.setdefault("FEISHU_NIGHT_SLEEP", "1")
        overrides.setdefault("FEISHU_GUARD_MAX_ROUNDS", "3")
        return _clean_env(**overrides)

    def test_daytime_over_threshold_never_signals(self):
        with self._env():
            # 白天达阈值：只标 due+deferred，永不信号
            self.assertFalse(self.hit(_ts(hour=10))["rollover"])
            self.assertFalse(self.hit(_ts(hour=10, minute=1))
                             ["rollover"])
            state = self.hit(_ts(hour=10, minute=2))  # 第3轮达阈值
            self.assertFalse(state["rollover"])
            self.assertTrue(state["rollover_due"])
            self.assertTrue(state["rollover_deferred"])
            # 一直聊到晚上/夜里也不补信号
            for hour in (12, 18, 22, 23):
                state = self.hit(_ts(hour=hour))
                self.assertFalse(state["rollover"], hour)
                self.assertTrue(state["rollover_deferred"], hour)
            state = self.hit(_ts(day=16, hour=2))  # 凌晨同样不信号
            self.assertFalse(state["rollover"])
            self.assertIsNone(state["rollover_signaled_at"])

    def test_morning_window_signals_once_per_day(self):
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            first = self.hit(_ts(hour=8, minute=5))
            self.assertTrue(first["rollover"])
            self.assertFalse(first["rollover_deferred"])
            # 晨窗内后续轮次不再信号（一次/天），哪怕过了30分钟
            for minute in (6, 35, 59):
                state = self.hit(_ts(hour=8, minute=minute))
                self.assertFalse(state["rollover"], minute)
                self.assertTrue(state["rollover_due"], minute)
            self.assertEqual(state["rollover_signaled_at"],
                             _ts(hour=8, minute=5))

    def test_missed_morning_window_waits_next_day(self):
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            # 09:00 后才有消息：晨窗已过，当天不补信号
            state = self.hit(_ts(hour=9, minute=30))
            self.assertFalse(state["rollover"])
            self.assertTrue(state["rollover_deferred"])
            self.assertFalse(self.hit(_ts(hour=20))["rollover"])
            # 次日晨窗再检：信号
            self.assertTrue(
                self.hit(_ts(day=16, hour=8, minute=1))["rollover"])

    def test_unhanded_signal_resignals_next_morning_only(self):
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            self.assertTrue(self.hit(_ts(hour=8, minute=1))
                            ["rollover"])
            # 当天白天不重信号（旧30分钟重信号在休眠模式不生效）
            self.assertFalse(self.hit(_ts(hour=8, minute=45))
                             ["rollover"])
            self.assertFalse(self.hit(_ts(hour=15))["rollover"])
            # 未交接（未reset）：次日晨窗再信号一次防丢
            self.assertTrue(
                self.hit(_ts(day=16, hour=8, minute=2))["rollover"])
            self.assertFalse(
                self.hit(_ts(day=16, hour=8, minute=3))["rollover"])

    def test_morning_window_boundaries(self):
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            # 07:59:59 窗外不信号
            self.assertFalse(
                self.hit(_ts(hour=7, minute=59, second=59))
                ["rollover"])
            # 08:00:00 窗口开启即信号
            self.assertTrue(self.hit(_ts(hour=8))["rollover"])
        # 08:59:59 仍在窗内（新状态文件独立验证）
        path2 = os.path.join(self.dir, "guard_session_b.json")
        with self._env():
            self.seed(path=path2, started_at=_ts(day=14, hour=10),
                      rounds=10)
            self.assertTrue(
                self.hit(_ts(hour=8, minute=59, second=59),
                         path=path2)["rollover"])
        # 09:00:00 窗口关闭不信号
        path3 = os.path.join(self.dir, "guard_session_c.json")
        with self._env():
            self.seed(path=path3, started_at=_ts(day=14, hour=10),
                      rounds=10)
            state = self.hit(_ts(hour=9), path=path3)
            self.assertFalse(state["rollover"])
            self.assertTrue(state["rollover_deferred"])

    def test_age_threshold_also_morning_only(self):
        with self._env(FEISHU_GUARD_MAX_ROUNDS="100000"):
            # 会话龄超24h但白天：不信号；次日晨窗信号
            self.seed(started_at=_ts(day=13, hour=10), rounds=1)
            state = self.hit(_ts(hour=10))
            self.assertFalse(state["rollover"])
            self.assertTrue(state["rollover_due"])
            self.assertTrue(
                self.hit(_ts(day=16, hour=8, minute=10))["rollover"])

    def test_under_threshold_morning_no_signal(self):
        with self._env():
            self.seed(started_at=_ts(day=15, hour=7), rounds=1)
            state = self.hit(_ts(hour=8, minute=30))  # 2轮未达3
            self.assertFalse(state["rollover"])
            self.assertFalse(state["rollover_due"])
            self.assertFalse(state["rollover_deferred"])

    def test_night_sleep_off_falls_back_anytime(self):
        with _clean_env(FEISHU_NIGHT_SLEEP="0",
                        FEISHU_GUARD_MAX_ROUNDS="3"):
            self.hit(_ts(hour=10))
            self.hit(_ts(hour=10, minute=1))
            state = self.hit(_ts(hour=10, minute=2))
            self.assertTrue(state["rollover"])  # 白天随时信号
            self.assertFalse(state["rollover_deferred"])
            # 30分钟重信号机制不变
            self.assertFalse(
                self.hit(_ts(hour=10, minute=31))["rollover"])
            self.assertTrue(
                self.hit(_ts(hour=10, minute=32))["rollover"])

    def test_dual_slot_morning_independent(self):
        path2 = os.path.join(self.dir, "guard_session2.json")
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            self.seed(path=path2, started_at=_ts(day=14, hour=10),
                      rounds=1)  # 槽2未达阈值
            self.assertTrue(self.hit(_ts(hour=8, minute=1))
                            ["rollover"])  # 槽1晨窗信号
            state2 = self.hit(_ts(hour=8, minute=1),
                              path=path2, slot=2)
            self.assertFalse(state2["rollover"])
            self.assertFalse(state2["rollover_due"])
            # 槽1 reset（交接完成）不影响槽2计数与次日检查
            guard_state.reset(path=self.path, now=_ts(hour=8,
                                                      minute=20))
            self.seed(path=path2, started_at=_ts(day=14, hour=10),
                      rounds=10)
            self.assertFalse(
                self.hit(_ts(hour=12), path=path2, slot=2)
                ["rollover"])  # 白天不信号
            self.assertTrue(
                self.hit(_ts(day=16, hour=8, minute=1),
                         path=path2, slot=2)["rollover"])

    def test_reset_in_morning_new_generation_same_day(self):
        with self._env():
            self.seed(started_at=_ts(day=14, hour=10), rounds=10)
            self.assertTrue(self.hit(_ts(hour=8, minute=1))
                            ["rollover"])
            guard_state.reset(path=self.path, now=_ts(hour=8,
                                                      minute=10))
            # 新一代同晨窗内重新计数，未达阈值不信号
            self.assertFalse(self.hit(_ts(hour=8, minute=11))
                             ["rollover"])
            self.hit(_ts(hour=8, minute=12))
            # 新一代达阈值且今天旧代信号过——reset已清信号状态，
            # 晨窗内可信号（新守窗本身异常膨胀才触发，属预期）
            self.assertTrue(self.hit(_ts(hour=8, minute=13))
                            ["rollover"])


class TestContextUsageCheck(GuardRolloverBase):
    """上下文自检：每50轮标记、80待晨间、95立即、回落清标记。"""

    def test_check_due_every_50_rounds(self):
        with _clean_env(FEISHU_GUARD_MAX_ROUNDS="100000",
                        FEISHU_GUARD_MAX_HOURS="100000"):
            self.seed(started_at=_ts(hour=10), rounds=48)
            self.assertFalse(
                self.hit(_ts(hour=10, minute=1))
                ["context_check_due"])  # 49
            self.assertTrue(
                self.hit(_ts(hour=10, minute=2))
                ["context_check_due"])  # 50
            self.assertFalse(
                self.hit(_ts(hour=10, minute=3))
                ["context_check_due"])  # 51
            self.seed(started_at=_ts(hour=10), rounds=99)
            self.assertTrue(
                self.hit(_ts(hour=10, minute=4))
                ["context_check_due"])  # 100

    def test_pct_thresholds_actions(self):
        with _clean_env():
            r = guard_state.record_context_usage(
                pct=79.9, path=self.path, now=_ts(hour=10))
            self.assertEqual(r["action"], "none")
            self.assertFalse(r["context_pending_morning"])
            r = guard_state.record_context_usage(
                pct=80, path=self.path, now=_ts(hour=11))
            self.assertEqual(r["action"], "pending_morning")
            self.assertTrue(r["context_pending_morning"])
            r = guard_state.record_context_usage(
                pct=94.9, path=self.path, now=_ts(hour=12))
            self.assertEqual(r["action"], "pending_morning")
            r = guard_state.record_context_usage(
                pct=95, path=self.path, now=_ts(hour=13))
            self.assertEqual(r["action"], "immediate_handoff")
            self.assertTrue(r["context_pending_morning"])

    def test_pending_morning_signals_in_window_despite_rounds(self):
        # 轮次/年龄都未达阈值，但占比>=80标待轮换：白天不换、
        # 晨窗信号（一次/天机制不变）
        with _clean_env(FEISHU_NIGHT_SLEEP="1"):
            self.seed(started_at=_ts(day=15, hour=9), rounds=5)
            guard_state.record_context_usage(
                pct=85, path=self.path, now=_ts(hour=10))
            state = self.hit(_ts(hour=10, minute=1))
            self.assertFalse(state["rollover"])  # 白天不立即换
            self.assertTrue(state["rollover_due"])
            self.assertTrue(state["rollover_deferred"])
            self.assertTrue(state["context_pending_morning"])
            self.assertEqual(state["context_pct"], 85.0)
            state = self.hit(_ts(day=16, hour=8, minute=5))
            self.assertTrue(state["rollover"])  # 晨窗信号
            self.assertFalse(
                self.hit(_ts(day=16, hour=8, minute=6))["rollover"])

    def test_pct_drop_clears_pending(self):
        with _clean_env(FEISHU_NIGHT_SLEEP="1"):
            self.seed(started_at=_ts(day=15, hour=9), rounds=5)
            guard_state.record_context_usage(
                pct=88, path=self.path, now=_ts(hour=10))
            # 平台压缩后占比回落：清待轮换，晨窗不再信号
            r = guard_state.record_context_usage(
                pct=40, path=self.path, now=_ts(hour=14))
            self.assertEqual(r["action"], "none")
            self.assertFalse(r["context_pending_morning"])
            state = self.hit(_ts(day=16, hour=8, minute=5))
            self.assertFalse(state["rollover"])
            self.assertFalse(state["rollover_due"])

    def test_invalid_pct_rejected(self):
        with _clean_env():
            for bad in (-1, 100.1, "x", None):
                with self.assertRaises(ValueError):
                    guard_state.record_context_usage(
                        pct=bad, path=self.path, now=_ts(hour=10))

    def test_reset_clears_context_state(self):
        with _clean_env():
            self.seed(started_at=_ts(hour=7), rounds=5)
            guard_state.record_context_usage(
                pct=90, path=self.path, now=_ts(hour=10))
            guard_state.reset(path=self.path, now=_ts(hour=11))
            state = self.hit(_ts(hour=11, minute=1))
            self.assertFalse(state["context_pending_morning"])
            self.assertIsNone(state["context_pct"])
            self.assertFalse(state["rollover_due"])


if __name__ == "__main__":
    unittest.main()
