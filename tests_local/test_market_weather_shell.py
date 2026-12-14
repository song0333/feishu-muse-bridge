"""离线测试：get_weather / get_market（mock requests）+ 两个 hook shell 行为。

Python 部分：requests 全部 patch 在模块命名空间，不发真实网络。
Shell 部分：subprocess 跑真实 hooks/*.sh，但环境全假：
- HOME 指向临时目录，$HOME/workspace/feishu-muse-bridge 是临时镜像目录
  （假 .venv/bin/python 快路径执行器、假 systemd 副本、假队列 DB），
  不写真实候选目录、不真跑 fast_path/intent_classifier；
- HATCH_HOOK_RUNTIME 是假 runtime：silent/wake 打印标记并 exit，
  log 打印标记后返回，hook_state_get/set 读写临时 state 文件；
- PATH 前置假 systemctl/curl/sleep/sudo/python3（python3 只拦截
  intent_classifier，其余透传真 python3 给 DB 查询用），
  绝不真重启服务、不真装 systemd、不注册 hook。
"""
import harness  # noqa: F401  必须先于生产模块

import contextlib
import fcntl
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import harness  # noqa: F401  必须先于生产模块：stub dotenv/lark、假凭证
import requests

from feishu_bridge.tools import get_market as gm
from feishu_bridge.tools import get_weather as gw

BRIDGE_DIR = harness.BRIDGE_DIR
HOOKS_DIR = os.path.join(BRIDGE_DIR, "hooks")


class Resp(harness.FakeResponse):
    """harness.FakeResponse + raise_for_status（>=400 抛 HTTPError）。

    harness 版 json_data=None 表示“无 JSON”抛 ValueError；这里用哨兵
    区分，让显式传 None 时 json() 真返回 None（测接口返回 null 的分支）。
    """

    _sentinel = object()

    def __init__(self, status_code=200, json_data=_sentinel, **kwargs):
        super().__init__(status_code=status_code,
                         json_data=None if json_data is self._sentinel
                         else json_data, **kwargs)
        self._json_value = json_data

    def json(self):
        if self._json_value is self._sentinel:
            raise ValueError("no json")
        return self._json_value

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


def capture(fn, *args, **kwargs):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        result = fn(*args, **kwargs)
    return result, out.getvalue(), err.getvalue()


# ===========================================================================
# get_weather
# ===========================================================================
WEATHER_DATA = {
    "current": {"temperature_2m": 7.5, "relative_humidity_2m": 62,
                "weather_code": 0, "wind_speed_10m": 10.2},
    "daily": {"weather_code": [2], "temperature_2m_max": [12.0],
              "temperature_2m_min": [4.0]},
}


class TestResolveCoords(unittest.TestCase):
    def test_builtin_city_no_request(self):
        with mock.patch.object(gw.requests, "get") as get:
            self.assertEqual(gw.resolve_coords("上海"), (31.23, 121.47))
            self.assertEqual(gw.resolve_coords("扬州"), (32.39, 119.43))
        get.assert_not_called()

    def test_geocoding_single_result(self):
        resp = Resp(json_data={"results": [
            {"latitude": 1.5, "longitude": 2.5, "name": "某镇"}]})
        with mock.patch.object(gw.requests, "get", return_value=resp) as get:
            self.assertEqual(gw.resolve_coords("某镇"), (1.5, 2.5))
        args, kwargs = get.call_args
        self.assertEqual(args[0], gw.GEOCODING_URL)
        self.assertEqual(kwargs["params"]["name"], "某镇")
        self.assertEqual(kwargs["timeout"], gw.TIMEOUT_SECS)

    def test_geocoding_zero_results(self):
        for payload in ({"results": []}, {}, None, {"results": None}):
            with self.subTest(payload=payload):
                with mock.patch.object(gw.requests, "get",
                                       return_value=Resp(json_data=payload)):
                    with self.assertRaises(gw.UnknownCityError):
                        gw.resolve_coords("不存在市")

    def test_geocoding_ambiguous(self):
        payload = {"results": [{"latitude": 1, "longitude": 2}] * 3}
        with mock.patch.object(gw.requests, "get",
                               return_value=Resp(json_data=payload)):
            with self.assertRaisesRegex(gw.UnknownCityError, "歧义"):
                gw.resolve_coords("火星")

    def test_geocoding_network_error(self):
        with mock.patch.object(gw.requests, "get",
                               side_effect=requests.ConnectionError("down")):
            with self.assertRaisesRegex(gw.WeatherError, "geocoding"):
                gw.resolve_coords("某镇")

    def test_geocoding_http_error(self):
        with mock.patch.object(gw.requests, "get",
                               return_value=Resp(status_code=500,
                                                 json_data={})):
            with self.assertRaises(gw.WeatherError):
                gw.resolve_coords("某镇")


class TestFetchWeather(unittest.TestCase):
    def test_success(self):
        with mock.patch.object(gw.requests, "get",
                               return_value=Resp(json_data=WEATHER_DATA)) as get:
            self.assertEqual(gw.fetch_weather(31.23, 121.47), WEATHER_DATA)
        kwargs = get.call_args.kwargs
        self.assertEqual(kwargs["params"]["latitude"], 31.23)
        self.assertEqual(kwargs["params"]["timezone"], "Asia/Shanghai")

    def test_network_error(self):
        with mock.patch.object(gw.requests, "get",
                               side_effect=requests.Timeout("slow")):
            with self.assertRaisesRegex(gw.WeatherError, "forecast"):
                gw.fetch_weather(1, 2)

    def test_http_error(self):
        with mock.patch.object(gw.requests, "get",
                               return_value=Resp(status_code=503,
                                                 json_data={})):
            with self.assertRaises(gw.WeatherError):
                gw.fetch_weather(1, 2)


class TestBuildTip(unittest.TestCase):
    def test_each_condition(self):
        cases = [
            (61, 20, 15, "有雨"), (80, 20, 15, "有雨"),
            (71, 2, -1, "有雪"), (86, 2, 0, "有雪"),
            (95, 25, 20, "雷阵雨"), (99, 25, 20, "雷阵雨"),
            (45, 10, 8, "有雾"), (48, 10, 8, "有雾"),
            (0, 20, 15, "天气晴朗"),
            (2, 20, 15, "天气平稳"), (3, 20, 15, "天气平稳"),
            (None, None, None, "天气平稳"),
        ]
        for code, hi, lo, expect in cases:
            with self.subTest(code=code):
                self.assertIn(expect, gw.build_tip(code, hi, lo))

    def test_temperature_tips(self):
        self.assertIn("高温", gw.build_tip(0, 36, 28))
        self.assertIn("零度以下", gw.build_tip(2, 3, -2))
        self.assertIn("温差大", gw.build_tip(0, 20, 9))
        # 高温 + 零下同时命中两条（elif 不吞高温）
        tip = gw.build_tip(2, 36, -1)
        self.assertIn("高温", tip)
        self.assertIn("零度以下", tip)
        self.assertNotIn("温差大", tip)
        # 边界：恰好 35 / 0 / 温差 10
        self.assertIn("高温", gw.build_tip(2, 35, 30))
        self.assertIn("零度以下", gw.build_tip(2, 5, 0))
        self.assertIn("温差大", gw.build_tip(2, 20, 10))
        self.assertNotIn("温差大", gw.build_tip(2, 20, 11))


class TestFormatWeather(unittest.TestCase):
    def test_full(self):
        text = gw.format_weather("上海", WEATHER_DATA)
        lines = text.splitlines()
        self.assertEqual(len(lines), 4)
        self.assertTrue(lines[0].startswith("上海 · "))
        self.assertIn("实况：7.5°C，晴；湿度 62%，风速 10.2 km/h", lines[1])
        self.assertIn("今日：最高 12.0°C / 最低 4.0°C，多云", lines[2])
        self.assertIn("出行提示：天气晴朗", lines[3])

    def test_empty_data(self):
        text = gw.format_weather("北京", {})
        self.assertIn("未知", text)
        self.assertIn("None°C", text)

    def test_daily_missing_falls_back_to_current_condition(self):
        data = {"current": {"weather_code": 61, "temperature_2m": 9},
                "daily": {"weather_code": []}}
        text = gw.format_weather("广州", data)
        self.assertIn("今日：最高 None°C / 最低 None°C，小雨", text)
        self.assertIn("有雨", text)

    def test_unknown_code(self):
        data = {"current": {"weather_code": 12345}, "daily": {}}
        self.assertIn("未知", gw.format_weather("深圳", data))


class TestGetWeatherAndMain(unittest.TestCase):
    def test_get_weather_builtin_integration(self):
        with mock.patch.object(gw.requests, "get",
                               return_value=Resp(json_data=WEATHER_DATA)):
            self.assertIn("上海", gw.get_weather(" 上海 "))

    def test_get_weather_default_and_blank(self):
        with mock.patch.object(gw, "resolve_coords",
                               return_value=(1, 2)) as resolve, \
                mock.patch.object(gw, "fetch_weather",
                                  return_value=WEATHER_DATA):
            self.assertIn("上海", gw.get_weather())
            self.assertIn("上海", gw.get_weather(""))
            self.assertIn("上海", gw.get_weather(None))
            self.assertIn("上海", gw.get_weather("   "))
        self.assertEqual([c.args[0] for c in resolve.call_args_list],
                         ["上海"] * 4)

    def test_get_weather_unknown_propagates(self):
        with mock.patch.object(gw, "resolve_coords",
                               side_effect=gw.UnknownCityError("x")):
            with self.assertRaises(gw.UnknownCityError):
                gw.get_weather("火星")

    def _main(self, argv, **patch_kw):
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.object(gw, "get_weather", **patch_kw):
            return capture(gw.main)

    def test_main_success(self):
        rc, out, _ = self._main(["prog", "--city", "北京"],
                                return_value="北京天气")
        self.assertEqual(rc, 0)
        self.assertIn("北京天气", out)

    def test_main_default_city(self):
        with mock.patch.object(sys, "argv", ["prog"]), \
                mock.patch.object(gw, "get_weather",
                                  return_value="x") as get:
            rc, _, _ = capture(gw.main)
        self.assertEqual(rc, 0)
        get.assert_called_once_with("上海")

    def test_main_unknown_city_rc2(self):
        rc, _, err = self._main(["prog", "--city", "火星"],
                                side_effect=gw.UnknownCityError("x"))
        self.assertEqual(rc, 2)
        self.assertIn("查不到城市：火星", err)

    def test_main_weather_error_rc1(self):
        rc, _, err = self._main(["prog"],
                                side_effect=gw.WeatherError("网络挂了"))
        self.assertEqual(rc, 1)
        self.assertIn("网络挂了", err)


# ===========================================================================
# get_market
# ===========================================================================
def full_fetched():
    return {
        "pulse": {
            "updatedAt": "2026-12-08T15:00:00+08:00",
            "sentiment": {
                "score": 36, "label": "偏冷防御",
                "upCount": 1556, "downCount": 3886,
                "medianChangePct": -1.6,
                "limitUpCount": 61, "limitDownCount": 59,
                "totalAmountYi": 15800,
            },
        },
        "overview": {"indices": [
            {"name": "上证指数", "changePct": -0.5},
            {"name": "深证成指", "changePct": -0.95},
            {"name": "创业板指", "changePct": -2.25},
            {"name": "科创50", "changePct": 0.3},
        ]},
        "dark": {"marketSummary": {
            "stealthAccumulateCount": 105, "dualInflowCount": 111,
            "stealthDistributeCount": 22, "totalDarkNetYi": -15.07}},
        "limit": {
            "summary": {"sealRatePct": 55.7, "brokenCount": 43},
            "ladder": [
                {"streak": 3, "count": 3, "stocks": []},
                {"streak": 4, "count": 2,
                 "stocks": [{"name": "华映科技"}, {"name": "格尔软件"},
                            {"name": "第三只"}, {"name": "第四只"}]},
            ],
        },
        "flow": {
            "summary": {"netBuyYi": 209.83, "etfNetBuyYi": 16.28,
                        "etfNetBuyCount": 7, "trackedCount": 12},
            "nationalTeamSignal": {"label": "疑似大批量扫货"},
        },
        "etf": None,
    }


class TestMarketHelpers(unittest.TestCase):
    def test_pick(self):
        self.assertEqual(gm._pick({"a": 1, "b": 2}, "a", "b"), 1)
        self.assertEqual(gm._pick({"a": "", "b": 2}, "a", "b"), 2)
        self.assertEqual(gm._pick({"a": None, "b": 0}, "a", "b"), 0)
        self.assertIsNone(gm._pick({}, "a"))
        self.assertIsNone(gm._pick(None, "a"))
        self.assertIsNone(gm._pick([1], "a"))

    def test_num_int(self):
        self.assertEqual(gm._num("3.5"), 3.5)
        self.assertEqual(gm._num(0), 0.0)
        self.assertIsNone(gm._num(None))
        self.assertIsNone(gm._num(""))
        self.assertIsNone(gm._num("abc"))
        self.assertIsNone(gm._num(object()))
        self.assertEqual(gm._int("42.9"), 42)
        self.assertIsNone(gm._int("x"))

    def test_fmt_count(self):
        self.assertEqual(gm._fmt_count(1556), "1,556")
        self.assertEqual(gm._fmt_count(None), "未取到")

    def test_fmt_yi(self):
        self.assertEqual(gm._fmt_yi(15800), "1.58 万亿")
        self.assertEqual(gm._fmt_yi(-12345), "-1.23 万亿")
        self.assertEqual(gm._fmt_yi(10000), "1.00 万亿")
        self.assertEqual(gm._fmt_yi(209.83), "209.83 亿")
        self.assertEqual(gm._fmt_yi(200), "200 亿")
        self.assertEqual(gm._fmt_yi(-15.07), "-15.07 亿")
        self.assertEqual(gm._fmt_yi(None), "未取到")
        self.assertEqual(gm._fmt_yi("x"), "未取到")

    def test_fmt_signed_pct_rate(self):
        self.assertEqual(gm._fmt_signed_yi(16.28), "+16.28 亿")
        self.assertEqual(gm._fmt_signed_yi(0), "+0.00 亿")
        self.assertEqual(gm._fmt_signed_yi(-3), "-3.00 亿")
        self.assertEqual(gm._fmt_signed_yi(None), "未取到")
        self.assertEqual(gm._fmt_pct(-0.5), "-0.50%")
        self.assertEqual(gm._fmt_pct(1), "+1.00%")
        self.assertEqual(gm._fmt_pct(None), "未取到")
        self.assertEqual(gm._fmt_rate(55.74), "55.7%")
        self.assertEqual(gm._fmt_rate(None), "未取到")

    def test_unwrap(self):
        self.assertEqual(gm._unwrap({"data": {"a": 1}}), {"a": 1})
        wrapped = {"data": {"a": 1}, "summary": {"b": 2}}
        self.assertIs(gm._unwrap(wrapped), wrapped)
        self.assertEqual(gm._unwrap({"data": [1]}), {"data": [1]})
        self.assertEqual(gm._unwrap([1]), [1])
        self.assertIsNone(gm._unwrap(None))


class TestRefreshToken(unittest.TestCase):
    def test_success(self):
        resp = Resp(json_data={"authenticated": True, "token": "tok-1"})
        with mock.patch.object(gm.requests, "post",
                               return_value=resp) as post:
            self.assertEqual(gm.refresh_access_token("cookie-x"), "tok-1")
        kwargs = post.call_args.kwargs
        self.assertEqual(kwargs["cookies"], {"astock_rt": "cookie-x"})
        self.assertEqual(kwargs["timeout"], gm.TIMEOUT_SECS)
        self.assertTrue(post.call_args.args[0].endswith("/api/auth/refresh"))

    def test_network_and_http_error(self):
        with mock.patch.object(gm.requests, "post",
                               side_effect=requests.ConnectionError("x")):
            with self.assertRaisesRegex(gm.MarketError, "刷新请求失败"):
                gm.refresh_access_token("c")
        with mock.patch.object(gm.requests, "post",
                               return_value=Resp(status_code=401,
                                                 json_data={})):
            with self.assertRaises(gm.MarketError):
                gm.refresh_access_token("c")

    def test_not_authenticated(self):
        for payload in ({"authenticated": False, "token": "t"},
                        {"token": "t"}, ["x"], None, "str"):
            with self.subTest(payload=payload):
                with mock.patch.object(gm.requests, "post",
                                       return_value=Resp(json_data=payload)):
                    with self.assertRaisesRegex(gm.MarketError, "未认证"):
                        gm.refresh_access_token("c")

    def test_missing_token(self):
        for payload in ({"authenticated": True},
                        {"authenticated": True, "token": ""},
                        {"authenticated": True, "token": 123}):
            with self.subTest(payload=payload):
                with mock.patch.object(gm.requests, "post",
                                       return_value=Resp(json_data=payload)):
                    with self.assertRaisesRegex(gm.MarketError, "没有 access"):
                        gm.refresh_access_token("c")


class FakeSession:
    """按 path 路由的假 Session；routes[path] 为 dict 或 Exception。"""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.calls.append((url, params, headers, timeout))
        for path, value in self.routes.items():
            if url.endswith(path):
                if isinstance(value, Exception):
                    raise value
                if isinstance(value, Resp):
                    return value
                return Resp(json_data=value)
        return Resp(status_code=404, json_data={})


class TestFetchAll(unittest.TestCase):
    def _fetch(self, routes):
        session = FakeSession(routes)
        with mock.patch.object(gm.requests, "Session",
                               return_value=session):
            return gm.fetch_all("tok"), session

    def test_all_success(self):
        routes = {"/market-pulse": {"p": 1}, "/overview": {"o": 1},
                  "/dark-flow": {"d": 1}, "/limit-board": {"l": 1},
                  "/market-flow": {"f": 1}, "/broad-etf": {"e": 1}}
        fetched, session = self._fetch(routes)
        self.assertEqual(fetched, {"pulse": {"p": 1}, "overview": {"o": 1},
                                   "dark": {"d": 1}, "limit": {"l": 1},
                                   "flow": {"f": 1}, "etf": {"e": 1}})
        # Authorization 头与 dark-flow 参数
        self.assertEqual(session.calls[0][2]["Authorization"], "Bearer tok")
        dark_call = [c for c in session.calls if c[0].endswith("/dark-flow")]
        self.assertEqual(dark_call[0][1], {"limit": 5})

    def test_optional_failures_become_none(self):
        routes = {"/market-pulse": {"p": 1},
                  "/overview": requests.ConnectionError("x"),
                  "/dark-flow": Resp(status_code=500, json_data={}),
                  "/limit-board": {"l": 1},
                  "/market-flow": requests.Timeout("x"),
                  "/broad-etf": {"e": 1}}
        fetched, _ = self._fetch(routes)
        self.assertIsNone(fetched["overview"])
        self.assertIsNone(fetched["dark"])
        self.assertIsNone(fetched["flow"])
        self.assertEqual(fetched["limit"], {"l": 1})

    def test_pulse_failure_raises(self):
        with self.assertRaisesRegex(gm.MarketError, "market-pulse"):
            self._fetch({"/market-pulse": requests.ConnectionError("x")})

    def test_get_direct(self):
        session = FakeSession({"/overview": {"o": 1}})
        self.assertEqual(gm._get(session, "t", "/overview"), {"o": 1})
        with self.assertRaises(gm.MarketError):
            gm._get(session, "t", "/nope")


class TestParseDate(unittest.TestCase):
    def test_pulse_updated_at_z(self):
        moment = gm._parse_date(
            {"pulse": {"updatedAt": "2026-12-08T07:00:00Z"}})
        self.assertEqual(moment.strftime("%Y-%m-%d %H"), "2026-12-08 15")

    def test_overview_fallback_snake(self):
        moment = gm._parse_date({
            "pulse": {"updatedAt": "not-a-date"},
            "overview": {"updated_at": "2026-12-07T15:00:00+08:00"}})
        self.assertEqual(moment.strftime("%Y-%m-%d"), "2026-12-07")

    def test_no_date_uses_now(self):
        for fetched in ({}, {"pulse": None, "overview": {}},
                        {"pulse": {"updatedAt": 123}}):
            moment = gm._parse_date(fetched)
            self.assertLess(abs((moment - gm.datetime.now(gm.TZ))
                                .total_seconds()), 60)


class TestIndicesLadderEtf(unittest.TestCase):
    def test_indices_matched(self):
        text = gm._indices_text(full_fetched()["overview"])
        self.assertEqual(text, "上证 -0.50% / 深成 -0.95% / 创业板 -2.25% "
                               "/ 科创 +0.30%")

    def test_indices_snake_and_missing_pct(self):
        overview = {"indices": [{"name": "上证指数", "change_pct": 1.2},
                                {"name": "北证50"}]}
        self.assertEqual(gm._indices_text(overview),
                         "上证 +1.20% / 北证 未取到")

    def test_indices_fallback_first_three(self):
        overview = {"indices": [{"name": f"指数{i}", "changePct": i}
                                for i in range(5)]}
        text = gm._indices_text(overview)
        self.assertEqual(text.count("/"), 2)
        self.assertIn("指数0", text)

    def test_indices_empty(self):
        for overview in (None, "x", {}, {"indices": []},
                         {"indices": [None, "junk"]}):
            # 注：fallback 对非 dict 行会崩，见报告疑似 bug；此处只测
            # 能安全返回的形态（非 dict 行单独在下个用例记录行为）。
            if overview == {"indices": [None, "junk"]}:
                continue
            self.assertEqual(gm._indices_text(overview), "未取到")

    def test_indices_nondict_row_fallback_crashes(self):
        # 记录现状（疑似 bug）：indices 含非 dict 且无关键字命中时
        # fallback 直接 r.get 抛 AttributeError。
        with self.assertRaises(AttributeError):
            gm._indices_text({"indices": [None]})

    def test_ladder_full(self):
        text = gm._ladder_text(full_fetched()["limit"])
        self.assertEqual(text, "最高 4 连板 2 只（华映科技、格尔软件、第三只），"
                               "3 连板 3 只")

    def test_ladder_variants(self):
        self.assertEqual(gm._ladder_text(None), "未取到")
        self.assertEqual(gm._ladder_text({"ladder": []}), "未取到")
        self.assertEqual(gm._ladder_text({"ladder": ["junk"]}), "未取到")
        self.assertEqual(
            gm._ladder_text({"ladder": [{"streak": 5}]}),
            "最高 5 连板 只数未取到")
        self.assertEqual(
            gm._ladder_text({"ladder": [{"streak": 2, "count": 1,
                                         "stocks": [{"x": 1}, "junk"]}]}),
            "最高 2 连板 1 只")

    def test_etf_from_flow(self):
        fetched = full_fetched()
        self.assertEqual(
            gm._etf_text(fetched["flow"], None),
            "国家队 ETF 净买 +16.28 亿（7/12 净买），信号“疑似大批量扫货”")

    def test_etf_flow_wrapped_in_data(self):
        flow = {"data": {"summary": {"etf_net_buy_yi": -2.5,
                                     "tracked_count": 9},
                         "national_team_signal": {"label": "减持"}}}
        self.assertEqual(gm._etf_text(flow, None),
                         "国家队 ETF 净买 -2.50 亿（共 9 只），信号“减持”")

    def test_etf_broad_fallback(self):
        etf = {"summary": {"totalNetBuyYi": 3.0, "buyGroups": 2,
                           "trackedEtfCount": 12,
                           "behaviorLabel": "观望"}}
        self.assertEqual(gm._etf_text({"summary": {}}, etf),
                         "国家队 ETF 净买 +3.00 亿（2/12 净买），信号“观望”")
        # broad-etf 也可能包 data 层
        self.assertIn("+3.00", gm._etf_text(None, {"data": etf}))

    def test_etf_missing_and_no_counts(self):
        self.assertEqual(gm._etf_text(None, None), "未取到")
        self.assertEqual(gm._etf_text("junk", "junk"), "未取到")
        self.assertEqual(
            gm._etf_text({"summary": {"etfNetBuyYi": 1}}, None),
            "国家队 ETF 净买 +1.00 亿")


class TestFormatMarket(unittest.TestCase):
    def test_full(self):
        text = gm.format_market(full_fetched())
        lines = text.splitlines()
        self.assertEqual(lines[0], "A股大盘 · 2026-12-08（周二） · 来源 biga")
        self.assertEqual(lines[1], "情绪：36（偏冷防御）")
        self.assertEqual(lines[2],
                         "涨跌：上涨 1,556 家 / 下跌 3,886 家（个股中位数 -1.60%）")
        self.assertEqual(lines[3],
                         "涨停 61 家 / 跌停 59 家；封板率 55.7%，炸板 43 家")
        self.assertEqual(lines[4], "成交：1.58 万亿")
        self.assertTrue(lines[5].startswith("指数：上证 -0.50%"))
        self.assertTrue(lines[6].startswith("涨停梯队：最高 4 连板"))
        self.assertIn("潜伏吸筹 105 只", lines[7])
        self.assertIn("暗盘净额 -15.07 亿", lines[7])
        self.assertIn("主力资金净买 +209.83 亿", lines[8])
        self.assertIn("国家队 ETF 净买 +16.28 亿", lines[8])

    def test_empty_all_missing(self):
        text = gm.format_market({})
        self.assertIn("情绪：未取到", text)
        self.assertIn("上涨 未取到 家", text)
        self.assertNotIn("个股中位数", text)
        self.assertNotIn("封板率", text)
        self.assertIn("成交：未取到", text)
        self.assertIn("指数：未取到", text)
        self.assertIn("涨停梯队：未取到", text)
        self.assertIn("主力资金净买 未取到；未取到", text)

    def test_snake_case_and_partial(self):
        fetched = {
            "pulse": {"sentiment": {"score": "50", "up_count": 10,
                                    "down_count": 20,
                                    "total_amount_yi": 8000}},
            "limit": {"summary": {"broken_count": 5}},
            "dark": {"market_summary": {"dual_inflow_count": 3}},
            "flow": {"data": {"summary": {"net_buy_yi": -1.5}}},
        }
        text = gm.format_market(fetched)
        self.assertIn("情绪：50\n", text + "\n")  # 无 label 不加括号
        self.assertIn("封板率 未取到，炸板 5 家", text)
        self.assertIn("双向流入 3 只", text)
        self.assertIn("主力资金净买 -1.50 亿", text)
        self.assertIn("成交：8000 亿", text)

    def test_nondict_pulse_or_limit_crashes(self):
        # 记录现状（疑似 bug）：接口返回非 dict JSON 时格式化直接崩，
        # 而不是整段写“未取到”。
        with self.assertRaises(AttributeError):
            gm.format_market({"pulse": [1, 2]})
        with self.assertRaises(AttributeError):
            gm.format_market({"limit": "junk"})


class TestGetMarketAndMain(unittest.TestCase):
    def test_missing_credential(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("BIGA_REFRESH_COOKIE", None)
            with self.assertRaises(gm.MissingCredentialError):
                gm.get_market()
            with self.assertRaises(gm.MissingCredentialError):
                gm.get_market("   ")

    def test_explicit_cookie(self):
        with mock.patch.object(gm, "refresh_access_token",
                               return_value="tok") as refresh, \
                mock.patch.object(gm, "fetch_all",
                                  return_value=full_fetched()) as fetch:
            text = gm.get_market(" cookie-x ")
        refresh.assert_called_once_with("cookie-x")
        fetch.assert_called_once_with("tok")
        self.assertIn("A股大盘", text)

    def test_env_cookie(self):
        with mock.patch.dict(os.environ,
                             {"BIGA_REFRESH_COOKIE": "env-cookie"}), \
                mock.patch.object(gm, "refresh_access_token",
                                  return_value="tok") as refresh, \
                mock.patch.object(gm, "fetch_all", return_value={}):
            gm.get_market()
        refresh.assert_called_once_with("env-cookie")

    def test_main_success(self):
        with mock.patch.object(gm, "get_market", return_value="大盘文本"):
            rc, out, _ = capture(gm.main)
        self.assertEqual((rc, "大盘文本" in out), (0, True))

    def test_main_missing_rc2(self):
        with mock.patch.object(
                gm, "get_market",
                side_effect=gm.MissingCredentialError("未设置")):
            rc, _, err = capture(gm.main)
        self.assertEqual(rc, 2)
        self.assertIn("未设置", err)

    def test_main_market_error_rc1(self):
        with mock.patch.object(gm, "get_market",
                               side_effect=gm.MarketError("刷新失败")):
            rc, _, err = capture(gm.main)
        self.assertEqual(rc, 1)
        self.assertIn("刷新失败", err)


# ===========================================================================
# Shell hooks：假环境基类
# ===========================================================================
REAL_PYTHON3 = shutil.which("python3") or "/usr/bin/python3"

RUNTIME = r"""
silent() { echo "SILENT: ${1:-} ${2:-}"; exit 0; }
wake() { echo "WAKE: ${1:-} ${2:-}"; exit 0; }
log() { echo "LOG: ${1:-} ${2:-}"; }
hook_state_get() {
  if [[ -f "$HOOK_STATE_FILE" ]]; then cat "$HOOK_STATE_FILE"; else echo '{}'; fi
}
hook_state_set() { printf '%s' "$1" > "$HOOK_STATE_FILE"; echo "STATE_SET: $1"; }
"""

# 假快路径执行器：.venv/bin/python -m feishu_bridge.tools.fast_path <cmd> <id>
# 返回码由 FAKE_FP_RC_<CMD> 或 FAKE_FP_RC_<CMD>_<ID> 控制（默认 0）。
FAKE_FP = r"""#!/usr/bin/env bash
echo "fp $*" >> "$FAKE_FP_LOG"
cmd="${3:-}"; rid="${4:-}"
key="$(printf '%s_%s' "$cmd" "$rid" | tr 'a-z-' 'A-Z_')"
var="FAKE_FP_RC_$key"; rc="${!var:-}"
if [[ -z "$rc" ]]; then
  key2="$(printf '%s' "$cmd" | tr 'a-z-' 'A-Z_')"
  var2="FAKE_FP_RC_$key2"; rc="${!var2:-0}"
fi
exit "$rc"
"""

# 假 python3：只拦截 intent_classifier，其余透传真 python3（DB 查询）。
FAKE_PYTHON3 = r"""#!/usr/bin/env bash
case "$*" in
  *intent_classifier*)
    echo "intent $* DM=${FEISHU_DM_CHAT_ID:-}" >> "$FAKE_INTENT_LOG"
    exit "${FAKE_INTENT_RC:-0}" ;;
esac
exec "$REAL_PYTHON3" "$@"
"""

FAKE_SYSTEMCTL = r"""#!/usr/bin/env bash
echo "systemctl $*" >> "$FAKE_SYSTEMCTL_LOG"
cmd="${1:-}"
case "$cmd" in
  is-active)
    unit="${@: -1}"
    case "$unit" in
      *gateway*) [[ "${FAKE_ACTIVE_GATEWAY:-1}" == "1" ]] ;;
      *queue*) [[ "${FAKE_ACTIVE_QUEUE:-1}" == "1" ]] ;;
      *) exit 0 ;;
    esac ;;
  start) exit "${FAKE_START_RC:-0}" ;;
  restart) exit "${FAKE_RESTART_RC:-0}" ;;
  daemon-reload) exit "${FAKE_DAEMON_RELOAD_RC:-0}" ;;
  enable|reset-failed) exit 0 ;;
  show) echo "${FAKE_ENTERED:-1}"; exit 0 ;;
  *) exit 0 ;;
esac
"""

FAKE_CURL = r"""#!/usr/bin/env bash
echo "curl $*" >> "$FAKE_CURL_LOG"
exit "${FAKE_CURL_RC:-0}"
"""

MESSAGES_SCHEMA = """
CREATE TABLE messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT UNIQUE, chat_id TEXT, open_id TEXT,
    sender_name TEXT, message_type TEXT, content TEXT,
    file_key TEXT, file_name TEXT, status TEXT DEFAULT 'new',
    reply_text TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    create_time_ms INTEGER DEFAULT 0, send_error TEXT,
    sent_chunks INTEGER DEFAULT 0, claimed_at INTEGER DEFAULT 0,
    handled_by TEXT DEFAULT '', replied_at INTEGER,
    intent TEXT DEFAULT '', source TEXT DEFAULT 'wss',
    fast_path_failed_at INTEGER, ack_reaction_id TEXT DEFAULT '',
    send_attempts INTEGER DEFAULT 0, retry_at INTEGER DEFAULT 0,
    first_attempt_at INTEGER DEFAULT 0, needs_agent INTEGER DEFAULT 0,
    last_wake_at INTEGER DEFAULT 0, wake_attempts INTEGER DEFAULT 0,
    failure_notified INTEGER DEFAULT 0, claim_token TEXT DEFAULT ''
)
"""


class ShellBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="hook-test-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.home = os.path.join(self.tmp, "home")
        self.bridge = os.path.join(
            self.home, "workspace", "feishu-muse-bridge")
        self.systemd_dir = os.path.join(self.tmp, "systemd-system")
        self.fakebin = os.path.join(self.tmp, "fakebin")
        for d in (os.path.join(self.bridge, "feishu_bridge", "tools"),
                  os.path.join(self.bridge, "systemd"),
                  os.path.join(self.bridge, ".venv", "bin"),
                  self.systemd_dir, self.fakebin):
            os.makedirs(d)
        # executor_available 只查文件存在；内容不被真执行（假 python 拦截）
        self._write(os.path.join(
            self.bridge, "feishu_bridge", "tools", "fast_path.py"), "# fake\n")
        self.fp_python = os.path.join(self.bridge, ".venv", "bin", "python")
        self._write(self.fp_python, FAKE_FP, executable=True)
        for unit in ("feishu-gateway.service", "feishu-queue-api.service"):
            self._write(os.path.join(self.bridge, "systemd", unit),
                        "[Unit]\nDescription=fake\n")
            self._write(os.path.join(self.systemd_dir, unit),
                        "[Unit]\nDescription=fake\n")
        self.runtime = os.path.join(self.tmp, "runtime.sh")
        self._write(self.runtime, RUNTIME)
        self.state_file = os.path.join(self.tmp, "hook_state.json")
        self.logs = {}
        for name in ("fp", "intent", "systemctl", "curl", "sudo"):
            self.logs[name] = os.path.join(self.tmp, f"{name}.log")
        self._write(os.path.join(self.fakebin, "python3"),
                    FAKE_PYTHON3, executable=True)
        self._write(os.path.join(self.fakebin, "systemctl"),
                    FAKE_SYSTEMCTL, executable=True)
        self._write(os.path.join(self.fakebin, "curl"),
                    FAKE_CURL, executable=True)
        self._write(os.path.join(self.fakebin, "sleep"),
                    "#!/usr/bin/env bash\nexit 0\n", executable=True)
        self._write(os.path.join(self.fakebin, "sudo"),
                    '#!/usr/bin/env bash\necho "sudo $*" >> "$FAKE_SUDO_LOG"\n'
                    "exit 99\n", executable=True)
        self.db_path = os.path.join(self.bridge, "messages.db")
        self.now = int(time.time())

    @staticmethod
    def _write(path, content, executable=False):
        with open(path, "w", encoding="utf-8") as f:
            f.write(content)
        if executable:
            os.chmod(path, 0o755)

    def env(self, **extra):
        env = {
            "HOME": self.home,
            "PATH": self.fakebin + ":/usr/bin:/bin",
            "HATCH_HOOK_RUNTIME": self.runtime,
            "HOOK_STATE_FILE": self.state_file,
            "REAL_PYTHON3": REAL_PYTHON3,
            "BRIDGE": self.bridge,
            "SYSTEMD_DIR": self.systemd_dir,
            "FAKE_FP_LOG": self.logs["fp"],
            "FAKE_INTENT_LOG": self.logs["intent"],
            "FAKE_SYSTEMCTL_LOG": self.logs["systemctl"],
            "FAKE_CURL_LOG": self.logs["curl"],
            "FAKE_SUDO_LOG": self.logs["sudo"],
            "LANG": "C.UTF-8",
        }
        env.update({k: str(v) for k, v in extra.items()})
        return env

    def run_hook(self, script, **extra_env):
        proc = subprocess.run(
            ["bash", os.path.join(HOOKS_DIR, script)],
            env=self.env(**extra_env), capture_output=True, text=True,
            timeout=30)
        self.assertEqual(proc.returncode, 0,
                         f"{script} rc={proc.returncode}\n"
                         f"stdout={proc.stdout}\nstderr={proc.stderr}")
        # 假 sudo 绝不能被调用（不真装 systemd）
        self.assertFalse(os.path.exists(self.logs["sudo"]),
                         "sudo 不应被调用")
        return proc.stdout

    def log_text(self, name):
        if not os.path.exists(self.logs[name]):
            return ""
        with open(self.logs[name], encoding="utf-8") as f:
            return f.read()

    # -- DB 工具 -----------------------------------------------------------
    def make_db(self, schema=MESSAGES_SCHEMA):
        conn = sqlite3.connect(self.db_path)
        conn.execute(schema)
        conn.commit()
        conn.close()

    def insert(self, **cols):
        defaults = {"message_id": f"om_{time.time_ns()}",
                    "chat_id": "oc_dm", "open_id": "ou_owner",
                    "message_type": "text", "content": "hello",
                    "status": "new", "source": "wss"}
        defaults.update(cols)
        conn = sqlite3.connect(self.db_path)
        cur = conn.execute(
            f"INSERT INTO messages ({', '.join(defaults)}) "
            f"VALUES ({', '.join('?' * len(defaults))})",
            list(defaults.values()))
        conn.commit()
        row_id = cur.lastrowid
        conn.close()
        return row_id

    def row(self, row_id):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        r = conn.execute("SELECT * FROM messages WHERE id=?",
                         (row_id,)).fetchone()
        conn.close()
        return dict(r) if r else None

    def set_state(self, state):
        self._write(self.state_file, json.dumps(state))

    def get_state(self):
        with open(self.state_file, encoding="utf-8") as f:
            return json.load(f)


# ===========================================================================
# hooks/feishu-new-message.sh
# ===========================================================================
class TestNewMessageHook(ShellBase):
    SCRIPT = "feishu-new-message.sh"

    def test_db_missing_silent(self):
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu queue db not found", out)
        self.assertFalse(os.path.exists(
            os.path.join(self.bridge, "hook_last_run")))

    def test_no_new_message_silent_and_health_signal(self):
        self.make_db()
        self.insert(status="done")
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no new feishu message", out)
        with open(os.path.join(self.bridge, "hook_last_run")) as f:
            self.assertGreater(int(f.read()), 0)

    def test_new_text_handle_miss_wakes(self):
        self.make_db()
        rid = self.insert(content="查一下天气")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"stuck":false', out)
        self.assertIn("查一下天气", out)
        row = self.row(rid)
        self.assertEqual(row["wake_attempts"], 1)
        self.assertGreaterEqual(row["last_wake_at"], self.now)
        fp = self.log_text("fp")
        # hook 瘦身：interim 并入 handle、intent 不再 spawn
        self.assertNotIn(f"interim {rid}", fp)
        self.assertIn(f"handle {rid}", fp)
        self.assertEqual(self.log_text("intent"), "")

    def test_new_text_handle_hit_no_wake(self):
        self.make_db()
        rid = self.insert()
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=0)
        self.assertIn("SILENT: no feishu message needs a worker", out)
        self.assertEqual(self.row(rid)["wake_attempts"], 0)

    def test_handle_executor_error_falls_back_to_wake(self):
        self.make_db()
        rid = self.insert()
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=1)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_backoff_blocks_wake(self):
        self.make_db()
        rid = self.insert(last_wake_at=self.now - 10, wake_attempts=1)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"SILENT: already woke for feishu message {rid}", out)
        self.assertEqual(self.row(rid)["wake_attempts"], 1)
        self.assertNotIn("handle", self.log_text("fp"))

    def test_backoff_expired_wakes_again(self):
        self.make_db()
        rid = self.insert(last_wake_at=self.now - 100, wake_attempts=1)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertIn('"stuck":false', out)
        self.assertEqual(self.row(rid)["wake_attempts"], 2)

    def test_third_wake_marks_stuck_and_notifies(self):
        self.make_db()
        rid = self.insert(last_wake_at=self.now - 1000, wake_attempts=2)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn('"stuck":true', out)
        self.assertIn(f"stuck {rid}", self.log_text("fp"))
        self.assertEqual(self.row(rid)["wake_attempts"], 3)

    def test_processing_lease_expired_recycled_and_woken(self):
        self.make_db()
        rid = self.insert(status="processing",
                          claimed_at=self.now - 400, claim_token="tok-old")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        row = self.row(rid)
        self.assertEqual(row["status"], "new")
        self.assertEqual(row["claimed_at"], 0)
        self.assertEqual(row["claim_token"], "")

    def test_processing_lease_fresh_untouched(self):
        self.make_db()
        rid = self.insert(status="processing", claimed_at=self.now - 10,
                          claim_token="tok")
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no new feishu message", out)
        self.assertEqual(self.row(rid)["status"], "processing")
        self.assertEqual(self.row(rid)["claim_token"], "tok")

    def test_sending_stuck_becomes_send_failed_no_wake(self):
        self.make_db()
        rid = self.insert(status="sending", claimed_at=self.now - 400,
                          claim_token="tok", needs_agent=0, send_attempts=1)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no feishu message needs a worker", out)
        row = self.row(rid)
        self.assertEqual(row["status"], "send_failed")
        self.assertGreaterEqual(row["retry_at"], self.now)
        self.assertEqual(row["claimed_at"], 0)
        self.assertEqual(row["claim_token"], "")

    def test_sending_fresh_untouched(self):
        self.make_db()
        rid = self.insert(status="sending", claimed_at=self.now - 10)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no new feishu message", out)
        self.assertEqual(self.row(rid)["status"], "sending")

    def test_stop_and_new_priority_over_older_row(self):
        for content in ("/stop", "  /new 重新开始"):
            with self.subTest(content=content):
                if os.path.exists(self.db_path):
                    os.remove(self.db_path)
                self.make_db()
                self.insert(content="普通消息")
                urgent = self.insert(content=content)
                out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
                self.assertIn(f"WAKE: new feishu message {urgent}", out)

    def test_send_failed_needs_agent_wakes(self):
        self.make_db()
        rid = self.insert(status="send_failed", needs_agent=1,
                          send_attempts=2)
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        self.assertNotIn("handle", self.log_text("fp"))

    def test_send_failed_attempts_exhausted_wakes(self):
        self.make_db()
        rid = self.insert(status="send_failed", needs_agent=0,
                          send_attempts=8)
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_send_failed_retryable_left_to_queue_api(self):
        self.make_db()
        self.insert(status="send_failed", needs_agent=0, send_attempts=3)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: no feishu message needs a worker", out)

    def test_send_failed_backoff(self):
        self.make_db()
        rid = self.insert(status="send_failed", needs_agent=1,
                          last_wake_at=self.now - 10, wake_attempts=1)
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"SILENT: already woke for feishu message {rid}", out)

    def test_card_action_handled_no_wake(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=0)
        self.assertIn("SILENT: no feishu message needs a worker", out)
        self.assertIn(f"card-action {rid}", self.log_text("fp"))

    def test_card_action_rc1_treated_handled(self):
        self.make_db()
        self.insert(message_type="card_action", content="{}")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=1)
        self.assertIn("SILENT: no feishu message needs a worker", out)

    def test_card_action_rc2_fallback_wake(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=2)
        self.assertIn("LOG: card action executor fallback", out)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_card_action_send_failed_also_executor(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}",
                          status="send_failed", needs_agent=1)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=0)
        self.assertIn("SILENT: no feishu message needs a worker", out)
        self.assertIn(f"card-action {rid}", self.log_text("fp"))

    def test_executor_unavailable_card_falls_back_to_wake(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}")
        os.remove(self.fp_python)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("LOG: card action executor unavailable", out)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_executor_unavailable_card_backoff_silent(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}",
                          last_wake_at=self.now - 10, wake_attempts=1)
        os.remove(self.fp_python)
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"SILENT: already woke for feishu message {rid}", out)

    def test_executor_unavailable_text_wakes(self):
        # .venv 缺失：interim 跳过，handle 调用失败（127）回落唤醒，不吞行
        self.make_db()
        rid = self.insert()
        os.remove(self.fp_python)
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_old_schema_missing_optional_columns(self):
        # 旧结构库：无 send_attempts/retry_at/needs_agent/last_wake_at 等列，
        # 列容错应让查询照常返回行（needs_agent 默认 1）。
        self.make_db(schema="""
            CREATE TABLE messages (
                id INTEGER PRIMARY KEY, message_id TEXT, chat_id TEXT,
                open_id TEXT, message_type TEXT, content TEXT,
                status TEXT, source TEXT, fast_path_failed_at INTEGER,
                claimed_at INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)""")
        rid = self.insert(status="send_failed")
        out = self.run_hook(self.SCRIPT)
        self.assertIn(f"WAKE: new feishu message {rid}", out)
        # 唤醒记账写库失败只记日志、不阻塞唤醒
        self.assertIn("LOG: feishu wake record failed", out)

    def test_corrupt_db_query_failure(self):
        self._write(self.db_path, "this is not sqlite at all" * 10)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("LOG: feishu new-message db query failed", out)
        self.assertIn("SILENT: feishu queue db query failed", out)
        self.assertTrue(os.path.exists(
            os.path.join(self.bridge, "hook_last_error")))
        # 查询失败绝不能写 hook_last_run（否则 doctor 误判健康）
        self.assertFalse(os.path.exists(
            os.path.join(self.bridge, "hook_last_run")))

    def test_lock_held_silent(self):
        self.make_db()
        self.insert()
        lock_path = os.path.join(self.bridge, "feishu-new-message.lock")
        with open(lock_path, "w") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: hook already running", out)

    def test_max_fp_calls_per_round(self):
        self.make_db()
        for _ in range(4):
            self.insert(message_type="card_action", content="{}")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=0)
        self.assertIn("SILENT: no feishu message needs a worker", out)
        self.assertEqual(self.log_text("fp").count("card-action"), 3)

    def test_intent_failure_does_not_block_wake(self):
        # hook 瘦身后 intent 不在唤醒前路径，分类失败无从阻塞
        self.make_db()
        rid = self.insert()
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2,
                            FAKE_INTENT_RC=1)
        self.assertNotIn("intent classify", out)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_dm_chat_id_read_from_env_file(self):
        self.make_db()
        self.insert()
        self._write(os.path.join(self.bridge, ".env"),
                    "FEISHU_APP_ID=cli_fake\nFEISHU_DM_CHAT_ID=oc_test123\n")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=0)
        # DM id 只供已移出的 intent 分类用；瘦身后不 spawn，
        # .env 存在不影响 hook 正常静默完成
        self.assertIn("SILENT:", out)

    def test_first_handled_second_woken(self):
        self.make_db()
        first = self.insert(content="天气")
        second = self.insert(content="帮我写报告")
        out = self.run_hook(
            self.SCRIPT,
            **{f"FAKE_FP_RC_HANDLE_{first}": 0,
               f"FAKE_FP_RC_HANDLE_{second}": 2})
        self.assertIn(f"WAKE: new feishu message {second}", out)

    def test_non_text_new_row_wakes(self):
        # post/image/file 等非 text 的 new 行也必须能唤醒（2026-12-09 修）
        self.make_db()
        rid = self.insert(message_type="image", content="[图片] 翻译一下")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_stuck_notice_failure_does_not_block_wake(self):
        self.make_db()
        rid = self.insert(last_wake_at=self.now - 1000, wake_attempts=2)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2,
                            FAKE_FP_RC_STUCK=1)
        self.assertIn("LOG: feishu stuck notice failed", out)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    # --- A 批：守窗 heartbeat + card_action 交接防空转 ---
    def _write_heartbeat(self, updated_at):
        self._write(os.path.join(self.bridge, "worker_heartbeat.json"),
                    json.dumps({"pid": 4242, "state": "waiting",
                                "updated_at": updated_at}))

    def test_heartbeat_fresh_suppresses_wake(self):
        self.make_db()
        rid = self.insert(content="连发第二条")
        self._write_heartbeat(self.now - 3)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn("SILENT: worker heartbeat fresh", out)
        self.assertNotIn("WAKE:", out)
        # 不消耗退避账：守窗 worker 直接 claim
        self.assertEqual(self.row(rid)["wake_attempts"], 0)
        # progress-card 默认关：shell 层不 spawn（hook 瘦身）
        self.assertNotIn(f"progress-card {rid}", self.log_text("fp"))

    def test_heartbeat_stale_wakes(self):
        self.make_db()
        rid = self.insert(content="新消息")
        self._write_heartbeat(self.now - 120)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        self.assertIn(f"WAKE: new feishu message {rid}", out)

    def test_handed_off_card_action_skips_executor(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}",
                          fast_path_failed_at=self.now - 5)
        text_id = self.insert(content="后续文本")
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_HANDLE=2)
        # 执行器不重跑（防 claim/release 空转），后续文本不被堵
        self.assertNotIn("card-action", self.log_text("fp"))
        self.assertIn("WAKE:", out)

    def test_card_action_rc2_backoff_silent(self):
        self.make_db()
        rid = self.insert(message_type="card_action", content="{}",
                          last_wake_at=self.now - 10, wake_attempts=1)
        out = self.run_hook(self.SCRIPT, FAKE_FP_RC_CARD_ACTION=2)
        self.assertIn(f"SILENT: already woke for feishu message {rid}", out)


# ===========================================================================
# hooks/feishu-bridge-watchdog.sh
# ===========================================================================
class TestWatchdogHook(ShellBase):
    SCRIPT = "feishu-bridge-watchdog.sh"

    def setUp(self):
        super().setUp()
        self.write_wss(connected=True, hb_ms=self.now * 1000)

    def write_wss(self, connected=True, hb_ms=None, backfill="absent"):
        data = {"connected": connected,
                "last_heartbeat_at": self.now * 1000 if hb_ms is None else hb_ms}
        if backfill != "absent":
            data["last_backfill"] = backfill
        self._write(os.path.join(self.bridge, "wss_status.json"),
                    json.dumps(data))

    def test_healthy_silent_no_restart(self):
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu bridge healthy", out)
        ctl = self.log_text("systemctl")
        self.assertNotIn("start", ctl.replace("is-active", ""))
        self.assertNotIn("restart", ctl)
        self.assertNotIn("STATE_SET", out)

    def test_health_check_fail_first_round_grace(self):
        out = self.run_hook(self.SCRIPT, FAKE_CURL_RC=1)
        self.assertIn("SILENT: feishu watchdog still failing (grace period",
                      out)
        self.assertEqual(self.log_text("curl").count("curl"), 5)
        state = self.get_state()
        self.assertEqual(state["cause"], "health-check-failed")
        self.assertEqual(state["fail_streak"], 1)
        self.assertGreater(state["outage_since"], 0)
        self.assertEqual(state["notified"], False)

    def test_health_check_fail_second_round_wakes(self):
        self.set_state({"outage_since": self.now - 30,
                        "cause": "health-check-failed", "notified": False,
                        "last_wake_at": 0, "fail_streak": 1})
        out = self.run_hook(self.SCRIPT, FAKE_CURL_RC=1)
        self.assertIn("WAKE: feishu bridge watchdog: recovery failed", out)
        self.assertIn('"recovered":false', out)
        state = self.get_state()
        self.assertEqual(state["fail_streak"], 2)
        self.assertGreaterEqual(state["last_wake_at"], self.now)

    def test_still_failing_throttled(self):
        self.set_state({"outage_since": self.now - 900, "cause": "wss-stale",
                        "notified": False, "last_wake_at": self.now - 60,
                        "fail_streak": 3})
        out = self.run_hook(self.SCRIPT, FAKE_CURL_RC=1)
        self.assertIn("SILENT: feishu watchdog still failing (throttled)",
                      out)
        self.assertEqual(self.get_state()["fail_streak"], 4)

    def test_gateway_unit_missing_reinstalled_and_deferred(self):
        # 换机场景：unit 丢失 -> 拷贝重装 + daemon-reload + enable + start；
        # 本轮刚启动网关，wss 检查 deferred，断线起点暂存 pending。
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        self.write_wss(connected=False, hb_ms=(self.now - 3600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("LOG: feishu watchdog: reinstalled missing unit", out)
        self.assertIn("SILENT: feishu bridge gateway just started", out)
        self.assertTrue(os.path.exists(
            os.path.join(self.systemd_dir, "feishu-gateway.service")))
        ctl = self.log_text("systemctl")
        for expect in ("daemon-reload", "enable feishu-gateway.service",
                       "reset-failed feishu-gateway.service",
                       "start feishu-gateway.service"):
            self.assertIn(expect, ctl)
        self.assertNotIn("restart", ctl)
        state = self.get_state()
        self.assertEqual(state["pending_cause"], "vm-replaced")
        self.assertEqual(state["pending_since"], self.now - 3600)
        self.assertEqual(state["outage_since"], 0)

    def test_unit_missing_no_canonical_copy(self):
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        os.remove(os.path.join(self.bridge, "systemd",
                               "feishu-gateway.service"))
        self.write_wss(hb_ms=(self.now + 3600) * 1000)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("grace period", out)
        self.assertEqual(self.get_state()["cause"],
                         "unit-missing-no-canonical-copy")

    def test_daemon_reload_failure(self):
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        self.write_wss(hb_ms=(self.now + 3600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_DAEMON_RELOAD_RC=1,
                            FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("grace period", out)
        self.assertEqual(self.get_state()["cause"], "daemon-reload-failed")
        # unit 文件已拷贝过去，但未标记重装成功
        self.assertTrue(os.path.exists(
            os.path.join(self.systemd_dir, "feishu-gateway.service")))

    def test_gateway_inactive_start_failure(self):
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0,
                            FAKE_START_RC=1)
        self.assertIn("grace period", out)
        self.assertEqual(self.get_state()["cause"], "start-failed")
        self.assertTrue(os.path.isdir(os.path.join(self.bridge, "logs")))

    def test_gateway_inactive_restarted_then_healthy(self):
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("LOG: feishu watchdog: restarted gateway", out)
        self.assertIn("SILENT: feishu bridge healthy", out)

    def test_queue_unit_missing_reinstalled(self):
        os.remove(os.path.join(self.systemd_dir,
                               "feishu-queue-api.service"))
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_QUEUE=0)
        self.assertIn("reinstalled missing unit feishu-queue-api.service",
                      out)
        self.assertIn("SILENT: feishu bridge healthy", out)

    def test_wss_disconnected_restarts_gateway(self):
        self.write_wss(connected=False, hb_ms=(self.now - 600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED=1)
        self.assertIn("LOG: feishu watchdog: restarted gateway (wss stale)",
                      out)
        self.assertIn("grace period", out)
        self.assertIn("restart feishu-gateway.service",
                      self.log_text("systemctl"))
        self.assertEqual(self.get_state()["cause"], "wss-stale")

    def test_wss_heartbeat_stale_restarts_gateway(self):
        self.write_wss(connected=True, hb_ms=(self.now - 600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED=1)
        self.assertIn("restarted gateway (wss stale)", out)

    def test_wss_status_missing_treated_stale(self):
        os.remove(os.path.join(self.bridge, "wss_status.json"))
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED=1)
        self.assertIn("restarted gateway (wss stale)", out)

    def test_wss_restart_failure_wakes_on_second_round(self):
        self.write_wss(connected=False, hb_ms=(self.now - 600) * 1000)
        self.set_state({"outage_since": self.now - 300, "cause": "wss-stale",
                        "notified": False, "last_wake_at": 0,
                        "fail_streak": 1})
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED=1, FAKE_RESTART_RC=1)
        self.assertIn("WAKE: feishu bridge watchdog: recovery failed", out)
        self.assertIn("wss-restart-failed", out)

    def test_gateway_started_recently_grace_defers(self):
        with open("/proc/uptime") as f:
            uptime_us = int(float(f.read().split()[0]) * 1_000_000)
        self.write_wss(connected=False, hb_ms=(self.now - 600) * 1000)
        out = self.run_hook(self.SCRIPT,
                            FAKE_ENTERED=uptime_us - 10_000_000)
        self.assertIn("gateway started recently, skip wss-stale check", out)
        self.assertIn("SILENT: feishu bridge gateway just started", out)
        self.assertNotIn("restart", self.log_text("systemctl"))
        state = self.get_state()
        self.assertEqual(state["pending_cause"], "wss-stale")
        self.assertEqual(state["pending_since"], self.now - 600)

    def test_gateway_entered_invalid_no_grace(self):
        self.write_wss(connected=False, hb_ms=(self.now - 600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED="abc")
        self.assertIn("restarted gateway (wss stale)", out)

    def _recovery(self, downtime, backfill="absent", cause="wss-stale",
                  notified=False):
        self.set_state({"outage_since": self.now - downtime, "cause": cause,
                        "notified": notified, "last_wake_at": 0,
                        "fail_streak": 2})
        self.write_wss(connected=True, hb_ms=self.now * 1000,
                       backfill=backfill)
        return self.run_hook(self.SCRIPT)

    def test_recovery_with_backfill_impact_wakes(self):
        out = self._recovery(600, backfill={"total_enqueued": 3,
                                            "chats": []})
        self.assertIn("WAKE: feishu bridge recovered", out)
        self.assertIn('"recovered":true', out)
        self.assertEqual(set(self.get_state()), {"last_wake_at"})

    def test_recovery_no_impact_silent(self):
        out = self._recovery(600, backfill={
            "total_enqueued": 0,
            "chats": [{"skipped_overflow": 0, "error": None,
                       "truncated": False}]})
        self.assertIn("SILENT: feishu bridge recovered (no user impact)",
                      out)

    def test_recovery_backfill_unknown_wakes(self):
        out = self._recovery(600)  # 无 last_backfill -> null -> 按有影响
        self.assertIn("WAKE: feishu bridge recovered", out)

    def test_recovery_over_24h_always_wakes(self):
        out = self._recovery(90000, backfill={"total_enqueued": 0,
                                              "chats": []})
        self.assertIn("WAKE: feishu bridge recovered", out)

    def test_recovery_short_downtime_silent(self):
        out = self._recovery(30, backfill={"total_enqueued": 5})
        self.assertIn("SILENT: feishu bridge recovered", out)
        self.assertNotIn("no user impact", out)

    def test_backfill_needs_notify_variants(self):
        variants = [
            {"total_enqueued": 0, "chats": [{"skipped_overflow": 2}]},
            {"total_enqueued": 0, "chats": [{"error": "boom"}]},
            {"total_enqueued": 0, "chats": [{"truncated": True}]},
            {"total_enqueued": 0, "truncated": True, "chats": []},
            {"enqueued": 2},  # 旧格式顶层 enqueued
        ]
        for bf in variants:
            with self.subTest(backfill=bf):
                out = self._recovery(600, backfill=bf)
                self.assertIn("WAKE: feishu bridge recovered", out)

    def test_recovery_discovery_error_only_silent(self):
        # 群聊权限故意未开，discovery_error 每次重启都有；私聊回补
        # 干净时必须静默，不能每次重启推恢复通知。
        out = self._recovery(600, backfill={
            "total_enqueued": 0, "discovery_error": "no im:chat scope",
            "chats": [{"skipped_overflow": 0, "error": None,
                       "truncated": False}]})
        self.assertIn("SILENT: feishu bridge recovered (no user impact)",
                      out)

    def test_pending_converts_to_recovery(self):
        self.set_state({"outage_since": 0, "cause": "", "notified": False,
                        "last_wake_at": 0, "fail_streak": 0,
                        "pending_since": self.now - 600,
                        "pending_cause": "vm-replaced"})
        self.write_wss(backfill={"total_enqueued": 2, "chats": []})
        out = self.run_hook(self.SCRIPT)
        self.assertIn("WAKE: feishu bridge recovered", out)
        self.assertIn('"cause":"vm-replaced"', out)

    def test_pending_retained_while_deferred_again(self):
        state = {"outage_since": 0, "cause": "", "notified": False,
                 "last_wake_at": 0, "fail_streak": 0,
                 "pending_since": self.now - 3600,
                 "pending_cause": "vm-replaced"}
        self.set_state(state)
        self.write_wss(connected=False, hb_ms=(self.now - 3600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("SILENT: feishu bridge gateway just started", out)
        self.assertNotIn("STATE_SET", out)
        self.assertEqual(self.get_state(), state)

    def test_open_episode_not_cleared_while_deferred(self):
        state = {"outage_since": self.now - 900, "cause": "wss-stale",
                 "notified": False, "last_wake_at": 0, "fail_streak": 2}
        self.set_state(state)
        self.write_wss(connected=False, hb_ms=(self.now - 900) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("SILENT: feishu bridge gateway just started", out)
        self.assertEqual(self.get_state(), state)

    def test_vm_replaced_healthy_with_impact_wakes(self):
        # unit 重装 + 本轮全健康，但重启前心跳在 120 秒前（未超 180 秒
        # 失联阈值、已超 60 秒通知阈值）+ 回补有消息 -> 补发恢复通知。
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        self.write_wss(connected=True, hb_ms=(self.now - 120) * 1000,
                       backfill={"total_enqueued": 1, "chats": []})
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("WAKE: feishu bridge recovered", out)
        self.assertIn('"cause":"vm-replaced"', out)

    def test_vm_replaced_healthy_no_impact_silent(self):
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        self.write_wss(connected=True, hb_ms=(self.now - 120) * 1000,
                       backfill={"total_enqueued": 0, "chats": []})
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("SILENT: feishu bridge recovered (no user impact)",
                      out)

    def _stale_db(self, created_ago=1200, last_wake_at=0, status="new"):
        self.make_db()
        created = time.strftime("%Y-%m-%d %H:%M:%S",
                                time.gmtime(self.now - created_ago))
        return self.insert(status=status, created_at=created,
                           last_wake_at=last_wake_at)

    def test_stale_queue_wakes_and_throttles(self):
        rid = self._stale_db()
        out = self.run_hook(self.SCRIPT)
        self.assertIn("WAKE: feishu bridge stale queue", out)
        self.assertIn(f'"id":{rid}', out)
        with open(os.path.join(self.bridge, "last_stale_wake")) as f:
            self.assertGreaterEqual(int(f.read()), self.now)

    def test_stale_queue_throttled_by_last_wake_file(self):
        self._stale_db()
        self._write(os.path.join(self.bridge, "last_stale_wake"),
                    str(self.now))
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu bridge healthy", out)

    def test_stale_queue_recent_or_recently_woken_ignored(self):
        self._stale_db(created_ago=60)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu bridge healthy", out)
        os.remove(self.db_path)
        self._stale_db(created_ago=1200, last_wake_at=self.now - 60)
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu bridge healthy", out)

    def test_stale_queue_no_db_healthy(self):
        out = self.run_hook(self.SCRIPT)
        self.assertIn("SILENT: feishu bridge healthy", out)


    def test_disconnect_estimate_falls_back_to_file_mtime(self):
        # 心跳被清零（0）时用 wss_status.json 的 mtime 估断线起点
        self.write_wss(connected=False, hb_ms=0)
        wss = os.path.join(self.bridge, "wss_status.json")
        old = self.now - 7200
        os.utime(wss, (old, old))
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0)
        self.assertIn("SILENT: feishu bridge gateway just started", out)
        self.assertEqual(self.get_state()["pending_since"], old)

    def test_vm_replaced_plus_health_fail_wakes_immediately(self):
        # 换机重装 unit 的同一轮健康检查也失败：episode 起点回拨到
        # 最后心跳、cause=vm-replaced、首轮即 wake（不走宽限期）。
        os.remove(os.path.join(self.systemd_dir, "feishu-gateway.service"))
        self.write_wss(connected=False, hb_ms=(self.now - 3600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ACTIVE_GATEWAY=0,
                            FAKE_CURL_RC=1)
        self.assertIn("WAKE: feishu bridge watchdog: recovery failed", out)
        self.assertIn('"cause":"vm-replaced"', out)
        state = self.get_state()
        self.assertEqual(state["outage_since"], self.now - 3600)
        self.assertEqual(state["cause"], "vm-replaced")

    def test_recovery_already_notified_silent(self):
        out = self._recovery(600, backfill={"total_enqueued": 5},
                             notified=True)
        self.assertIn("SILENT: feishu bridge recovered", out)
        self.assertNotIn("no user impact", out)

    def test_gateway_entered_zero_no_grace(self):
        self.write_wss(connected=False, hb_ms=(self.now - 600) * 1000)
        out = self.run_hook(self.SCRIPT, FAKE_ENTERED=0)
        self.assertIn("restarted gateway (wss stale)", out)


if __name__ == "__main__":
    unittest.main()
