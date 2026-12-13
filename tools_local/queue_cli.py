#!/usr/bin/env python3
"""worker 瘦身协议 CLI（2026-12-13 旁聊机制评估落地）。

旁聊快的原因：会话已加载、无队列认领脚本链、模型直接生成。
飞书 worker 每轮冷启动 + 自写 claim/reply 脚本（读 .env、
拼 HTTP）是认领段大头。本 CLI 把协议压到最少步数：

    .venv/bin/python tools_local/queue_cli.py claim <row_id>
        -> 一条命令完成 claim + heartbeat touch processing，
           打印 {"claim_token": "..."}（token 只进 stdout 给
           worker 自己，不进日志文件）
    .venv/bin/python tools_local/queue_cli.py reply <row_id> <token> --text "答案"
    .venv/bin/python tools_local/queue_cli.py reply <row_id> <token> --stdin --guard
        -> reply 后直接 exec wait_next 守窗（省一次工具往返）
    .venv/bin/python tools_local/queue_cli.py interim <row_id> <token> --text "收到，正在生成"
    .venv/bin/python tools_local/queue_cli.py renew <row_id> <token>
        -> renew + heartbeat touch 一并完成

凭证从桥 .env 读（不打印）。简单文本 payload 直答、零文件
读取的契约在 prompt 里；本 CLI 只消脚本链往返。
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request

BRIDGE_DIR = os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))
sys.path.insert(0, BRIDGE_DIR)


def _env():
    env = {}
    try:
        with open(os.path.join(BRIDGE_DIR, ".env"),
                  encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    env[k] = v
    except OSError:
        pass
    return env


def api(method, path, body=None, env=None, opener=None):
    env = env if env is not None else _env()
    port = env.get("QUEUE_API_PORT", "8765")
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        method=method,
        data=json.dumps(body or {}).encode("utf-8")
        if body is not None else None,
        headers={"Content-Type": "application/json",
                 "X-Api-Key": env.get("QUEUE_API_KEY", "")})
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(req, timeout=15) as resp:
            return resp.status, json.loads(
                resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8"))
        except Exception:  # noqa: BLE001
            return e.code, {}


def _touch_heartbeat():
    try:
        from feishu_bridge.core import worker_heartbeat
        worker_heartbeat.touch(state="processing")
    except Exception:  # noqa: BLE001（心跳失败不阻塞）
        pass


def cmd_claim(row_id, env=None, opener=None, touch=_touch_heartbeat):
    status, body = api("POST", f"/queue/{row_id}/claim", {},
                       env=env, opener=opener)
    if status == 200:
        touch()
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_reply(row_id, token, text, silent=False, merge_round=None,
              env=None, opener=None, handled_by=""):
    payload = {"reply_text": text, "claim_token": token}
    if handled_by:
        # 探针分类标记：旁聊守窗回复带 handled_by=guard，
        # 与冷启动 worker/fast-path 分开统计（第六轮）。
        payload["handled_by"] = handled_by
    if silent:
        payload["silent"] = True
    if merge_round is not None:
        payload["merge_round"] = merge_round
    status, body = api("POST", f"/queue/{row_id}/reply", payload,
                       env=env, opener=opener)
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_interim(row_id, token, text, card=False, env=None, opener=None):
    status, body = api(
        "POST", f"/queue/{row_id}/interim",
        # card 已废弃：回执一律普通文本气泡，不建卡不引用。
        {"reply_text": text, "claim_token": token},
        env=env, opener=opener)
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_tool(row_id, token, name, detail="tool",
             env=None, opener=None):
    """工具起止埋点：name=tool_start|tool_end，detail=工具名。"""
    status, body = api(
        "POST", f"/queue/{row_id}/milestone",
        {"name": name, "detail": detail, "claim_token": token},
        env=env, opener=opener)
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_approval(row_id, token, state, subject="", impact="",
                 result="", env=None, opener=None):
    """审批等待/结果飞书通知（只通知，批准在 Muse App）。"""
    status, body = api(
        "POST", f"/queue/{row_id}/approval",
        {"state": state, "subject": subject, "impact": impact,
         "result": result, "claim_token": token},
        env=env, opener=opener)
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_renew(row_id, token, env=None, opener=None,
              touch=_touch_heartbeat):
    status, body = api("POST", f"/queue/{row_id}/renew",
                       {"claim_token": token},
                       env=env, opener=opener)
    if status == 200:
        touch()
    print(json.dumps(body, ensure_ascii=False))
    return 0 if status == 200 else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description="飞书队列瘦身 CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("claim")
    p.add_argument("row_id", type=int, nargs="+",
                   help="可一次认领多行（连发合并省往返）")
    for name in ("reply", "interim"):
        p = sub.add_parser(name)
        p.add_argument("row_id", type=int)
        p.add_argument("token")
        p.add_argument("--text", default="")
        p.add_argument("--stdin", action="store_true")
        if name == "interim":
            p.add_argument("--card", action="store_true",
                           help="已废弃（回执一律普通文本气泡），保留兼容")
        if name == "reply":
            p.add_argument("--silent", action="store_true")
            p.add_argument("--merge-round", type=int, default=None)
            p.add_argument("--guard", action="store_true",
                           help="reply 成功后直接进 wait_next 守窗")
            p.add_argument("--by", default="",
                           help="探针标记，如 guard（旁聊守窗）")
            p.add_argument("--slot", type=int, default=1,
                           help="双守窗槽位")
    p = sub.add_parser("tool")
    p.add_argument("row_id", type=int)
    p.add_argument("token")
    p.add_argument("name", choices=("tool_start", "tool_end"))
    p.add_argument("--detail", default="tool")
    p = sub.add_parser("approval")
    p.add_argument("row_id", type=int)
    p.add_argument("token")
    p.add_argument("state", choices=("wait", "resolved"))
    p.add_argument("--subject", default="")
    p.add_argument("--impact", default="")
    p.add_argument("--result", default="")
    p = sub.add_parser("renew")
    p.add_argument("row_id", type=int)
    p.add_argument("token")
    args = parser.parse_args(argv)
    if args.cmd == "claim":
        rc = 0
        for rid in args.row_id:
            rc = cmd_claim(rid) or rc
        return rc
    if args.cmd == "tool":
        return cmd_tool(args.row_id, args.token, args.name,
                        args.detail)
    if args.cmd == "approval":
        return cmd_approval(args.row_id, args.token, args.state,
                            args.subject, args.impact, args.result)
    if args.cmd == "renew":
        return cmd_renew(args.row_id, args.token)
    text = sys.stdin.read() if args.stdin else args.text
    if args.cmd == "interim":
        return cmd_interim(args.row_id, args.token, text, card=args.card)
    rc = cmd_reply(args.row_id, args.token, text,
                   silent=args.silent,
                   merge_round=args.merge_round,
                   handled_by=(f"guard:slot{args.slot}" if args.by == "guard" else args.by))
    if rc == 0 and args.guard:
        # 直达守窗：exec 替换进程，省 worker 一次工具往返；
        # --claim 命中即认领，下一轮只剩生成+reply 一条命令。
        wait = os.path.join(BRIDGE_DIR, "tools_local",
                            "wait_next.py")
        os.execv(sys.executable,
                 [sys.executable, wait, "--timeout", "900",
                  "--claim", "--slot", str(args.slot)])
    return rc


if __name__ == "__main__":
    sys.exit(main())
