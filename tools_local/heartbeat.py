#!/usr/bin/env python3
"""守窗 heartbeat CLI（worker prompt 调用）。

用法：
    .venv/bin/python tools_local/heartbeat.py touch [processing|waiting]
    .venv/bin/python tools_local/heartbeat.py clear
    .venv/bin/python tools_local/heartbeat.py milestone <row_id> <first_action|tool|gen_done> <claim_token>

claim 后 touch processing、长任务 renew 时再 touch 续租；
reply 后进 wait_next 等待期由 wait_next 自动 touch waiting，
超时退出自动 clear。hook 看到 heartbeat 新鲜（20 秒内）就
不唤醒新分身，连发由守窗 worker 直接 claim。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))

from feishu_bridge.core import worker_heartbeat  # noqa: E402


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    cmd = argv[0] if argv else "touch"
    if cmd == "touch":
        state = argv[1] if len(argv) > 1 else "processing"
        ok = worker_heartbeat.touch(state=state)
        print("heartbeat", state, "ok" if ok else "failed")
        return 0 if ok else 1
    if cmd == "milestone":
        # worker 内部分段埋点（延迟探针）：best-effort，失败不阻塞。
        try:
            import json as _json
            import urllib.request as _rq
            row_id, name, token = argv[1], argv[2], argv[3]
            env = {}
            bridge = os.path.dirname(os.path.dirname(
                os.path.abspath(__file__)))
            with open(os.path.join(bridge, ".env")) as fh:
                for line in fh:
                    if "=" in line and not line.startswith("#"):
                        k, v = line.strip().split("=", 1)
                        env[k] = v
            req = _rq.Request(
                f"http://127.0.0.1:{env.get('QUEUE_API_PORT', '8765')}"
                f"/queue/{row_id}/milestone",
                data=_json.dumps({"name": name,
                                  "claim_token": token}).encode(),
                headers={"Content-Type": "application/json",
                         "X-Api-Key": env.get("QUEUE_API_KEY", "")},
                method="POST")
            _rq.urlopen(req, timeout=3).read()
            print("milestone", name, "ok")
            return 0
        except Exception as exc:
            print("milestone failed", type(exc).__name__)
            return 1
    if cmd == "clear":
        worker_heartbeat.clear()
        print("heartbeat cleared")
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main())
