#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

# 部署顺序红线（2026-12-09 盲区事故教训）：
#   先迁移 DB（重启服务使新列生效），再发布引用新列的 hook 脚本。
#   顺序反了会导致 hook 每轮查询失败、消息无人唤醒（2026-12-09 09:34–09:48
#   共 171 次失败，用户消息等了约 12 分钟）。
#   本脚本的查询已做列容错（缺列时用默认值代替：needs_agent 默认 1，
#   其余 0），顺序反了不再致命，但仍以“先迁移、后发布”为部署顺序。
#   唤醒记录的写入依赖 last_wake_at / wake_attempts 两列存在，旧结构库
#   上写入会失败（只记日志、不阻塞唤醒），退避退化为不生效——所以
#   迁移先行仍是硬性要求，doctor.py 也会为缺列报 FAIL。
DB="$HOME/workspace/feishu-muse-bridge/messages.db"
BRIDGE_DIR="$HOME/workspace/feishu-muse-bridge"
if [[ ! -f "$DB" ]]; then
  silent "feishu queue db not found"
fi

# J（防两轮重叠）：hook 每 5 秒一轮，快路径耗时超 5 秒时两轮可能重叠、
# 同时看到 last_wake_at=0 而重复唤醒同一行（目前靠认领 409 兜底）。
# 锁文件只归本 hook 用，不与 watchdog 或其它 hook 共用；拿不到锁就
# silent 退出、等下一轮。fd 9 随进程退出自动释放。
LOCK_FILE="$BRIDGE_DIR/feishu-new-message.lock"
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  silent "hook already running"
fi

# 夜间休眠（2026-12-14 机主定版）：23:00-08:00 Asia/Shanghai
# hook 不唤醒、不跑快路径/卡住检查，入队照常积压；开关
# FEISHU_NIGHT_SLEEP=0 关闭（默认开）。08:00 后首轮 tick 发
# 早安积压汇报（有积压才发），随后正常处理积压。
NIGHT_SLEEP_ON=1
if [[ -f "$BRIDGE_DIR/.env" ]] && grep -q '^FEISHU_NIGHT_SLEEP=0' "$BRIDGE_DIR/.env"; then
  NIGHT_SLEEP_ON=0
fi
if [[ "$NIGHT_SLEEP_ON" -eq 1 ]]; then
  SH_HOUR=$((10#$(TZ=Asia/Shanghai date +%H)))
  if [[ "$SH_HOUR" -ge 23 || "$SH_HOUR" -lt 8 ]]; then
    PYTHONPATH="$BRIDGE_DIR" "$BRIDGE_DIR/.venv/bin/python" -m feishu_bridge.core.night_sleep >/dev/null 2>&1 || true
    date +%s > "$BRIDGE_DIR/hook_last_run" || true
    silent "feishu night sleep 23:00-08:00 Asia/Shanghai"
  fi
  # 白天首轮：状态显示睡过或上午未问候时 tick（积压早安汇报）
  if [[ "$SH_HOUR" -ge 8 && "$SH_HOUR" -lt 12 ]]; then
    TODAY=$(TZ=Asia/Shanghai date +%F)
    if ! grep -q "\"greeted_period\": \"$TODAY\"" "$BRIDGE_DIR/night_sleep_state.json" 2>/dev/null; then
      PYTHONPATH="$BRIDGE_DIR" "$BRIDGE_DIR/.venv/bin/python" -m feishu_bridge.core.night_sleep >/dev/null 2>&1 || true
    fi
  fi
fi

# B1 健康信号不在此处写：见下方查询成功后的写入。查询失败时 hook_last_run
# 必须停在旧值，否则 doctor.py 会误判 hook 健康（2026-12-09 盲区事故中
# hook_last_run 每轮照写，doctor 全程报 hook 正常）。

# P3a（R-F3-01）：每轮扫描所有未处理行，不只看最旧一行。
# - 查询 status IN ('new','send_failed')：#2 的重试入口，发送失败的行会被重新唤醒。
# - 先把认领超时（processing 且 claimed_at 超过 5 分钟，worker 已崩溃）的行放回 new（#3）。
#   观测最长正常处理 237 秒，300 秒有余量；更长的任务由 worker 调 /renew 续认领。
# - P3：DB 路径经 sys.argv 传入，不插进 Python 源码（路径含单引号也不出错）；
#   查询失败不再 2>/dev/null 静默成 null，而是记一条错误日志再 silent。
# - 行数上限 50：防回补洪水时一次轮询扫全库。
PY_ERR_FILE="$(mktemp)"
if ! QUERY_OUT=$(python3 -c "
import sqlite3, json, sys, time
c = sqlite3.connect(sys.argv[1])
now = int(time.time())
cols0 = {r[1] for r in c.execute(\"PRAGMA table_info(messages)\").fetchall()}
tok = \", claim_token=''\" if \"claim_token\" in cols0 else \"\"
c.execute(\"UPDATE messages SET status='new', claimed_at=0\" + tok + \" WHERE status='processing' AND claimed_at > 0 AND claimed_at < ?\", (now - 300,))
# 卡住自动回收（id55）：card_action 租约 120s 无 renew 回收回 new，围栏清 token 防双发；普通行仍 300s。
c.execute(\"UPDATE messages SET status='new', claimed_at=0\" + tok + \" WHERE status='processing' AND message_type='card_action' AND claimed_at > 0 AND claimed_at < ?\", (now - 120,))
# Marley P0-3：sending 卡死（worker 发送中崩溃）超 5 分钟 -> send_failed，
# 由 queue_api 重试线程用存档 reply_text+uuid 续发，不回 new 防双发不同措辞。
if \"retry_at\" in cols0:
    c.execute(\"UPDATE messages SET status='send_failed', claimed_at=0, retry_at=?\" + tok + \" WHERE status='sending' AND claimed_at > 0 AND claimed_at < ?\", (now, now - 300))
c.commit()
# 列容错（2026-12-09 盲区事故）：A3 四列与每行退避两列可能尚未迁移进
# DB；先读 PRAGMA table_info，只选已存在的列，缺失的列用默认值代替，
# 保证旧结构 DB 也能正常返回行、绝不因缺列整轮失败。
# 缺列默认值：needs_agent 默认 1（退回 A3 之前行为——send_failed 行
# 交给 agent 处理，不静默丢行）；其余列默认 0。
cols = {r[1] for r in c.execute(\"PRAGMA table_info(messages)\").fetchall()}
opt = ((\"send_attempts\", \"0\"), (\"retry_at\", \"0\"), (\"first_attempt_at\", \"0\"), (\"needs_agent\", \"1\"), (\"last_wake_at\", \"0\"), (\"wake_attempts\", \"0\"), (\"create_time_ms\", \"0\"))
sel = \", \".join(cn if cn in cols else dflt + \" AS \" + cn for cn, dflt in opt)
rows = c.execute(\"SELECT id, message_id, message_type, content, source, fast_path_failed_at, status, \" + sel + \" FROM messages WHERE status IN ('new', 'send_failed') ORDER BY CASE WHEN trim(content) LIKE '/stop%' OR trim(content) LIKE '/new%' THEN 0 ELSE 1 END, id ASC LIMIT 50\").fetchall()
print(json.dumps([{'id': r[0], 'message_id': r[1], 'message_type': r[2], 'content': r[3], 'source': r[4], 'fast_path_failed_at': r[5], 'status': r[6], 'send_attempts': r[7] or 0, 'retry_at': r[8] or 0, 'first_attempt_at': r[9] or 0, 'needs_agent': r[10] or 0, 'last_wake_at': r[11] or 0, 'wake_attempts': r[12] or 0, 'create_time_ms': r[13] or 0} for r in rows], ensure_ascii=False))
# 并发/快慢分道 meta（第二行）：processing 计数/年龄/长任务/卡住行。
fc = \"first_claimed_at\" if \"first_claimed_at\" in cols else \"0\"
proc = c.execute(\"SELECT id, message_id, content, claimed_at, \" + fc + \" FROM messages WHERE status IN ('processing','sending')\").fetchall()
# 卡住候选阈值（2026-12-13 误报修复，与 fast_path 同口径）：
# 媒体/长任务满 300s 只作进度 interim 候选、900s 才可能告警；
# 普通满 600s 才候选。fast_path.cmd_stuck 再查心跳/活跃证据
# 做最终判定，这里只控制 spawn 频率。已发过告警、或进度
# 5 分钟内发过且未到告警阈值的行不再重复 spawn。
import re as _re
_media = _re.compile(r'生图|出图|画(一|个|幅|张|只|条)|(生成|做|来|拍|制作|创作).{0,12}(照片|图片|图像|写真|海报|壁纸|头像|插画|图|视频|短片|动画|语音|音频)|语音合成|文字转语音|转语音|读出来|讲故事|配音|TTS|tts')
_long = _re.compile(r'调研|研究报告|整理|梳理|总结|分析|下载|导出|批量|多维表格|建表|查一下|搜索|核对|对比')
_tables = {r[0] for r in c.execute(\"SELECT name FROM sqlite_master WHERE type='table'\")}
_stuck_sent = set()
_prog_sent = {}
if 'stuck_sent' in _tables:
    _stuck_sent = {r[0] for r in c.execute(\"SELECT message_id FROM stuck_sent\")}
if 'long_progress_sent' in _tables:
    for _mid, _at in c.execute(\"SELECT message_id, MAX(sent_at_ms) FROM long_progress_sent GROUP BY message_id\"):
        _prog_sent[_mid] = _at or 0
ages = []; long_task = 0; stuck_ids = []
for pid_, mid_, content_, claimed_, first_ms_ in proc:
    start_ = (first_ms_ / 1000) if first_ms_ else (claimed_ or now)
    age_ = max(0, now - start_); ages.append(age_)
    _is_long = bool(_media.search(content_ or \"\") or _long.search(content_ or \"\"))
    if age_ > 60 or _is_long: long_task = 1
    _cand = 300 if _is_long else 600
    _alert = 900 if _is_long else 600
    if age_ < _cand or mid_ in _stuck_sent:
        continue
    if age_ < _alert and now * 1000 - _prog_sent.get(mid_, 0) < 300000:
        continue
    stuck_ids.append(pid_)
print(json.dumps({\"processing_count\": len(proc), \"processing_age\": int(max(ages)) if ages else 0, \"processing_long\": long_task, \"stuck_ids\": stuck_ids}))
" "$DB" 2>"$PY_ERR_FILE"); then
  PY_ERR="$(head -c 500 "$PY_ERR_FILE")"
  rm -f "$PY_ERR_FILE"
  log "feishu new-message db query failed" "$(jq -cn --arg error "$PY_ERR" '{error: $error}')"
  # 查询失败时不碰 hook_last_run（否则 doctor 误判 hook 健康），改写
  # hook_last_error（首行时间戳 + 错误信息）供 doctor 比对；
  # 写失败不阻塞 silent。
  { date +%s; printf '%s\n' "$PY_ERR"; } > "$BRIDGE_DIR/hook_last_error" || true
  silent "feishu queue db query failed"
fi
rm -f "$PY_ERR_FILE"
ROWS_JSON="$(printf '%s\n' "$QUERY_OUT" | head -n 1)"
META_JSON="$(printf '%s\n' "$QUERY_OUT" | tail -n 1)"
if [[ "$META_JSON" == "$ROWS_JSON" ]]; then META_JSON='{}'; fi
PROC_COUNT=$(printf '%s' "$META_JSON" | jq -r '.processing_count // 0' 2>/dev/null || echo 0)
PROC_AGE=$(printf '%s' "$META_JSON" | jq -r '.processing_age // 0' 2>/dev/null || echo 0)
PROC_LONG=$(printf '%s' "$META_JSON" | jq -r '.processing_long // 0' 2>/dev/null || echo 0)
UNCLAIMED_COUNT=$(printf '%s' "$ROWS_JSON" | jq -r 'length' 2>/dev/null || echo 0)
# 最旧未认领行龄（无人接治理）：waiting 假活/双槽忙积压判定用。
OLDEST_AGE=$(printf '%s' "$ROWS_JSON" | jq -r --argjson now "$(date +%s)" '[.[] | select(.create_time_ms > 0) | ($now - (.create_time_ms / 1000 | floor))] | if length == 0 then 0 else max end' 2>/dev/null || echo 0)
[[ "$OLDEST_AGE" =~ ^[0-9]+$ ]] || OLDEST_AGE=0

# B1：健康信号只在查询成功后写。doctor.py 以此判断 hook 是否还在跑
# （30 秒内未更新 = hook 停了）；写失败不阻塞轮询。
date +%s > "$BRIDGE_DIR/hook_last_run" || true

DM_CHAT_ID=""
GUARD_CHAT_ID=""
GUARD2_CHAT_ID=""
PROGRESS_CARD_ON=0
PREWARM_ON=0
PREWARM_HOURS=""
RACE_ON=0
if [[ -f "$BRIDGE_DIR/.env" ]]; then
  DM_CHAT_ID="$(grep -m1 '^FEISHU_DM_CHAT_ID=' "$BRIDGE_DIR/.env" | cut -d= -f2- || true)"
  # progress-card 关闭时不 spawn（hook 瘦身）：开关在 shell 层判。
  if grep -q '^FEISHU_PROGRESS_CARD=1' "$BRIDGE_DIR/.env"; then
    PROGRESS_CARD_ON=1
  fi
  # 预热开关（默认关）：FEISHU_PREWARM=1 且活跃时段整点
  # 唤醒一个守窗 worker 待命，见下方 maybe_prewarm。
  if grep -q '^FEISHU_PREWARM=1' "$BRIDGE_DIR/.env"; then
    PREWARM_ON=1
  fi
  PREWARM_HOURS="$(grep -m1 '^FEISHU_PREWARM_HOURS=' "$BRIDGE_DIR/.env" | cut -d= -f2- || true)"
  PREWARM_INTERVAL_MIN="$(grep -m1 '^FEISHU_PREWARM_INTERVAL_MIN=' "$BRIDGE_DIR/.env" | cut -d= -f2- || true)"
  if grep -q '^FEISHU_RACE=1' "$BRIDGE_DIR/.env"; then
    RACE_ON=1
  fi
  # 旁聊常驻守窗（第六轮）：专用旁聊 chat_id，心跳过期时
  # 唤醒的 worker 先去旁聊拉起守窗（chat.send_message），
  # 预热复用同一路径。未配置则退回旧行为（worker 自己守）。
  GUARD_CHAT_ID="$(grep -m1 '^FEISHU_GUARD_CHAT_ID=' "$BRIDGE_DIR/.env" | cut -d= -f2- || true)"
  GUARD2_CHAT_ID="$(grep -m1 '^FEISHU_GUARD2_CHAT_ID=' "$BRIDGE_DIR/.env" | cut -d= -f2- || true)"
fi

NOW=$(date +%s)

# A 批守窗 heartbeat：守窗/处理中的 worker 持续写
# worker_heartbeat.json（wait_next 等待期每 2 秒 touch，
# 处理期靠 prompt/progress 续租）。心跳新鲜（20 秒内）说明
# 有 worker 在守，新消息由它直接 claim（wait_next 2 秒轮询
# 可见），hook 不再唤醒新分身白烧冷启动——此前靠 claim 409
# 防重复，实测守窗零命中。快路径/回显/处理中卡照常执行，
# 只抑制 wake；心跳过期（worker 崩溃/退出）自动恢复唤醒。
HB_FRESH=0
HB_STATE=""
HB1_FRESH=0
HB2_FRESH=0
# 双守窗槽位（第六轮）：槽1 worker_heartbeat.json、槽2
# worker_heartbeat2.json，任一新鲜即有守窗在岗；一槽
# processing 长任务时另一槽 waiting 仍能接短问题。
HB_SLOT=0
for HB_FILE in "$BRIDGE_DIR/worker_heartbeat.json" "$BRIDGE_DIR/worker_heartbeat2.json"; do
  HB_SLOT=$((HB_SLOT + 1))
  [[ -f "$HB_FILE" ]] || continue
  HB_UPDATED=$(jq -r '.updated_at // 0' "$HB_FILE" 2>/dev/null || echo 0)
  HB_ONE_STATE=$(jq -r '.state // ""' "$HB_FILE" 2>/dev/null || echo "")
  if [[ "$HB_UPDATED" =~ ^[0-9]+$ ]] && [[ $((NOW - HB_UPDATED)) -le 20 ]] && [[ $((NOW - HB_UPDATED)) -ge 0 ]]; then
    HB_FRESH=1
    if [[ "$HB_SLOT" -eq 1 ]]; then HB1_FRESH=1; else HB2_FRESH=1; fi
    # waiting 优先：有空闲守窗就抑制唤醒，不看忙的那个。
    if [[ "$HB_ONE_STATE" == "waiting" || -z "$HB_STATE" ]]; then
      HB_STATE="$HB_ONE_STATE"
    fi
  fi
done
SUPPRESSED=0
DEFERRED_CAP=0
PARALLEL_WAKE=0

FP_PY="$BRIDGE_DIR/.venv/bin/python"
# 单轮快路径调用（handle / card-action）上限 3 次，防一次轮询耗时过长；
# 命中上限且无待唤醒行时 silent，剩余行下轮（5 秒后）再处理。
MAX_FP_CALLS=3
FP_CALLS=0
# 本轮被快路径处理掉的行数与首个被退避挡住的行 id（用于结尾的 silent 文案，
# 与改前行为一致：无事可做且全被退避挡住时报 already woke）。
HANDLED=0
THROTTLED_ID=""

# 每行唤醒退避（2026-12-09 审计，替代旧的全局单槽节流）：
# 旧节流只有一个 last_woken_id 槽，A、B 两条新消息同时在时 B 一来就把
# 槽占了，A 下一轮又能被唤醒——重复的 worker 认领拿 409 退出，白烧
# 一次启动；stuck 计数也一插队就清零。现在按行记账：每行在库里记
# last_wake_at（上次唤醒时间）与 wake_attempts（已唤醒次数），退避按
# 次数阶梯：唤过 1 次等 90 秒、2 次等 180 秒、3 次等 360 秒、4 次及
# 以上等 600 秒封顶。正常 worker 15–25 秒就认领，90 秒门槛盖住启动
# 期；真卡住的行第一次重唤醒最多等 90 秒，不再是 10 分钟。
backoff_secs() { # backoff_secs <wake_attempts>
  case "$1" in
    0) echo 0 ;;
    1) echo 90 ;;
    2) echo 180 ;;
    3) echo 360 ;;
    *) echo 600 ;;
  esac
}

# 行是否在退避期内：从未唤醒（last_wake_at=0）立即唤；否则看距离上次
# 唤醒是否满了该次数对应的退避。返回 0 = 在期内（别唤），1 = 可唤。
in_backoff() { # in_backoff <row_json>
  local last attempts wait
  last=$(printf '%s' "$1" | jq -r '.last_wake_at // 0')
  attempts=$(printf '%s' "$1" | jq -r '.wake_attempts // 0')
  if [[ "$last" -eq 0 ]]; then return 1; fi
  # 双分身竞速开关（默认关，FEISHU_RACE=1）：首唤醒 10 秒
  # 仍无人 claim 时允许第二次唤醒竞速认领，claim 围栏定胜负、
  # 输家 409 守窗。代价多一次冷启动额度，只加速认领段不
  # 双生成（围栏保证只有一个 worker 生成）。
  if [[ "$RACE_ON" -eq 1 && "$attempts" -eq 1 && "$PROC_COUNT" -eq 0 && $((NOW - last)) -ge 10 ]]; then
    return 1
  fi
  # 无人接治理：无新鲜心跳时退避封顶 30s，守窗已死不
  # 等满 90-600s 才重唤（夜间 hook 已在上方 silent）。
  if [[ "$HB_FRESH" -eq 0 && $((NOW - last)) -ge 30 ]]; then
    return 1
  fi
  wait=$(backoff_secs "$attempts")
  [[ $((NOW - last)) -lt "$wait" ]]
}

row_json_for() {
  local row_id="$1"
  printf '%s' "$ROWS_JSON" | jq -c --argjson id "$row_id" '.[] | select(.id == $id)'
}

# 唤醒某一行：先写库再唤醒——记下本次唤醒时间与次数（每行记账的退避
# 依据），写完再调用 wake()。stuck 按本次唤醒的序号判：attempts（本次
# 是第几次唤醒）>=3 时 payload 加 stuck: true，与旧语义一致（第三次
# 唤醒仍未离开 new/send_failed），按行记账、插队清不掉。
# 写库失败只记日志、不阻塞唤醒（旧结构库无此两列时写失败是预期的退
# 化：退避不生效，但绝不能把 hook 弄瞎）。
wake_row() {
  local row_id="$1" row_json="$2"
  local content_trim
  content_trim=$(printf '%s' "$row_json" | jq -r '.content // ""' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
  # 并发上限 2：已有 2 行 processing/sending 时新行 defer
  # （不记 wake 账，下轮再看），控制命令 /stop /new 例外
  # 必须能打断。快路径在 wake 前已跑，确定性问题不受 cap 影响。
  TEMP_WAKE=0
  if [[ "$PROC_COUNT" -ge 2 && "$OLDEST_AGE" -ge 60 ]]; then
    TEMP_WAKE=1  # 双槽忙积压超60s：临时槽绕 cap 接最旧行
  fi
  if [[ "$PROC_COUNT" -ge 2 && "$TEMP_WAKE" -ne 1 && "$content_trim" != /stop* && "$content_trim" != /new* && "$content_trim" != "停止" && "$content_trim" != "新话题" ]]; then
    DEFERRED_CAP=1
    log "wake deferred concurrency cap" "$(jq -cn --argjson id "$row_id" --argjson processing "$PROC_COUNT" '{id: $id, processing: $processing}')" || true
    return 0
  fi
  if [[ "$HB_FRESH" -eq 1 ]]; then
    # 快慢分道（速度第四轮）：心跳新鲜分两种——
    # waiting=有空闲守窗 worker，0.5s 轮询会直接 claim，抑制；
    # processing=现有 worker 忙，若它在长任务（关键词或
    # processing 超 60s）/已忙超 30s/未 claim 行 >1，则允许
    # 再唤醒一个并行 worker 接短问题（上限 2 由上面 cap 守），
    # 长任务行不阻塞短问题。同会话合并语义不变：并行 worker
    # 只 claim payload 行及其后连发，引用批次最后一条。
    PARALLEL_WAKE=0
    if [[ "$HB_STATE" == "processing" && "$PROC_COUNT" -ge 1 && "$PROC_COUNT" -lt 2 ]]; then
      if [[ "$PROC_LONG" -eq 1 || "$PROC_AGE" -ge 30 || "$UNCLAIMED_COUNT" -gt 1 ]]; then
        PARALLEL_WAKE=1
      fi
    fi
    # 无人接治理：waiting 心跳新鲜但最旧行超15s 没人认领
    # =假活，不再抑制，临时唤醒接管；双槽忙积压超30s 同理。
    if [[ "$OLDEST_AGE" -gt 15 && "$HB_STATE" == "waiting" ]]; then
      PARALLEL_WAKE=1; TEMP_WAKE=1
    elif [[ "$OLDEST_AGE" -ge 30 && "$PROC_COUNT" -ge 2 ]]; then
      PARALLEL_WAKE=1; TEMP_WAKE=1
    fi
    if [[ "$PARALLEL_WAKE" -ne 1 ]]; then
      SUPPRESSED=1
      log "wake suppressed by worker heartbeat" "$(jq -cn --argjson id "$row_id" '{id: $id}')" || true
      return 0
    fi
    log "parallel wake while worker busy" "$(jq -cn --argjson id "$row_id" --argjson processing "$PROC_COUNT" --argjson age "$PROC_AGE" '{id: $id, processing: $processing, processing_age: $age}')" || true
  elif [[ "$PROC_COUNT" -ge 1 ]]; then
    # 心跳过期但有 worker 在 processing：本就是并行唤醒。
    PARALLEL_WAKE=1
  fi
  local prev_attempts attempts stuck=false
  prev_attempts=$(printf '%s' "$row_json" | jq -r '.wake_attempts // 0')
  attempts=$((prev_attempts + 1))
  if [[ "$attempts" -ge 3 ]]; then
    stuck=true
  fi
  local wake_err
  wake_err="$(mktemp)"
  if ! python3 -c "
import sqlite3, sys
c = sqlite3.connect(sys.argv[1])
c.execute(\"UPDATE messages SET last_wake_at=?, wake_attempts=wake_attempts+1 WHERE id=?\", (int(sys.argv[2]), int(sys.argv[3])))
c.commit()
" "$DB" "$NOW" "$row_id" 2>"$wake_err"; then
    log "feishu wake record failed" "$(jq -cn --arg error "$(head -c 300 "$wake_err")" --argjson id "$row_id" '{id: $id, error: $error}')" || true
  fi
  rm -f "$wake_err"
  # 第三次及以上唤醒仍未解决——确定性卡死告知。
  # fast_path stuck 每行只发一次（stuck_sent 表），worker 收到
  # stuck:true 的 payload 后不再重复告知，只处理/汇报。发送失败不
  # 阻塞唤醒（worker 的 stuck 汇报仍是兜底）。
  if [[ "$stuck" == "true" ]] && executor_available; then
    if ! PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path stuck "$row_id" >/dev/null 2>&1; then
      log "feishu stuck notice failed" "$(jq -cn --argjson id "$row_id" '{id: $id}')" || true
    fi
  fi
  local payload
  local parallel=false
  [[ "$PARALLEL_WAKE" -eq 1 ]] && parallel=true
  # 简单问题极简通道标记：短文本、无长任务关键词。
  local simple=false
  if [[ "${#content_trim}" -le 60 && "$content_trim" != *语音* && "$content_trim" != *视频* && "$content_trim" != *生成* && "$content_trim" != *调研* && "$content_trim" != *文件* ]]; then
    simple=true
  fi
  # 保活兜底（第六轮）：心跳过期才走到 wake，说明旁聊
  # 守窗死了；payload 带 revive_guard，worker 先 chat.send_message
  # 去专用旁聊拉起守窗，再自己 claim 本行处理（不等守窗）。
  local revive=false
  if [[ "$HB_FRESH" -eq 0 && -n "$GUARD_CHAT_ID" ]]; then
    revive=true
  fi
  # 过期槽清单：任一槽心跳过期就带上，worker 逐槽拉起。
  local revive_slots='[]'
  if [[ "$HB1_FRESH" -eq 0 && -n "$GUARD_CHAT_ID" ]]; then
    revive_slots=$(printf '%s' "$revive_slots" | jq -c '. + [1]')
    revive=true
  fi
  if [[ "$HB2_FRESH" -eq 0 && -n "$GUARD2_CHAT_ID" ]]; then
    revive_slots=$(printf '%s' "$revive_slots" | jq -c '. + [2]')
    revive=true
  fi
  if [[ "${TEMP_WAKE:-0}" -eq 1 || "$OLDEST_AGE" -gt 15 ]]; then
    PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.core.guard_health record "$DB" "$row_id" "oldest_age${OLDEST_AGE}s proc${PROC_COUNT}" >/dev/null 2>&1 || true
  fi
  # 生图/视频/TTS 长任务标记：worker 认领当下先 interim 回执
  # 再调工具（prompt 硬流程），不让机主干等生成。
  local media_long=false media_kind=""
  # 与 core/task_kind.py 同口径（生成四张照片也要命中）。
  if [[ "$content_trim" =~ 生图|出图|画(一|个|幅|张|只|条)|(生成|做|来|拍|制作|创作).{0,12}(照片|图片|图像|写真|海报|壁纸|头像|插画|图) ]]; then
    media_long=true; media_kind="image"
  elif [[ "$content_trim" =~ (生成|做|来|制作|创作).{0,12}(视频|短片|动画)|视频生成 ]]; then
    media_long=true; media_kind="video"
  elif [[ "$content_trim" =~ 语音合成|文字转语音|转语音|读出来|讲故事|配音|TTS|tts|(生成|做|来).{0,8}(语音|音频) ]]; then
    media_long=true; media_kind="tts"
  fi
  if [[ "$media_long" == "true" ]]; then
    simple=false
  fi
  # 双守窗自动开槽：parallel 唤醒的 worker 处理完短问题后
  # 转槽2守窗（reply --guard --slot 2），长任务期间后续短
  # 消息由热的槽2接，不再每条冷启动；槽2 waiting 心跳在
  # 上面已抑制唤醒，不会重复开。并发上限 2 仍由 cap 守。
  local guard_slot=1
  [[ "$PARALLEL_WAKE" -eq 1 ]] && guard_slot=2
  [[ "${TEMP_WAKE:-0}" -eq 1 ]] && guard_slot=3
  payload=$(printf '%s' "$row_json" | jq -c --argjson stuck "$stuck" --argjson parallel "$parallel" --argjson processing "$PROC_COUNT" --argjson simple "$simple" --argjson revive "$revive" --arg guard_chat "$GUARD_CHAT_ID" --arg guard2_chat "$GUARD2_CHAT_ID" --argjson media_long "$media_long" --arg media_kind "$media_kind" --argjson guard_slot "$guard_slot" --argjson revive_slots "$revive_slots" --argjson temp_wake "${TEMP_WAKE:-0}" '. + {stuck: $stuck, parallel: $parallel, processing_count: $processing, simple: $simple, revive_guard: $revive, guard_chat_id: $guard_chat, guard2_chat_id: $guard2_chat, media_long: $media_long, media_kind: $media_kind, guard_slot: $guard_slot, revive_slots: $revive_slots, temp_wake: ($temp_wake == 1)}')
  log "new feishu message" "$payload"
  wake "new feishu message $row_id" "$payload"
}

# P3b：确定性执行器可用性守卫（D-F3-10）：.venv 或 fast_path.py 缺失时
# 不走执行器分支，直接回落唤醒（防执行器本身跑不起来时行被静默吞掉）。
executor_available() {
  [[ -x "$FP_PY" ]] && [[ -f "$BRIDGE_DIR/feishu_bridge/tools/fast_path.py" ]]
}

# 卡住检查：媒体/长任务超 300s 进度候选、普通超 600s 候选，
# fast_path 查心跳/活跃证据后决定发进度还是真告警（各去重）
# （fast_path stuck_sent 去重，每行只发一次），不阻塞唤醒。
if executor_available; then
  while IFS= read -r stuck_id; do
    [[ -z "$stuck_id" ]] && continue
    PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path stuck "$stuck_id" >/dev/null 2>&1 || true
    log "stuck processing alert" "$(jq -cn --argjson id "$stuck_id" '{id: $id}')" || true
  done <<< "$(printf '%s' "$META_JSON" | jq -r '.stuck_ids[]? // empty' 2>/dev/null || true)"
fi

# 预热（FEISHU_PREWARM=1 才开，默认关）：活跃时段整点
# （分钟 <=1）且无守窗心跳、无 processing 时唤醒一个
# worker 进 wait_next 守窗待命，首条消息免冷启动。
# 每小时至多一次（prewarm_state.json 记 slot）；代价是
# 一个分身空守最长 900s/轮滚动，活跃时段外不唤。
maybe_prewarm() {
  [[ "$PREWARM_ON" -eq 1 ]] || return 1
  [[ "$HB_FRESH" -eq 0 && "$PROC_COUNT" -eq 0 ]] || return 1
  local hour minute slot start end
  hour=$(date +%H); minute=$(date +%M); slot=$(date +%Y%m%d%H)
  # 第五轮：不再只整点分钟<=1（守窗60分钟上限到期若错过整点
  # 要空窗近1小时）；改为距上次预热唤醒>=INTERVAL_MIN分钟
  # （默认50）且无心跳无processing即再唤，活跃时段近常守。
  # 防重复靠心跳新鲜抑制+state woke_at 双闸。
  start=8; end=23
  if [[ "$PREWARM_HOURS" =~ ^([0-9]{1,2})-([0-9]{1,2})$ ]]; then
    start="${BASH_REMATCH[1]}"; end="${BASH_REMATCH[2]}"
  fi
  [[ "$((10#$hour))" -ge "$start" && "$((10#$hour))" -le "$end" ]] || return 1
  local state_file="$BRIDGE_DIR/prewarm_state.json" last_slot=""
  if [[ -f "$state_file" ]]; then
    last_slot=$(jq -r '.slot // ""' "$state_file" 2>/dev/null || echo "")
  fi
  local interval_min=50 last_woke=0
  [[ "$PREWARM_INTERVAL_MIN" =~ ^[0-9]+$ ]] && interval_min="$PREWARM_INTERVAL_MIN"
  if [[ -f "$state_file" ]]; then
    last_woke=$(jq -r '.woke_at // 0' "$state_file" 2>/dev/null || echo 0)
  fi
  [[ "$last_woke" =~ ^[0-9]+$ ]] || last_woke=0
  if [[ "$last_woke" -gt 0 && $((NOW - last_woke)) -lt $((interval_min * 60)) ]]; then
    return 1
  fi
  printf '{"slot": "%s", "woke_at": %s}\n' "$slot" "$NOW" > "$state_file" || true
  log "prewarm guard window wake" "$(jq -cn --arg slot "$slot" '{slot: $slot}')" || true
  wake "feishu prewarm guard window" "$(jq -cn --arg slot "$slot" --arg guard_chat "$GUARD_CHAT_ID" '{prewarm: true, slot: $slot, revive_guard: ($guard_chat != ""), guard_chat_id: $guard_chat}')"
}

if [[ "$ROWS_JSON" == "null" ]] || [[ "$ROWS_JSON" == "[]" ]] || [[ -z "$ROWS_JSON" ]]; then
  maybe_prewarm || true
  silent "no new feishu message"
fi

# --- 1) card_action 行优先（P3b 执行器；send_failed 的卡片行也走执行器重试） ---
while IFS= read -r row_id; do
  [[ -z "$row_id" ]] && continue
  # A 批防空转：已交接 worker 的 card_action 行（fast_path_failed_at
  # 已标记，如 choice 回显完成）不再重跑执行器 claim/release，
  # 直接按退避唤醒 worker（心跳新鲜时 wake_row 内部抑制）。
  handed_off=$(row_json_for "$row_id" | jq -r '.fast_path_failed_at // 0')
  if [[ "$handed_off" != "0" && "$handed_off" != "null" && -n "$handed_off" ]]; then
    if in_backoff "$(row_json_for "$row_id")"; then
      [[ -z "$THROTTLED_ID" ]] && THROTTLED_ID="$row_id"
      continue
    fi
    wake_row "$row_id" "$(row_json_for "$row_id")"
    HANDLED=$((HANDLED + 1))
    continue
  fi
  if [[ "$FP_CALLS" -ge "$MAX_FP_CALLS" ]]; then
    break
  fi
  if ! executor_available; then
    log "card action executor unavailable, falling back to worker" "$(jq -cn --argjson id "$row_id" '{id: $id}')" || true
    if in_backoff "$(row_json_for "$row_id")"; then
      [[ -z "$THROTTLED_ID" ]] && THROTTLED_ID="$row_id"
      continue
    fi
    wake_row "$row_id" "$(row_json_for "$row_id")"
  fi
  FP_CALLS=$((FP_CALLS + 1))
  set +e
  PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path card-action "$row_id" >/dev/null 2>&1
  FP_RC=$?
  set -e
  if [[ "$FP_RC" -eq 2 ]]; then
    if in_backoff "$(row_json_for "$row_id")"; then
      [[ -z "$THROTTLED_ID" ]] && THROTTLED_ID="$row_id"
      continue
    fi
    log "card action executor fallback" "$(jq -cn --argjson id "$row_id" '{id: $id}')" || true
    wake_row "$row_id" "$(row_json_for "$row_id")"
  fi
  # rc 0/1：已处理或已写失败态，不唤醒；继续扫下一行。
  HANDLED=$((HANDLED + 1))
done <<< "$(printf '%s' "$ROWS_JSON" | jq -r '.[] | select(.message_type == "card_action") | .id')"

# --- 2) 非卡片动作的 new 行（text/post/image/file/video/audio）：interim → 快路径 handle → 唤醒 ---
# 2026-12-09 修：原来只选 text 行，post/图片/文件/视频/audio 行 status=new 时
# 永远唤不醒 worker（队列 34 行“[图片] 翻译一下”卡了 10 分钟就是这么来的）。
# handle 内部只对 new/text 走快路径（其它类型直接返回 2 唤醒），interim
# 不匹配内容时不发，所以放宽选择器是安全的；send_failed 行仍走第 3 段。
while IFS= read -r row_id; do
  [[ -z "$row_id" ]] && continue
  row_json=$(row_json_for "$row_id")
  if in_backoff "$row_json"; then
    [[ -z "$THROTTLED_ID" ]] && THROTTLED_ID="$row_id"
    continue
  fi
  # hook 瘦身（2026-12-13）：intent 分类移出唤醒前路径
  # （只读度量、不改变路由，串行 spawn 拖慢唤醒）；interim
  # 已并入 fast_path handle 内部，不再单独 spawn。
  if [[ "$FP_CALLS" -ge "$MAX_FP_CALLS" ]]; then
    break
  fi
  FP_CALLS=$((FP_CALLS + 1))
  set +e
  FEISHU_FAST_ASYNC_WEATHER=1 FEISHU_FAST_CACHE=1 PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path handle "$row_id" >/dev/null 2>&1
  FP_RC=$?
  set -e
  if [[ "$FP_RC" -ne 0 ]]; then
    # rc 2：未命中快路径；其它 rc：执行器不可用/出错——都回落唤醒 worker，
    # 不静默吞行（handle 内部失败时已先 release，worker 的 claim 不会 409）。
    # 处理中卡片默认关（2026-12-13 形态调整：等待期只 Typing，
    # 答案流式直达）；progress-card 内部按 FEISHU_PROGRESS_CARD
    # 开关决定，=1 时回滚旧形态发卡。
    if [[ "$PROGRESS_CARD_ON" -eq 1 ]] && executor_available; then
      PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path progress-card "$row_id" >/dev/null 2>&1 || true
    fi
    wake_row "$row_id" "$row_json"
  fi
  # rc 0：快路径已回复，不唤醒；继续扫下一行。
  HANDLED=$((HANDLED + 1))
done <<< "$(printf '%s' "$ROWS_JSON" | jq -r '.[] | select(.message_type != "card_action" and .status == "new") | .id')"

# --- 3) send_failed 的非卡片行：只在“不可重试（needs_agent=1）”或
# “自动重试已用完（send_attempts>=8）”时唤醒 agent；其余由 queue_api
# 的重试线程自己处理（A3）。needs_agent 由 /reply 失败分类或重试线程
# 在 1 小时/8 次耗尽时写列，hook 不解析 send_error 文本。
# 注意：第 2 段（非卡片 new 行都唤醒，2026-12-09 修）原样保留。
while IFS= read -r row_id; do
  [[ -z "$row_id" ]] && continue
  row_json=$(row_json_for "$row_id")
  if in_backoff "$row_json"; then
    [[ -z "$THROTTLED_ID" ]] && THROTTLED_ID="$row_id"
    continue
  fi
  # 处理中卡片默认关（开关回滚时内部去重跳过已有卡）。
  if [[ "$PROGRESS_CARD_ON" -eq 1 ]] && executor_available; then
    PYTHONPATH="$BRIDGE_DIR" "$FP_PY" -m feishu_bridge.tools.fast_path progress-card "$row_id" >/dev/null 2>&1 || true
  fi
  wake_row "$row_id" "$row_json"
done <<< "$(printf '%s' "$ROWS_JSON" | jq -r '.[] | select(.status == "send_failed" and .message_type != "card_action" and (.needs_agent == 1 or .send_attempts >= 8)) | .id')"

if [[ "$DEFERRED_CAP" -eq 1 && "$SUPPRESSED" -eq 0 ]]; then
  silent "concurrency cap reached, deferred to next poll"
fi
if [[ "$SUPPRESSED" -eq 1 ]]; then
  silent "worker heartbeat fresh, guard window active"
fi
if [[ "$HANDLED" -eq 0 ]] && [[ -n "$THROTTLED_ID" ]]; then
  silent "already woke for feishu message $THROTTLED_ID"
fi
silent "no feishu message needs a worker"
