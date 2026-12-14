#!/usr/bin/env bash
# 看门狗：飞书网关 + 队列 API 掉线或丢 unit 时自己恢复，恢复不了才叫醒 agent。
# 每 30 秒跑一次。只在修不好时 wake，平时 silent，不消耗 token。
# 另有 wss 心跳检查（$BRIDGE/wss_status.json）与断线 episode 跟踪（hook state）。
# 注意：传给 log / wake / silent 的第二个参数必须是 JSON（jq -cn 构造），
# 否则 runtime 校验失败、set -e 下脚本直接退出。
# BRIDGE / SYSTEMD_DIR 可用环境变量覆盖（沙盒测试用），默认是真实路径。
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

BRIDGE="${BRIDGE:-$HOME/workspace/feishu-muse-bridge}"
SYSTEMD_DIR="${SYSTEMD_DIR:-/etc/systemd/system}"
FAILED=""
UNIT_WAS_MISSING=0
UNIT_REINSTALLED=0
VM_REPLACED_EPISODE=0
JUST_STARTED_GATEWAY=0
DEFERRED_WSS_CHECK=0

# ---- 重启前快照（虚拟机被替换的判断依据）----
# 网关启动时会先把 wss_status.json 写成未连接（last_heartbeat_at=0），
# 所以必须在 fix_unit 启动服务之前把旧心跳记下来；否则断线时长无从估计。
# PRE_HB_MS：旧 last_heartbeat_at（毫秒，0=缺失/被清零）；
# PRE_HB_MTIME：旧心跳文件的最后修改时间（秒，0=文件不存在）。
PRE_HB_MS="0"
PRE_HB_MTIME="0"
if [[ -f "$BRIDGE/wss_status.json" ]]; then
  PRE_HB_MS=$(jq -r '.last_heartbeat_at // 0' "$BRIDGE/wss_status.json" 2>/dev/null || echo "0")
  PRE_HB_MTIME=$(stat -c %Y "$BRIDGE/wss_status.json" 2>/dev/null || echo "0")
fi
case "$PRE_HB_MS" in ''|*[!0-9-]*) PRE_HB_MS="0" ;; esac
case "$PRE_HB_MTIME" in ''|*[!0-9-]*) PRE_HB_MTIME="0" ;; esac

# 估计断线开始的秒时间戳：优先用重启前的心跳（网关每 30 秒刷新一次，
# 误差在 30 秒内）；心跳被清零/缺失时退到文件的最后修改时间（网关断线
# 或退出前最后一次写文件的时间）；都拿不到返回 0（无法估计，不编数字）。
estimate_disconnect_epoch() {
  if [[ "$PRE_HB_MS" -gt 0 ]]; then
    echo $((PRE_HB_MS / 1000))
    return
  fi
  if [[ "$PRE_HB_MTIME" -gt 0 ]]; then
    echo "$PRE_HB_MTIME"
    return
  fi
  echo 0
}

fix_unit() {
  local unit="$1" svc="$2"
  if [[ ! -f "$SYSTEMD_DIR/$unit" ]] || grep -q '@BRIDGE_DIR@' "$SYSTEMD_DIR/$unit" 2>/dev/null; then
    # /etc 下的 unit 文件只会在虚拟机被替换时消失：这就是断线发生在
    # 看门狗停跑期间的信号（本轮之前没有任何 FAILED 轮询能观测到它）。
    # 已装的 unit 里还留着 @BRIDGE_DIR@ 占位符同样按缺失处理：那是模板
    # 被原样拷过去的坏 unit（WorkingDirectory 非绝对路径，systemd 拒绝
    # 启动，2026-12-13 实测），不重装就永远起不来。
    UNIT_WAS_MISSING=1
    if [[ -f "$BRIDGE/systemd/$unit" ]]; then
      # systemd/ 里是模板，@BRIDGE_DIR@ 必须替换成仓库实际路径再装
      # （与 systemd/install.sh 同一做法，含 | & \ 转义），不能原样 cp。
      local bridge_esc
      bridge_esc=$(printf '%s' "$BRIDGE" | sed 's/[|&\\]/\\&/g')
      sed "s|@BRIDGE_DIR@|$bridge_esc|g" "$BRIDGE/systemd/$unit" > "$SYSTEMD_DIR/$unit" 2>/dev/null || { FAILED="$FAILED $svc:unit-copy-failed"; return; }
      systemctl daemon-reload 2>/dev/null || { FAILED="$FAILED $svc:daemon-reload-failed"; return; }
      systemctl enable "$unit" >/dev/null 2>&1 || true
      UNIT_REINSTALLED=1
      log "feishu watchdog: reinstalled missing unit $unit"
    else
      FAILED="$FAILED $svc:unit-missing-no-canonical-copy"
      return
    fi
  fi
  if ! systemctl is-active --quiet "$unit" 2>/dev/null; then
    # #7b：systemd 不会为 StandardOutput=append: 创建父目录，logs/ 缺失时
    # 服务在 ExecStart 之前即以 209/STDOUT 失败；start 之前先建目录。
    mkdir -p "$BRIDGE/logs"
    # #7a：崩溃循环触顶 StartLimitBurst 后 unit 进 failed，不 reset-failed
    # 则 start 会报 "Start request repeated too quickly"；先清零计数器
    #（无失败计数时无害）。
    systemctl reset-failed "$unit" 2>/dev/null || true
    systemctl start "$unit" 2>/dev/null || { FAILED="$FAILED $svc:start-failed"; return; }
    log "feishu watchdog: restarted $svc"
    if [[ "$svc" == "gateway" ]]; then
      # 本轮确实启动过网关：它启动时先把心跳写成未连接、回补跑完才连 wss，
      # 所以本轮的心跳检查不能直接判失联（见 #5，下文跳过检查并暂存断线起点）。
      JUST_STARTED_GATEWAY=1
    fi
  fi
}

fix_unit "feishu-gateway.service" "gateway"
fix_unit "feishu-queue-api.service" "queue_api"

# 队列接口健康检查（刚起的服务要等几秒才监听端口，重试几次再判失败）
HEALTH_OK=0
for _ in 1 2 3 4 5; do
  if curl -fsS --max-time 5 http://127.0.0.1:8765/health >/dev/null 2>&1; then
    HEALTH_OK=1
    break
  fi
  sleep 2
done
if [[ "$HEALTH_OK" != "1" ]]; then
  FAILED="$FAILED queue_api:health-check-failed"
fi

# wss 心跳检查：网关进程活着不代表 wss 还连着。
# wss_status.json 由网关写；缺失或解析失败按失联处理。
# 失联时只 restart 已 active 的网关；restart 后不立刻判恢复，等下次心跳确认。
#
# 刚（重）启动的网关心跳宽限（#5 补遗）：网关启动时先把心跳写成未连接，
# 回补跑完才连 wss。手动 restart、install.sh restart、systemd 崩溃后自动
# 重启都走这条路，但 fix_unit 本轮没启动过网关，JUST_STARTED_GATEWAY 为 0，
# 直接判失联会多余重启一次刚起来的网关。宽限 180 秒（与心跳失联阈值一致）：
# unit 进入 active 状态不到 180 秒时跳过本轮检查；超过宽限仍未连接则正常
# 判失联。systemctl 查不到启动时间时不给宽限。注意宽限只推迟判定，不续期——
# unit 不重启就不会刷新 ActiveEnterTimestampMonotonic，所以真正卡住的网关
# 最多晚约 180 秒被发现；崩溃循环触顶 StartLimit 后 unit 进 failed，
# fix_unit 的 start-failed 分支会正常 wake。
GATEWAY_START_GRACE_SECONDS=180
gateway_started_recently() {
  local entered now_mono age_s
  if ! systemctl is-active --quiet feishu-gateway.service 2>/dev/null; then
    return 1
  fi
  entered=$(systemctl show feishu-gateway.service --property=ActiveEnterTimestampMonotonic --value 2>/dev/null || echo "0")
  case "$entered" in ''|*[!0-9]*) return 1 ;; esac
  [[ "$entered" == "0" ]] && return 1
  now_mono=$(awk '{printf "%d", $1 * 1000000}' /proc/uptime 2>/dev/null || echo "0")
  case "$now_mono" in ''|*[!0-9]*) return 1 ;; esac
  age_s=$(( (now_mono - entered) / 1000000 ))
  [[ "$age_s" -lt "$GATEWAY_START_GRACE_SECONDS" ]]
}
WSS_STALE=0
WSS_CONNECTED="false"
WSS_LAST_HB="0"
if [[ -f "$BRIDGE/wss_status.json" ]]; then
  WSS_CONNECTED=$(jq -r '.connected // false' "$BRIDGE/wss_status.json" 2>/dev/null || echo "false")
  WSS_LAST_HB=$(jq -r '.last_heartbeat_at // 0' "$BRIDGE/wss_status.json" 2>/dev/null || echo "0")
fi
case "$WSS_LAST_HB" in ''|*[!0-9-]*) WSS_LAST_HB="0" ;; esac
NOW_MS=$(date +%s%3N)
if [[ "$WSS_CONNECTED" != "true" ]]; then
  WSS_STALE=1
elif [[ $((NOW_MS - WSS_LAST_HB)) -gt 180000 ]]; then
  WSS_STALE=1
fi
if [[ "$WSS_STALE" == "1" ]]; then
  if [[ "$JUST_STARTED_GATEWAY" == "1" ]]; then
    # #5：本轮刚启动/重装过网关，心跳文件还是启动时写的未连接——
    # 不是真的失联，只是不够时间连上。本轮跳过检查：不追加 FAILED、不 restart、
    # 不打开 episode；断线起点暂存进 state，下一轮能判断时再由 episode 恢复
    # 分支发一次带真实回补的通知（下文 DEFERRED_WSS_CHECK 分支）。
    # 只在“本轮 fix_unit 确实执行过 start/reinstall”时跳过；
    # queue_api 的 :8765/health 检查不受影响，照常跑。
    log "feishu watchdog: gateway just started, skip wss-stale check this round"
    DEFERRED_WSS_CHECK=1
  elif gateway_started_recently; then
    # #5 补遗：网关刚（重）启动不久（手动 restart、install.sh restart 或
    # systemd 崩溃后自动重启），心跳还是启动时写的未连接——不是真的失联。
    # 与 JUST_STARTED 分支走同一条 deferred 路径：不追加 FAILED、不 restart、
    # 不打开 episode；断线起点暂存进 state，下一轮能判断时再处理。
    log "feishu watchdog: gateway started recently, skip wss-stale check this round"
    DEFERRED_WSS_CHECK=1
  else
    FAILED="$FAILED gateway:wss-stale"
    if systemctl is-active --quiet feishu-gateway.service 2>/dev/null; then
      if systemctl restart feishu-gateway.service 2>/dev/null; then
        log "feishu watchdog: restarted gateway (wss stale)"
      else
        FAILED="$FAILED gateway:wss-restart-failed"
      fi
    fi
  fi
fi

# ---- 断线 episode 跟踪（hook state）----
# 状态字段：outage_since（断线开始的秒时间戳，0 = 无 open episode）、
# cause（首次失败原因）、notified（是否已向用户发过恢复通知；
# still-down wake 只叫醒 agent、不通知用户，恒存 false，恢复分支据此决定是否补发）、
# last_wake_at（上次 wake 的秒时间戳，10 分钟节流用）、
# fail_streak（连续 FAILED 的轮数，#6 宽限期用）、
# pending_since / pending_cause（网关刚启动、本轮跳过心跳检查时暂存的断线起点
# 与原因，#5：下一轮能判断时转成 episode 再走失败/恢复分支）。
STATE=$(hook_state_get)
OUTAGE_SINCE=$(printf '%s' "$STATE" | jq -r '.outage_since // 0')
EP_CAUSE=$(printf '%s' "$STATE" | jq -r '.cause // ""')
NOTIFIED=$(printf '%s' "$STATE" | jq -r '.notified // false')
LAST=$(printf '%s' "$STATE" | jq -r '.last_wake_at // 0')
FAIL_STREAK=$(printf '%s' "$STATE" | jq -r '.fail_streak // 0')
PENDING_SINCE=$(printf '%s' "$STATE" | jq -r '.pending_since // 0')
PENDING_CAUSE=$(printf '%s' "$STATE" | jq -r '.pending_cause // ""')
NOW=$(date +%s)
case "$FAIL_STREAK" in ''|*[!0-9-]*) FAIL_STREAK="0" ;; esac
case "$PENDING_SINCE" in ''|*[!0-9-]*) PENDING_SINCE="0" ;; esac

# 上轮暂存的断线（#5 pending）：本轮若能正常判断（非 deferred），把它转成正式
# episode 再走失败/恢复分支，恢复分支就能用真实回补结果发通知；本轮仍是
# deferred 时保留 pending，等网关状态能判断的那轮再转。
EPISODE_WAS_OPEN=0
if [[ "$OUTAGE_SINCE" != "0" ]]; then
  EPISODE_WAS_OPEN=1
fi
if [[ "$DEFERRED_WSS_CHECK" != "1" && "$OUTAGE_SINCE" == "0" && "$PENDING_SINCE" != "0" ]]; then
  OUTAGE_SINCE="$PENDING_SINCE"
  EP_CAUSE="$PENDING_CAUSE"
  NOTIFIED="false"
  PENDING_SINCE="0"
  PENDING_CAUSE=""
fi

save_episode() {
  # $1=outage_since $2=cause $3=notified(true/false) $4=last_wake_at $5=fail_streak
  hook_state_set "$(jq -cn --argjson outage_since "$1" --arg cause "$2" --argjson notified "$3" --argjson last_wake_at "$4" --argjson fail_streak "${5:-0}" \
    '{outage_since: $outage_since, cause: $cause, notified: $notified, last_wake_at: $last_wake_at, fail_streak: $fail_streak}')"
}

save_pending() {
  # $1=pending_since $2=pending_cause $3=last_wake_at
  # #5：网关刚启动、本轮跳过心跳检查。只暂存断线起点与原因，不打开 episode、
  # 不 wake；下一轮能判断时再转成 episode（见上文 pending 转换）。
  hook_state_set "$(jq -cn --argjson pending_since "$1" --arg pending_cause "$2" --argjson last_wake_at "$3" \
    '{outage_since: 0, cause: "", notified: false, last_wake_at: $last_wake_at, fail_streak: 0, pending_since: $pending_since, pending_cause: $pending_cause}')"
}

clear_episode() {
  # 只保留 last_wake_at（节流仍需要），清除 episode 字段。
  hook_state_set "$(jq -cn --argjson last_wake_at "$1" '{last_wake_at: $last_wake_at}')"
}

read_backfill() {
  if [[ -f "$BRIDGE/wss_status.json" ]]; then
    jq -c '.last_backfill // null' "$BRIDGE/wss_status.json" 2>/dev/null || echo "null"
  else
    echo "null"
  fi
}

# 恢复通知按“用户影响”触发，不按“断线时长”触发。
# 回补结果为空（null，无法确认）时按有影响处理，宁可多通知一次，
# 不可把一次可能丢消息的断线静默掉。旧格式（无 chats/total_enqueued，
# 只有顶层 found/enqueued）同样适用。
# 需要通知：total_enqueued>0，或任一会话 skipped_overflow>0，
# 或任一会话 error 非空，或 truncated=true。
# discovery_error 不触发：群聊权限按最小权限原则故意未开，会话发现
# 每次重启都报权限错误；把它算用户影响等于每次重启必推恢复通知。
# 私聊回补本身干净时重启必须静默，discovery_error 只留日志/wss_status。
# 不需要通知：回补扫描完成、found/enqueued/overflow 均为 0 且无错误。
backfill_needs_notify() {
  local bf="${1:-null}"
  if [[ -z "$bf" || "$bf" == "null" ]]; then
    return 0
  fi
  local total overflow truncated has_error has_chat_truncated
  total=$(printf '%s' "$bf" | jq -r '(.total_enqueued // .enqueued // 0)' 2>/dev/null || echo 0)
  overflow=$(printf '%s' "$bf" | jq -r '((.chats // [] | map(.skipped_overflow // 0) | add // 0) + (.skipped_overflow // 0))' 2>/dev/null || echo 0)
  truncated=$(printf '%s' "$bf" | jq -r '(.truncated // false)' 2>/dev/null || echo false)
  has_error=$(printf '%s' "$bf" | jq -r 'if ((.chats // []) | map(select(.error != null)) | length) > 0 then "1" else "0" end' 2>/dev/null || echo 0)
  # 注意：顶层 truncated 只在会话循环本身超时才置位，某会话内部扫到一半
  # 超时只置该会话的 chats[].truncated，不会冒泡到顶层，这里要一起查。
  has_chat_truncated=$(printf '%s' "$bf" | jq -r 'if ((.chats // []) | map(select(.truncated == true)) | length) > 0 then "1" else "0" end' 2>/dev/null || echo 0)
  case "$total" in ''|*[!0-9-]*) total=0 ;; esac
  case "$overflow" in ''|*[!0-9-]*) overflow=0 ;; esac
  if [[ "$total" -gt 0 || "$overflow" -gt 0 || "$truncated" == "true" \
        || "$has_chat_truncated" == "1" || "$has_error" == "1" ]]; then
    return 0
  fi
  return 1
}

if [[ -n "$FAILED" ]]; then
  # 从 FAILED 里取失败原因：每段 "svc:reason" 取第一个冒号后的 reason，
  # 第一段的 reason 即本次断线的首次失败原因。
  FIRST_CAUSE=""
  for _token in $FAILED; do
    _reason="${_token#*:}"
    if [[ -z "$FIRST_CAUSE" ]]; then
      FIRST_CAUSE="$_reason"
    fi
  done
  if [[ "$OUTAGE_SINCE" == "0" ]]; then
    OUTAGE_SINCE="$NOW"
    EP_CAUSE="$FIRST_CAUSE"
    NOTIFIED="false"
    if [[ "$UNIT_WAS_MISSING" == "1" ]]; then
      # 本轮重装过 unit：虚拟机被替换过，断线早在本轮之前就开始了。
      # 把 episode 起点回拨到最后一次心跳，避免把几十分钟的断线算成几十秒；
      # 原因也如实记为 vm-replaced（不是本轮才观测到的 wss-stale）。
      EST_START=$(estimate_disconnect_epoch)
      if [[ "$EST_START" -gt 0 && "$EST_START" -lt "$NOW" ]]; then
        OUTAGE_SINCE="$EST_START"
        EP_CAUSE="vm-replaced"
        if [[ $((NOW - EST_START)) -gt 60 ]]; then
          VM_REPLACED_EPISODE=1
        fi
      fi
    fi
  fi
  DOWNTIME=$((NOW - OUTAGE_SINCE))
  # notified 的含义是“是否已向用户发过恢复通知”；still-down wake 从不通知用户，
  # 所以 episode 打开期间它恒为 false——这里顺带把旧版本存下的 true 纠正回来，
  # 否则那一轮断线恢复后仍会漏通知（#1）。
  NOTIFIED="false"
  if [[ "$EPISODE_WAS_OPEN" == "1" ]]; then
    NEW_STREAK=$((FAIL_STREAK + 1))
  else
    # 本轮新开的 episode（含上轮 pending 转来的）：这是首个 FAILED 轮。
    NEW_STREAK=1
  fi
  if [[ $((NOW - LAST)) -lt 600 ]]; then
    save_episode "$OUTAGE_SINCE" "$EP_CAUSE" "false" "$LAST" "$NEW_STREAK"
    silent "feishu watchdog still failing (throttled)" "$(jq -cn --arg failed "$FAILED" --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" \
      '{failed: $failed, recovered: false, downtime_seconds: $downtime, cause: $cause}')"
  fi
  # #6 宽限期：非换机失败要连续两轮 FAILED（约 120 秒）或断线已 >=120 秒才 wake，
  # 单轮抖动只记 episode、不叫醒 agent；换机场景（本轮重装过 unit，或回拨后
  # downtime 已 >60 秒的 vm-replaced）断线早已发生，保持首轮即 wake。
  VM_IMMEDIATE=0
  if [[ "$UNIT_REINSTALLED" == "1" || "$VM_REPLACED_EPISODE" == "1" ]]; then
    VM_IMMEDIATE=1
  elif [[ "$EP_CAUSE" == "vm-replaced" && "$DOWNTIME" -gt 60 ]]; then
    # 上轮 pending 转来的换机断线：回拨后 downtime 已 >60 秒，同样立即 wake。
    VM_IMMEDIATE=1
  fi
  if [[ "$VM_IMMEDIATE" == "1" || "$NEW_STREAK" -ge 2 || "$DOWNTIME" -ge 120 ]]; then
    # still-down wake 只叫醒 agent 检查，不向用户发恢复通知：notified 恒存 false，
    # 恢复分支（downtime>60 且 notified=false）才能补发通知（#1）。
    save_episode "$OUTAGE_SINCE" "$EP_CAUSE" "false" "$NOW" "$NEW_STREAK"
    wake "feishu bridge watchdog: recovery failed" "$(jq -cn --arg failed "$FAILED" --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" \
      '{failed: $failed, recovered: false, downtime_seconds: $downtime, cause: $cause}')"
  fi
  # 首轮非换机失败：记下 episode 与连续失败计数，静默等下一轮确认。
  save_episode "$OUTAGE_SINCE" "$EP_CAUSE" "false" "$LAST" "$NEW_STREAK"
  silent "feishu watchdog still failing (grace period, 1st failure)" "$(jq -cn --arg failed "$FAILED" --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" \
    '{failed: $failed, recovered: false, downtime_seconds: $downtime, cause: $cause}')"
fi

if [[ "$OUTAGE_SINCE" != "0" && "$DEFERRED_WSS_CHECK" != "1" ]]; then
  # 本轮无失败，断线结束。（deferred 轮除外：网关刚启动、还没证明连上，
  # 不能算恢复，交给下文的 deferred 分支处理。）
  DOWNTIME=$((NOW - OUTAGE_SINCE))
  if [[ "$DOWNTIME" -gt 60 && "$NOTIFIED" == "false" ]]; then
    # 断线超过 60 秒且期间没通知过，但只有回补显示有用户影响
    # （找回了消息 / 有溢出 / 回补出错或未扫完 / 回补结果未知）才 wake
    # 发恢复通知；回补干净且无消息时静默恢复，不打扰用户。
    # 注意：先清 state 再 wake/silent（两者都会直接 exit，后面的清 state 跑不到）。
    BACKFILL_JSON=$(read_backfill)
    clear_episode "$LAST"
    # 断线超过 24 小时：回补窗口本身只有 24 小时，窗口外的消息根本没被
    # 扫描，回补再干净也不能证明没丢消息，一律按有影响处理。
    if [[ "$DOWNTIME" -gt 86400 ]] || backfill_needs_notify "$BACKFILL_JSON"; then
      wake "feishu bridge recovered" "$(jq -cn --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" --argjson backfill "$BACKFILL_JSON" \
        '{recovered: true, downtime_seconds: $downtime, cause: $cause, backfill: $backfill}')"
    fi
    silent "feishu bridge recovered (no user impact)" "$(jq -cn --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" --argjson backfill "$BACKFILL_JSON" \
      '{recovered: true, downtime_seconds: $downtime, cause: $cause, backfill: $backfill, user_impact: false}')"
  fi
  # downtime <= 60，或断线期间已通知过：静默恢复，不打扰用户。
  clear_episode "$LAST"
  silent "feishu bridge recovered" "$(jq -cn --argjson downtime "$DOWNTIME" --arg cause "$EP_CAUSE" \
    '{recovered: true, downtime_seconds: $downtime, cause: $cause}')"
fi

# #5 deferred：网关本轮刚启动、心跳检查被跳过。本轮不断线、不 restart、不 wake、
# 不打开 episode；只把断线起点与原因暂存进 state，下一轮能判断时再由 episode
# 恢复分支发一次带真实回补的通知——仍只唤醒一次（recovered），省掉 still-down 那次。
# （若已有 open episode 或 pending，本轮只静默保留，不覆盖。）
if [[ "$DEFERRED_WSS_CHECK" == "1" ]]; then
  EST_START=$(estimate_disconnect_epoch)
  if [[ "$OUTAGE_SINCE" == "0" && "$PENDING_SINCE" == "0" && "$EST_START" -gt 0 ]]; then
    if [[ "$UNIT_REINSTALLED" == "1" ]]; then
      PENDING_CAUSE="vm-replaced"
    else
      PENDING_CAUSE="wss-stale"
    fi
    save_pending "$EST_START" "$PENDING_CAUSE" "$LAST"
  fi
  DOWNTIME_EST=0
  if [[ "$EST_START" -gt 0 ]]; then
    DOWNTIME_EST=$((NOW - EST_START))
  fi
  silent "feishu bridge gateway just started, wss check deferred" "$(jq -cn --argjson downtime "$DOWNTIME_EST" \
    '{recovered: false, deferred_wss_check: true, downtime_seconds: $downtime}')"
fi

# 虚拟机被替换、但本轮检查已全部通过（网关已重连）：断线发生在看门狗
# 停跑期间，没有任何 FAILED 轮询打开过 episode，上面恢复分支跑不到。
# 用重启前的心跳估计断线时长，超过 60 秒且回补显示有用户影响才补发
# 一次恢复通知（附回补结果）；回补干净无消息时静默。
# 不超过 60 秒，或估计不出来（心跳与文件时间都拿不到），则静默，不编数字。
if [[ "$UNIT_REINSTALLED" == "1" && "$OUTAGE_SINCE" == "0" ]]; then
  EST_START=$(estimate_disconnect_epoch)
  if [[ "$EST_START" -gt 0 && "$EST_START" -lt "$NOW" ]]; then
    DOWNTIME=$((NOW - EST_START))
    if [[ "$DOWNTIME" -gt 60 ]]; then
      BACKFILL_JSON=$(read_backfill)
      clear_episode "$LAST"
      if [[ "$DOWNTIME" -gt 86400 ]] || backfill_needs_notify "$BACKFILL_JSON"; then
        wake "feishu bridge recovered" "$(jq -cn --argjson downtime "$DOWNTIME" --arg cause "vm-replaced" --argjson backfill "$BACKFILL_JSON" \
          '{recovered: true, downtime_seconds: $downtime, cause: $cause, backfill: $backfill}')"
      fi
      silent "feishu bridge recovered (no user impact)" "$(jq -cn --argjson downtime "$DOWNTIME" --arg cause "vm-replaced" --argjson backfill "$BACKFILL_JSON" \
        '{recovered: true, downtime_seconds: $downtime, cause: $cause, backfill: $backfill, user_impact: false}')"
    fi
  fi
fi

# 积压检查——服务都健康，但队列里有超过 10 分钟
# 没人动过的行（new/send_failed）。doctor.py 的 queue:stale-new
# 只报 FAIL、不处理，这里直接唤醒 worker 去处理，等于把这项检查
# 从“每天人工看”搬进 30 秒轮询。
# 只挑上次唤醒也在 10 分钟前的行：hook 正常工作时它每轮都会唤醒，
# 看门狗不重复插手；hook 停了、last_wake_at 不动时才由这里兜底。
# 节流：每 10 分钟最多唤醒一次（$BRIDGE/last_stale_wake 文件记时间），
# 否则 hook 一直停着、每 30 秒唤醒一次会刷屏。
stale_rows_json() {
  if [[ ! -f "$BRIDGE/messages.db" ]]; then
    echo "[]"
    return
  fi
  python3 - "$BRIDGE/messages.db" 2>/dev/null <<'PYEOF' || echo "[]"
import json, sqlite3, sys, time
from datetime import datetime, timezone
db = sys.argv[1]
now = int(time.time())
out = []
try:
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=10)
    try:
        rows = conn.execute(
            "SELECT id, message_id, status, created_at, last_wake_at "
            "FROM messages WHERE status IN ('new', 'send_failed') "
            "ORDER BY id ASC LIMIT 50"
        ).fetchall()
    finally:
        conn.close()
except sqlite3.Error:
    print("[]")
    raise SystemExit
for rid, mid, status, created_at, last_wake in rows:
    if isinstance(created_at, int):
        created = created_at
    elif isinstance(created_at, str):
        try:
            created = int(datetime.strptime(
                created_at, "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=timezone.utc).timestamp())
        except ValueError:
            continue
    else:
        continue
    age = now - created
    if age <= 600:
        continue
    last_wake = last_wake or 0
    if last_wake and now - last_wake < 600:
        continue
    out.append({"id": rid, "message_id": mid, "status": status,
                "age_secs": age})
    if len(out) >= 5:
        break
print(json.dumps(out))
PYEOF
}

# 夜间休眠：积压行不唤醒（23:00-08:00 Asia/Shanghai，开关
# FEISHU_NIGHT_SLEEP=0 关闭）；服务恢复/真找回通知保留紧急例外。
NIGHT_SLEEP_ON=1
if [[ -f "$BRIDGE/.env" ]] && grep -q '^FEISHU_NIGHT_SLEEP=0' "$BRIDGE/.env"; then
  NIGHT_SLEEP_ON=0
fi
if [[ "$NIGHT_SLEEP_ON" -eq 1 ]]; then
  SH_HOUR=$((10#$(TZ=Asia/Shanghai date +%H)))
  if [[ "$SH_HOUR" -ge 23 || "$SH_HOUR" -lt 8 ]]; then
    silent "feishu bridge healthy (night sleep, stale wake suppressed)"
  fi
fi

STALE_JSON=$(stale_rows_json)
STALE_COUNT=$(printf '%s' "$STALE_JSON" | jq 'length' 2>/dev/null || echo 0)
case "$STALE_COUNT" in ''|*[!0-9]*) STALE_COUNT=0 ;; esac
if [[ "$STALE_COUNT" -gt 0 ]]; then
  LAST_STALE_WAKE=0
  if [[ -f "$BRIDGE/last_stale_wake" ]]; then
    LAST_STALE_WAKE=$(cat "$BRIDGE/last_stale_wake" 2>/dev/null || echo 0)
  fi
  case "$LAST_STALE_WAKE" in ''|*[!0-9]*) LAST_STALE_WAKE=0 ;; esac
  if [[ $((NOW - LAST_STALE_WAKE)) -ge 600 ]]; then
    printf '%s' "$NOW" > "$BRIDGE/last_stale_wake" || true
    wake "feishu bridge stale queue" "$(jq -cn --argjson rows "$STALE_JSON" '{stale_queue: true, rows: $rows}')"
  fi
fi

silent "feishu bridge healthy"
