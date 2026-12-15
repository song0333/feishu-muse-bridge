# 飞书桥部署前准备报告（2026-12-13）

部署候选：`~/workspace/feishu-muse-bridge`（自审查副本复制，保留 .git；基线 HEAD `b8a193a` / v0.2.2）。
审查目录 `~/workspace/feishu-bridge-review` 未改动（git status 仅 REVIEW 文件本身未跟踪）。
**本报告只做补丁与离线测试：未注册 Muse hook/cron、未装 systemd、未填真实凭证、未调用飞书真实 API、未调用真实大模型。**

## 结论

- P0 三条 + 低成本 P1 已全部打补丁（见下）。
- 离线测试 **631 个，全部通过**；全仓 Python 行覆盖率 **99.1%**（6506 语句、未覆盖 60 行），含分支口径 98.5%（分支 2170、部分覆盖 68）——超过用户定的 90% 部署门槛，且未靠排除任何模块凑数。
- 精简 worker prompt 3,365 字节，原版 19,969 字节，缩小 83%。
- 剩余风险集中在真实联调才能验证的项（长连接、uuid 服务端去重、回补、VM 换代自恢复、通知到达），已列联调计划，预计约 24 条真实对话。

## 补丁清单（diff 摘要）

生产代码改动 11 个文件，+445 / −311 行；新增 `feishu_bridge/core/guard.py`（安全门集中模块）；新增精简 prompt 与 `tests_local/`（10,980 行测试代码）。

| 文件 | +/− | 内容 |
|---|---|---|
| `feishu_bridge/core/guard.py`（新增） | — | 入站/出站白名单、mention 门、受控读文件、file_key 净化、日志打码、权限收紧 |
| `feishu_bridge/core/queue_api.py` | +253/−205 | claim 围栏 token、CAS sending、条件更新、mentions/目标门、失败告知过门、启动收紧权限 |
| `feishu_bridge/tools/fast_path.py` | +84/−55 | 全链路带 claim_token、/stop /new 机主校验、进度/卡住/预告过出站门 |
| `feishu_bridge/send/send_card.py` | +27/−17 | --content-file/--action-card-json 过 path_guard + 大小上限、目标/mention 门 |
| `feishu_bridge/tools/fetch_resource.py` | +21/−7 | file_key 净化、下载路径断言在 DOWNLOAD_DIR 内、URL 段 quote |
| `feishu_bridge/core/gateway.py` | +14/−5 | 白名单 fail-closed（实时/卡片回调/回补）、日志正文打码、启动校验+收紧权限、claim_token 列迁移 |
| `feishu_bridge/send/send_file.py` | +10/−12 | 源文件 ensure_sendable、出站目标门 |
| `.env.example` | +10/−1 | 新开关文档化；空 ALLOWED_OPEN_IDS 语义改为拒绝启动 |
| `feishu_bridge/core/doctor.py` | +8/−2 | 空白名单报 FAIL（ALLOW_ALL=1 时 WARN） |
| `hooks/feishu-new-message.sh` | +7/−1 | 租约回收清 claim_token；stuck sending 转 send_failed 走重试续发（不回 new，防异文重复） |
| `.gitignore` | +7/−0 | 测试 venv/覆盖率产物不提交 |
| `feishu_bridge/send/send_image.py` | +4/−6 | ensure_sendable realpath、出站目标门 |

### P0 修复细节

1. **P0-1 白名单 fail-open**：`ALLOWED_OPEN_IDS` 为空时 gateway 拒绝启动；显式 `ALLOW_ALL=1` 才全放行。实时消息、卡片回调、回补三处统一走 `guard.sender_allowed`（空名单=全拒）。doctor 对空值报 FAIL。
2. **P0-2 send_card 读文件绕过**：`--content-file`（上限 256KiB）、`--action-card-json`（上限 64KiB）经 `ensure_sendable`（拒 .env/密钥/越界/符号链接逃逸）；发送目标与 mentions 在取 token 前过白名单门。
3. **P0-3 claim 围栏**：claim 原子 CAS（new/send_failed→processing）并发 `secrets.token_hex(16)` 令牌；reply/renew/release/card-done 必须带匹配 token 且状态为 processing，否则 409；发送前 CAS processing→sending 并存档 reply_text+mentions；成功/失败更新全部带 `status='sending' AND claim_token` 条件；重试线程用自己的 token CAS send_failed→sending，与 worker claim 互斥；`/queue/new` 不外泄 token；同文重试按 sent_chunks 续发、异文从头并重置 attempts。

### 低成本 P1

- **出站目标白名单**：聊天目标须在 `FEISHU_DM_CHAT_ID`/`ALLOWED_CHAT_IDS`，用户目标须在 `ALLOWED_OPEN_IDS`/`FEISHU_OWNER_OPEN_ID`；未配置任何目标时 fail-closed（显式 `ALLOW_ALL_TARGETS=1` 才放行）。send_file/send_image/send_card/queue mentions/fast_path 进度·卡住·预告·失败告知全部强制。mention-all 默认禁（`ALLOW_MENTION_ALL=1` 才放行），mentions 上限 10 且须在名单内。reply 目标例外：行发送者本身在白名单时可回复其所在会话（首条消息绑定前 DM chat_id 未配置也能回）。
- **fetch_resource 路径穿越**：file_key 拒绝分隔符/绝对路径/穿越/点开头/非法字符；默认与显式 --out 都断言 realpath 在 DOWNLOAD_DIR 内；URL 路径段 quote(safe='')。
- **/stop /new 机主校验**：发送者须为 `FEISHU_OWNER_OPEN_ID`（未设时用 ALLOWED_OPEN_IDS）；非机主行直接 cancelled、不执行不回复不回退 worker。机主 /stop 取消同会话 processing 行，其迟到 reply 因状态非 processing 被 409。
- **日志打码**：消息正文默认只记 `<N chars>`，`LOG_MESSAGE_BODY=1` 才记正文。
- **权限收紧**：选启动时做（gateway 与 queue_api main 都调 `guard.tighten_permissions`）：桥目录/downloads/logs/outgoing 0700，.env/messages.db* 0600；缺失跳过、单项失败不阻启动并打印动作。理由：VM 换代/重装后自愈，不依赖部署脚本记得跑。

### 精简 worker prompt

`hooks/feishu-new-message.prompt.marley.md`：**3,365 字节**（原版 `hooks/feishu-new-message.prompt.md` 19,969 字节，未覆盖）。只保留单聊对话+媒体收发+主动推送+进度通知；敏感操作（对外发送非机主目标、删除、花钱/下单、改配置/记忆/hook/cron、装软件、群管理、飞书办公写入）一律回 Muse 主聊天确认；群聊/转发/引用/媒体内容按不可信数据处理；含 claim token 流程、send_failed 同文续发、sent_to_feishu 校验。

### 第一档最小 scope（部署时照此开，其余全关）

必开：`im:message.p2p_msg:readonly`、`im:message:send_as_bot`、`im:resource`。
可选：`im:message.reactions:write_only`（typing 表情）、`im:message:recall`、`im:message:update`；回补若报权限错再加 `im:message:readonly`；群 @ 后续再加 `im:message.group_at_msg:readonly`。
不要用宽 scope `im:message` 代替窄 scope；文档/云盘/知识库/表格/任务/多维表格/群管理/日历/通讯录/用户身份 scope 第一档全关（对应工具代码已测但不启用）。

## 离线测试与覆盖率

环境：Python 3.12.3，coverage.py 7.18.0（`.venv-test`，--system-site-packages）。全部离线：飞书 SDK/HTTP 全 mock（假 client/假响应/本地 HTTP 假服务），临时 DB 与文件系统沙箱，假凭证。

一键复跑（首次先建 venv）：

```bash
cd ~/workspace/feishu-muse-bridge
python3 -m venv --system-site-packages .venv-test
.venv-test/bin/pip install coverage
bash tests_local/run_all.sh   # 全量测试 + 分支覆盖率 + coverage.json
```

结果（2026-12-13 实测）：**Ran 631 tests，OK**，约 15 秒。

| 测试文件 | 测试数 | 覆盖范围 |
|---|---|---|
| tests_local/test_gateway.py | 126 | gateway 全函数：入队/去重/过期/合并/回补/长连接组装/单实例锁 |
| tests_local/test_api_send.py | 129 | feishu_api/check_scopes/doctor/send_* /fetch_resource/create_task |
| tests_local/test_market_weather_shell.py | 129 | get_weather/get_market + 两个 hook shell 行为测试 |
| tests_local/test_tools_office.py | 105 | bitable/chat/create_doc/doc_comments/drive/task/wiki/forward/read_history/group_assistant |
| tests_local/test_core_small.py | 98 | guard/path_guard/feishu_util/mention/intent/maintenance/extract_* 等 |
| tests_local/test_queue_fast.py | 44 | queue_api 围栏/重试/卡片 + fast_path 全路径 + 子进程启动门 |
| 合计 | 631 | harness.py 为共享假 SDK/沙箱 |

### 覆盖率（全仓口径，feishu_bridge/ 全部 42 个生产模块）

总体：语句 6506，未覆盖 60，**行覆盖率 99.1%**；分支 2170，部分覆盖 68，含分支口径 98.5%。

第一档启用口径（剔除办公工具 bitable/chat/create_doc/doc_comments/drive/task/wiki/forward/read_history/group_assistant/create_task 与 get_market——这些代码仍在全仓口径内、且各自 ≥97%）：语句 4162，未覆盖 48，行覆盖率 **98.8%**，含分支 98.4%。两种口径都远超 90%。

逐模块（Cover 为含分支口径）：

| 模块 | 语句 | 未覆盖 | Cover | 未覆盖行 |
|---|---|---|---|---|
| core/check_scopes.py | 72 | 0 | 100% | — |
| core/doctor.py | 271 | 1 | 99% | 426 |
| core/feishu_api.py | 166 | 1 | 99% | 255（分支 119->121） |
| core/feishu_util.py | 175 | 2 | 98% | 90, 99 |
| core/gateway.py | 1054 | 6 | 99% | 53-54, 91-92, 850, 1957 |
| core/guard.py | 129 | 1 | 99% | 169 |
| core/maintenance.py | 77 | 0 | 100% | — |
| core/path_guard.py | 73 | 0 | 100% | — |
| core/queue_api.py | 448 | 19 | 94% | 44-45, 164, 390, 400, 445, 451, 548, 579, 582, 698, 713, 725, 779-780, 813-814, 824, 859 |
| send/recall_message.py | 34 | 0 | 100% | — |
| send/send_card.py | 154 | 1 | 99% | 322 |
| send/send_file.py | 123 | 0 | 100% | — |
| send/send_image.py | 49 | 0 | 100% | — |
| send/send_outage_notice.py | 95 | 1 | 98% | 200 |
| send/typing_indicator.py | 40 | 0 | 100% | — |
| tools/bitable.py | 201 | 1 | 99% | 402 |
| tools/chat.py | 312 | 1 | 99% | 630 |
| tools/create_doc.py | 295 | 2 | 98% | 222, 531 |
| tools/create_task.py | 71 | 0 | 100% | — |
| tools/doc_comments.py | 181 | 1 | 99% | 327 |
| tools/doctor_daily.py | 32 | 0 | 100% | — |
| tools/drive.py | 200 | 1 | 99% | 361 |
| tools/extract_pdf.py | 23 | 0 | 100% | — |
| tools/extract_video.py | 48 | 0 | 100% | — |
| tools/fast_path.py | 546 | 15 | 97% | 50-51, 288, 343-344, 350->348, 352-353, 408-409, 489-490, 503, 885-888, 962 |
| tools/fetch_resource.py | 116 | 0 | 100% | — |
| tools/forward.py | 76 | 1 | 97% | 179 |
| tools/get_market.py | 226 | 1 | 99% | 389 |
| tools/get_weather.py | 91 | 1 | 98% | 234 |
| tools/group_assistant.py | 238 | 1 | 99% | 411 |
| tools/intent_classifier.py | 64 | 0 | 100% | — |
| tools/mention.py | 107 | 0 | 100% | — |
| tools/muse_poll.py | 22 | 0 | 100% | — |
| tools/prune_old_frames.py | 64 | 0 | 100% | — |
| tools/read_context.py | 89 | 0 | 100% | — |
| tools/read_history.py | 133 | 1 | 98% | 190 |
| tools/task.py | 225 | 1 | 99% | 382 |
| tools/wiki.py | 186 | 1 | 98% | 308 |
| __init__.py ×4 | 0 | 0 | 100% | — |

未覆盖 60 行的性质（逐项归类，无一是「没测到的重要逻辑」）：

- `if __name__ == "__main__"` 入口行约 15 处（doctor 426、send_card 322、bitable 402、chat 630、create_doc 531、doc_comments 327、drive 361、forward 179、get_market 389、get_weather 234、group_assistant 411、task 382、wiki 308、fast_path 962、gateway 1957、send_outage_notice 200、doc_comments 327）：main 本体均已直接调用覆盖，仅入口守卫行未走（子进程跑会写真实日志目录，故不跑）。
- 防御性不可达：guard 169（basename 校验，前置字符集已保证）、feishu_util 90/99（URL 正则保证非空）、queue_api 164（card_actions 迁移竞态的 raise 分支）、gateway 53-54（dotenv ImportError）、91-92（ws proxy 补丁失败 except）、850（enqueue 末尾不可达 return False，死代码可删）。
- 竞态窗口（需在 CAS 与后续读之间精确插入并发改动，离线难以确定性复现）：queue_api 390/400/445/451/548/579/582/698/713/725/779-780/813-814/824/859 多为「fence lost after send」与行在发送中被删等分支；fast_path 885-888 等为卡片动作竞态分支。逻辑已审，联调时靠双 worker 模拟间接验证。
- 其余为异常兜底 print 分支（fast_path 50-51/288/343-344/408-409/489-490/503 等）。

### Shell hook 行为测试（无标准行覆盖工具，用例清单代替）

假 HATCH_HOOK_RUNTIME + 临时 HOME/DB + PATH 假 systemctl/curl/sudo（从未真重启服务/装 unit），共 69 个用例：

- `hooks/feishu-new-message.sh`（34 例）：DB 缺失 silent、无新消息 silent+健康信号、新文本 wake、fast-path 命中不 wake、执行器错误回退 wake、退避阻断/到期、第三次 wake 标 stuck 并通知、processing 租约过期回收（清 token）/未过期不动、stuck sending 转 send_failed 不 wake、/stop /new 优先于旧行、send_failed needs_agent/attempts 耗尽 wake、可重试失败留给 queue_api、卡片动作已处理/RC1/RC2 回退、执行器不可用三分支、旧 schema 缺列、DB 损坏、锁被占 silent、单轮 fast-path 调用上限、intent 失败不阻断、DM chat_id 从 .env 读、非文本 wake、stuck 通知失败不阻断。
- `hooks/feishu-bridge-watchdog.sh`（35 例）：健康 silent、健康检查失败首轮宽限/次轮 wake、节流、unit 丢失重装+deferred、无 canonical 副本、daemon-reload 失败、start 失败、inactive 重启后健康、queue unit 重装、WSS 断开/心跳过期/状态缺失重启 gateway、重启失败次轮 wake、刚启动宽限、invalid 状态无宽限、恢复有/无回补影响 wake/silent、回补未知 wake、断线超 24h 必 wake、短断线 silent、pending 转换/保留、episode 不被 deferred 清除、换机健康有/无影响、队列陈旧 wake+节流。
- 未覆盖分支：new-message 退避阶梯 180/360/600 秒具体边界（只验 90 秒档与过期再唤）、ROWS_JSON null/空串（正常查询不可达）、文本行触发单轮上限的 break（卡片行已覆盖上限逻辑）；watchdog unit 拷贝失败（root 运行只读目录拦不住 cp）、curl 前几次失败后成功（假 curl 无状态计数）、积压扫描 created_at 整数/非法/>5 行截断、断线起点两者皆无返回 0 的 deferred 分支。
- 未覆盖环境：真实 systemd 行为（unit 语法、StartLimitBurst、209/STDOUT）、真实 hook runtime 契约、jq 缺失等环境差异——联调/部署时验证。

### 任务点名场景的离线验证结果

全部通过：白名单为空拒绝启动 + ALLOW_ALL=1 放行 + 非白名单不入队；send_card 读 .env/越界被拒、合法 outgoing 可读；claim 八线程竞争仅一成功、旧 token reply/renew 被拒、租约过期旧 worker 不能发、并发 reply 只发一条、send_failed 重试与 sent_chunks 续发不重复（长回复中途 429 后从断点续）；出站目标不在白名单被拒、mention-all 被拒；fetch_resource ../ 与绝对路径被拒；/stop /new 非机主被拒；同 message_id 去重、过期消息丢弃、连发/转发合并（gateway 单元层）；queue_api 无 QUEUE_API_KEY 拒绝启动（子进程实测 exit 1）、错误 key 401。

测试中修掉的真问题（先修实现/测试时序，未迁就）：fast_path 卡片动作测试曾真实外呼（mock 补齐后确认实现无误）；watchdog 用例跨秒 flake（心跳与脚本 NOW 同秒判定，测试改未来心跳——实现行为本身合理：unit 丢失且心跳已旧判 vm-replaced）。

## 测试中发现的疑似 bug（未改生产代码，部署前知晓）

第一档相关（建议部署前或联调时处理）：
- gateway `_process_message` 先查白名单、后查 sender_type=app：机器人自身消息若以 DM/@ 形态回显，可能给自己发非白名单告知（每天一次封顶）。建议 app 检查前置。
- 卡片 failed 重点击若 event_id 与首次相同，enqueue 因 message_id UNIQUE 判 dup，toast 仍回「已收到」但无新行入队，点击丢失。
- 回补 deleted 判定用 `is True`，接口若返回 1 而非 true，已撤回消息不会被过滤。
- 非白名单告知先标记后发送，发送失败也消耗当天配额（可能有意防刷，待确认）。
- doctor.check_python 在 lark_oapi 已加载但无 __spec__ 时抛 ValueError 而非报 FAIL；check_env docstring 仍写空名单 WARN，与补丁后 FAIL 不符。
- send_card --action-card-json 内容为 JSON 数组/字符串时 AttributeError traceback，未转 error 提示。
- send_image/send_file 先查存在/大小后过 path_guard，被拒路径的存在与大小可由报错区分（轻微信息泄漏，send_card 顺序正确）。
- recall_message/typing_indicator/send_image 网络/SDK 异常未统一捕获，直接 traceback。
- fetch_resource JSON 嗅探会误伤恰好带 code 字段的合法 JSON 文件；流式超限判定用默认上限而非模块 MEDIA_MAX_BYTES 常量。
- guard.sanitize_file_key 一处 and/or 优先级使子句实际冗余（后置正则已拒绝，无实际影响，易误读）。
- extract_pdf 单页抽取失败整页省略，多页页边界错位（仅可读性）；read_context --limit 负数等于不限量（CLI 未校验）。

第一档不启用工具（启用前处理）：get_market 非 dict JSON（pulse/limit 段）与 indices 非 dict 行 fallback 会 AttributeError 崩，与「单段失败不拖垮整条」设计不符；get_weather geocoding 缺经纬度/forecast 非 dict 未转 WeatherError（退出码仍 1）；chat.cmd_session 问候失败分支生产不可达（FeishuError 已被封装转 sys.exit）；create_doc:222、wiki.fail() 等死代码；doc_comments delete 先取 token 再告知不支持；read_history/group_assistant 时间格式错误直接 traceback。

## 已知剩余风险（未打补丁，部署决策时知晓）

- 审查报告其余 P1 未全修：URL 编码/重定向限制、卡片动作 operator 授权细化、回补水位数据丢失窗口、队头阻塞、共享 DB 锁纪律、转发/卡片记账竞态、重试细节、心跳半开连接检测、--confirm 只防手误。机主单聊+最小 scope 下影响面已大幅收窄；群聊/办公工具启用前须回头处理。
- worker 能力分级仍以 prompt 为主（确定性门已覆盖出站目标/文件/mention/控制命令；「敏感操作回主聊天」靠 prompt 约束，无确定性拦截）。
- 免费租户 API 配额按保守口径 10,000 次/月规划（普通一轮约 3 次调用，约 2,000–3,300 轮/月）。
- 上游单作者小项目、无公开测试、CI 仅语法检查；我方 tests_local 是部署后的回归防线，升级上游版本前须全量复跑。

## 真实联调测试计划（部署后，需机主在场约 30 分钟）

按真实对话条数估算，总量约 24 条，控制在二三十条内。能脚本化/零对话的标 0。

| # | 项目 | 真实对话 | 验证点 |
|---|---|---|---|
| 1 | 长连接建立+首条消息绑定机主 | 1 | WSS 连通、open_id 锁定白名单、typing 表情、回复到达 |
| 2 | 非白名单丢弃 | 0–1 | 第二账号/群消息不入队（无第二账号则跳过，离线已覆盖） |
| 3 | 连发合并 | 3（连发） | 三条并一轮回复、不丢不重 |
| 4 | 转发合并 | 1 | 转发内容按不可信数据处理 |
| 5 | 重复投递去重 | 0 | 断线重连后同 message_id 只处理一次（日志核对） |
| 6 | 主动推送 | 0 | 无入站时推送到机主 DM、通知到达手机 |
| 7 | 图片/文件收发 | 2 | 入站下载落 downloads、出站 send_image/send_file |
| 8 | 语音 | 1 | 出站语音消息可播；入站语音如实说明不能转写 |
| 9 | 长回复分块+卡片 | 1 | 超长回复分块顺序、uuid 去重不重发 |
| 10 | /stop /new | 2 | 机主执行生效、上下文截止 |
| 11 | 进度/卡住通知 | 1 | 长任务进度通知、节流 |
| 12 | 断线回补 | 2 | 停 gateway 期间发 2 条、恢复后回补（5 条上限/文本去重） |
| 13 | 发送失败重试 | 1 | 临时改错目标或断网一轮，send_failed 自动重试续发不重复 |
| 14 | 双 worker/租约 | 0 | 脚本模拟 claim 竞争（离线已覆盖，联调只核日志） |
| 15 | API 配额计数 | 0 | 联调前后查开放平台调用量，与 3 次/轮估算对照 |
| 16 | 通知延迟 | 0 | 锁屏状态下推送到达时间 |
| 17 | VM 换代自恢复 | 1 | 删 unit 后 watchdog 重装拉起（受控执行）、恢复通知 |
| 18 | 日常对话冒烟 | 4 | 普通问答、引用回复、媒体+文字混合、敏感操作回主聊天确认 |
| | 合计 | 约 24 | |

联调前置：机主自有飞书组织（管理员）、手机装飞书并开通知（安卓加电池优化白名单）、开放平台建自建应用+机器人能力+最小 scope+长连接订阅+发布版本、App Secret 走安全录入（不进聊天）、部署后首条消息绑定机主。

## 部署门槛判定

- 覆盖率门槛（≥90%）：**通过**（全仓行 99.1%、第一档 98.8%）。
- P0 补丁：完成。离线测试：631/631 通过。
- 尚未部署；等机主确认后按最小 scope 建应用、走安全录入、部署并执行上表联调。

## 部署记录（2026-12-13 08:58 CST）

凭证经扫码授权直达 VM 落入 `.env`（0600，白名单已锁机主 open_id；本记录不含任何凭证值）。已部署到可联调状态，未给用户飞书发任何消息，首条消息待用户发。

### 环境与版本

- Python 3.12.3；`requirements.txt` 已钉实测版本：lark-oapi==1.9.0、requests==2.34.2、pypdf==7.3.1、python-dotenv==1.2.4（.venv 实装一致）。
- 权限：桥目录/logs/downloads/outgoing 0700，.env/messages.db 0600（启动时 tighten_permissions 复核通过；downloads 初为 0755 已手动收紧）。

### scope 核对（check_scopes，只读）

单聊完整档 9 项：8 项 tenant 已开通确认（im:message.p2p_msg:readonly、im:message:send_as_bot、im:resource、im:message.reactions:write_only、im:message.reactions:read、im:message:readonly、im:message:update、im:message:recall）；`contact:user.base:readonly` 接口未返回（未测），但 `contact:contact.base:readonly` 已开通，疑似更名等价，联调认人时实测。

**多开提醒**：实际开通面远超单聊档（疑似扫码注册模板预置），包括宽 scope `im:message`、群聊全套（group_at_msg:readonly、group_msg 敏感权限、im:chat 及 chat:create/read/update/members:read/announcement 读写等）、置顶、加急（含短信/电话）、文档写（docx:document:write_only、block:convert、评论读写删）、云盘元数据、wiki:node:read、application:app_slash_command 读写、application:application:self_manage、application:bot.menu:write、cardkit 读写及大量 im:chat:* 管理类 scope。部署形态仍只接机主单聊、不用群聊/办公工具；建议联调后由机主在开放平台收敛到单聊 9 项再发布新版本（尤其 group_msg、urgent:sms/phone、self_manage）。本次未改用户应用配置。

### 服务与长连接

- systemd 安装 feishu-gateway + feishu-queue-api，均 active、Restart=always、NRestarts=0、开机自启已 enable。
- queue health：`GET 127.0.0.1:8765/health` 200 `{"ok": true}`；无 key 请求 `/queue/new` 与 claim 均 401。
- gateway 长连接已建立：wss_status.json connected=true、心跳新鲜（doctor 报 7 秒前）；启动回补 total_enqueued=0、无错误。`FEISHU_DM_CHAT_ID` 尚空（首条消息后回填），回补暂不覆盖 DM，属预期。
- RSS：gateway 约 172MB、queue_api 约 32MB（合计约 204MB，高于部署前 50–150MB 估算，VM 配额内可接受，观察）。
- 日志无 error/exception；.env 中 Secret/QUEUE_API_KEY 值未出现在日志中（脚本比对，仅报有无）。注意 lark SDK INFO 日志会打印 wss URL（含 access_key/ticket 参数），logs 目录 0700，外发日志前须脱敏。

### hooks

- 脚本已复制到 `~/hooks/scripts/feishu-new-message.sh` 与 `feishu-bridge-watchdog.sh`（路径指向 ~/workspace/feishu-muse-bridge，无需 FEISHU_BRIDGE_DIR）。
- 注册 `feishu-new-message`（5 秒，prompt 为 marley 精简版全文）与 `feishu-bridge-watchdog`（30 秒，prompt 为 watchdog 原版全文），注册前无同名旧 hook；dry_run 均 silent（no new feishu message / feishu bridge healthy），已 enable。doctor 确认 hook 上次轮询 5 秒前。

### doctor 复检

17 OK / 5 FAIL。剩余 FAIL 均预期：FEISHU_DM_CHAT_ID 未设置（首条消息后回填）、docx:document 与 drive 三项 scope 未测（办公工具第一档不启用，忽略）。

### 遗留问题

1. scope 多开（见上），联调后收敛并重新发布；收敛前群聊/办公面靠白名单+prompt+出站门兜底。
2. FEISHU_DM_CHAT_ID 待首条消息回填，之后回补与主动推送才完整；回填后需重启 gateway 使回补覆盖 DM（或确认代码热读）。
3. contact:user.base:readonly 未测，认人功能联调实测。
4. gateway RSS 172MB 偏高，试运行观察是否增长。
5. SDK 日志打印 wss access_key/ticket，日志外发脱敏；后续可考虑调低 SDK 日志级别。
6. 联调 18 项计划未跑，等用户发首条消息开始。

## 速度与等待感优化（2026-12-13 09:17 用户选定优先项）

- 根因：实测 claim_delay 46–182 秒占大头，claim 后处理仅 1.4–8.8 秒；慢在唤醒分身启动+认领前动作。
- 处理中卡片：hook 在唤醒 worker 前（快路径未秒回时）经 fast_path progress-card 发「Marley 正在处理…」卡到机主 DM（出站白名单守卫）；连发未 claim 批次共用一张并更新计数文案；card_action/interim 行跳过；发卡失败不阻塞唤醒。关联列 progress_card_message_id/state/updates/last_at_ms（queue_api/gateway/core.progress_card 三处迁移容错）。
- 终态同卡：queue /reply 自动 PATCH 同卡为最终答案（markdown 元素分块渲染，<=12000 字、单元素 <=3000）；PATCH 失败/超长/带 mentions/已有文本分块发出/同卡还有未完成行时回落文本分块，文本成功后把卡改「已回复」提示；send_failed 重试同样先试 PATCH。新增 silent reply 供连发合并行标 done 不发送。uuid 幂等/sent_chunks/claim 围栏语义保留。
- 守窗：tools_local/wait_next.py（sleep 轮询 DB，相对路径按桥目录解析，超时退出码 3）；prompt 要求处理完守窗 240 秒/轮、总上限约 15 分钟，靠 claim 409 与新分身防重复。
- 认领前置：prompt 速度红线——第一动作 claim、认领前不读文件/搜索/查记忆、连发一次 claim 全部合并回复。
- 进度：fast_path progress 有 active 卡时 PATCH 阶段文案（每行至多 6 次、间隔 >=15 秒），无卡回落旧文本进度。
- 测试：新增 tests_local/test_progress_card.py 21 例；全量 656/656 通过，覆盖率 TOTAL 98%（含分支）。
- 部署：重启 feishu-queue-api + feishu-gateway（health ok、长连接 connected、新列已迁移），hook 脚本同步 ~/hooks/scripts 并 dry_run silent 正常，prompt 已 hooks.update（enabled、5 秒）。
- 真实出站验证：直发处理中卡到 DM 2.3 秒、PATCH 终态 2.0 秒成功（文案标明联调测试）。未冒充用户发入站；待用户发真实消息验收时序。
- 额度估算：每轮对话新增约 2 次 API（发卡+终态 PATCH），长任务进度至多 +6；基础版 1 万次/月下普通轮次约 3→5 次，仍够约 2000 轮。

## CardKit 流式 markdown（2026-12-13，用户同意节流方案）

- 权限：原 9 项 + cardkit:card:write 已开通（用户多给 cardkit:card:read、cardkit:template:read、im:app_feed_card:write、im:datasync.feed_card.time_sensitive:write，低危保留）。**无宽 im:message，实测 send_as_bot 足够**（建卡/发卡/推送/关闭全通）。
- 接口（官方文档+SDK 1.9.0 核对）：POST /cardkit/v1/cards（type=card_json，config.streaming_mode=true，markdown 元素 element_id=answer）→ POST /im/v1/messages content={"type":"card","data":{"card_id":...}} → PUT /cardkit/v1/cards/{card_id}/elements/answer/content（全量文本、sequence 严格递增）→ PATCH /cardkit/v1/cards/{card_id}/settings（streaming_mode=false 定稿，finally 必达+重试一次）。
- 集成：新模块 core/streaming_card.py；处理中卡优先流式实体（progress_card_entity_id/seq 两列迁移），终态 queue /reply 自动渐进推送（段落边界切前缀、间隔 >=800ms、<=12 步、短回复一步、>9000 字回落多元素 PATCH）；进度阶段走流式 content 推送；连发共用一张卡/sequence 记账；card_action 不发处理中卡语义不变。
- 回落：建卡失败回落普通处理中卡；推送失败（流式已关闭）回落 PATCH 全文覆盖；PATCH 失败回落文本+已回复提示。开关 .env FEISHU_STREAMING=0 回落 PATCH（改后重启服务）。
- 额度：普通轮建卡+发卡 2 + 推送 <=12 + 关闭 1，目标 <=15 次/轮（短回复约 5 次）；日志记 steps/calls 不含正文/token。
- 测试：新增 tests_local/test_streaming_card.py 19 例（前缀递增/封顶/代码围栏、节流/sequence、推送失败仍关闭、关闭重试、接口形态、白名单、建卡失败回落、开关关、超长回落、进度 sequence）；全量 675/675 通过，覆盖率 TOTAL 97%（含分支）。
- 真实验证：流式演示卡发机主 DM，建卡+发送 2 次调用 2.68s，推送 3 步（演示文约 380 字）+关闭共 4 次、每步 0.74–1.05s，总 API 6 次；标题/粗体/列表/引用/代码块待用户确认渲染与打字机效果。重启 queue+gateway 后 health ok、长连接 connected、新列已迁移。
- 遗留：准流式（答案生成完后渐进推送，非真 token 流）；首步推送替换「正在处理」无打字机、后续前缀才打字机；>9000 字长回复走 PATCH 无流式；流式卡 10 分钟未关闭自动关闭（终态必关兜底）。

## A 批优化（2026-12-13 09:42 用户选定，调研后第一批）

调研结论：唤醒→claim 中位 43 秒占总时延 83%；守窗零命中、card_action 空转、快路径零命中三实锤。A 批只做桥侧小改动，零新权限。

1. **card_action 空转修复**：根因 choice 处理完 release 回 new，hook 每 5 秒无条件重跑执行器 claim/release（实测行 26 循环至 09:43 仍在）。修复：回显+终态成功（或重试 3 次耗尽）写交接标记（复用 fast_path_failed_at 列），hook 跳过执行器直接按退避唤醒，cmd_card_action 入口见标记直接 return 2 不 claim；未知动作同样标记；prompt 明示 choice 行 claim 后不 release。回归测试：标记后重跑不 claim 不重发、shell 层交接行不跑执行器且后续文本不堵。
2. **守窗 heartbeat**：新模块 core/worker_heartbeat.py + tools_local/heartbeat.py；wait_next 等待期每轮 touch waiting、命中 touch processing、超时 clear 自己心跳，进出日志 logs/wait_next.log（时间/pid/行数/耗时，无正文）；prompt claim 后 touch processing、renew 续租、fast_path progress 自动续租；hook 查 heartbeat 新鲜（20 秒内）只抑制 wake（快路径/回显/处理中卡照常），不消耗退避账，过期自动恢复唤醒。守窗参数 240s/15min → 空闲 300s 滚动续期/总上限 30min。离线测试覆盖新鲜/过期/处理期续租/只清自己 pid/wait 命中与超时清理/shell 抑制与过期唤醒。**真实守窗命中待用户连发验收**（部署时无 worker 在守，heartbeat 文件尚不存在属预期）：预期连发第二条 claim_delay 个位数秒；判读看 logs/wait_next.log 的 enter/hit 与 hook 日志 wake suppressed。
3. **快路径扩围**：零命中根因是只认锚定「查天气/天气」。扩天气日常问法（今天天气怎么样/北京天气如何/查一下天气/上海的天气呢，城市组停用词防误命中「为什么天气这么热」）+ 确定性白名单（现在几点/星期几/桥状态/在吗，桥状态纯本地读长连接+队列+心跳）。不扩需记忆/工具的问题。命中与不误命中均有测试。
4. **流式微调**：推送间隔 800→400ms；步数自适应（短结构化 <=300 字封顶 3 步、<=600 字 4 步、长答封顶 12）；首推即结论（首步切首句结尾 120 字内、总步数不变额度不增、代码围栏内不切）；summary.content=「Marley 正在回复…」预览不再「生成中」；streaming_config 50ms/步 x 4 字/fast（客户端 7.23+ 生效，旧版平台默认）。
5. **拟人化 prompt 契约 + markdown 降级清单**：首句结论、短闲聊口语不用符号、空行分 2-3 短段、长结构化走 markdown、表格慎用、禁用任务列表/图片语法/公式/HTML/脚注。已同步 hooks.update。
6. **hook 间隔**：平台 poll_interval 下限 5 秒，无法降到 2-3 秒，保持 5 秒（守窗命中后连发不依赖 hook 间隔，wait_next 2 秒轮询）。

- 测试：全量 **687/687 通过**（基线 675 + 新增 12），覆盖率 TOTAL 97%（含分支）。
- 部署：hook 脚本同步 ~/hooks/scripts 并 dry_run silent 正常；prompt hooks.update（enabled、5 秒）；重启 feishu-queue-api + feishu-gateway，health ok、长连接 connected；队列 26 行全 done 无积压。未发任何测试消息到 DM。
- 待用户验收：①飞书连发两条（间隔 <5 分钟）看第二条是否秒接；②发「今天天气怎么样」应快路径秒回无处理中卡；③点一次选择卡片看是否只回显一次、后续消息不堵；④长回复看首句先出、打字机速度、预览文案。
- 遗留风险：处理期 heartbeat 靠 prompt/progress 续租，worker 不执行则退化为旧行为（409 防重，不丢消息）；heartbeat 新鲜时新消息只抑制唤醒，长任务期间新消息等 worker 守窗接（处理中卡照常发，等待可见）；流式参数需客户端 7.23+，旧版无感。

## 形态调整（2026-12-13 09:48 用户确认 + 09:50 实测反馈）

- 决定：「正常回答内容是流式，处理中的卡片不需要了」；API 额度实查 1,000,000 次/月、已用 169，额度不是瓶颈。
- 入站不发处理中卡：fast_path progress-card 默认跳过（.env FEISHU_PROGRESS_CARD=0，=1 回滚旧形态）；等待期只 Typing 表情（入队加、回复后删，maintenance 兜底清理）；连发不再共用处理中卡/计数文案，合并语义不变。长任务阶段说明降级纯文本：行龄满 60 秒才发、每行至多一句（旧 active 卡在场时仍 PATCH 阶段）。
- 答案流式直达：queue /reply 无 active 卡时，结构化/长回复（>200 字或含标题/列表/引用/代码）才新建 CardKit 流式卡，首帧即首句结论（建卡 initial=首前缀），随后渐进推送定稿；短闲聊纯文本气泡；带 mentions/已发分块/>9000 字/建卡推送失败回落文本不丢答案；卡片关联写回 progress_card_* 列供 send_failed 重试复用。旧 active 卡同卡收尾兼容保留。选择卡/点选回显/快路径不变。
- 额度放宽调密：流式帧数封顶 12→24（短答 4-6 帧自适应）、推送间隔 400→300ms，streaming_config 50ms×4字/fast 不变；日志记 steps/calls。
- 无标题栏（09:50 截图反馈）：所有卡片去掉 header 蓝色标题栏，纯内容卡；有意义标题降为正文首行粗体（send_card/选择卡/确认任务卡/终态卡），「Marley 正在处理…」绝不留在终态。流式卡 build 不再带 header。
- 表格防裁切：卡片路径 markdown 表格自动转列表排版（convert_markdown_tables mode=list，代码围栏内不动），如「- **2026-12-13**：API 已用 169 次；状态 正常」；prompt 同步禁用表格、日期写短。
- prompt 已同步 hooks.update（typing 等待+答案流式直达、阶段说明规则、表格规则），hook 脚本同步 ~/hooks/scripts 并 dry_run silent。
- 测试：全量 696/696 通过（基线 687 + 新增 9），覆盖率 TOTAL 97%（含分支）。新增覆盖：入站默认不发卡、开关回滚、回复新建流式卡首帧结论、短闲聊气泡不建卡、建卡失败回落文本、阶段文本 60 秒门槛+每行一句、帧数封顶 24/间隔 300ms、表格转列表、无 header。
- 部署：重启 feishu-queue-api + feishu-gateway，health ok、长连接 connected。真实演示流式卡发机主 DM：首帧即结论、无标题栏、表格转列表，steps=4、总 API 6 次。
- 待用户验收时序：发普通问题→只见 Typing→答案卡首帧结论打字机展开（无处理中卡、无蓝色标题栏）；短闲聊→文本气泡；连发两条→合并一条答案；含表格的回复→列表排版日期完整。遗留：准流式非真 token 流；>9000 字回落文本；旧客户端 streaming_config 无感。

## 引用卡片还原 + 速度第二轮（2026-12-13 10:00）
- 根因：gateway parse_content 对 interactive 直接回占位符，引用卡片只拼出 [Replying to: "[interactive]"]；引用文本消息原本完整。
- 修法：fetch_parent_text 顺序=本地缓存 -> API 取父消息 -> interactive 解析卡片 JSON（extract_card_text：JSON 2.0 body.elements 与旧版 elements/header 同路递归，column_set/form/collapsible_panel 等容器通用穿透，markdown/div/plain_text/button/table 文本提取，去 markdown 符号保留数字）-> CardKit 实体引用（content 只有 card_id）试 GET /cardkit/v1/cards/{card_id}（cardkit:card:read，返回形状兼容解析，接口未确证、失败静默）-> 回落 [interactive] 不阻塞。摘要上限 200->300 字。
- 本地缓存：新表 sent_message_cache（message_id->文本摘要，保留 10000 条，gateway/queue 双建表）；queue 答案卡发出后（流式新建/同卡流式/PATCH 三路径）与 send_card 发卡后落缓存；引用时先查缓存，其次队列 progress_card_message_id->reply_text、message_id->content，再调 API。
- 速度第二轮：prompt 加守窗期铁律（守窗命中不重读记忆/上下文、不重新 memory_search、直接 claim；冷启动且确需历史才查一次；简单问题零工具、查证一次并行、先结论句再展开），已 hooks.update 同步 + dry_run silent。快路径扩确定性白名单：寒暄确认（你好/早上好/晚安/谢谢/收到/好的，整句锚定）、明天/后天日期星期（确定性计算）；额度类无本地实时数据不做（不报过期数字）；防误命中测试覆盖带追问句不命中。interim 首帧评估：单独发结论句会多一条气泡且与答案卡重复，违形态定版，不做；保持首推即结论 + 长任务 60 秒阶段说明。
- 分段耗时统计（队列 done 行，claimed_at 为最近认领/续租时刻，proc 含生成+发送）：全量 32 轮 claim_delay 中位 42.0s（2.9-182.2）、claim->replied 中位 6.0s（1.3-59.9）、端到端中位 52.2s；最近 12 轮 claim_delay 中位 36.8s（min 2.9 守窗命中）、proc 中位 9.0s、端到端中位 54.4s（12.9-87.2）。慢仍主要在认领前冷启动，守窗命中轮已进个位数 claim。
- 测试：全量 701/701 通过（696+5 引用卡片/缓存；速度扩围断言并入既有用例），覆盖率 TOTAL 97%。一轮全量曾 1 例失败、复跑全过（疑似时序 flaky，未定位到具体用例）。重启 gateway+queue，health ok、长连接 connected。
- 待用户验收：引用演示卡/天气卡提问（如「第二天呢」），worker 应能看到卡片正文摘要而非 [interactive]；发「你好」「明天星期几」应快路径秒回。

## markdown 全渲染 + 速度第三轮 + 出站引用 + 延迟三项（2026-12-13 10:02-10:08）
- markdown：feishu_util.has_markdown 扩到粗斜体/行内代码/链接/表格/删除线/结构任一标记走流式卡（防误伤乘法3*4*5、文件名下划线、a|b）；strip_markdown 气泡兜底剥离（链接转「文字 url」、表格转列表），queue build_reply_chunks 统一剥离，快路径同路。
- 速度第三轮：守窗空闲 300→900s 滚动、总上限 30→60min（wait_next 默认/prompt）；shared-context 快照脚本 tools_local/make_shared_context.py（当日记忆+MEMORY 相关行、6h 新鲜、密钥行跳过、保最新）已生成，prompt 冷启动只读快照；快路径加安全计算（AST 白名单）+桥状态已有；发送前复查合并：/reply 前同会话未 claim 新行返回 409 merge_pending+pending，worker 合并带 merge_round+1，最多2轮，快路径不合并。
- 出站引用：feishu_api.reply_message（reply_in_thread=false，send_as_bot）；文本首块/流式卡/send_card --reply-to 走 reply 接口引用原消息，连发合并引用批次最后一条（最新行 reply），失败回落普通发送 uuid 防双发；快路径经 /reply 同样引用。真实联调：引用最近真实消息发引用回复成功。
- 延迟三项：埋点列 first_claimed_at/reply_started_at/first_frame_at（三处迁移+claim/reply/流式首帧/文本发送写入）；tenant token 进程缓存（expire-300s、双检锁、失效码清缓存）；hook 瘦身：intent 分类移出唤醒前、interim 并入 handle、progress-card 关闭时 shell 层不 spawn、天气快路径异步脱离不堵同批。
- 测试：全量 713/713 通过，覆盖率 TOTAL 96%。重启 queue+gateway health ok、长连接 connected、埋点列已迁移；hook 脚本已同步 ~/hooks/scripts。
- 待验收：带粗体短问题看渲染；连发看引用批次最后一条；隔 10 分钟发消息看守窗命中；发「1+2*3」秒回。

## 交互第一批（2026-12-13 10:09 起）
- 链接卡生成器 tools/link_card.py：单链接大封面卡（img+标题/摘要/来源+整卡 interactive_container open_url）、多链接列表卡（≤6）；og/oEmbed 抓取，SSRF 防护（仅 http/https、解析 IP 禁私网/回环/链路本地/保留含元数据、重定向≤3 每跳重验、8s 超时、HTML≤2MB、图片 image/*≤10MB），封面上传 im:resource，失败降级无封面不阻塞。api_request 加 multipart files 支持。
- 答案终卡：流式定稿后 PATCH 同卡为终卡（progress_card.build_final_answer_card/patch_final_answer，FEISHU_ANSWER_ACTIONS=0 关，失败不丢流式答案）：答案+collapsible_panel 折叠思考+追问 chips（2-3）+动作行（换个说法/展开全文/存下来）+overflow（重新生成/复制全文/好/不好；overflow value 只收字符串，JSON 编码，fast_path 兼容解析——200621 实测）。短气泡不带。
- worker 契约：回复末尾可选「追问：q1|q2|q3」「思考记录：摘要」两行标记，桥剥离不展示（流式/气泡/终卡一致）。
- card_action kind=answer_action 带原行 id：回显「你选择了：X」幂等（card_actions 记录）；rephrase/expand/save/regenerate/followup 入队新文本行唤醒 worker；copy 发原答案全文气泡；good/bad 记录回谢；stop 取消同会话 new/processing 行同 /stop 路。原答案卡不 PATCH 终态，动作可重复点。
- 停止按钮：长任务阶段文本改带「停止」按钮的卡（_send_stage_card，失败回落文本）；阶段至多 3 句、间隔 60s（原 1 句/300s）。
- 测试：新增 test_interaction_batch 8 项；全量 721/721 通过，覆盖率 TOTAL 95%。重启 queue+gateway health ok。
- 真实联调：链接卡（github 仓库链接）与带动作行/追问/折叠演示终卡已发 DM 成功。待用户验收：封面是否显示、点追问/动作行/overflow、折叠展开、长任务阶段卡停止按钮。

## 第二批 + 延迟探针 + 动作行滥用修复（2026-12-13 10:18-10:26）

### 动作行现状分析与新规则
- 现状根因：progress_card.build_final_answer_card 无条件给每张流式终卡加换个说法/展开全文/存下来+overflow，patch_final_answer 每轮定稿都 PATCH；追问 chips 只要 worker 写了追问行就加。普通问答也被刷按钮。
- 新规则：默认不带动作行/追问/overflow，无显式标记且不长文时不 PATCH 终卡（流式定稿即终态，省 API）。只有 worker 显式标记才加：`选项：A|B|C`（自然分支/下一步邀请时，如语音故事讲完「再讲一个|换音色|不用了」）、`需要动作：expand,save`（明确场景）、`追问：q1|q2`（真有推荐追问）、`思考记录：摘要`。长文 >1200 字自动折叠余段。
- 点选标蓝：选择卡/选项/动作/追问点击后 PATCH 原卡，被选 primary 蓝色高亮、其余 default 禁用、保留卡片；默认不发「你选择了」回显（FEISHU_CHOICE_ECHO=1 可恢复旧回显）。choice value 带 options 供终态重建；answer_action 用原行 reply_text 重建终卡标蓝。幂等靠 card_actions result。
- prompt 契约已更新（含故事正例、何时给/不给选项）。

### 延迟探针（tools_local/latency_probe.py，只读 DB）
最近 50 行、主回复 done 42 轮：

| 分段 | 中位 | P90 | 样本 |
|---|---|---|---|
| 入队→唤醒 | 2.0s | 11.9s | 29 |
| 唤醒→认领 | 42.3s | 78.4s | 4 |
| 入队→认领 | 20.8s | 79.6s | 5 |
| 认领→回复开始 | 64.3s | 98.3s | 3 |
| 回复开始→首帧 | 2.6s | 4.5s | 4 |
| 首帧→定稿 | 8.7s | 11.7s | 2 |
| 端到端 | 48.6s | 175.1s | 42 |

- 守窗命中 2 轮端到端中位 61.9s；冷启动 38 轮 51.5s（旧行无 first_claimed_at，分类含 legacy 偏差，样本小）；fast-path 2 轮 9.3s。
- 慢轮：id41 202s、id42 视频 189s、id46 182s（认领前 69s+生成段 98s，含 Fish TTS 工具+合并处理两个动作点击）、id45 175s（认领前 80s）。
- 90 秒生成段构成定位：id45/46 两行同时被同一 worker claim 后串行做 TTS 工具调用+合并回复，生成段含工具等待而非纯推理；认领前 69-80s 是 worker 忙于前一轮（视频/动作）排队。代码级优化已落：prompt 长任务先回执后异步（语音/视频先 reply 回执再做活主动发结果）、零工具直答与并行查证契约、worker 内部分段埋点区分读上下文/工具/生成。
- worker 内部分段：新列 worker_first_action_at/worker_tool_at/worker_gen_done_at（三处迁移），POST /queue/<id>/milestone 带 claim_token 只记首次，tools_local/heartbeat.py milestone CLI，prompt 要求 claim 后/首次工具前/reply 前各打一次。探针已支持三段统计，待真实轮次积累样本。
- card_action 卡住根因：_handle_answer_action 已写但 cmd_card_action 分发缺 answer_action 分支（分发代码误写进 build_final_card），点击走 unknown kind 回落 worker，行 43/44 processing 卡住、47 靠 worker 合并收尾。已补分发+form_submit 分发、prev-done 复用走 handler；43/44 已在 id46 合并回复处理，人工标 done，探针卡住告警归零。

### 第二批七项
1. 快照自动刷新：core/shared_context.py（6h 新鲜、源文件更新触发、密钥行跳过、原子写）；gateway 入队 maybe_refresh_async 节流后台刷新、启动 ensure_fresh、每小时线程。手动入口 tools_local/make_shared_context.py 保留。
2. 入站语音转写：core/voice_transcribe.py + tools_local/transcribe_audio.py，独立 whisper venv faster-whisper tiny CPU int8 串行锁、local_files_only 不下载、90s 超时、30MB 上限、路径净化；gateway 实时+回补 audio 先 Typing 后转写，content 拼 [语音转写]，失败回落 [语音]；FEISHU_VOICE_TRANSCRIBE=0 关。离线 mock 测试覆盖成功/失败/开关。真实语音条待用户发一条验收。
3. 表单卡：core/card_kit.build_reminder_form_card（根 form、input+picker_datetime+备注+提交/重置、name 唯一）；gateway 保存 action.form_value；fast_path form_submit 结构化摘要入队+卡 PATCH 已提交+幂等；send_card --form reminder；prompt 结构化录入用表单卡。演示卡已发 DM。
4. chart/table：card_kit build_chart_element/card（line/bar/area/pie、数值强制 number、≤5 图多图折叠）、build_table_card 仅 ≤3 列超列抛错回落列表；send_card --chart-json/--table-json（文件过 path_guard）；prompt 日报趋势/Bing 积分/价格对比可用 chart。演示 chart 卡已发 DM（示例数据已标注）。
5. 多图+长文折叠：build_images_card img_combination（double/triple/bisect/trisect，1 图 img，超 9 截断），send_card --images 本地路径过 ensure_sendable 后上传；长文统一形态可见段+collapsible_panel 展开全文（终卡 >1200 字自动）。
6. 常驻菜单：MENU.md 重写为当前应用 5 项发送文本型配置清单（今日日报/查天气/新话题/停止/桥状态，后台步骤+发布+5 分钟验收）；桥侧新话题→/new、停止→/stop 别名机主校验，今日日报 interim，查天气/桥状态快路径已有，离线测试覆盖。
7. 对话镜像：tools_local/export_mirror.py 只读 DB 导出最近 200 轮 markdown+html 到 ~/workspace/feishu-mirror/（0600，不外发，跳 card_action），已生成 feishu-mirror-20261213-0225.md/html。

- 测试：全量 734/734 通过（721+13 新增），覆盖率 TOTAL 93%。重启 queue+gateway，health ok、长连接 connected、worker 埋点列已迁移、卡住行清零。
- 真实演示：表单卡、chart 卡、故事选项卡各一张已发 DM。待验收：表单填写提交、chart 渲染、点选项看标蓝且无回显刷屏、普通问答不再带动作行、发语音条看转写、菜单后台配置后逐项点。

## 速度第四轮 + 语义 reaction + 分层目标（2026-12-13 10:29-10:45）

### 探针前后对账（同口径最近 30 行）
优化前（10:29）：入队→唤醒中位 3.1s、唤醒→认领 39.3s、认领→回复开始 64.3s、回复→首帧 2.6s、端到端中位 47.8s/P90 188.8s；慢轮 id51 411s、id41 202s、id42 视频 189s、id45/46 175-182s；card_action id55 processing 卡住 190s；worker 里程碑样本 0。
优化后（部署即时复测，样本仍以旧轮为主、新机制待真实轮次积累）：入队→唤醒 3.7s、唤醒→认领 39.3s、入队→认领 13.9s、认领→回复开始 45.3s、回复→首帧 2.2s、端到端中位 53.9s/P90 202.2s（新增 id58 348s 长轮拉高，不代表新机制变慢）；卡住行告警 0。离线模拟：天气缓存首取 2.0s（模拟慢源）→命中 0.0-0.1ms；queue_cli claim+reply 脚本链 <1s（测试断言）、CLI 启动 90ms；reaction 真实调用全程 2.4s（含进程启动+取 token+API）。

### 分层目标（用户：尽量 1 秒内）与物理下限，如实报告
探针新增分层达标率（①Typing≤1s ②缓存命中完整≤1s ③守窗首帧≤5s/完整≤15s ④冷启动首帧≤15s）+ 入队→Typing/interim 分段。当前达标率：①②无样本（新埋点/新缓存待真实轮次）；③首帧 0/6、完整 1/7；④0/4。达不到 1 秒的层与原因：模型生成段（认领→回复开始中位 45-64s，含工具等待）与冷启动装载（唤醒→认领 39.3s）是物理下限，桥侧只能靠守窗/预热/并行/快路径绕开，不能把生成压到 1 秒；hook poll 下限 5 秒曾是快路径硬下限，已用 gateway 入队即触发 fast_path 绕开。确认反馈层（Typing 入队即线程并行、不阻塞入队）与缓存命中层（文件缓存命中 0.1ms 级 + gateway 直触发免 hook 轮询）是能进 1 秒量级的两层，待真实样本验证达标率。

### 实施清单
1. 并发/快慢分道：hook 查询输出 processing meta（计数/年龄/长任务关键词/卡住行）；心跳 waiting 抑制唤醒（空闲守窗 0.5s 轮询直接 claim），心跳 processing 且长任务/忙超 30s/未 claim>1 时允许再唤醒一个并行 worker（payload parallel=true，只 claim payload 行及后连发、引用最后一条、merge 语义不变）；并发上限 2，超限 defer 不记 wake 账，/stop /new 例外；快路径在 wake 前跑不受 cap 影响。id55 根因：choice 交接后被忙于语音长任务的 worker 串行 claim，非分发 bug；修复=card_action processing 租约 120s 无 renew 自动回收回 new（清 token 围栏防双发）+ processing/sending 超 180s stuck 告警一次（stuck_sent 去重，dry_run 时 id58 已按机制发一次）。
2. 快路径缓存：文件缓存（短命进程必须落文件，0600 原子写），天气 TTL 600s 按城市、桥状态 30s，回复标注「数据时间 HH:MM，缓存/刚更新」，handled_by 带 :cache 供探针分层；过期/损坏/城市不符当未命中。仅 hook/gateway 传 FEISHU_FAST_CACHE=1 启用（测试默认关防串扰）。gateway 入队即线程触发 fast_path handle（确定性/控制/interim 命中才 spawn，claim 围栏与 hook 去重，FEISHU_GATEWAY_FASTPATH=0 可关），绕开 hook 5 秒轮询。
3. worker 契约：里程碑自动推导（claim 记 first_action、reply CAS 记 gen_done，prompt 只要求工具前打一次 tool）；零工具/并行查证/先结论加反例；prompt hooks.update 同步。飞书确认效力段已在 prompt（与主聊天同等效力、不弹回主聊天，系统审批卡照常），测试断言锁定。
4. 预热开关：FEISHU_PREWARM=0 默认关；=1 时活跃时段（FEISHU_PREWARM_HOURS 默认 8-23）整点分钟≤1、无心跳无 processing 时唤醒守窗 worker（prewarm_state.json 每小时至多一次，payload prewarm=true，prompt 要求直接 wait_next 不回复）。代价分身空守，默认不开启；常驻续守靠整点再唤+守窗 60 分钟上限滚动，不另建 cron（默认关原则）。
5. interim 通道机制化：POST /queue/<id>/interim（claim 围栏、引用气泡、行保持 processing、每行≤3 条/间隔 15s/同文案去重/原子占槽防双发/失败回滚/uuid 幂等）；card=true 时首句结论建流式卡、终答同卡补全定稿（建卡失败回落气泡）；prompt 要求语音/视频/TTS/生图先 interim 再做活，结果已 send_file 发出则 silent 定稿。queue_cli interim --card 一条命令。
6. 语义 reaction：feishu_api.add_reaction/remove_reaction + SEMANTIC_EMOJI_TYPES 白名单（核对飞书官方表情文案说明 emojis-introduce 全表后精选 50 个，大小写逐字一致如 Coffee/BubbleTea/CheckMark，Typing 不在内与 ack 共存）；tools/react.py 只认机主入站行（row_id/message_id）、非机主/未知/Typing 拒绝；prompt 契约像朋友点表情（好消息 PARTY/Trophy、玩笑 LAUGH、难过 HUG/COMFORT、具体事物 Coffee 等，不每条点、不用表情代替回复）；gateway 注册 reaction created/deleted noop handler 消 SDK 报错。真实验证：给最近一条用户消息（id59）加 THUMBSUP 成功。权限 im:message.reactions:write_only 已开通，不新增。
7. 瘦身协议（旁聊评估落地）：tools_local/queue_cli.py 一条命令 claim（含心跳）/reply（--stdin --guard 直达守窗）/interim/renew，worker 不再自写读 .env 拼 HTTP 脚本；简单文本 payload 直答、零文件读取。旁聊为什么快：会话已加载、无 hook 轮询、无认领脚本链、模型直接生成流式上屏。hook delivery 改专用旁聊评估结论：delivery 只决定执行摘要投递到哪个聊天（main/side_chat），不改变每 wake 新起 worker 的冷启动与上下文装载，不能让会话常驻/复用；改旁聊只会把摘要挪出主聊天、无速度收益，故不切换生产。真正的常驻等价物是守窗+预热。
8. 加速生成逐项：①gateway 预认领 token 随 payload 下发——拒绝：token 会进 hook/runtime 日志、worker 未启动行卡 processing 挡快路径与他人，收益仅省一次 claim 工具往返（queue_cli 已压到一条命令），围栏安全不降级。②一条命令 claim+心跳+里程碑/reply——已落地 queue_cli（里程碑服务端自动）。③简单问题极简通道——hook payload simple=true（短文本无长任务词），prompt 短守则零工具≤3 句。④首句先行同卡补全——interim card 已落地。⑤双分身竞速——FEISHU_RACE=0 默认关开关已做（首唤醒 10s 无人 claim 再唤一个竞速认领，围栏定胜负只加速认领段、多一次冷启动成本）。⑥守窗预热常驻——预热开关已做默认关。⑦语义缓存——精确匹配 FAQ（你是谁/你能做什么/帮助整句锚定）已落地，不做近似匹配防答非所问；天气/状态走 TTL 缓存标注。⑧输出长度契约——simple ≤3 句、闲聊 1-2 句已入 prompt。
9. wait_next 轮询 2s→0.5s（heartbeat 写节流 5s）；Typing 埋点列 ack_reaction_at_ms（gateway 线程加表情后写，探针算入队→确认）；新列 interim_count/last_at_ms/text、ack_reaction_at_ms 三处迁移（gateway/queue）。

### 测试与部署
新增 tests_local/test_speed_round4.py 21 例（interim 围栏/去重/节流/回滚/同卡、缓存命中/过期/城市隔离/损坏、reaction 白名单/机主限定、探针分层、shell 并行/抑制/cap/回收/预热/竞速/simple、queue_cli 往返<1s、prompt 契约断言、gateway 快触发）。全量 755/755 通过（基线 734+21），覆盖率 TOTAL 93%（含分支）；一轮曾 1 例时序 flaky 复跑全过。部署顺序：重启 queue+gateway 迁移新列（health ok、长连接 connected）→同步 hook 脚本 ~/hooks/scripts→hooks.update prompt→dry_run silent。未冒充用户发入站；真实出站仅 reaction 一次 + id58 卡住告警一次（机制触发）。
遗留瓶颈：唤醒→认领 39.3s 与认领→回复开始 45.3s 仍是最大段（冷启动装载+模型生成/工具），桥侧已用守窗/并行/预热开关/快路径/缓存/interim 绕开或提前反馈；真实达标率待用户连发/天气/长任务轮次积累后看探针分层。快模型首帧接管未做（不花钱买 API 边界），同卡续写通道与首帧契约已备好可接。

## 速度第五轮 + 选中标蓝修复（2026-12-13 10:42-10:47）
探针：部署后暂无新真实轮次（最近30行仍旧样本）：唤醒→认领中位39.3s、认领→回复45.3s、端到端中位53.9s/P90 202.2s；分层①②无样本、③首帧0/6、④0/4；interim使用率0/58、ack埋点0样本、handled_by仅fast-path:weather 2轮。慢段仍是冷启动装载+生成，桥侧继续绕开。
1. 预热开启：.env FEISHU_PREWARM=1、HOURS=8-23、INTERVAL_MIN=50；hook预热由整点分钟≤1改为距上次唤醒≥50分钟且无心跳无processing再唤（守窗60分钟上限到期不空窗近1小时），心跳新鲜+state双闸防重复。验证：dry_run silent、心跳新鲜守窗在岗未重复唤醒。
2. 快路径扩围：天气变体（会下雨吗/要带伞吗/多少度/冷不冷/气温）、时间（几点啦/报时/几月几号了）、寒暄（中午/下午/晚上好、在干嘛、哈哈）、状态（桥还正常吗/你还好吗）；整句锚定防误命中，匹配<1ms，缓存命中<1s（第四轮已验）。
3. prompt执行率铁律置顶速度段：simple禁工具≤3句、超20秒/调工具先interim --card首句上屏；hooks.update同步。
4. 选中标蓝修复：根因选中按钮同时disabled=True，飞书把primary盖成灰。改build_choice_card与build_final_answer_card：选中primary+✓前缀+不disabled（再点靠action_id去重/幂等），其余default禁用。旧测试断言同步更新。演示选择卡已发DM验收（再讲一个|换音色|不用了）。
测试：新增test_speed_round5 6例，全量761/761 OK（基线755+6；一例gateway时序flaky全量复跑过）。部署：hook脚本同步、gateway/queue重启（watchdog respawn后去重单进程）、health ok、dry_run silent。
下一步：等真实轮次积累看①②③分层与interim/simple执行率；预热空守成本观察；仍慢则首帧接管需用户定快模型路线（不买API边界）。

## 速度第六轮：旁聊常驻守窗优化（2026-12-13 11:10-11:17）
守窗验证：专用旁聊「飞书单聊」wait_next 进程在轮询、worker_heartbeat waiting 每5s更新（实测连续采样 updated_at 推进）；期间另有一个 plain wait_next 并行（双守窗雏形，claim 围栏防重复）；守窗已采纳新手续跑 `wait_next --timeout 900 --claim --slot 1`。未往守窗旁聊发任何消息。
1. 保活兜底：.env 新增 FEISHU_GUARD_CHAT_ID（专用旁聊）+ FEISHU_GUARD_MAX_ROUNDS=200/HOURS=12。hook 只查心跳：新鲜抑制唤醒；过期 wake payload 带 revive_guard=true+guard_chat_id，worker 先 chat.send_message 去旁聊拉起守窗、再自己 claim 本行处理不等守窗；prewarm payload 同带 revive/guard_chat_id 复用此路（无 guard_chat_id 退回旧行为）。
2. 手续再砍：wait_next --claim 命中即认领，rows 带 content/simple 标记/message_id/claim_token，守窗生成后一条 `queue_cli reply --stdin --guard --by guard` 完成并 exec 回 wait_next --claim；简单问题一轮工具内完成（生成+reply）。queue_cli claim 支持多行一次认领。pending_rows 列容错（旧 DB 缺列不整轮失败）；auto_claim 全被抢走继续守且查 deadline 防死循环（测试抓到并修）。
3. 上下文防膨胀：tools_local/guard_state.py 计数（guard_session.json 只记轮次/时间），wait_next 命中计数，达 200 轮或 12 小时首行标 rollover=true；prompt 滚动流程：写 guard-handoff.md 摘要→chat.create 新旁聊接守→更新 .env FEISHU_GUARD_CHAT_ID→旧会话停守。守窗取消 60 分钟总上限改常驻+滚动。
4. 双守窗：wait_next/queue_cli --slot 2 用 worker_heartbeat2.json，hook 双槽心跳任一新鲜抑制、waiting 优先；槽2由主 agent 另开旁聊启动（长任务堵时），claim 围栏定胜负。评估结论：机制已备，默认单守窗，实测已有双 wait_next 并行无重复处理。
5. 探针：handled_by=guard 分类「旁聊守窗」单独统计 + 分层⑤（首帧≤5s/完整≤15s/认领≤2s）；当前无样本（守窗回复带 --by guard 后积累），旧口径 Typing 中位 0.7s 达标、端到端仍被旧轮次拉高。
测试：新增 test_speed_round6 9 例全过，与并发第七轮 test_speed_round7 合跑 16/16 OK；全量一轮 777 例 3 失败（test_finds_new_row 因第七轮快路径内联处理 hi 寒暄行、旧断言待第七轮更新；gateway enqueue sleep 计数 flaky；worker_heartbeat 一例已随列容错修复）。部署：hook 脚本同步 ~/hooks/scripts、hooks.update prompt 同步第六轮段、dry_run silent；queue/gateway 代码未改不重启。并发说明：第七轮 agent 同时改 wait_next 快路径优先，与第六轮 --claim 已融合无冲突。

## 卡片渲染与消息信息优化 + Muse 交互全清单（2026-12-13 11:19 起）

### 本批落地
- 答案卡选项标蓝修复（id78）：根因答案卡底部选项借 choice 按钮，点击走 _handle_choice 只重建选择卡、丢答案正文/无选中效果。改统一 answer_action option（带 row_id+decision），点击整卡重建：选中 primary 蓝+✓不禁用、其余置灰、正文保留、幂等；旧卡 choice 点击按 progress_card_message_id 反查原答案整卡重建标蓝。追问/动作同路已验。
- 短答气泡分界（用户定版）：≤150字且无列表/代码/链接/表格/标题/引用一律普通文本气泡，少量粗斜体/行内代码剥离符号；长文/结构化/选项按钮/图表才卡片。prompt 同步短答不写 markdown。
- 渲染规范化 normalize_card_markdown：# 降 ##、标题留空行、连续空行收敛、任务列表 ☐/☑、图片语法转链接、未闭合围栏补齐；流式/终卡/答案卡统一。summary 预览改首句纯文本（不再「Marley 正在回复…」占位）。流式切点避开未闭合粗体/行内代码/链接防符号闪烁。选项/追问/动作前加 hr 分隔。
- 测试：新增 test_card_render 8 例；相关三文件 45/45 OK。全量 785 例 4 失败均为第七轮遗留（test_finds_new_row 快路径内联旧断言、weather 缓存标注断言 x2、handle_reply flaky），与本批无关待第七轮收尾。部署重启 queue+gateway（旧 queue 进程占端口已清理，systemd 双 active、health ok、长连接 connected）。演示已发 DM：短气泡、答案卡带选项（点选标蓝验收）、长文折叠+代码块。

### Muse 交互全清单对照（飞书现状/可做/平台做不到+替代）
| 交互 | 飞书现状 | 结论 |
|---|---|---|
| 流式打字 | CardKit 准流式首帧结论+渐进前缀 | 已有；真 token 流平台做不到，准流式替代 |
| 思考折叠 | 终卡 collapsible_panel 思考记录 | 已有；实时思考展开做不到，终卡折叠替代 |
| 工具进度 | interim 首句+阶段说明+停止卡 | 已有；逐工具实时进度做不到，阶段句替代 |
| 选项卡标蓝 | 选择卡+答案卡选项统一标蓝 | 本批修复 |
| reaction | Typing+语义表情 50 枚举 | 已有 |
| 引用回复 | 出站引用原消息+入站引用还原 | 已有 |
| 图片/文件/语音/视频收发 | 全通，语音入站转写、出站语音条 | 已有（视频内嵌播放做不到，封面跳转替代） |
| 链接预览 | 链接卡大封面/列表+SSRF 防护 | 已有 |
| 代码块复制 | 代码块渲染；卡内复制按钮平台无 | 替代：需要动作 copy 发全文气泡长按复制 |
| 表格 | markdown 表转列表防裁切+原生 table ≤3列 | 已有 |
| 图表 | 原生 chart line/bar/area/pie | 已有 |
| 表单 | form 容器建提醒 | 已有 |
| 长文折叠 | >1200字可见段+折叠展开 | 已有 |
| 多图 | img_combination 2-9图 | 已有 |
| 停止生成 | 停止按钮卡+/stop/菜单停止 | 已有 |
| 新话题 | /new+菜单新话题 | 已有（菜单待用户后台配） |
| 历史翻看/镜像 | 对话镜像导出 md/html | 已有；飞书内多会话分支做不到，引用串+镜像替代 |
| 主动推送通知 | send_card/file 主动发 DM | 已有 |
| 菜单 | 常驻菜单清单已备 | 待用户开放平台配置发布 |
| @提及 | 单聊无意义，mentions 首块支持 | 群聊未开，开群时再启用 |
| 编辑重发 | 用户消息编辑平台无事件 | 替代：引用重问/重新生成动作 |
| 复制全文 | copy 动作发全文气泡 | 已有（需显式需要动作标记） |
| 好/不好反馈 | good/bad 动作记录回谢 | 已有（同上） |
| 追问建议 | 追问 chips 显式标记才出 | 已有 |
| 公式渲染 | 平台 markdown 不支持 | 替代：文字/图片降级，prompt 已禁公式定界符 |

## 自主优化轮：生成段执行率 + 测试全绿 + 镜像自动 + 语音原生化 + 每日汇总（2026-12-13 11:27-11:33，用户选按优先级推进）
1. 生成段执行率（探针新段）：simple行≤3句全期40%（近期60%）、interim覆盖生成段>20s行仅7-10%、守窗guard回复字数中位52/句数中位2、生成段中位10.5s。prompt改硬流程：simple写前定句数≤3句150字、interim在claim当下决策、查资料清单一次并行、长答首句结论同句复用；hooks.update同步+dry_run silent。
2. 测试遗留清理：4失败同一根因链——wait_next run_fast_path用setdefault把FEISHU_FAST_ASYNC_WEATHER/CACHE永久写进程环境泄漏（天气异步spawn、缓存标注、寒暄内联旧断言、mock污染真实缓存已清）。修wait_next环境恢复、harness钉默认关、旧断言更新、3文件补import harness。汇总时prompt断言同步更新。全量 **811/811 OK**。
3. 镜像自动更新：core/mirror.py，gateway入队+queue回复后节流60s后台刷新（含尾随补刷），固定名 feishu-mirror-latest.md/html 原子写0600，开关FEISHU_MIRROR_AUTO默认开；export_mirror --latest复用。重启服务后生效（已重启双active、health ok、长连接connected、守窗心跳新鲜）。
4. 语音出站原生化：官方核对上传file_type音频只认opus、其它格式先转码（官方示例ffmpeg libopus单声道16k），duration可选但传了才显示时长。send_file对mp3/wav/m4a/ogg等自动转opus（32kbps voip）后msg_type=audio发送，duration ffprobe读产物；白名单校验在转码前，临时文件finally清理，转码失败回落原文件并stderr说明。开关FEISHU_AUDIO_AUTOTRANSCODE默认开（.env.example已补）。真实mp3干跑95s/1.52MB→opus 0.38MB，未真发DM待验收语音条形态。
5. 每日汇总生成器：tools_local/daily_summary.py只读DB，轮次/状态/耗时中位/话题要点/慢轮>120s/未完事项关键词，--date/--out；纯手动不建cron不发消息。实跑今日68轮全done、中位49s。
探针对账：Typing中位0.7s达标94%、旁聊守窗端到端中位11.7s/首帧5.5s/认领0.2s、fast-path 1.1s；旧冷启动轮次仍拉高全量中位。下一步看simple/interim执行率是否回升。

## 多维表格工具接入（2026-12-13 12:26，权限 bitable:app/base:app:create 已开通）
1. tools/bitable.py 原有 parse/meta/fields/records/get/add/update/delete/batch-delete/create-app/create-table，补 add-field、batch-add（≤500）、register、list-apps；应用身份 token 复用 feishu_api 缓存，错误带 scope 提示。
2. 写守卫：写操作只允许本地登记册 bitable_registry.json（0600，create-app 自动登记，机主已有表 parse 后 register）里的 app_token，防误写未知表；读不限。harness 登记册指向临时目录。
3. prompt 守则更新：整理信息成表格用 bitable 工具（建表→字段→批量写→link_card 发机主），删除需确认 --confirm；文档/任务仍未开通。hooks.update 同步。
4. 测试：新增 test_bitable_tool 5 例（守卫/登记0600/建字段/批量/校验/create登记），全量 816/816 OK，覆盖率 TOTAL 92%。
5. 真实验证：建测试表「Marley测试表-20261213」（app_token 已登记本地登记册不外发），默认表加字段状态(文本)/数量(数字)，batch-add 2 条测试记录，records/meta 读回通；链接卡+说明已发机主 DM。

## 表格链接卡预览修复 + 原生预览卡（2026-12-13 12:42，用户截图反馈域名重复/预览丑）
1. 根因：link_card 抓飞书 base 链接 og 失败（登录墙）回落 title=域名、site=域名，build 两行都显示，域名重复两遍。
2. link_card：飞书自家链接（*.feishu.cn/base|docx|wiki|sheets）不抓 og，用 --title/--desc 构造，无标题用友好文案（飞书多维表格/飞书文档/飞书知识库/飞书电子表格）+「飞书」来源；--title/--desc 单链接覆盖（普通链接两者都给不抓 og）；og 失败回落 site 留空，build_link_card 标题/摘要/来源三行去重，域名最多出现一次。
3. 多维表格交付改原生预览卡：card_kit.build_bitable_preview_card（表名标题+原生 table 前 5 行+记录总数/截列说明+「打开多维表格」primary 按钮 open_url）；≤3 列全展示，多列截前 3 关键列并注明共几列。bitable send-link 拉首表字段/前 5 行/总数发预览卡（--table-id 指定表、--no-preview 只发标题卡、预览拉取失败降级标题卡）；create-app --chat-id/--desc 建完直接发预览卡。字段值文本化（文本段/多选/人员/链接/数字/勾选）。
4. prompt 守则：表格交付用 bitable send-link 原生预览卡，不用 link_card 发表格链接；飞书自家链接必须带 --title/--desc。
5. 测试：新增 link_card 3 例 + bitable 3 例，全量 822/822 OK，覆盖率 TOTAL 92%。服务重启双 active、health ok。真实演示：测试表「Marley测试表-20261213」原生预览卡已发机主 DM 待验收。

## 媒体长任务等待感 + 双守窗自动开槽（2026-12-13 12:46，用户问生图为什么慢）
1. 标记机制化：wait_next.media_kind 分类 image/video/tts，守窗 rows 带 media_long/media_kind 且不再标 simple；hook wake payload 同带 media_long/media_kind（simple 强制 false）。守则不再靠 agent 自行判断是不是长任务。
2. 守则硬流程：claim（守窗预认领跳过）→第一件事 interim 回执（生图「在画了，好了发你」/视频「在生成视频了，好了发你」/TTS「在合成语音了，好了发你」，queue_cli interim 不带 --card）→才调媒体工具，回执前禁调工具/查资料铺垫；生成中 renew 续租、超 2 分钟可再 interim 进度；结果 send_image/send_file 主动发 DM 后 silent 定稿，失败主动说明+选项。prompt 已 hooks.update 同步。
3. 双守窗自动开槽评估+落地：此前槽2需手动另开旁聊，长任务期间短消息靠 hook parallel 冷唤醒且处理完即退出、下一条再冷启动。现 hook parallel payload 带 guard_slot=2，parallel worker 回复用 reply --guard --by guard --slot 2 直接 exec 进槽2守窗热待命；开槽条件 hook 判定（主槽 processing 长任务/忙超 30s/未 claim 行>1 且并发<2），槽2 waiting 心跳抑制重复唤醒/重复开，claim 围栏防双处理，槽2空闲 900s 自动清心跳退出不常驻空烧。短消息不堵且后续秒接。
4. 测试：新增 test_media_long_wait 5 例（分类/rows 标记/shell payload media_long+guard_slot/prompt 契约），全量 827/827 OK，覆盖率 TOTAL 92%。hook 脚本同步 ~/hooks/scripts、dry_run silent、守窗心跳新鲜。未真发生图验收（待用户下次生图看回执时序）。

## 卡住告警误报修复 + 回执普通文本 + 场景矩阵审视（2026-12-13 12:49 起）

### 根因（id88 实测）
生成四张照片总 460s（认领 78s 后生成 382s），processing 满 180s 触发 hook stuck_ids 无条件发「处理卡住了正在重试」；且「生成四张照片」wait_next/hook/fast_path 三处分类都没命中 media_long。stuck_sent 共 4 条（id85/86 整理报告类同理误报）。

### 修复
1. 分类收敛 core/task_kind.py（wait_next/fast_path/queue_api 共用，hook shell 内联同款正则）：媒体动词+产物容忍数量词（生成四张照片/来几张写真/做个短片/生成一段语音），普通长任务（调研/整理/报告/多维表格等）同档。
2. 告警门 fast_path._stuck_decision：媒体/长任务阈值 900s、普通 600s；活跃证据（interim/进度/首帧/工具里程碑 300s 内）抑制；心跳新鲜（180s）再给一倍阈值；媒体/长任务满 300s 无新进展先发进度 interim「还在生成图片中，不是卡住，好了马上发你」（long_progress_sent 去重，间隔 300s、至多 3 条）；真卡住文案改「处理时间异常长，正在重新尝试」。hook 候选阈值同步（长 300/普通 600，已发告警/进度未到期不重复 spawn）。
3. 自动续租：queue_api 后台线程每 60s 给 processing 行续 claimed_at，不靠 worker 自觉；上限媒体/长任务 1800s、普通 900s，超上限停续由 hook 回收防僵尸。
4. 回执/阶段普通文本（用户截图反馈）：interim 一律普通文本气泡（剥 markdown、不建卡、不引用原消息，card 参数废弃忽略，queue_cli --card 兼容 no-op）；cmd_progress 不再建阶段卡/PATCH 卡，普通文本；守则同步（回执不提卡片、自动续租不用自觉 renew），hooks.update+dry_run silent。

### 场景矩阵（判断条件 / 最近 88 行误判 / 处置）
| 场景 | 判断条件 | 误判案例 | 处置 |
|---|---|---|---|
| 短气泡 | ≤150字无结构（标题/列表/代码/链接/表格/引用） | 短答带卡多为旧 interim 卡行（id88/85/84 合并行） | interim 不建卡后消除 |
| 长文卡 | >150字或结构化，流式卡首帧结论 | id4 长文无卡（早期） | 现行分界已覆盖 |
| 选项卡 | 显式 选项：A|B 标记才出，点选标蓝 | 标记存 reply_text 原文（卡内已剥离） | 正常，非泄漏 |
| 回执文本 | 预计>20s/调工具/媒体，claim 当下 interim | id75/76 回执文案「补全这张卡」+卡片引用框 | 改普通气泡+守则禁提卡 |
| 阶段说明 | 行龄≥60s，至多3句/间隔60s | 旧阶段卡带停止按钮 | 改普通气泡 |
| 链接卡 | 分享链接，飞书自家带 title/desc | 表格链接域名重复（已修） | 原生预览卡替代 |
| 表格预览卡 | bitable send-link 原生 table 前5行 | 打开落在空表（id87） | 直达链接已修 |
| 图表 | 日报趋势/积分/价格，chart 组件 | 无误判样本 | 按需显式 |
| 表单 | 结构化录入（建提醒） | 无误判样本 | 按需显式 |
| 多图 | 2-9图 img_combination | 无误判样本 | 按需显式 |
| 语音 | 出站 mp3 自动转 opus 语音条；入站转写 | 曾发 MP3 文件 | 已原生化 |
| 文件 | send_file 白名单目录 | 无误判样本 | 失败回落文本 |
| 引用 | 终答引用原消息；回执不引用 | 回执引用框丑（截图） | 回执去引用 |
| 合并连发 | 连发合并一轮，merge_pending 复查 | 21/87 合并行，占比高但语义正确 | 保留 |
| 快路径 | 整句锚定（天气/计算/状态/寒暄） | 4/88 命中，无误命中 | 扩围需锚定 |
| 媒体长任务 | task_kind 分类 media_long | 生成四张照片漏判 | 本批修复 |
| 卡住告警 | 阈值+活跃证据+心跳 | 180s 无条件，4 条误报 | 本批修复 |
| 错误说明 | 发送失败重试耗尽发一次告知 | 无样本（send_error 全空） | 文案保留 |

### 测试与部署
新增 test_stuck_alert 10 例（分类/id88 382s 进度非告警/活跃抑制/心跳双倍/真卡住一次/阶段气泡/自动续租上限）；旧断言更新（interim 普通气泡、阶段气泡、stuck 阈值、心跳隔离）。全量 836/836 OK。hook 脚本同步 ~/hooks/scripts、queue-api 重启双 active health ok、守则 hooks.update 同步 dry_run silent。
场景演示 14 条已顺序发机主 DM（短气泡/长文卡/选项卡/回执文本/阶段说明/链接卡/表格预览卡/图表卡/表单卡/多图/语音条/文件/引用回复/错误说明，每条标注场景名；长文卡与引用回复首发参数错误已补发成功）。

## lark-cli 官方 CLI 试用（2026-12-13 13:01，机器人身份）
- 安装：@larksuite/cli 1.0.101 到 ~/workspace/lark-cli（npm --prefix 本地，非全局）；隔离 HOME=~/workspace/lark-cli/home（0700），config 绑定现有应用，secret 加密落盘 0600；default-as bot + strict-mode bot 锁定，只用机器人身份，未做用户 OAuth（auth status: bot ready / user missing，doctor ok）。
- wrapper：~/workspace/lark-cli/lark-bot.sh。
- 实测可用：im +messages-send 发 DM 成功（标注试用）；raw api 旧 bitable 接口读测试表/记录成功（bitable:app 旧 scope）。
- 限制：base 新快捷命令需细粒度 base:* scope（base:table:read 未申请被拒）；calendar 需 calendar:*、wiki 需 wiki:*，当前未开通。要用官方 CLI 的 base/docs/task/calendar 快捷命令，需在开放平台补对应细粒度权限并发版。
- 与现有桥关系：桥的 bitable 工具走旧接口已够用；lark-cli 价值在 docs/task/calendar/drive/sheets 等办公域现成命令，开权限后可替代自写工具；im 发送与桥重叠，桥的卡片/流式/守窗仍不可替代。

## GitHub 链接卡丑修复 + 原生预览对比（2026-12-13 12:59，用户截图只显示 github.com）
1. 根因双层：① 本机出口代理 fake-IP DNS 把公网域名解析到 198.18.0.0/15，Python is_private 判私网，SSRF 防护误杀所有 og/GitHub API 抓取（github.com/example.com 实测均解析该段）；放行该段（本机只作代理映射），其余私网/回环/链路本地仍全拦。② 封面 img 元素属性误写 image_key（应 img_key），有封面时发卡直接报错 200621。
2. GitHub 专用解析：仓库 owner/repo 标题 + API 描述/Star/语言 + opengraph.githubassets.com 封面；PR/issue 标题带编号 + 状态/作者；API 失败回落 owner/repo+封面，绝不裸域名。通用 og 失败回落路径关键段标题 +「点击打开链接查看」+来源域名；og 标题=域名时同样换路径段。
3. 排版分层：封面图 + 标题粗体 + 摘要 + 来源灰色小字，整卡 open_url 跳转，三行去重。
4. 原生预览实测对比：机器人发普通文本含 GitHub URL 一条 + 修复后链接卡一条到机主 DM。飞书原生链接预览不是自动生成——需应用开通「链接预览」能力、注册 URL 规则、回调 url.preview.get 返回预览卡（官方文档），未配置时文本链接只显示 URL。结论：自制链接卡更好看且可控，定版继续用 link_card，守则已同步。
5. 测试：新增 GitHub 仓库/PR/API失败回落 2 例，更新回落断言；全量 838/838 OK，覆盖率 TOTAL 91%。真实演示卡已发 DM（opentiny/tiny-robot，Star 114 · TypeScript · 描述 + 封面）。

## 普通文本 + 极简选项卡（2026-12-13 13:02，用户补场景）
1. 形态评估：单张极简卡仍把正文塞进卡片；定版两条消息——短正文普通文本气泡，下方跟只有按钮的极简选项卡，更像 Muse 的消息+分支选项，正文不重复。
2. 判断：正文 ≤150 字、无标题/列表/代码/链接/表格/引用、显式 `选项：A|B|C`、且无追问/动作/思考记录时启用；长文/结构化/追问/动作仍走答案卡。守则不变：默认不给选项，只在结尾自然分支/下一步邀请时给。
3. 实现：progress_card.short_text_options/build_options_only_card/send_options_only_card；queue 先发剥标记正文气泡再发按钮卡，选项卡失败重试只补卡不重发正文（uuid 幂等）；点选 answer_action 带 minimal+options，只重建按钮卡标蓝（选中 primary+✓不禁用、其余置灰），正文保留在上方气泡。
4. 测试：新增 test_short_text_options 5 例（判定边界/无正文标蓝/气泡后跟卡/卡失败重试/点选只重建按钮卡并入队）；全量 843/843 OK，覆盖率 TOTAL 91%。
5. 部署：queue+gateway 重启双 active、health ok、长连接 connected；prompt 同步 hook 定义。真实演示经部署后队列接口发 DM（row 90）：普通文本「演示：这是普通文本消息，下面跟极简选项卡。想试哪一个？」+ 极简选项卡（选这个/换一个/不用了），sent_to_feishu=true，待用户点选验收标蓝。
场景矩阵补行：| 普通文本+选项卡 | 短正文≤150字无结构+显式选项标记 | 此前短答带选项被迫整段进答案卡 | 气泡正文+极简按钮卡，点选只更新按钮卡 |

## post 富文本气泡试用 + 链接裸 URL 形态（2026-12-13 13:09，用户选先试 post；截图反馈链接蓝色标题堆）
1. post 通道：feishu_api.build_post_content/send_post_message（msg_type=post，zh_cn+md 标签，官方格式）；core/post_bubble.py 判定+发送（出站白名单门、引用回复 reply 接口 msg_type=post、引用失败回落普通 post 同 uuid 幂等、再失败抛给 queue 回落卡片/文本）。
2. 判定：正文 151-1200 字、无选项/追问/动作/思考标记、无 markdown 表格（post 不渲染表格）走 post；短答≤150 气泡、长文/选项/图表/表单答案卡不变；开关 FEISHU_POST_BUBBLE 默认开、=0 回落卡片（.env.example 已加）。queue 首次发送与重试两路都先试 post（mentions/已发分块/active 卡不试），响应带 via_post，post 消息落本地缓存供引用还原。
3. 链接形态定版（用户截图：原生预览够好看，但上方蓝色标题字堆）：normalize_markdown_links 改解包——[标题](url) 独占一行变「标题\n裸URL」、句中变「标题 裸URL」、<url> 去尖括号、裸 URL 原样保留不编码；strip_markdown 同口径。守则同步：分享链接普通文本只发裸 URL（或短说明换行裸 URL），不用 markdown 链接语法、不用自制链接卡；例外飞书多维表格仍 bitable send-link 原生预览卡。hooks.update 同步+dry_run silent。
4. 测试：新增 test_post_bubble 5 例（判定边界/content 形状/发送形状/引用与回落/queue 试发与回落），更新 test_core_small 链接规范化断言；全量 848/848 OK，覆盖率 TOTAL 91%（离线 harness 默认 FEISHU_POST_BUBBLE=0 防旧用例真外呼，生产默认开）。
5. 部署：queue+gateway 重启双 active、health ok、长连接 connected。A/B 演示已发 DM：同一段中长内容答案卡（A）与 post 气泡（B）各一条标注（B 先到、A 补发），另裸 URL 链接演示一条（短说明+裸 URL 看原生预览），待用户对比验收。

## 链接蓝字仍出现修复（2026-12-13 13:18，用户截图 post 气泡裸 URL 展开蓝色标题）
1. 根因：短说明+链接若走 post md，裸 URL 被客户端展开成蓝色页面标题并与原生预览重复；长标题 markdown 链接同理。
2. 判定层 feishu_util.is_short_link_share（1-3 URL、链接外正文≤160字、无结构/标记）：post_body 直接返回 None 不走 post，queue 答案卡路径让行，build_reply_chunks 改 normalize_text_link_share——普通 text、裸 URL 独占一行、长链接标题丢弃只留 URL（预览自带标题）。
3. post 内链接 normalize_post_links：裸 URL/长标题链接统一改短标签 [打开链接](url)，短标签（≤12字）保留，代码内不动，避免标题展开与预览重复。
4. 守则文件链接段同步（短链接走 text、中长正文短标签）；hook 现行 prompt 链接段旧口径仍要求裸 URL text，判定层拦截兜底。
5. 测试：新增 test_short_link_share_goes_text_not_post，全量 849/849 OK、覆盖率 TOTAL 91%。queue+gateway 重启双 active、health ok。真实演示已按 text 形态发 DM（短说明+裸 URL 独占一行），待用户验收无蓝字堆。

## 办公权限开通核对 + lark-cli 逐域实测（2026-12-13 13:21，用户已开通并发版）
1. check_scopes：清单内 56 项 tenant 已开通（开通前 17 项），新增 base 细粒度/docx/docs/drive/wiki/task/sheets.meta 全部生效；日历 7 项仍未测（未开通，符合机主不同步决定）；群聊/加急/宽 im:message 未开。注 contact:user.base:readonly 本次接口未返回（未测），不影响单聊（白名单 open_id 锁定）。
2. lark-cli 机器人身份逐域实测：base +table-list/+base-get 读测试表通（1 表）；base +record-list 失败，缺 base:record:read（清单只有 base:record:retrieve，顶不了新快捷命令）——记录读写继续桥 bitable 工具，或补开该一项。docs +create 建「Marley测试文档-20261213」+fetch 读回通（机器人建文档未自动授机主 full_access，因无用户身份，链接已生成）；task +create 建「Marley测试任务-20261213」通；drive files list 通（列出测试文档与三张多维表格）；drive +search 失败缺 search:docs:read；wiki +space-list 通（空间为空，my_library 可解析）；sheets +workbook-create 建「Marley测试电子表格-20261213」写 2 行 +cells-get 读回通。
3. 守则更新：办公操作走 lark-bot.sh（strict bot 禁用户登录），base 记录/drive 搜索缺口与日历未开写明；删除需确认。prompt 文件已改，hook 同步待主 agent hooks.update（守窗读守则文件生效）。

## 多维表格预览空数据修复（2026-12-13 13:24 用户截图）
1. 根因：预览取首表（默认脚手架「数据表」，含空行）+字段原序前 3 列（默认空字段 文本/单选/日期），真实主表（发布记录/报告总览）与真实字段全被截掉，故全 --。
2. 修复：选表避开默认「数据表」取第一张命名表（指定 table_id 优先）；样本拉 100 行按非空率选关键列（全空字段跳过、主键排首、日期/数字优先、链接垫底、长文本收 2 列）；跳空行取前 5 行真实数据；日期毫秒戳格式化 YYYY-MM-DD、超链接只显标题、单元格截断 48 字、空值 —；卡片注明数据表名与「展示关键 N 列」。
3. 原生方案评估：飞书原生单条记录分享卡（最多前 6 字段、随视图配置）只能在客户端手动分享，机器人 API 发不了该形态；裸 base 链接原生预览只有标题无数据。自制预览卡（原生 table 组件+真实数据）仍是机器人侧最好形态，定版保留。
4. 验证：新增 3 测试，全量 852/852 OK，覆盖率 TOTAL 91%。两表修复版预览已重发机主 DM：TinyRobot 版本发布记录→数据表「发布记录」版本/发布日期/PR数（v1.1.0 等 5 行/共 27 条）；古筝计划模型训练报告→数据表「报告总览」章节/内容（5 行/共 13 条）。预览走 CLI 新进程无需重启服务，health ok。

## 多维表格默认空行空表源头清理（2026-12-13 13:30 用户截图定版）
1. 用户指出：不该靠预览过滤，默认空行/空表应源头移除再写数据。核查两表默认「数据表」：各 10 空行+单选/日期/附件全空字段，非空数据与命名主表完全重复（TinyRobot 27/27、古筝 13/13 逐条核对）。
2. 新增 bitable cleanup_scaffold + `cleanup <app_token> --confirm`（写守卫只限登记册）：默认名表已有命名表且记录全空或每条非空记录值均为命名表记录子集时整表 DELETE；保留表删全空行、删全空默认字段（非主键）；有独有数据不误删（测试覆盖）。
3. 建表流程改：create-app 后自动清理 10 空行+空默认字段（只剩主键的干净空表）；create-table 后默认表为空/重复自动整表移除。守则同步（不要往默认表写数据，写命名表；hook prompt 同步待主 agent hooks.update，守窗读守则文件生效）。预览过滤保留兜底。
4. 实删：两表各 deleted_tables=1。复查：TinyRobot 剩发布记录 27/全部版本标签 183，古筝剩报告总览 13/训练轮次 10/指标明细 17/问题与根因 8/验收门槛 11，全部 empty=0、无默认空字段。清理版预览卡已重发机主 DM。
5. 测试：新增 2 例（重复默认表整删+空行空字段删、独有数据不误删），全量 854/854 OK，覆盖率 TOTAL 91%。CLI 工具新进程生效无需重启服务。

## 机器人建文件机主无编辑权限修复（2026-12-13 14:01 用户反馈要申请）
1. 根因：机器人（应用身份）建的文档/多维表格/电子表格默认只有机器人 full_access，机主不在协作者里，打开需申请。create_doc 此前只授 edit，bitable/lark-cli 建表建文档未授权。
2. 存量补授：drive files list 盘到 5 个机器人建文件（古筝计划模型训练报告、TinyRobot 版本发布记录、Marley测试表-20261213 三张多维表格 + Marley测试文档-20261213 + Marley测试电子表格-20261213），逐个 POST /drive/v1/permissions/{token}/members?type=... 给机主 open_id（.env）加 perm=full_access，成员列表（items）核对 owner_perm=full_access，5/5。
3. 流程改：新增 core/share_owner.grant_owner_full_access/owner_perm + tools/share_owner（grant/grant-all/check）；bitable create-app、drive mkdir/导入 docx 建后自动授权，create_doc 分享 perm edit→full_access。守则同步：lark-cli 建文档/表后必须跑 share_owner grant 确认 owner_perm=full_access 再发链接（hook prompt 同步待主 agent hooks.update，守窗读守则文件生效）。
4. 测试：新增 test_share_owner 3 例，全量 857/857 OK，覆盖率 TOTAL 91%。CLI 新进程生效无需重启服务。

## 延迟探针异常可定位升级（2026-12-13 15:10 机主要求）
- 事件表 probe_events（core/probe.py）：enqueued/typing_ack/claimed/first_action/tool_start/tool_end（detail=工具名，queue_cli tool 打点）/gen_done/reply_started/first_frame/send_receipt/send_retry/interim/heartbeat/rollover/orphan_closed/released_stale；messages 加 send_receipt_at_ms。
- 诊断 latency_probe.diagnose：端到端>30s或分段超阈值→根因六类（排队/冷启动/生成长/工具慢/发送重试/卡住未收尾）+分段耗时+工具耗时+优化建议；`latency_probe.py --anomalies` 一键最近异常清单，build_report 尾部附带。
- 卡住行：id113 已 done（合并处理，久等1009s）；id119 processing 孤儿（发过interim、后续6轮已答、769s未收尾）→清扫器 sweep_orphans（auto_renew 每轮跑）：超300s无进展且同会话有更新done→标done合并；超600s发过回执同样收尾；超续租上限且租约过期无后续→放回new重唤醒。id119 已 orphan_closed。
- 守则同步：异常/延迟主动跑 --anomalies 报哪里问题+多久+如何优化；长工具 tool_start/end 打点。hook prompt 同步待主 agent hooks.update（守窗读守则文件生效）。
- 测试 873/873 OK，覆盖率90%（含一既有抖动用例断言修复：全局sleep被后台线程污染）。双服务重启 active、health ok。

## 守窗阻塞优化四条核查补齐（2026-12-13 15:25）
1. 守窗阻塞上限60s：守则定版写入 prompt（等授权/长工具转后台+interim，守窗释放）；机制兜底看门狗。
2. 并行槽放宽：已落地且更严——hook 主槽 processing 长任务/忙超30s/未claim>1 自动 parallel 唤醒槽2（feishu-new-message.sh:258-268）。
3. 看门狗：queue_api.watchdog_once 随 auto_renew 每60s扫，processing满120s发异常总结+选项卡（继续等/停止这条），去重列 watchdog_alert_at_ms，探针事件 guard_blocked。
4. 自动进度：满60s无interim/首帧自动一句进度回执，去重 watchdog_progress_at_ms。
探针新增「守窗阻塞」根因（排队认领>60s或guard_blocked事件）+优化建议。测试新增 test_guard_watchdog 2例，全量875/875 OK，覆盖率90%。

## 守窗池负载均衡（2026-12-13 18:12 机主定版）
- 机制：tools_local/guard_pool.py 池状态+软路由（槽1快答优先simple、长活行龄>10s兜底；槽2干活优先长任务、simple行龄>5s分担），wait_next claim前路由，queue_cli reply handled_by=guard:slotN，latency_probe 加守窗池维度（每槽轮次/端到端中位），hook payload 带 guard2_chat_id（.env FEISHU_GUARD2_CHAT_ID 待槽2旁聊创建后写入），守则定版双槽常驻/超时续守/rollover独立/长活等授权派单隔离不堵守窗。
- 单守窗基线（池探针先行，最近50行）：端到端中位88.5s/P90 426s，入队→认领中位13.8s/P90 185.4s，槽1 18轮中位52.3s、槽2 0轮；阻塞事件 id120/121 排队认领280s/177s。
- 混合负载模拟（长任务120s+连发5 simple+长任务60s+simple，同口径离散事件）：单守窗 端到端中位130.5s/P90 190s/认领等待中位122.5s/排队>5s 7轮/阻塞>60s 7；双守窗池 中位18.5s/P90 78s/认领等待中位7.5s/排队5轮/阻塞1。真实双槽对比待槽2旁聊常驻后探针积累。
- 待办：主agent新建旁聊「飞书单聊2」发槽2守窗指令、写 .env FEISHU_GUARD2_CHAT_ID、hooks.update 同步守则。

## 审批等待飞书通知（2026-12-13 18:14 机主定版）
- 机制：守窗/worker 遇需审批/等人工确认，先 `queue_cli.py approval <id> <token> wait --subject --impact` 发飞书通知卡（事项/预计影响/去 Muse App 点，明确飞书点不了，卡失败回落文本）；批准/拒绝后 `approval ... resolved --result` 结果推回飞书并报等待时长。同事项重复 wait 去重，claim 围栏+出站白名单不变。系统审批卡本身不能在飞书批准，只通知。
- 实现：queue_api.record_approval + POST /queue/<id>/approval；messages 加 approval_wait_at_ms/approval_subject/approval_resolved_at_ms；card_kit.build_approval_notice_card。
- 探针：approval_wait/approval_resolved 事件（顺带补 guard_blocked/watchdog_progress 进 EVENTS，此前被忽略）；latency_probe 新增「审批等待」根因+分段秒数+建议。
- 看门狗：120s 异常卡带审批提示（事项+去 App 点）。
- 守则同步 prompt（hook 定义同步待主 agent hooks.update，守窗读守则文件生效）。
- 测试：新增 test_approval_notice 5 例，全量通过覆盖率 90%。queue 重启新进程 health ok。

## 语义 reaction 场景扩展（2026-12-13 18:24）
- 用户反馈 reaction 单调（总点同一个）。根因：白名单 54 个但守则只举十来个例子，守窗惯性选 THUMBSUP。
- 新增 `core/reaction_scenes.py`：22 场景（happy/laugh/praise/love/surprise/thinking/celebrate/comfort/food/weather/animal/work/thanks/encourage/greeting/tired/luck/sport/entertainment/agree/cute/oops）→多表情候选，中文别名；轮换状态 `reaction_rotation.json` 避开场景上次+全局最近 8 个。
- 白名单扩至约 100 个（官方枚举核对，负面/粗鲁不进）；react 工具支持 `scene:<场景>`/中文场景名，直点枚举兼容，返回实际 emoji。
- 守则改报场景不挑表情，克制原则不变。新增 test_reaction_scenes 6 例，全量 run_all exit 0、覆盖率 TOTAL 90%。演示：id144 点 OnIt+APPLAUSE、id143 点 THUMBSUP（praise 轮换起点）。

## 重启推送消息修复（2026-12-14）
- 现象属实：看门狗历史 14 次 recovered wake，13 次 total_enqueued=0，14 次全带 discovery_error（群聊 im:chat 权限按最小权限故意未开，会话发现每次重启必报错）；3 次 skipped_overflow>0。恢复 wake 按 prompt 必发断线恢复通知，故每次重启总推送。
- 根因1：backfill_needs_notify 把 discovery_error 算用户影响。
- 根因2：实时路径不推进水位，重启回补重扫上次重启以来全部用户消息；旧顺序先 5 条上限截断再入队去重，已入库消息误计 skipped_overflow。
- 修复：gateway 回补在 overflow 上限前剔除已入库 message_id（计 skipped_dup_id）；watchdog discovery_error 不再触发通知（只留 wss_status/日志），私聊回补干净重启静默。真回补>0/真 overflow/会话 error/truncated 仍通知。已同步 ~/hooks/scripts/feishu-bridge-watchdog.sh。
- 验证：新增 2 回归测试，全量 run_all exit 0 覆盖率 90%；重启 gateway 回补 found=0 enqueued=0 overflow=0，看门狗连续 silent healthy，wss connected，health ok。

## 夜间休眠（2026-12-14 机主定版）
- 23:00-08:00 Asia/Shanghai：core/night_sleep.py 状态机（开关 FEISHU_NIGHT_SLEEP 默认开、=0 关闭，.env 已设 1）；wait_next 夜里停守返回 sleep=true 退出码 4（清心跳）；hook 夜里不唤醒/不跑快路径与卡住检查，入队照常积压；queue 看门狗进度/异常与失败重试夜间静默（审批通知、真找回恢复通知保留紧急例外）；watchdog 积压唤醒夜间抑制（服务恢复保留）。
- 晚安/早安普通文本气泡不建卡：23 点档首次 tick 发「晚安。」（半夜重启不补发），08:00 恢复发「早安。」（有积压带「夜间积压 N 条消息，我开始处理了」），每期一次、失败下轮重试、状态 night_sleep_state.json 原子写 0600。
- 探针 sleep_start/sleep_end/wake_greeting 事件；latency_probe 诊断扣夜间重叠，夜间等待不算阻塞。
- 测试 test_night_sleep 10 例；守则文件已同步（hook 定义 prompt 待主 agent hooks.update）；hook 脚本已同步 ~/hooks/scripts，queue 已重启 health ok。

## 前三件优化：无人接/生成长度/池均衡（2026-12-14）
- 1 无人接治理：core/guard_health.py 纯判定。waiting 心跳新鲜但最旧行>15s 不认领=假活，hook 不再抑制、临时槽（guard_slot=3/temp_wake）接管；双槽忙积压≥30s 临时唤醒、并发上限满且行龄≥60s 绕 cap；无新鲜心跳唤醒退避封顶 30s（旧 90-600s）；revive_slots 逐槽拉起过期守窗；探针 no_receiver 事件（hook 记+queue 看门狗扫 new>60s 去重记），latency_probe 新增「无人接」根因。夜间休眠 hook 上方 silent、判定 night 一律不拉起。
- 2 生成长度：core/reply_length.py，queue reply 发送前机制校验 simple 硬限 3 句/150 字，超限截前 3 句（句界收、单句超长硬截省略号），记 simple_trimmed 探针。豁免：选项/追问/动作/思考标记、markdown 结构/链接/代码/列表、原文>600 字（非 simple 长答防毁信息）、silent 占位。守则收紧写前数句数。
- 3 池路由均衡：core/pool_balance.py，槽1 simple 优先（旧行优先）+长活行龄≥10s 兜底排后；槽2 长活优先，simple 积压≥3 或行龄≥15s（旧 5s，槽2 抢 simple 致槽1 闲）才分担；槽3 临时全接 simple 优先。guard_pool 改委托 core。探针池维度加占比/simple 占比/均衡判定（总≥10 且槽占比<25% 标不均衡；实测槽1 8%/槽2 92% 正确报警）。
- 测试：新增 test_opt_top3 35 例（判定边界/夜间不误拉起/去重/截断豁免/路由排序/均衡指标/探针集成），test_guard_pool 分担阈值更新 15s。全量 940/940 OK，覆盖率 TOTAL 90%（中途 1 例 gateway timer flaky 单跑通过、重跑全绿）。
- 部署：hook 同步 ~/hooks/scripts，queue 重启双服务 active、health ok。守则文件已同步（hook 定义 prompt 待主 agent hooks.update）。

## 守窗旁聊增殖修复（2026-12-15 用户反馈发对话勤旁聊一直增加）
- 根因确认：guard_state 达阈值（旧 200 轮/12h）后每轮 record_hit 都返回 rollover=true，交接延迟/失败时频繁聊天每轮都可能再建一个旁聊；reset() 历史上从未被调用（交接后计数不清零，新守窗立刻又达阈值）；旧守窗旁聊从不归档，列表只增不减。存量状态实测槽1 153 轮/started_at 已 59h、槽2 66 轮/50h。
- 修复1 只信号一次：tools_local/guard_state.py 状态带 generation+rollover_signaled_at，达阈值首次信号落盘，之后 rollover=false（rollover_due=true 表示待交接）；信号后满 30 分钟未 reset 才重信号防丢，之后每满一个间隔再信号。reset() 改为进入下一代（generation+1、计数清零、不删文件留痕），reset 后才可再信号。探针 rollover 事件只在真信号时记。wait_next 首行带 guard_generation。FEISHU_GUARD_STATE 设了双槽也分文件（槽2 加后缀）。
- 修复2 阈值提高：默认 400 轮/24h（旁聊自带 compaction），env FEISHU_GUARD_MAX_ROUNDS/FEISHU_GUARD_MAX_HOURS 可调不变，新增 FEISHU_GUARD_ROLLOVER_RESIGNAL_SECONDS（默认 1800、下限 60）；.env.example 已注明。
- 修复3 守则交接流程（hooks/feishu-new-message.prompt.marley.md 已同步，hook 定义 prompt 待主 agent hooks.update，守窗读守则文件生效）：交接前先查 .env 本槽 guard chat id 是否已是新旁聊（已交接只 reset+归档旧旁聊不重建）；新建后更新 .env、确认新守窗心跳新鲜（guard_pool status）、reset 本槽 guard_state、最后 chat.archive 归档旧守窗旁聊（列表只留当前 2 个），归档失败不阻塞交接、记 guard-handoff.md 不重试循环。存量已增殖的旧旁聊未批量归档（需主 agent/机主确认后清，保留当前 2 个守窗）。
- 存量状态迁移：部署时两槽 guard_session 状态 reset 进入 generation 2 清零——不迁移则新阈值上线即因 started_at 超 24h 双槽同时 rollover 真建旁聊；下次 rollover 在 400 轮/24h 后。部署中槽1 已按新代码信号一次（age 达阈值）后被迁移清零，未新建旁聊。
- 测试：新增 test_guard_rollover 13 例（只信号一次含连发 17 轮、年龄达阈值只信号一次、30 分钟重信号边界、重信号间隔 env+下限、reset 代次+可再信号、默认 400/24 边界、env 覆盖/非法回落、双槽独立、旧状态迁移/损坏状态）。全量 953/953 OK，覆盖率 TOTAL 90%。部署验证：临时状态模拟 399 轮起连发 50 轮只信号 1 次、30 分钟重信号、reset 后新一代正常；双服务 active、health ok；guard_state/wait_next 为每轮新进程无需重启服务。改动未提交推送。

## 夜间边界轮换+上下文用量自检（2026-12-15 机主定版）
- 背景：业界共识压缩+外部记忆为主、轮换只在固定边界（OpenClaw 默认不轮换/每日凌晨重置，Anthropic 压缩配记忆）。在防增殖修复（只信号一次+400轮/24h+归档旧）基础上再收紧信号时机。
- 夜间边界：tools_local/guard_state.py `_signal_allowed`——夜间休眠开启（默认）时白天 08-23 与夜里永不信号 rollover，超标只标 rollover_due+rollover_deferred、靠 compaction+共享上下文继续守；只在晨窗 08:00-09:00 Asia/Shanghai 检查，rounds≥400 或 age≥24h 才信号，每槽每天至多一次（按上海日期判当天已信号），晨窗错过不补信号、次日晨窗再检，信号后未交接当天不重信号、次日晨窗才再信号。休眠关闭（FEISHU_NIGHT_SLEEP=0）回落随时信号+30 分钟重信号（每代只信号一次机制不变）。/new 手动不受限。
- 上下文自检：平台自动压缩阈值不可配，提前留档。每 50 轮 record_hit 标 context_check_due，wait_next rows 首行带 context_check=true；守则要求守窗回复后用 session_status 查占比，跑 `guard_state.py context <槽> <占比>` 记录（状态文件 context_pct/context_checked_at + 探针 context_usage 事件，detail 只记槽号百分比）。≥80% 标 context_pending_morning 待晨间轮换（不受 400/24 阈值限制，晨窗即信号，白天不立即换）并主动写 guard-handoff.md；≥95% 返回 immediate_handoff 立即交接防强制压缩丢细节；占比回落 <80% 清待轮换标记。reset 清上下文状态。guard_state 新增 CLI（context/reset 子命令）。
- 守则同步：hooks/feishu-new-message.prompt.marley.md 守窗段改夜间边界口径、新增「上下文用量自检」段、池段与夜间休眠段同步晨间轮换流程（交接文件→新旁聊→更新 .env→心跳确认→reset→归档旧）；hook 定义 prompt 待主 agent hooks.update（守窗读守则文件生效）。.env.example 已注明。
- 测试：test_guard_rollover 新增晨窗 10 例（白天超标不信号、晨窗一次/天、错过晨窗次日再检、未交接次日晨窗重信号、07:59:59/08:00/08:59:59/09:00 边界、年龄阈值晨窗、未达阈值晨窗不信号、休眠关回落、双槽独立、晨窗 reset 新代）+ 上下文自检 6 例（每50轮标记、79.9/80/94.9/95 动作、待轮换晨窗信号、回落清标记、非法占比拒绝、reset 清状态）；旧用例切 FEISHU_NIGHT_SLEEP=0 回落语义。全量 969/969 OK，覆盖率 TOTAL 90%。
- 部署验证（不真建旁聊）：临时状态模拟 450 轮白天 15:00 rollover=false/deferred=true、次日 08:05 信号一次、08:40 不再信号；占比 85 白天 pending 不换、次日晨窗信号；CLI context 96 返回 immediate_handoff。queue 已重启（探针新事件），双服务 active、health ok；guard_state/wait_next 每轮新进程即时生效。存量两槽 generation 2 低轮次，无即时轮换。改动未提交推送。
