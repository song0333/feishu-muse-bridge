# 飞书权限清单：lark-cli 机器人身份办公域开通


现状（2026-12-13 check_scopes 实测）：已开通 28 项 tenant 权限（单聊消息 8、表情 2、多维表格旧名与 base:app 5+4、电子表格 5、卡片 5、联系人基本信息 1，含接口返回的清单外项）。

## 新增权限（逐域最小细粒度，应用身份）

### base 多维表格快捷命令（现有 bitable:app 旧名顶不了新快捷命令）
| scope | 用途 | 风险 |
|---|---|---|
| base:table:read | 列/读数据表 | 低 |
| base:table:create | 建数据表 | 中 |
| base:table:update | 改数据表名等 | 中 |
| base:record:retrieve | 读记录 | 低 |
| base:record:create | 新增记录 | 中 |
| base:record:update | 改记录 | 中 |
| base:field:read | 读字段 | 低 |
| base:field:create | 加字段 | 中 |
| base:field:update | 改字段 | 中 |
| base:view:read | 读视图 | 低 |
| base:view:write_only | 建/改视图 | 中 |

### 云文档 docs
| scope | 用途 | 风险 |
|---|---|---|
| docx:document:readonly | 读云文档 | 低 |
| docx:document:create | 建云文档 | 中 |
| docx:document:write_only | 写/改云文档内容 | 中 |
| docx:document.block:convert | Markdown 转文档块（写文档必需） | 低 |
| docs:document.media:upload | 文档内上传图片/附件 | 中 |
| docs:document.media:download | 下载文档内媒体 | 低 |
| docs:document.comment:read | 读文档评论 | 低 |
| docs:document.comment:create | 发文档评论 | 中 |

### 云盘 drive
| scope | 用途 | 风险 |
|---|---|---|
| drive:drive.metadata:readonly | 读文件元数据 | 低 |
| drive:drive.search:readonly | 搜索云盘 | 低 |
| drive:file:download | 下载文件 | 中 |
| drive:file:upload | 上传文件 | 中 |
| drive:drive | 建文件夹/移动/复制等写操作 | 高（写面宽，仅应用自己文件范围内） |

### 任务 task
| scope | 用途 | 风险 |
|---|---|---|
| task:task:read | 读任务 | 低 |
| task:task:write | 建/改/完成任务 | 中 |
| task:tasklist:read | 读任务清单 | 低 |
| task:tasklist:write | 建/改任务清单 | 中 |
| task:comment:read | 读任务评论 | 低 |
| task:comment:write | 发任务评论 | 中 |
| task:attachment:read | 读任务附件 | 低 |
| task:attachment:write | 上传任务附件 | 中 |

| scope | 用途 | 风险 |
|---|---|---|


### 知识库 wiki
| scope | 用途 | 风险 |
|---|---|---|
| wiki:space:read | 列知识库空间 | 低 |
| wiki:space:retrieve | 读空间详情 | 低 |
| wiki:node:read | 列/读节点 | 低 |
| wiki:node:retrieve | 读节点详情 | 低 |
| wiki:node:create | 建节点（在空间里建页面） | 中 |
| wiki:node:move | 移动节点 | 中 |
| wiki:node:copy | 复制节点 | 中 |

注意：知识库还要在具体空间里把应用加为成员，权限开通只是第一步。

### 电子表格 sheets（已有读写创建，只补一项）
| scope | 用途 | 风险 |
|---|---|---|
| sheets:spreadsheet.meta:read | 读电子表格元数据 | 低 |

### 可选（删除/导出/分享，默认不开，需要时再加）

## 批量导入 JSON（现有已开通 + 新增，防覆盖丢失）

在开放平台「权限管理 > 批量导入/导出权限」粘贴下面整段。已包含现有全部 28 项 + 新增 46 项，用户身份为空。

```json
{
  "scopes": {
    "tenant": [
      "im:message.p2p_msg:readonly",
      "im:message:send_as_bot",
      "im:message:readonly",
      "im:message:update",
      "im:message:recall",
      "im:resource",
      "im:message.reactions:read",
      "im:message.reactions:write_only",
      "im:app_feed_card:write",
      "im:datasync.feed_card.time_sensitive:write",
      "cardkit:card:read",
      "cardkit:card:write",
      "cardkit:template:read",
      "contact:user.base:readonly",
      "bitable:app",
      "bitable:app:readonly",
      "base:app:read",
      "base:app:create",
      "base:app:update",
      "base:app:copy",
      "base:history:read",
      "base:site:read",
      "base:site:update",
      "sheets:spreadsheet",
      "sheets:spreadsheet:readonly",
      "sheets:spreadsheet:read",
      "sheets:spreadsheet:create",
      "sheets:spreadsheet:write_only",
      "base:table:read",
      "base:table:create",
      "base:table:update",
      "base:record:retrieve",
      "base:record:create",
      "base:record:update",
      "base:field:read",
      "base:field:create",
      "base:field:update",
      "base:view:read",
      "base:view:write_only",
      "docx:document:readonly",
      "docx:document:create",
      "docx:document:write_only",
      "docx:document.block:convert",
      "docs:document.media:upload",
      "docs:document.media:download",
      "docs:document.comment:read",
      "docs:document.comment:create",
      "drive:drive.metadata:readonly",
      "drive:drive.search:readonly",
      "drive:file:download",
      "drive:file:upload",
      "drive:drive",
      "task:task:read",
      "task:task:write",
      "task:tasklist:read",
      "task:tasklist:write",
      "task:comment:read",
      "task:comment:write",
      "task:attachment:read",
      "task:attachment:write",
      "wiki:space:read",
      "wiki:space:retrieve",
      "wiki:node:read",
      "wiki:node:retrieve",
      "wiki:node:create",
      "wiki:node:move",
      "wiki:node:copy",
      "sheets:spreadsheet.meta:read"
    ],
    "user": []
  }
}
```

## 开通步骤

1. 打开权限管理：https://open.feishu.cn/app/cli_ab975afaa6b8dcc3/auth
2. 点「批量导入/导出权限」，粘贴上面 JSON，下一步确认新增权限，申请开通。确认页应只显示新增项；若显示要移除现有权限，取消并告诉 Marley，不要继续。
3. 到版本管理与发布：https://open.feishu.cn/app/cli_ab975afaa6b8dcc3/version 创建新版本并发布（权限不发版不生效）。
4. 发布后告诉 Marley，跑 check_scopes 核对 + lark-cli 逐域实测（base 列表示例、建测试文档/任务等）。

## 明确不开

- 群聊：im:message.group_msg、im:chat 系列（单聊形态不变，需要拉群再议）
- 用户身份/OAuth：user 数组保持空，lark-cli 继续 strict bot
- 加急：im:message.urgent 及短信/电话
- 通讯录敏感：手机号/邮箱/工号/组织架构（contact:user.phone:readonly 等）
- 宽权限 im:message（现有细粒度足够）
- 删除类与协作者管理（可选段，默认不开）
