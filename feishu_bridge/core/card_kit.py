"""交互第二批卡片构造：表单卡 / chart / 原生 table（≤3 列）/
多图 img_combination / 长文折叠。纯构造不发消息，发送走
tools/card_kit.py（出站白名单守卫同 send_card）。

官方约束（2025-06 文档核对）：
- form 只能在卡片根节点、不可嵌 table/form；交互组件 name
  必填且全局唯一；提交按钮 form_action_type=submit，回调
  action.form_value 一次返回全部字段。
- chart 基于 VChart chart_spec，单卡建议 ≤5，可进折叠面板；
  数值必须是 number 不是字符串。
- table 根节点、单卡 ≤5、page_size 1-10；移动端裁切风险，
  只在 ≤3 列数据密集时用，其余保持列表排版。
- img_combination combination_mode: double/triple/bisect/
  trisect（双/三/六/九图），img_list 每项 img_key。
"""
import uuid


def _card(elements):
    return {"schema": "2.0",
            "config": {"wide_screen_mode": True},
            "body": {"elements": elements}}


def _md(content):
    return {"tag": "markdown", "content": content}


def build_reminder_form_card(title="建提醒", default_title="",
                             action_id=None):
    """建提醒表单卡：提醒内容 + 日期时间 + 备注 + 提交/重置。

    提交回调 value.kind=form_submit、form=reminder，字段经
    action.form_value 返回 {title, remind_at, note}。"""
    action_id = action_id or uuid.uuid4().hex
    form = {
        "tag": "form", "name": "reminder_form",
        "direction": "vertical", "vertical_spacing": "12px",
        "elements": [
            _md("提醒内容"),
            {"tag": "input", "name": "title", "required": True,
             "placeholder": {"tag": "plain_text",
                             "content": "要提醒什么？"},
             "default_value": default_title or "",
             "width": "fill"},
            _md("提醒时间"),
            {"tag": "picker_datetime", "name": "remind_at",
             "required": True,
             "placeholder": {"tag": "plain_text",
                             "content": "选择日期和时间"},
             "width": "fill"},
            _md("备注（可选）"),
            {"tag": "input", "name": "note", "required": False,
             "placeholder": {"tag": "plain_text",
                             "content": "补充说明"},
             "width": "fill"},
            {"tag": "button", "name": "submit_btn",
             "form_action_type": "submit", "type": "primary",
             "text": {"tag": "plain_text", "content": "提交"},
             "behaviors": [{"type": "callback", "value": {
                 "kind": "form_submit", "form": "reminder",
                 "action_id": action_id}}]},
            {"tag": "button", "name": "reset_btn",
             "form_action_type": "reset", "type": "default",
             "text": {"tag": "plain_text", "content": "清空"}},
        ],
    }
    return _card([_md(f"**{title}**"), form])


def build_chart_element(title, points, chart_type="line",
                        series_name="值"):
    """points: [(label, number)] 或 [{label,value,series?}]。
    数值强制 float/int，非法点跳过；无有效点抛 ValueError。"""
    values = []
    for p in points or []:
        if isinstance(p, dict):
            label = str(p.get("label", p.get("x", "")))
            raw = p.get("value", p.get("y"))
            series = str(p.get("series", series_name))
        else:
            label, raw = str(p[0]), p[1]
            series = series_name
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if value.is_integer():
            value = int(value)
        values.append({"x": label, "y": value, "series": series})
    if not values:
        raise ValueError("chart 无有效数据点")
    if chart_type not in ("line", "bar", "area", "pie"):
        raise ValueError(f"不支持的 chart 类型 {chart_type}")
    if chart_type == "pie":
        spec = {"type": "pie",
                "title": {"text": title},
                "data": {"values": [
                    {"type": v["x"], "value": v["y"]}
                    for v in values]},
                "valueField": "value", "categoryField": "type",
                "outerRadius": 0.9,
                "label": {"visible": True},
                "legends": {"visible": True}}
    else:
        spec = {"type": chart_type,
                "title": {"text": title},
                "data": {"values": values},
                "xField": "x", "yField": "y",
                "seriesField": "series",
                "legends": {"visible": len(
                    {v["series"] for v in values}) > 1,
                    "orient": "bottom"}}
    return {"tag": "chart", "aspect_ratio": "4:3",
            "color_theme": "brand", "preview": True,
            "chart_spec": spec}


def build_chart_card(title, charts, intro=""):
    """charts: build_chart_element 列表，≤5，多个进折叠面板
    只露第一个（形态统一：主图直出、其余折叠）。"""
    charts = list(charts or [])[:5]
    if not charts:
        raise ValueError("chart 卡至少一张图")
    elements = []
    if intro:
        elements.append(_md(intro))
    elements.append(charts[0])
    if len(charts) > 1:
        elements.append({
            "tag": "collapsible_panel", "expanded": False,
            "header": {"title": {"tag": "plain_text",
                                 "content": f"更多图表（{len(charts) - 1}）"}},
            "elements": charts[1:]})
    return _card(elements)


def build_table_card(title, columns, rows):
    """原生 table：仅 ≤3 列。columns=[{name,display_name}]，
    rows=[{name: value}]。超列抛错，调用方回落列表排版。"""
    if not columns or len(columns) > 3:
        raise ValueError("原生 table 仅 ≤3 列，其余用列表排版")
    cols = [{"name": str(c["name"]),
             "display_name": str(c.get("display_name", c["name"])),
             "data_type": c.get("data_type", "text")}
            for c in columns]
    names = [c["name"] for c in cols]
    clean_rows = [{n: str(r.get(n, "")) for n in names}
                  for r in (rows or [])][:50]
    elements = []
    if title:
        elements.append(_md(f"**{title}**"))
    elements.append({
        "tag": "table", "page_size": min(10, max(1, len(clean_rows))),
        "columns": cols, "rows": clean_rows})
    return _card(elements)


def build_bitable_preview_card(title, columns, rows, url,
                               total=None, desc="", total_cols=None):
    """多维表格原生预览卡：表名标题 + 原生 table 前几行 +
    「打开多维表格」按钮跳转，不再裸链接卡。

    columns=[{name,display_name}] 或 [字段名]，调用方应已按
    非空率选好关键列（≤3 列，移动端不裁切）；rows 展示前
    5 行非空行；total 为记录总数，超出展示时注明。
    """
    cols = []
    for c in columns or []:
        if isinstance(c, dict):
            cols.append({"name": str(c["name"]),
                         "display_name": str(
                             c.get("display_name", c["name"])),
                         "data_type": c.get("data_type", "text")})
        else:
            cols.append({"name": str(c), "display_name": str(c),
                         "data_type": "text"})
    all_cols = total_cols or len(cols)
    cols = cols[:3]
    names = [c["name"] for c in cols]
    all_rows = list(rows or [])

    def _cell(v):
        s = " ".join(str(v or "").split())
        if not s:
            return "—"
        return s if len(s) <= 48 else s[:47] + "…"

    shown = [{n: _cell(r.get(n, "")) for n in names}
             for r in all_rows
             if any(str(r.get(n, "")).strip() for n in names)][:5]
    elements = [_md(f"**{title or '飞书多维表格'}**")]
    if desc:
        elements.append(_md(desc))
    if cols and shown:
        elements.append({
            "tag": "table",
            "page_size": min(10, max(1, len(shown))),
            "columns": cols, "rows": shown})
    elif cols:
        elements.append(_md("暂无记录，打开多维表格添加。"))
    notes = []
    if total is not None:
        notes.append(f"共 {total} 条记录")
        if total > len(shown):
            notes.append(f"仅展示前 {len(shown)} 条")
    elif len(all_rows) > len(shown):
        notes.append(f"仅展示前 {len(shown)} 条")
    if all_cols > len(cols):
        notes.append(f"共 {all_cols} 列，展示关键 {len(cols)} 列")
    if notes:
        elements.append(_md(" · ".join(notes) +
                            "，打开多维表格查看全部。"))
    elements.append({
        "tag": "button", "name": "open_bitable", "type": "primary",
        "text": {"tag": "plain_text", "content": "打开多维表格"},
        "behaviors": [{"type": "open_url", "default_url": url,
                       "pc_url": url, "ios_url": url,
                       "android_url": url}]})
    return _card(elements)


_COMBINATION_MODES = {2: "double", 3: "triple", 4: "bisect",
                      5: "bisect", 6: "bisect", 7: "trisect",
                      8: "trisect", 9: "trisect"}


def build_images_card(image_keys, caption=""):
    """多图卡：1 图 img，2-9 图 img_combination，超 9 截断。"""
    keys = [k for k in (image_keys or []) if k][:9]
    if not keys:
        raise ValueError("多图卡至少一张图")
    elements = []
    if caption:
        elements.append(_md(caption))
    if len(keys) == 1:
        elements.append({"tag": "img", "img_key": keys[0],
                         "alt": {"tag": "plain_text",
                                 "content": caption or "图片"}})
    else:
        elements.append({
            "tag": "img_combination",
            "combination_mode": _COMBINATION_MODES[len(keys)],
            "img_list": [{"img_key": k} for k in keys]})
    return _card(elements)


def fold_long_text(text, visible_chars=1200):
    """长文折叠形态：返回 (可见段, 折叠段)；短文折叠段为空。
    可见段在段落边界切，首句结论必在可见段。"""
    text = (text or "").strip()
    if len(text) <= visible_chars:
        return text, ""
    cut = text.rfind("\n\n", 0, visible_chars)
    if cut < visible_chars // 3:
        cut = visible_chars
    return text[:cut].rstrip(), text[cut:].strip()


def build_long_answer_elements(text, visible_chars=1200):
    """长文统一形态：可见段 markdown + 折叠面板全文余段。"""
    visible, folded = fold_long_text(text, visible_chars)
    elements = [_md(visible or "(空内容)")]
    if folded:
        elements.append({
            "tag": "collapsible_panel", "expanded": False,
            "header": {"title": {"tag": "plain_text",
                                 "content": "展开全文"}},
            "elements": [_md(folded)]})
    return elements


def build_choice_card(question, options, selected=None,
                      action_id=None, title=""):
    """选择卡：未选全 default；点选后 PATCH 同卡，被选
    primary 蓝色高亮、其余 default 置灰禁用，卡片保留。
    按钮共享 action_id，网关去重天然单选。value 带 options
    供终态重建。"""
    action_id = action_id or uuid.uuid4().hex
    opts = [str(o).strip() for o in options if str(o).strip()][:6]
    if len(opts) < 2:
        raise ValueError("选择卡需要 2-6 个选项")
    elements = []
    if (title or "").strip():
        elements.append(_md(f"**{title.strip()}**"))
    if (question or "").strip():
        elements.append(_md(question.strip()))
    for opt in opts:
        btn = {"tag": "button",
               "text": {"tag": "plain_text", "content": opt[:60]},
               "type": "primary" if selected == opt else "default",
               "behaviors": [{"type": "callback", "value": {
                   "kind": "choice", "action_id": action_id,
                   "decision": opt[:200],
                   "question": (question or "")[:500],
                   "options": [o[:200] for o in opts]}}]}
        # 选中项保持 primary 蓝色高亮且不 disabled（飞书 disabled
        # 会把 primary 盖成灰色）；其余置灰禁用。选中项可再点，
        # 网关 action_id 去重+执行器幂等防重复处理。
        if selected is not None and selected != opt:
            btn["disabled"] = True
        if selected == opt:
            btn["text"]["content"] = "✓ " + opt[:58]
        elements.append(btn)
    return _card(elements)


def build_approval_notice_card(subject, impact="", state="wait",
                               wait_secs=None):
    """审批等待通知卡：只通知不批准（系统审批卡只能在 Muse App 点）。"""
    subject = str(subject or "待批准操作")[:200]
    if state == "resolved":
        head = "**审批已有结果**"
        lines = [head, f"事项：{subject}"]
        if impact:
            lines.append(f"结果：{str(impact)[:300]}")
        if wait_secs is not None:
            lines.append(f"等待约 {max(0, int(wait_secs))} 秒。")
    else:
        lines = ["**有操作在等你批准**", f"事项：{subject}"]
        if impact:
            lines.append(f"预计影响：{str(impact)[:300]}")
        lines.append("请去 Muse App 点审批卡；飞书这边点不了，"
                     "批准/拒绝后结果会推回这里。")
    card = _card([_md("\n\n".join(lines))])
    card["config"]["summary"] = {"content": "审批等待通知"}
    return card
