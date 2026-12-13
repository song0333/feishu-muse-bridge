"""bitable 新命令：守卫/登记/建字段/批量加记录/list-apps。"""
import harness  # noqa
import json, os, unittest
from types import SimpleNamespace as NS
from unittest.mock import patch
from feishu_bridge.tools import bitable

class Fake:
    def __init__(self, data): self.data=data; self.calls=[]
    def __call__(self, method, path, token, action, **kw):
        self.calls.append((method,path,kw)); return self.data

class TestBitableTool(unittest.TestCase):
    def setUp(self):
        if os.path.exists(bitable.REGISTRY_PATH): os.remove(bitable.REGISTRY_PATH)
    def test_guard_blocks_unregistered(self):
        with self.assertRaises(SystemExit):
            bitable.guard_write("nope")
    def test_register_and_list(self):
        bitable.cmd_register(NS(app_token="a1",name="表",url="https://x"),"t")
        bitable.guard_write("a1")
        self.assertEqual(bitable.load_registry()["a1"]["name"],"表")
        self.assertEqual(oct(os.stat(bitable.REGISTRY_PATH).st_mode)[-3:],"600")
    def test_add_field_and_batch_add(self):
        bitable.register_app("a1")
        fake=Fake({"field":{"field_id":"f9"},"records":[{"record_id":"r1"},{"record_id":"r2"}]})
        with patch.object(bitable,"_feishu_api_request",fake):
            bitable.cmd_add_field(NS(app_token="a1",table_id="t1",name="数量",type=2,property=""),"t")
            self.assertEqual(fake.calls[-1][2]["body"],{"field_name":"数量","type":2})
            bitable.cmd_batch_add(NS(app_token="a1",table_id="t1",records='[{"名称":"a"},{"名称":"b"}]'),"t")
            self.assertIn("batch_create",fake.calls[-1][1])
            self.assertEqual(len(fake.calls[-1][2]["body"]["records"]),2)
    def test_batch_add_validation(self):
        bitable.register_app("a1")
        for bad in ["{bad","[]",'[{"x":1}]'*1]:
            pass
        with self.assertRaises(SystemExit):
            bitable.cmd_batch_add(NS(app_token="a1",table_id="t",records="[]"),"t")
        with self.assertRaises(SystemExit):
            bitable.cmd_batch_add(NS(app_token="a1",table_id="t",records=json.dumps([{}]*501)),"t")
    def test_create_app_registers(self):
        fake=Fake({"app":{"app_token":"new1","name":"测试","default_table_id":"tbl","url":"https://x/new"}})
        with patch.object(bitable,"_feishu_api_request",fake):
            bitable.cmd_create_app(NS(name="测试"),"t")
        self.assertIn("new1",bitable.load_registry())
    def test_create_app_sends_card_with_name(self):
        fake=Fake({"app":{"app_token":"new2","name":"发布记录","default_table_id":"tbl","url":"https://x.feishu.cn/base/new2"}})
        sent={}
        def fake_send(chat_id,url,name,desc="",reply_to=""):
            sent.update(chat_id=chat_id,url=url,name=name,desc=desc); return "om_1"
        with patch.object(bitable,"_feishu_api_request",fake), \
             patch.object(bitable,"_send_table_card",fake_send):
            bitable.cmd_create_app(NS(name="发布记录",chat_id="oc_dm",desc="3 条记录"),"t")
        self.assertEqual(sent["name"],"发布记录")
        self.assertEqual(sent["desc"],"3 条记录")
    def test_send_link_uses_registry_name(self):
        bitable.register_app("a9",name="古筝报告",url="https://x.feishu.cn/base/a9")
        sent={}
        def fake_send(chat_id,url,name,desc="",reply_to="",preview=None):
            sent.update(name=name,desc=desc,preview=preview); return "om_2"
        with patch.object(bitable,"_send_table_card",fake_send), \
             patch.object(bitable,"_fetch_preview",return_value={"columns":[],"rows":[],"total":12}):
            bitable.cmd_send_link(NS(app_token="a9",chat_id="oc_dm",title="",desc="12 条",reply_to=""),"t")
        self.assertEqual(sent["name"],"古筝报告")
        self.assertEqual(sent["preview"]["total"],12)
    def test_cell_text_and_preview_card(self):
        from feishu_bridge.core.card_kit import build_bitable_preview_card
        self.assertEqual(bitable._cell_text([{"text":"甲"},{"text":"乙"}]),"甲、乙")
        self.assertEqual(bitable._cell_text(2.0),"2")
        self.assertEqual(bitable._cell_text(True),"✓")
        card=build_bitable_preview_card(
            "发布记录",
            [{"name":n} for n in ("版本","日期","状态","备注","链接")],
            [{"版本":"v1","日期":"12-11","状态":"已发布"}]*7,
            "https://x.feishu.cn/base/a",total=20,desc="版本发布")
        els=card["body"]["elements"]
        table=[e for e in els if e["tag"]=="table"][0]
        self.assertEqual(len(table["columns"]),3)  # 多列截关键列
        self.assertEqual(len(table["rows"]),5)
        text=" ".join(e.get("content","") for e in els if e["tag"]=="markdown")
        self.assertIn("共 20 条记录",text)
        self.assertIn("共 5 列",text)
        btn=[e for e in els if e["tag"]=="button"][0]
        self.assertEqual(btn["text"]["content"],"打开多维表格")
        self.assertEqual(btn["behaviors"][0]["type"],"open_url")
        self.assertNotIn("feishu.cn",text)

    def test_preview_picks_named_table_and_filled_columns(self):
        # 默认脚手架表排第一也要避开，取命名主表
        tables=[{"table_id":"t0","name":"数据表"},
                {"table_id":"t1","name":"发布记录"}]
        self.assertEqual(bitable._pick_preview_table(tables)["table_id"],"t1")
        self.assertEqual(bitable._pick_preview_table(tables,"t0")["table_id"],"t0")
        self.assertEqual(bitable._pick_preview_table(tables[:1])["table_id"],"t0")
        fields=[{"field_name":"文本","type":1,"is_primary":True},
                {"field_name":"单选","type":3},
                {"field_name":"日期","type":5},
                {"field_name":"版本","type":1},
                {"field_name":"发布日期","type":5},
                {"field_name":"类型","type":1},
                {"field_name":"更新要点","type":1},
                {"field_name":"Release链接","type":15}]
        rows=[{"文本":"","单选":"","日期":"","版本":"","发布日期":"",
               "类型":"","更新要点":"","Release链接":""}]*3 + \
             [{"文本":f"v{i}","版本":f"v{i}","发布日期":"2026-12-11",
               "类型":"正式版","更新要点":"要点"*30,
               "Release链接":"打开链接"} for i in range(5)]
        cols,total=bitable._select_preview_columns(fields,rows)
        names=[c["name"] for c in cols]
        self.assertEqual(total,8)
        self.assertNotIn("单选",names)  # 全空默认字段跳过
        self.assertNotIn("日期",names)
        self.assertEqual(names[0],"文本")  # 主键排首
        self.assertIn("发布日期",names)
        self.assertLessEqual(len(names),3)
    def test_preview_card_skips_empty_rows_and_truncates(self):
        from feishu_bridge.core.card_kit import build_bitable_preview_card
        card=build_bitable_preview_card(
            "表",[{"name":"章节"},{"name":"内容"}],
            [{"章节":"","内容":""}]*4+
            [{"章节":"一","内容":"长"*80},{"章节":"二","内容":""}],
            "https://x.feishu.cn/base/a",total=13,total_cols=2)
        table=[e for e in card["body"]["elements"] if e["tag"]=="table"][0]
        self.assertEqual(len(table["rows"]),2)  # 空行不展示
        self.assertTrue(table["rows"][0]["内容"].endswith("…"))
        self.assertEqual(table["rows"][1]["内容"],"—")
    def test_cell_text_date_and_link(self):
        self.assertEqual(bitable._cell_text(1765468800000,5),"2025-12-12")
        self.assertEqual(bitable._cell_text({"link":"https://x","text":""}),"打开链接")
        self.assertEqual(bitable._cell_text({"link":"https://x","text":"v1"}),"v1")

    def test_cleanup_deletes_duplicate_default_table(self):
        # 默认表数据与命名表重复+空行 -> 整表删；命名表空行/空默认字段删
        calls=[]
        def router(method,path,token,action,**kw):
            calls.append((method,path,kw.get("body")))
            if path.endswith("/tables") and method=="GET":
                return {"items":[{"table_id":"t0","name":"数据表"},
                                 {"table_id":"t1","name":"发布记录"}]}
            if "/tables/t0/records" in path and method=="GET":
                return {"items":[{"record_id":"e1","fields":{}},
                        {"record_id":"d1","fields":{"文本":"v1","内容":"x"}}],
                        "has_more":False}
            if "/tables/t1/records" in path and method=="GET":
                return {"items":[{"record_id":"e2","fields":{}},
                        {"record_id":"r1","fields":{"版本":"v1","内容":"x"}}],
                        "has_more":False}
            if path.endswith("/fields") and method=="GET":
                return {"items":[
                    {"field_id":"f1","field_name":"版本","is_primary":True},
                    {"field_id":"f2","field_name":"单选"},
                    {"field_id":"f3","field_name":"内容"}]}
            return {}
        with patch.object(bitable,"api_request",router):
            s=bitable.cleanup_scaffold("a1","t")
        self.assertEqual(s,{"deleted_tables":1,"deleted_rows":1,
                            "deleted_fields":1})
        self.assertIn(("DELETE","/bitable/v1/apps/a1/tables/t0",None),calls)
        self.assertTrue(any("batch_delete" in p and b=={"records":["e2"]}
                            for m,p,b in calls))
        self.assertTrue(any(p.endswith("/fields/f2") for m,p,b in calls))
    def test_cleanup_keeps_default_with_unique_data(self):
        calls=[]
        def router(method,path,token,action,**kw):
            calls.append((method,path))
            if path.endswith("/tables") and method=="GET":
                return {"items":[{"table_id":"t0","name":"数据表"},
                                 {"table_id":"t1","name":"主表"}]}
            if "/records" in path and method=="GET":
                if "/t0/" in path:
                    return {"items":[{"record_id":"u1",
                            "fields":{"文本":"独有"}}],"has_more":False}
                return {"items":[{"record_id":"r1",
                        "fields":{"版本":"v1"}}],"has_more":False}
            if path.endswith("/fields"):
                return {"items":[{"field_id":"f1","field_name":"文本",
                                  "is_primary":True}]}
            return {}
        with patch.object(bitable,"api_request",router):
            s=bitable.cleanup_scaffold("a1","t")
        self.assertEqual(s["deleted_tables"],0)  # 独有数据不误删
        self.assertFalse(any(m=="DELETE" for m,p in calls))

if __name__=="__main__": unittest.main()
