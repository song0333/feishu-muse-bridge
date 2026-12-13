"""机器人建文件后给机主加 full_access 协作者。

机器人（应用身份）建的文档/多维表格/电子表格默认只有机器人可编辑，
机主打开要申请权限。所有建文件路径 create 后必须调用本模块授权。
机主 open_id 只从 .env FEISHU_OWNER_OPEN_ID 读，不打印。
"""
import os

from feishu_bridge.core.feishu_api import FeishuError, api_request

FILE_TYPES = {"docx", "doc", "sheet", "bitable", "file", "folder",
              "slides", "mindnote", "wiki"}


def owner_open_id() -> str:
    return os.environ.get("FEISHU_OWNER_OPEN_ID", "").strip()


def grant_owner_full_access(token: str, file_token: str, file_type: str) -> bool:
    """给机主加 full_access；成功 True，失败/无机主配置 False（不抛）。"""
    owner = owner_open_id()
    if not owner or not file_token or file_type not in FILE_TYPES:
        return False
    try:
        api_request(
            "POST", f"/drive/v1/permissions/{file_token}/members", token,
            "grant owner full_access",
            params={"type": file_type, "need_notification": "false"},
            body={"member_type": "openid", "member_id": owner,
                  "perm": "full_access"},
            timeout=60)
        return True
    except FeishuError:
        return False


def owner_perm(token: str, file_token: str, file_type: str) -> str:
    """查机主在该文件上的 perm（成员列表 items），没有返回空串。"""
    owner = owner_open_id()
    if not owner:
        return ""
    try:
        data = api_request(
            "GET", f"/drive/v1/permissions/{file_token}/members", token,
            "list members", params={"type": file_type}, timeout=60)
    except FeishuError:
        return ""
    for m in data.get("items") or []:
        if m.get("member_id") == owner:
            return m.get("perm") or ""
    return ""
