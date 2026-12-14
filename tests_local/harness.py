"""离线测试共享 harness：假 SDK / 假凭证 / 临时目录。

每个测试模块必须先 `import harness` 再 import 生产模块：
- stub dotenv / lark_oapi / pypdf（本机未装，部署 venv 才有）；
- 环境变量指向临时目录与假凭证，绝不碰真实 .env / messages.db；
- lark 假 client 可编程：harness.LARK_STATE 控制响应。
"""
import os
import sys
import tempfile
import types

BRIDGE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if BRIDGE_DIR not in sys.path:
    sys.path.insert(0, BRIDGE_DIR)

TMP = tempfile.mkdtemp(prefix="feishu-bridge-test-")
os.makedirs(os.path.join(TMP, "downloads"), exist_ok=True)
os.makedirs(os.path.join(TMP, "outgoing"), exist_ok=True)
os.makedirs(os.path.join(TMP, "logs"), exist_ok=True)

_ENV = {
    "FEISHU_APP_ID": "cli_fake",
    "FEISHU_APP_SECRET": "fake-secret",
    "QUEUE_DB": os.path.join(TMP, "messages.db"),
    "DOWNLOAD_DIR": os.path.join(TMP, "downloads"),
    "ALLOWED_OPEN_IDS": "ou_owner",
    "FEISHU_OWNER_OPEN_ID": "ou_owner",
    "FEISHU_DM_CHAT_ID": "oc_dm",
    "FEISHU_BOT_OPEN_ID": "ou_bot",
    "QUEUE_API_KEY": "test-api-key",
    "QUEUE_API_HOST": "127.0.0.1",
    "QUEUE_API_PORT": "18765",
    "WSS_STATUS_FILE": os.path.join(TMP, "wss_status.json"),
    "FEISHU_HEARTBEAT_PATH": os.path.join(TMP, "worker_heartbeat.json"),
    "FEISHU_WAIT_LOG": os.path.join(TMP, "logs", "wait_next.log"),
    # 镜像自动刷新写临时目录，绝不覆盖真实 ~/workspace/feishu-mirror
    "FEISHU_MIRROR_DIR": os.path.join(TMP, "feishu-mirror"),
    "FEISHU_BITABLE_REGISTRY": os.path.join(TMP, "bitable_registry.json"),
    # 新形态默认：入站不发处理中卡（旧形态测试自行 patch.dict 开）
    "FEISHU_PROGRESS_CARD": "0",
    # 快路径天气异步/答案缓存离线默认关（防 spawn 子进程与
    # 真实缓存文件串扰；相关用例自行 patch.dict 开）
    "FEISHU_FAST_ASYNC_WEATHER": "0",
    "FEISHU_FAST_CACHE": "0",
    # post 气泡离线默认关（防旧用例中长回复真外呼；相关用例
    # 自行 patch.dict 开，生产默认开）
    "FEISHU_POST_BUBBLE": "0",
    # 夜间休眠离线默认关（防用例随时段漂移；相关用例自行开，
    # 生产默认开 23:00-08:00 Asia/Shanghai）
    "FEISHU_NIGHT_SLEEP": "0",
    "FEISHU_NIGHT_SLEEP_STATE": os.path.join(
        TMP, "night_sleep_state.json"),
}
for _k, _v in _ENV.items():
    os.environ.setdefault(_k, _v)

OWNER = "ou_owner"
DM = "oc_dm"
BOT = "ou_bot"


# ---------------------------------------------------------------------------
# dotenv stub
# ---------------------------------------------------------------------------
_dotenv = types.ModuleType("dotenv")
_dotenv.load_dotenv = lambda *a, **k: False
sys.modules.setdefault("dotenv", _dotenv)


# ---------------------------------------------------------------------------
# pypdf stub（extract_pdf 用；测试可替换 PdfReader 行为）
# ---------------------------------------------------------------------------
class _FakePage:
    def __init__(self, text="page text", fail=False):
        self._text, self._fail = text, fail

    def extract_text(self):
        if self._fail:
            raise RuntimeError("extract boom")
        return self._text


class _FakePdfReader:
    pages = [_FakePage("hello pdf"), _FakePage("", fail=True)]

    def __init__(self, path):
        self.path = path


_pypdf = types.ModuleType("pypdf")
_pypdf.PdfReader = _FakePdfReader
sys.modules.setdefault("pypdf", _pypdf)


# ---------------------------------------------------------------------------
# lark_oapi stub
# ---------------------------------------------------------------------------
LARK_STATE = {
    "message_create": [],   # 队列：dict(code,msg,message_id) 或 Exception
    "image_create": [],
    "calls": [],            # (kind, request) 记录
}


class _Resp:
    def __init__(self, code=0, msg="ok", **data):
        self.code, self.msg = code, msg
        self.log_id = "log-fake"
        self.data = types.SimpleNamespace(**data)

    def success(self):
        return self.code == 0


class _Builder:
    """通用 builder：任意链式调用返回 self，build() 返回记录了字段的对象。"""

    def __init__(self, cls_name=""):
        self._cls = cls_name
        self.fields = {}

    def __getattr__(self, name):
        def _set(*args, **kwargs):
            self.fields[name] = args[0] if args else kwargs
            return self
        return _set

    def build(self):
        obj = types.SimpleNamespace(**self.fields)
        obj._builder_cls = self._cls
        return obj


def _builder_cls(name):
    class _C:
        @staticmethod
        def builder():
            return _Builder(name)
    _C.__name__ = name
    return _C


class _FakeImV1:
    class _Message:
        @staticmethod
        def create(req):
            LARK_STATE["calls"].append(("message.create", req))
            if LARK_STATE["message_create"]:
                item = LARK_STATE["message_create"].pop(0)
                if isinstance(item, Exception):
                    raise item
                return _Resp(**item)
            return _Resp(message_id="om_fake_sent")

        @staticmethod
        def get(req):
            LARK_STATE["calls"].append(("message.get", req))
            item = LARK_STATE.get("message_get")
            if isinstance(item, Exception):
                raise item
            if item is not None:
                return item
            return _Resp(items=[])

    class _Image:
        @staticmethod
        def create(req):
            LARK_STATE["calls"].append(("image.create", req))
            if LARK_STATE["image_create"]:
                item = LARK_STATE["image_create"].pop(0)
                if isinstance(item, Exception):
                    raise item
                return _Resp(**item)
            return _Resp(image_key="img_fake")

    def __init__(self):
        self.message = self._Message()
        self.image = self._Image()


class _FakeClient:
    def __init__(self):
        self.im = types.SimpleNamespace(v1=_FakeImV1())


class _ClientBuilder:
    def app_id(self, _v):
        return self

    def app_secret(self, _v):
        return self

    def build(self):
        return _FakeClient()


class _EventHandlerBuilder:
    def __getattr__(self, name):
        return lambda *a, **k: self

    def build(self):
        return types.SimpleNamespace()


class _WsClient:
    instances = []

    def __init__(self, app_id, app_secret, event_handler=None):
        self.app_id, self.app_secret = app_id, app_secret
        self.event_handler = event_handler
        self._conn_id = "conn-fake"
        self.on_reconnecting = None
        self.on_reconnected = None
        self.started = False
        _WsClient.instances.append(self)

    def start(self):
        self.started = True


def _install_lark_stub():
    lark = types.ModuleType("lark_oapi")
    lark.Client = types.SimpleNamespace(builder=lambda: _ClientBuilder())
    lark.EventDispatcherHandler = types.SimpleNamespace(
        builder=lambda *a, **k: _EventHandlerBuilder())
    ws = types.ModuleType("lark_oapi.ws")
    ws_client_mod = types.ModuleType("lark_oapi.ws.client")
    ws_client_mod._ws_connect_kwargs = lambda connection_headers=None: {}
    ws.Client = _WsClient
    ws.client = ws_client_mod
    lark.ws = ws

    im_v1 = types.ModuleType("lark_oapi.api.im.v1")
    for name in ("CreateMessageRequest", "CreateMessageRequestBody",
                 "GetMessageRequest", "CreateImageRequest",
                 "CreateImageRequestBody"):
        setattr(im_v1, name, _builder_cls(name))

    class P2ImMessageReceiveV1:
        pass

    im_v1.P2ImMessageReceiveV1 = P2ImMessageReceiveV1

    cb = types.ModuleType(
        "lark_oapi.event.callback.model.p2_card_action_trigger")

    class CallBackToast:
        pass

    class P2CardActionTrigger:
        pass

    class P2CardActionTriggerResponse:
        pass

    cb.CallBackToast = CallBackToast
    cb.P2CardActionTrigger = P2CardActionTrigger
    cb.P2CardActionTriggerResponse = P2CardActionTriggerResponse

    sys.modules["lark_oapi"] = lark
    sys.modules["lark_oapi.ws"] = ws
    sys.modules["lark_oapi.ws.client"] = ws_client_mod
    sys.modules["lark_oapi.api"] = types.ModuleType("lark_oapi.api")
    sys.modules["lark_oapi.api.im"] = types.ModuleType("lark_oapi.api.im")
    sys.modules["lark_oapi.api.im.v1"] = im_v1
    for name in ("lark_oapi.event", "lark_oapi.event.callback",
                 "lark_oapi.event.callback.model"):
        sys.modules[name] = types.ModuleType(name)
    sys.modules["lark_oapi.event.callback.model.p2_card_action_trigger"] = cb
    return lark


LARK = _install_lark_stub()


def reset_lark():
    LARK_STATE["message_create"] = []
    LARK_STATE["image_create"] = []
    LARK_STATE["calls"] = []
    LARK_STATE.pop("message_get", None)
    _WsClient.instances = []


def make_event(message_id="om_1", chat_id=DM, open_id=OWNER,
               message_type="text", content='{"text": "hello"}',
               chat_type="p2p", create_time=None, parent_id=None,
               mentions=None, sender_type="user"):
    """构造假 P2ImMessageReceiveV1 事件对象。"""
    import time as _time
    msg = types.SimpleNamespace(
        message_id=message_id, chat_id=chat_id, message_type=message_type,
        content=content, chat_type=chat_type,
        create_time=create_time if create_time is not None
        else int(_time.time() * 1000),
        parent_id=parent_id, mentions=mentions or [])
    sender = types.SimpleNamespace(
        sender_id=types.SimpleNamespace(open_id=open_id),
        sender_type=sender_type)
    return types.SimpleNamespace(
        event=types.SimpleNamespace(message=msg, sender=sender))


def make_card_event(operator=OWNER, action_id="act1",
                    open_message_id="om_card", chat_id=DM,
                    kind="cancel", decision="cancel", value_extra=None,
                    token="cb-token"):
    value = {"kind": kind, "action_id": action_id, "decision": decision}
    if value_extra:
        value.update(value_extra)
    event = types.SimpleNamespace(
        operator=types.SimpleNamespace(open_id=operator),
        action=types.SimpleNamespace(value=value),
        context=types.SimpleNamespace(open_message_id=open_message_id,
                                      open_chat_id=chat_id),
        token=token)
    return types.SimpleNamespace(event=event, event_id=f"ev-{action_id}")


class FakeResponse:
    """假 requests 响应。"""

    def __init__(self, status_code=200, json_data=None, text="",
                 headers=None, chunks=None):
        self.status_code = status_code
        self._json = json_data
        self.text = text
        self.headers = headers or {}
        self._chunks = chunks or []
        self.closed = False

    def json(self):
        if self._json is None:
            raise ValueError("no json")
        return self._json

    def iter_content(self, chunk_size=8192):
        yield from self._chunks

    def close(self):
        self.closed = True
