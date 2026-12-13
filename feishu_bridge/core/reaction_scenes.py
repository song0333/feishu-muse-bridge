"""语义 reaction 场景映射 + 轮换（2026-12-13 扩展）。

背景：白名单有 54 个表情，但守则只举了十来个例子，守窗
实际总点同一个（THUMBSUP），用户反馈单调。改法：按场景
给多表情候选，worker 只报场景名，工具轮换选一个并避开
最近用过的，天然不重样。

emoji_type 全部出自飞书官方「表情文案说明」枚举（大小写
逐字一致），且必须在 feishu_api.SEMANTIC_EMOJI_TYPES 白
名单内（测试守此不变式）。负面/粗鲁表情（ANGRY/SLAP/
POOP/ThumbsDown 等）不进映射：点错比不点伤。

轮换状态存 bridge 目录 reaction_rotation.json（0600）：
{"scenes": {scene: last_emoji}, "recent": [emoji, ...]}。
recent 保留最近 8 个，选表情时优先避开；状态损坏/不可写
时退化为确定性轮换（按场景计数取模），不阻塞点表情。
"""
import json
import os

# 场景 -> 候选表情（顺序即轮换顺序，首个是最稳妥的）
REACTION_SCENES = {
    "happy": ("JOYFUL", "SMILE", "BLUSH", "YEAH", "Delighted",
              "BeamingFace", "INNOCENTSMILE", "WINK"),
    "laugh": ("LAUGH", "LOL", "CHUCKLE", "SMIRK", "WITTY",
              "TEASE", "FACEPALM"),
    "praise": ("THUMBSUP", "APPLAUSE", "CLAP", "PRAISE",
               "YouAreTheBest", "AWESOMEN", "Hundred", "PROUD",
               "HIGHFIVE", "SaluteFace"),
    "love": ("HEART", "FINGERHEART", "LOVE", "ROSE", "HUG",
             "KISS"),
    "surprise": ("WOW", "SHOCKED", "WHAT", "StatusFlashOfInspiration"),
    "thinking": ("THINKING", "SMART", "OneSecond"),
    "celebrate": ("PARTY", "Partying", "Trophy", "FIREWORKS",
                  "CAKE", "GIFT", "Fire", "GoGoGo"),
    "comfort": ("COMFORT", "HUG", "HEART", "Sigh", "CRY"),
    "food": ("EatingFood", "BubbleTea", "Coffee", "CAKE",
             "Drumstick", "CANDIEDHAWS", "Pepper", "Lemon",
             "DROOL", "BEER"),
    "weather": ("GeneralSun", "GeneralMoonRest", "Snowman"),
    "animal": ("HUSKY", "BEAR", "CALF", "HappyDragon"),
    "work": ("OnIt", "LGTM", "DONE", "CheckMark", "Get",
             "STRIVE", "MUSCLE", "SALUTE", "OKR"),
    "thanks": ("THANKS", "ThanksFace", "FINGERHEART", "HEART",
               "WAVE"),
    "encourage": ("MUSCLE", "STRIVE", "FISTBUMP", "GoGoGo",
                  "Fire", "JIAYI"),
    "greeting": ("WAVE", "SMILE", "SHAKE", "YEAH"),
    "tired": ("SLEEP", "YAWN", "DROWSY", "Coffee", "SICK"),
    "luck": ("LUCK", "FORTUNE", "REDPACKET", "MONEY"),
    "sport": ("Soccer", "Basketball", "MUSCLE", "Trophy"),
    "entertainment": ("Music", "Movie", "TV", "VRHeadset"),
    "agree": ("OK", "Yes", "DONE", "CheckMark", "LGTM", "Get"),
    "cute": ("SHY", "BLUSH", "XBLUSH", "EMBARRASSED", "WINK"),
    "oops": ("FACEPALM", "EMBARRASSED", "SWEAT", "Shrug",
             "SILENT"),
}

# 中文场景别名 -> 英文键（worker 报中文也行）
SCENE_ALIASES = {
    "开心": "happy", "高兴": "happy", "笑": "laugh",
    "好笑": "laugh", "赞": "praise", "夸赞": "praise",
    "爱心": "love", "喜欢": "love", "惊讶": "surprise",
    "思考": "thinking", "庆祝": "celebrate",
    "安慰": "comfort", "食物": "food", "吃": "food",
    "天气": "weather", "动物": "animal", "工作": "work",
    "感谢": "thanks", "加油": "encourage", "打招呼": "greeting",
    "累": "tired", "好运": "luck", "运动": "sport",
    "娱乐": "entertainment", "同意": "agree", "可爱": "cute",
    "尴尬": "oops",
}

_RECENT_KEEP = 8


def normalize_scene(name):
    """场景名（英文键或中文别名）-> 英文键；未知抛 ValueError。"""
    key = str(name or "").strip()
    if key in REACTION_SCENES:
        return key
    if key in SCENE_ALIASES:
        return SCENE_ALIASES[key]
    raise ValueError(
        f"unknown reaction scene: {name!r} "
        f"(scenes: {' '.join(sorted(REACTION_SCENES))})")


def _state_path(state_path=None):
    if state_path:
        return state_path
    bridge_dir = os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.abspath(__file__))))
    return os.path.join(bridge_dir, "reaction_rotation.json")


def _load_state(path):
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            return {"scenes": dict(data.get("scenes") or {}),
                    "recent": list(data.get("recent") or []),
                    "counts": dict(data.get("counts") or {})}
    except (OSError, ValueError):
        pass
    return {"scenes": {}, "recent": [], "counts": {}}


def _save_state(path, state):
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False)
        os.chmod(tmp, 0o600)
        os.replace(tmp, path)
    except OSError:
        pass  # 状态写不进只影响轮换，不阻塞点表情


def pick_emoji(scene, state_path=None):
    """为场景轮换选一个表情：避开该场景上次用的与全局最近
    8 个；候选全被避开时退到避开上次一个。选后更新状态。"""
    key = normalize_scene(scene)
    candidates = REACTION_SCENES[key]
    path = _state_path(state_path)
    state = _load_state(path)
    last = state["scenes"].get(key)
    recent = set(state["recent"][-_RECENT_KEEP:])
    count = int(state["counts"].get(key) or 0)
    # 从轮换起点依次找第一个不重复的，保证长期均匀分布
    order = [candidates[(count + i) % len(candidates)]
             for i in range(len(candidates))]
    chosen = next((e for e in order if e != last and e not in recent),
                  None)
    if chosen is None:
        chosen = next((e for e in order if e != last), order[0])
    state["scenes"][key] = chosen
    state["counts"][key] = count + 1
    state["recent"] = (state["recent"] + [chosen])[-_RECENT_KEEP:]
    _save_state(path, state)
    return chosen
