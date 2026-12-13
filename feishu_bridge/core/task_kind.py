"""任务分类（媒体长任务 / 普通长任务）单一口径。

2026-12-13 卡住告警误报修复：此前 wait_next、hook shell、
fast_path 各写一份关键词，「生成四张照片」三处都没命中
media_long，processing 满 180 秒就被当卡住告警。分类收敛
到这里，wait_next / fast_path / queue_api 共用；hook shell
是 bash 只能内联同款正则，改这里时同步 hook。
"""
import re

# 媒体生成：动词 + 产物，容忍中间的数量/形容词
# （生成四张照片 / 做个视频 / 来段语音）。
_MEDIA_PATTERNS = (
    ("image", re.compile(
        r"生图|出图|画(一|个|幅|张|只|条)|"
        r"(生成|做|来|拍|制作|创作).{0,12}(照片|图片|图像|写真|海报|壁纸|头像|插画|图)|"
        r"(照片|图片|写真).{0,6}(生成|发给我|来几张|来一张)")),
    ("video", re.compile(
        r"(生成|做|来|制作|创作).{0,12}(视频|短片|动画)|视频生成")),
    ("tts", re.compile(
        r"语音合成|文字转语音|转语音|读出来|讲故事|配音|TTS|tts|"
        r"(生成|做|来).{0,8}(语音|音频)")),
)

# 非媒体长任务：调研/报告/整理/下载等，生成段天然分钟级，
# 卡住阈值与媒体同档放宽。
_LONG_RE = re.compile(
    r"调研|研究报告|整理|梳理|总结|分析|下载|导出|批量|"
    r"多维表格|建表|写(一篇|一份|个)?(报告|文档|文章)|"
    r"查一下|搜索|核对|对比")


def media_kind(content):
    """生图/视频/TTS 分类，命中返回 kind，否则 None。"""
    text = content or ""
    for kind, pattern in _MEDIA_PATTERNS:
        if pattern.search(text):
            return kind
    return None


def is_long_task(content):
    """媒体或普通长任务（卡住阈值放宽档）。"""
    text = content or ""
    return media_kind(text) is not None or bool(_LONG_RE.search(text))
