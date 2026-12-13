#!/usr/bin/env python3
"""链接卡片生成器（交互第一批，2026-12-13）。

用法：
    .venv/bin/python -m feishu_bridge.tools.link_card <chat_id> <url> [url...]
    [--reply-to <message_id>] [--title 标题] [--desc 说明]

单链接：大封面卡（img + 标题/摘要/来源，整卡
interactive_container open_url 跳转）；多链接：列表卡，
每条一个可点容器。桥侧抓 og 元数据（title/description/
image/site_name），封面下载后上传 im:resource 拿 image_key。
抓不到/上传失败降级为无封面卡，不阻塞发送。

飞书自家链接（*.feishu.cn/base|docx|wiki|sheets）不抓 og
（登录墙抓不到，只会回落成域名重复两遍）：用调用方
--title/--desc 构造卡，无标题时用友好文案（如
「飞书多维表格」），绝不重复域名。

GitHub 链接专用解析（2026-12-13，用户截图反馈只显示
github.com 裸域名）：仓库用 owner/repo 做标题、GitHub
API 取描述/Star/语言、opengraph 图做封面；PR/issue
取标题与状态。API 失败也回落 owner/repo + 封面图，
绝不裸域名。通用 og 失败回落用路径关键段做标题。

SSRF 防护：仅 http/https；解析后 IP 禁私网/回环/链路本地/
保留地址（含云元数据 169.254.169.254）；重定向手动跟随
最多 3 次且每跳重验；超时 8 秒；HTML 上限 2MB、图片
image/* 且 ≤10MB。
"""
import argparse
import html
import ipaddress
import json
import os
import re
import socket
import sys
from urllib.parse import unquote, urljoin, urlparse

import requests

from feishu_bridge.core.feishu_api import (api_request,
                                           get_tenant_access_token,
                                           reply_message)
from feishu_bridge.core.guard import ensure_outbound_target

MAX_REDIRECTS = 3
TIMEOUT_SECS = 8
HTML_MAX_BYTES = 2 * 1024 * 1024
IMAGE_MAX_BYTES = 10 * 1024 * 1024
_UA = {"User-Agent": "Mozilla/5.0 (compatible; MarleyLinkCard/1.0)"}


def _host_is_public(host):
    try:
        infos = socket.getaddrinfo(host, None)
    except (socket.gaierror, UnicodeError):
        return False
    if not infos:
        return False
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        # 本机出口代理 fake-IP DNS：公网域名统一解析到
        # 198.18.0.0/15（基准测试段），Python 判 is_private，
        # 不放行则所有 og/GitHub API 都被误杀（2026-12-13
        # 实测 github.com/example.com 均解析到该段）。
        # 该段在本机只作代理映射，不指向内网服务，放行；
        # 其余私网/回环/链路本地仍全拦。
        if ip in ipaddress.ip_network("198.18.0.0/15"):
            continue
        if (ip.is_private or ip.is_loopback or ip.is_link_local
                or ip.is_reserved or ip.is_multicast
                or ip.is_unspecified):
            return False
    return True


def validate_url(url):
    p = urlparse(url or "")
    if p.scheme not in ("http", "https") or not p.hostname:
        raise ValueError(f"只支持 http/https 链接：{url!r}")
    if p.username or p.password:
        raise ValueError("链接不许带账号密码")
    if not _host_is_public(p.hostname):
        raise ValueError(f"链接指向内网/保留地址，拒绝抓取：{p.hostname}")
    return url


def _fetch(url, max_bytes, accept_types=None):
    """手动重定向抓取，返回 (final_url, content_type, bytes)。"""
    current = validate_url(url)
    for _ in range(MAX_REDIRECTS + 1):
        resp = requests.get(current, headers=_UA, timeout=TIMEOUT_SECS,
                            stream=True, allow_redirects=False)
        try:
            if resp.status_code in (301, 302, 303, 307, 308):
                loc = resp.headers.get("Location", "")
                if not loc:
                    raise ValueError("重定向无 Location")
                current = validate_url(urljoin(current, loc))
                continue
            resp.raise_for_status()
            ctype = (resp.headers.get("Content-Type") or "").lower()
            if accept_types and not any(
                    ctype.startswith(t) for t in accept_types):
                raise ValueError(f"内容类型不符：{ctype}")
            chunks, total = [], 0
            for chunk in resp.iter_content(65536):
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError("内容超大小上限")
                chunks.append(chunk)
            return current, ctype, b"".join(chunks)
        finally:
            resp.close()
    raise ValueError("重定向次数超限")


_META_RE = re.compile(
    r"<meta[^>]+(?:property|name)\s*=\s*[\"']([^\"']+)[\"'][^>]*"
    r"content\s*=\s*[\"']([^\"']*)[\"']", re.I)
_META_RE2 = re.compile(
    r"<meta[^>]+content\s*=\s*[\"']([^\"']*)[\"'][^>]*"
    r"(?:property|name)\s*=\s*[\"']([^\"']+)[\"']", re.I)
_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)


def parse_og(html_text, base_url):
    meta = {}
    for m in _META_RE.finditer(html_text):
        meta.setdefault(m.group(1).lower(), html.unescape(m.group(2)))
    for m in _META_RE2.finditer(html_text):
        meta.setdefault(m.group(2).lower(), html.unescape(m.group(1)))
    title = meta.get("og:title") or meta.get("twitter:title") or ""
    if not title:
        m = _TITLE_RE.search(html_text)
        title = html.unescape(re.sub(r"\s+", " ", m.group(1)).strip()) \
            if m else ""
    desc = (meta.get("og:description")
            or meta.get("twitter:description")
            or meta.get("description") or "")
    image = meta.get("og:image") or meta.get("twitter:image") or ""
    site = meta.get("og:site_name") or urlparse(base_url).hostname or ""
    return {"url": base_url, "title": title.strip()[:120],
            "description": desc.strip()[:300],
            "image": urljoin(base_url, image) if image else "",
            "site": site.strip()[:60]}


_FEISHU_KINDS = {
    "base": ("飞书多维表格", "点击打开查看表格"),
    "docx": ("飞书文档", "点击打开查看文档"),
    "wiki": ("飞书知识库", "点击打开查看"),
    "sheets": ("飞书电子表格", "点击打开查看表格"),
}


def feishu_link_kind(url):
    """飞书自家链接返回类型名（base/docx/wiki/sheets），否则 ''。"""
    p = urlparse(url or "")
    host = (p.hostname or "").lower()
    if host != "feishu.cn" and not host.endswith(".feishu.cn"):
        return ""
    parts = [s for s in p.path.split("/") if s]
    if parts and parts[0] in _FEISHU_KINDS:
        return parts[0]
    return ""


_SITE_NAMES = {"github.com": "GitHub", "www.github.com": "GitHub"}


def _fallback_title_desc(url):
    """og 失败回落：路径关键段做标题，绝不裸域名当标题。"""
    p = urlparse(url)
    host = (p.hostname or "").lower()
    parts = [unquote(s) for s in p.path.split("/") if s]
    parts = [re.sub(r"\.(html?|php|aspx?)$", "", s, flags=re.I)
             for s in parts]
    parts = [s for s in parts
             if s.lower() not in ("index", "home", "default")]
    if parts:
        seg = parts[-1]
        if seg.isdigit() and len(parts) >= 2:
            seg = f"{parts[-2]} #{seg}"
        title = re.sub(r"[-_+]+", " ", seg).strip()[:120]
        if len(title) >= 2:
            return title, "点击打开链接查看", host
    title = _SITE_NAMES.get(host) or (
        host.removeprefix("www.").split(".")[0].capitalize()
        if host else url)
    return title, "点击打开链接查看", host


def github_link_parts(url):
    """github.com 链接返回路径段列表，否则 None。"""
    p = urlparse(url or "")
    if (p.hostname or "").lower() not in ("github.com",
                                          "www.github.com"):
        return None
    return [unquote(s) for s in p.path.split("/") if s]


def _fetch_json(url):
    _final, _ctype, body = _fetch(
        url, HTML_MAX_BYTES,
        accept_types=("application/json", "text/plain"))
    return json.loads(body.decode("utf-8", errors="ignore"))


def _fmt_stars(n):
    try:
        n = int(n)
    except (TypeError, ValueError):
        return ""
    if n >= 1000:
        return f"{n / 1000:.1f}k".replace(".0k", "k")
    return str(n)


def fetch_github_meta(url, parts):
    """GitHub 专用：API 取描述/标题，opengraph 图做封面。

    API 失败也回落 owner/repo 标题 + 封面，绝不裸域名。
    """
    if not parts:
        return {"url": url, "title": "GitHub",
                "description": "点击打开 GitHub 查看",
                "image": "", "site": "GitHub"}
    if len(parts) == 1:
        return {"url": url, "title": parts[0],
                "description": "GitHub 用户/组织 · 点击打开查看",
                "image": "", "site": "GitHub"}
    owner, repo = parts[0], parts[1].removesuffix(".git")
    slug = f"{owner}/{repo}"
    image = f"https://opengraph.githubassets.com/1/{slug}"
    # PR / issue：标题带编号，摘要状态+仓库
    if (len(parts) >= 4 and parts[2] in ("pull", "issues")
            and parts[3].isdigit()):
        kind = "PR" if parts[2] == "pull" else "Issue"
        title = f"{slug} {kind} #{parts[3]}"
        desc = f"GitHub {kind} · 点击打开查看"
        try:
            data = _fetch_json(
                f"https://api.github.com/repos/{slug}/"
                f"issues/{parts[3]}")
            if data.get("title"):
                title = f"#{parts[3]} {data['title']}"[:120]
            state = data.get("state") or ""
            author = (data.get("user") or {}).get("login") or ""
            bits = [slug, state, author]
            desc = " · ".join(b for b in bits if b)
        except Exception:  # noqa: BLE001（回落不阻塞）
            pass
        return {"url": url, "title": title, "description": desc,
                "image": image, "site": "GitHub"}
    desc = "GitHub 仓库 · 点击打开查看"
    try:
        data = _fetch_json(f"https://api.github.com/repos/{slug}")
        bits = []
        stars = _fmt_stars(data.get("stargazers_count"))
        if stars:
            bits.append(f"Star {stars}")
        if data.get("language"):
            bits.append(str(data["language"]))
        if data.get("description"):
            bits.append(str(data["description"]).strip())
        if bits:
            desc = " · ".join(bits)[:300]
    except Exception:  # noqa: BLE001（回落不阻塞）
        pass
    if len(parts) > 2:
        desc = f"{' / '.join(parts[2:])} · {desc}"[:300]
    return {"url": url, "title": slug, "description": desc,
            "image": image, "site": "GitHub"}


def fetch_link_meta(url, title="", desc=""):
    """抓 og 元数据；失败降级为只有 url/域名，不抛错阻塞。

    title/desc 为调用方传入的覆盖值：飞书自家链接直接用
    它们构造（不抓 og）；普通链接两者都给时也不抓，
    只给一个时抓 og 后覆盖对应项。
    """
    title = (title or "").strip()[:120]
    desc = (desc or "").strip()[:300]
    kind = feishu_link_kind(url)
    if kind:
        friendly, default_desc = _FEISHU_KINDS[kind]
        return {"url": url, "title": title or friendly,
                "description": desc or default_desc,
                "image": "", "site": "飞书"}
    if title and desc:
        host = urlparse(url).hostname or ""
        return {"url": url, "title": title, "description": desc,
                "image": "", "site": host}
    gh_parts = github_link_parts(url)
    if gh_parts is not None:
        meta = fetch_github_meta(url, gh_parts)
        if title:
            meta["title"] = title
        if desc:
            meta["description"] = desc
        return meta
    try:
        final, _ctype, body = _fetch(
            url, HTML_MAX_BYTES,
            accept_types=("text/html", "application/xhtml"))
        text = body.decode("utf-8", errors="ignore")
        meta = parse_og(text, final)
        host = (urlparse(final).hostname or "").lower()
        if not meta["title"] or meta["title"].lower() == host:
            fb_title, fb_desc, _ = _fallback_title_desc(final)
            meta["title"] = fb_title
            if not meta["description"]:
                meta["description"] = fb_desc
            meta["site"] = host
        if title:
            meta["title"] = title
        if desc:
            meta["description"] = desc
        return meta
    except Exception:  # noqa: BLE001（降级不阻塞）
        fb_title, fb_desc, host = _fallback_title_desc(url)
        return {"url": url, "title": title or fb_title,
                "description": desc or fb_desc, "image": "",
                "site": host}


def upload_cover(image_url, token):
    """下载封面并上传拿 image_key；失败返回 ''。"""
    if not image_url:
        return ""
    try:
        _final, _ctype, body = _fetch(
            image_url, IMAGE_MAX_BYTES, accept_types=("image/",))
        data = api_request(
            "POST", "/im/v1/images", token, "upload link cover",
            files={"image_type": (None, "message"),
                   "image": ("cover", body)})
        return data.get("image_key") or ""
    except Exception:  # noqa: BLE001（无封面降级）
        return ""


def _open_url_behavior(url):
    return [{"type": "open_url", "default_url": url,
             "pc_url": url, "ios_url": url, "android_url": url}]


def build_link_card(metas):
    """metas: [{url,title,description,image_key,site}]。"""
    elements = []
    single = len(metas) == 1
    for meta in metas:
        inner = []
        if meta.get("image_key"):
            inner.append({"tag": "img",
                          "img_key": meta["image_key"],
                          "alt": {"tag": "plain_text",
                                  "content": meta["title"][:60]}})
        # 分层排版：标题粗体 / 摘要正文 / 来源灰色小字，
        # 三者去重（绝不重复域名两遍）。
        seen = set()
        layers = []
        for raw in (meta.get("title"), meta.get("description"),
                    meta.get("site")):
            text = re.sub(r"\s+", " ", (raw or "")).strip()
            if not text or text.lower() in seen:
                continue
            seen.add(text.lower())
            layers.append(text)
        if not layers:
            layers = [_fallback_title_desc(meta["url"])[0]]
        inner.append({"tag": "markdown",
                      "content": f"**{layers[0]}**"})
        if len(layers) > 1:
            inner.append({"tag": "markdown",
                          "content": layers[1]})
        if len(layers) > 2:
            inner.append({
                "tag": "markdown",
                "content": f"<font color='grey'>{layers[2]}</font>"})
        elements.append({
            "tag": "interactive_container",
            "behaviors": _open_url_behavior(meta["url"]),
            "elements": inner,
        })
        if not single:
            elements.append({"tag": "hr"})
    if elements and elements[-1].get("tag") == "hr":
        elements.pop()
    return {"schema": "2.0",
            "config": {"wide_screen_mode": True},
            "body": {"elements": elements}}


def send_link_card(chat_id, urls, reply_to="", title="", desc=""):
    if (title or desc) and len(urls) != 1:
        raise ValueError("--title/--desc 只适用于单链接")
    rtype, rid = ensure_outbound_target(chat_id)
    token = get_tenant_access_token()
    metas = []
    for url in urls[:6]:
        meta = fetch_link_meta(url, title=title, desc=desc)
        meta["image_key"] = upload_cover(meta.get("image"), token)
        metas.append(meta)
    card = build_link_card(metas)
    content = json.dumps(card, ensure_ascii=False)
    if reply_to:
        try:
            return reply_message(token, reply_to, "interactive",
                                 content)
        except Exception:  # noqa: BLE001（回落普通发送）
            pass
    data = api_request(
        "POST", f"/im/v1/messages?receive_id_type={rtype}", token,
        "send link card",
        body={"receive_id": rid, "msg_type": "interactive",
              "content": content})
    return data["message_id"]


def main(argv=None):
    parser = argparse.ArgumentParser(description="发链接卡片")
    parser.add_argument("chat_id")
    parser.add_argument("urls", nargs="+")
    parser.add_argument("--reply-to", default="")
    parser.add_argument("--title", default="",
                        help="单链接标题覆盖（飞书表格传表名）")
    parser.add_argument("--desc", default="",
                        help="单链接说明覆盖（记录数/字段摘要）")
    args = parser.parse_args(argv)
    try:
        mid = send_link_card(args.chat_id, args.urls,
                             reply_to=args.reply_to,
                             title=args.title, desc=args.desc)
    except (ValueError, Exception) as e:  # noqa: BLE001
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"mode=link-card message_id={mid}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
