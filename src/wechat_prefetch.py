"""Deterministic WeChat (mp.weixin.qq.com) prefetch for isolated archive tasks.

Runs before the Hermes LLM worker for new WeChat links that missed fast archive reuse:
one bounded ``curl`` with a Chrome UA, then a pure-Python extraction of metadata,
paragraph-preserving body text, and image metadata/candidates. No model, no Feishu,
no Archive writes. Any failure is reported to the caller so it can fall back to the
original worker path unchanged.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import html
import json
import logging
import os
import re
import shutil
import signal
import time
from contextlib import suppress
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

WECHAT_HOSTS = {"mp.weixin.qq.com", "mp.weixin.qq.com."}
CHROME_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
CURL_BINARY_ENV = "SCRIBE_WECHAT_CURL"
MAX_HTML_BYTES = 16 * 1024 * 1024
MIN_BODY_CHARS = 500
MIN_NOENCODE_CHARS = 50
MAX_VISION_CANDIDATES = 5
CST_TZ = _dt.timezone(_dt.timedelta(hours=8))

BLOCK_TAGS = {
    "p", "div", "section", "article", "blockquote", "pre", "tr", "td", "th",
    "figure", "figcaption", "ul", "ol", "li", "table", "hr", "header", "footer",
    "h1", "h2", "h3", "h4", "h5", "h6",
}
SKIP_TAGS = {"script", "style", "noscript", "template"}

AD_KEYWORDS = re.compile(
    r"广告|推广|赞助|商务合作|扫码|二维码|长按识别|关注公众号|关注我们|小程序|"
    r"抽奖|福利|优惠|折扣|购买|下单|课程推荐|加入社群|粉丝群|投稿|点赞|在看|分享|"
    r"sponsored|promotion|advertisement|\bqr\b",
    re.I,
)
DECORATIVE_KEYWORDS = re.compile(
    r"装饰|分隔|分割线|divider|spacer|icon|图标|表情|emoji|头图|封面图|cover|banner|"
    r"logo|头像|avatar",
    re.I,
)
CAPTION_RE = re.compile(
    r"^(?:[\[（(【]\s*)?(?:图|表|Fig\.?|Figure|来源|source|注|示意|Photo|Chart)\s*[\d一二三四五六七八九十]?",
    re.I,
)
HIGH_SIGNAL_RE = re.compile(
    r"图\s*\d|表\s*\d|如图|见图|下图|上图|图表|数据|统计|对比|趋势|架构|流程|示意|截图|"
    r"实测|结果|benchmark|柱状|折线|表格|矩阵|分布|排名|性能|指标|占比|增长率|"
    r"\d+(?:\.\d+)?\s*[%％]",
    re.I,
)
MEDIUM_SIGNAL_RE = re.compile(
    r"示例|代码|界面|展示|效果|案例|模型|结构|链路|步骤|实验|测试|报告|预测|地图|时间线|"
    r"screenshot|chart|diagram|figure|table",
    re.I,
)
CORE_MECHANISM_RE = re.compile(
    r"机位|摄影棚|片场|重建|高斯|点云|导演台|工作台|动作捕捉|动捕|三维场景|虚拟片场|三维视口|"
    r"时间线|capture|reconstruction|gaussian|splatting",
    re.I,
)
SUPPORT_MECHANISM_RE = re.compile(
    r"三维|界面|软件|建模|渲染|演示|流程|工作流|资产|分镜|镜头|相机|拍摄|场景|"
    r"pipeline|workflow|studio|interface|timeline",
    re.I,
)
BYLINE_RE = re.compile(r"(?:^|[\n。；;])\s*((?:作者|文|编译|编辑|撰文|记者|整理)\s*[｜|：:][^\n]{2,80})")


class WechatPrefetchError(Exception):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(detail or reason)
        self.reason = reason
        self.detail = detail


def is_wechat_url(url: str) -> bool:
    try:
        parts = urlsplit((url or "").strip())
    except Exception:
        return False
    if parts.scheme.lower() not in ("http", "https"):
        return False
    host = (parts.hostname or "").lower()
    return host in WECHAT_HOSTS


def _clean_space(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def _clamp_text(text: str, limit: int) -> str:
    text = _clean_space(text)
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


def _unescape_attr(value: str) -> str:
    return html.unescape((value or "").strip())


def _decode_js_string(raw: str) -> str:
    raw = raw or ""
    try:
        value = json.loads('"' + raw + '"')
    except Exception:
        value = raw.replace("\\/", "/").replace('\\"', '"').replace("\\'", "'")
    return html.unescape(str(value))


class _ContentParser(HTMLParser):
    """Collect paragraphs, headings/lists and image tags inside #js_content."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.found = False
        self.active = False
        self.depth = 0
        self.skip_depth = 0
        self.buf: list[str] = []
        self.blocks: list[str] = []
        self.images: list[dict[str, Any]] = []
        self.prefix = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None:
        tag = tag.lower()
        attr_map = {str(key).lower(): (value if value is not None else "") for key, value in attrs}
        if not self.active:
            if tag == "div" and attr_map.get("id", "").strip() == "js_content":
                self.found = True
                self.active = True
                self.depth = 1
            return
        if tag == "div":
            self.depth += 1
        if tag in SKIP_TAGS:
            self.skip_depth += 1
            return
        if self.skip_depth:
            return
        if tag == "img":
            current = self._normalize("".join(self.buf))
            self.images.append({
                "attrs": attr_map,
                "block_index": len(self.blocks),
                "inline_text_before": current[-240:],
            })
            return
        if tag == "br":
            self.buf.append("\n")
            return
        if tag in BLOCK_TAGS:
            self._flush()
            if tag == "li":
                self.prefix = "- "
            elif tag in ("h1", "h2"):
                self.prefix = "## "
            elif tag in ("h3", "h4", "h5", "h6"):
                self.prefix = "### "
            elif tag == "figcaption":
                self.prefix = "[图注] "

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None:
        if tag.lower() == "img" and self.active and not self.skip_depth:
            attr_map = {str(key).lower(): (value if value is not None else "") for key, value in attrs}
            current = self._normalize("".join(self.buf))
            self.images.append({"attrs": attr_map, "block_index": len(self.blocks),
                                "inline_text_before": current[-240:]})
            return
        if tag.lower() == "br" and self.active and not self.skip_depth:
            self.buf.append("\n")

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if not self.active:
            return
        if tag in SKIP_TAGS and self.skip_depth:
            self.skip_depth -= 1
            return
        if self.skip_depth:
            return
        if tag in BLOCK_TAGS:
            self._flush()
        if tag == "div":
            self.depth -= 1
            if self.depth <= 0:
                self._flush()
                self.active = False

    def handle_data(self, data: str) -> None:
        if self.active and not self.skip_depth and data:
            self.buf.append(data)

    @staticmethod
    def _normalize(text: str) -> str:
        text = (text or "").replace("\u00a0", " ").replace("\u200b", "")
        lines = [re.sub(r"[ \t\r\f\v]+", " ", line).strip() for line in text.splitlines()]
        return " ".join(part for part in lines if part).strip()

    def _flush(self) -> None:
        if not self.buf:
            return
        raw = "".join(self.buf)
        self.buf.clear()
        text = self._normalize(raw)
        if not text:
            return
        if self.prefix:
            text = self.prefix + text
            self.prefix = ""
        self.blocks.append(text)

    def result(self) -> tuple[str, list[dict[str, Any]]]:
        self._flush()
        while self.blocks and not self.blocks[-1].strip():
            self.blocks.pop()
        body = re.sub(r"\n{3,}", "\n\n", "\n\n".join(self.blocks)).strip()
        return body, self.images


META_RE = re.compile(r"<meta\b[^>]*>", re.I | re.S)
ATTR_RE = re.compile(
    r"([A-Za-z_:][-A-Za-z0-9_:.]*)\s*=\s*(?:\"([^\"]*)\"|'([^']*)'|([^\s\"'>]+))",
    re.S,
)


def _meta_map(raw: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for tag in META_RE.findall(raw):
        attrs: dict[str, str] = {}
        for match in ATTR_RE.finditer(tag):
            key = match.group(1).lower()
            value = next((group for group in match.groups()[1:] if group is not None), "")
            attrs[key] = _unescape_attr(value)
        key = (attrs.get("property") or attrs.get("name") or attrs.get("itemprop") or "").lower()
        if key and "content" in attrs and key not in found:
            found[key] = attrs["content"]
    return found


def _strip_tags(fragment: str) -> str:
    fragment = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", fragment or "", flags=re.I | re.S)
    return _clean_space(html.unescape(re.sub(r"<[^>]+>", " ", fragment)))


def _first_text(raw: str, patterns: list[str]) -> str:
    for pattern in patterns:
        match = re.search(pattern, raw, re.I | re.S)
        if match:
            text = _clean_space(html.unescape(match.group(1)))
            if text:
                return text
    return ""


def _extract_metadata(raw: str, body: str) -> dict[str, str]:
    metas = _meta_map(raw)
    title = _clean_space(metas.get("og:title", ""))
    if not title:
        title = _first_text(raw, [
            r'<h1[^>]*\bid\s*=\s*["\']activity-name["\'][^>]*>(.*?)</h1>',
            r"<title[^>]*>(.*?)</title>",
        ])
    account = ""
    nickname_patterns = [
        r'var\s+nickname\s*=\s*htmlDecode\(\s*"((?:\\.|[^"\\])*)"\s*\)',
        r"var\s+nickname\s*=\s*htmlDecode\(\s*'((?:\\.|[^'\\])*)'\s*\)",
        r'var\s+nickname\s*=\s*"((?:\\.|[^"\\])*)"',
    ]
    for pattern in nickname_patterns:
        match = re.search(pattern, raw)
        if match:
            account = _clean_space(_decode_js_string(match.group(1)))
            break
    if not account:
        account = (_clean_space(metas.get("og:site_name", ""))
                   or _first_text(raw, [
                       r'<[^>]*\bid\s*=\s*["\']js_name["\'][^>]*>(.*?)</[^>]+>',
                       r'<[^>]*\bid\s*=\s*["\']profile_nickname["\'][^>]*>(.*?)</[^>]+>',
                   ]))
    author = _clean_space(metas.get("author", ""))
    author_source = "meta_author" if author else ""
    if not author:
        match = re.search(r'var\s+author\s*=\s*"((?:\\.|[^"\\])*)"', raw)
        if match:
            author = _clean_space(_decode_js_string(match.group(1)))
            author_source = "var_author"
    if not author:
        opening = body[:600]
        match = BYLINE_RE.search(opening)
        if match:
            author = _clean_space(match.group(1))
            author_source = "visible_byline"
    publish_time = ""
    publish_source = ""
    for pattern in (r"var\s+createTime\s*=\s*['\"]([^'\"]+)['\"]",):
        match = re.search(pattern, raw)
        if match:
            publish_time = _clean_space(match.group(1))
            publish_source = "createTime"
            break
    if not publish_time:
        match = re.search(r'var\s+ct\s*=\s*["\']?(\d{9,12})["\']?', raw)
        if match:
            try:
                stamp = int(match.group(1))
                publish_time = _dt.datetime.fromtimestamp(stamp, CST_TZ).strftime("%Y-%m-%d %H:%M")
                publish_source = "ct_epoch"
            except (OSError, OverflowError, ValueError):
                publish_time = ""
    if not publish_time:
        publish_time = _first_text(raw, [
            r'<[^>]*\bid\s*=\s*["\']publish_time["\'][^>]*>(.*?)</[^>]+>',
            r"var\s+publish_time\s*=\s*['\"]([^'\"]+)['\"]",
        ])
        publish_source = "dom" if publish_time else ""
    description = _clean_space(metas.get("og:description", ""))
    if not description:
        description = _clean_space(metas.get("description", "")) or _clean_space(body[:200])
    return {
        "title": title,
        "author": author,
        "author_source": author_source,
        "account": account,
        "publish_time": publish_time,
        "publish_source": publish_source,
        "description": description,
        "cover_image": _unescape_attr(metas.get("og:image", "")),
    }


def _decode_content_noencode(raw: str) -> str:
    match = re.search(r"content_noencode:\s*'((?:\\.|[^'])*)'", raw, re.S)
    if not match:
        return ""
    escaped = re.sub(r"\\x([0-9a-fA-F]{2})", r"\\u00\1", match.group(1))
    try:
        text = json.loads('"' + escaped + '"')
    except Exception:
        return ""
    text = html.unescape(str(text))
    text = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.I | re.S)
    text = re.sub(r"<br\s*/?>", "\n", text, flags=re.I)
    text = re.sub(r"</?(?:p|div|section|article|li|h\d|tr|blockquote)[^>]*>", "\n", text, flags=re.I)
    text = html.unescape(re.sub(r"<[^>]+>", " ", text))
    lines = [_clean_space(line) for line in text.splitlines()]
    paragraphs = [line for line in lines if line]
    return "\n\n".join(paragraphs).strip()


def _numeric_attr(attrs: dict[str, str], *names: str) -> Optional[float]:
    for name in names:
        raw = attrs.get(name, "")
        if not raw:
            continue
        match = re.search(r"-?\d+(?:\.\d+)?", raw)
        if match:
            try:
                value = float(match.group(0))
            except ValueError:
                continue
            if value > 0:
                return value
    return None


def _parse_dimensions(attrs: dict[str, str]) -> tuple[Optional[int], Optional[int]]:
    width = _numeric_attr(attrs, "data-w", "width")
    height = _numeric_attr(attrs, "data-h", "height")
    ratio = _numeric_attr(attrs, "data-ratio")
    if width is None:
        style = attrs.get("style", "")
        match = re.search(r"width\s*:\s*(\d+(?:\.\d+)?)\s*px", style, re.I)
        if match:
            width = float(match.group(1))
    if height is None and width is not None and ratio is not None:
        height = width * ratio
    if width is None:
        style = attrs.get("style", "")
        match = re.search(r"height\s*:\s*(\d+(?:\.\d+)?)\s*px", style, re.I)
        if match:
            height = float(match.group(1))
    return (
        int(round(width)) if width and width > 0 else None,
        int(round(height)) if height and height > 0 else None,
    )


def _normalize_image_url(value: str) -> str:
    value = _unescape_attr(value)
    if not value:
        return ""
    if value.startswith("//"):
        value = "https:" + value
    return value


def _is_placeholder_url(url: str) -> bool:
    lowered = url.lower()
    if not lowered:
        return True
    if lowered.startswith(("data:", "blob:", "about:", "javascript:")):
        return True
    if re.search(r"(?:^|[/_.-])(?:spacer|blank|placeholder|pixel|1x1)(?:[/_.-]|$)", lowered):
        return True
    return False


def _image_url_key(url: str) -> str:
    try:
        parts = urlsplit(url)
        return f"{parts.scheme.lower()}://{parts.netloc.lower()}{parts.path}"
    except Exception:
        return url


def _classify_images(
    raw_images: list[dict[str, Any]],
    blocks: list[str],
    body_len: int,
) -> list[dict[str, Any]]:
    images: list[dict[str, Any]] = []
    seen_keys: dict[str, int] = {}
    for index, item in enumerate(raw_images, 1):
        attrs = item.get("attrs") or {}
        src = _normalize_image_url(attrs.get("src") or attrs.get("data-lazy-src") or "")
        data_src = _normalize_image_url(attrs.get("data-src") or attrs.get("data-original") or "")
        alt = _clean_space(attrs.get("alt") or "")
        # Prefer the real lazy-loaded source; fall back to src only when usable.
        if not _is_placeholder_url(data_src):
            primary = data_src
        elif not _is_placeholder_url(src):
            primary = src
        else:
            primary = ""
        width, height = _parse_dimensions(attrs)
        block_index = int(item.get("block_index") or 0)
        before = item.get("inline_text_before") or ""
        if not before and block_index > 0 and block_index <= len(blocks):
            before = blocks[block_index - 1]
        after = blocks[block_index] if 0 <= block_index < len(blocks) else ""
        if before and after.startswith(before):
            after = after[len(before):].strip()
        caption = ""
        if alt and alt.lower() not in {"图片", "image", "img", "photo", "untitled"} and len(alt) <= 160:
            caption = alt
        if not caption and after and len(after) <= 120 and CAPTION_RE.match(after):
            caption = after
        if not caption and alt:
            caption = alt
        context_before = _clamp_text(before[-240:], 240)
        context_after = _clamp_text(after[:240], 240)
        context_blob = " ".join(part for part in (alt, caption, context_before, context_after) if part)
        position = round(block_index / max(1, len(blocks)), 3)

        classification = ""
        reason = ""
        score = 0
        if not primary or _is_placeholder_url(primary):
            classification, reason = "skipped", "placeholder"
        else:
            key = _image_url_key(primary)
            if key in seen_keys:
                classification, reason = "skipped", f"duplicate_of_{seen_keys[key]}"
            else:
                seen_keys[key] = index
                small = ((width is not None and height is not None
                          and (max(width, height) < 100 or min(width, height) < 24))
                         or (width is not None and height is not None and max(width, height) / max(1, min(width, height)) > 16))
                alt_ad = bool(AD_KEYWORDS.search(alt))
                near_ad = bool(AD_KEYWORDS.search(caption)) or (
                    position > 0.65 and bool(AD_KEYWORDS.search(context_before + " " + context_after))
                )
                if small:
                    classification, reason = "skipped", "too_small"
                elif alt_ad or near_ad:
                    classification, reason = "skipped", "ad_or_promo"
                elif DECORATIVE_KEYWORDS.search(alt) or DECORATIVE_KEYWORDS.search(caption):
                    classification, reason = "skipped", "decorative"
                elif not before and block_index == 0 and _clean_space(alt) and len(alt) > 20:
                    classification, reason = "maybe", "leading_cover"
                elif not context_blob.strip():
                    classification, reason = "maybe", "no_context"
                else:
                    classification, reason = "maybe", "unscored"

        if classification in ("maybe", "candidate"):
            score = 0
            score += min(4, len(HIGH_SIGNAL_RE.findall(context_blob)) * 2)
            score += min(2, len(MEDIUM_SIGNAL_RE.findall(context_blob)))
            score += min(6, len(CORE_MECHANISM_RE.findall(context_blob)) * 2)
            score += min(2, len(SUPPORT_MECHANISM_RE.findall(context_blob)))
            informative_alt = bool(alt and len(alt) >= 8 and not DECORATIVE_KEYWORDS.search(alt))
            if informative_alt:
                score += 1
            if width is not None and height is not None and width * height >= 300 * 300:
                score += 1
            if 0.03 < position < 0.88:
                score += 1
            if CAPTION_RE.match(caption or after or ""):
                score += 1
            if classification == "maybe" and reason in ("leading_cover", "no_context") and score < 2:
                reason = reason
            elif score >= 3:
                classification, reason = "candidate", "high_context_signal"
            elif score >= 1:
                classification, reason = "maybe", "some_context_signal"
            else:
                classification, reason = "maybe", "weak_context"

        images.append({
            "index": index,
            "url": primary,
            "data_src": data_src,
            "src": src,
            "alt": alt,
            "caption": caption,
            "width": width,
            "height": height,
            "type": attrs.get("data-type", ""),
            "context_before": context_before,
            "context_after": context_after,
            "position": position,
            "classification": classification,
            "reason": reason,
            "score": score,
            "vision_rank": None,
            "vision_recommended": False,
        })

    ranked = sorted(
        (image for image in images if image["classification"] == "candidate"),
        key=lambda image: (-int(image["score"]), image["index"]),
    )
    for rank, image in enumerate(ranked[:MAX_VISION_CANDIDATES], 1):
        image["vision_rank"] = rank
        image["vision_recommended"] = rank <= 2
    for image in images:
        if image["classification"] == "skipped":
            image["score"] = 0

    return images


def parse_wechat_html(raw: bytes | str, source_url: str) -> dict[str, Any]:
    """Parse a fetched WeChat article into validated metadata, body and image metadata."""
    if isinstance(raw, bytes):
        text = raw.decode("utf-8", errors="replace")
    else:
        text = raw or ""
    if not text.strip():
        raise WechatPrefetchError("empty_html", "empty response body")
    if "\x00" in text[:4096]:
        raise WechatPrefetchError("untrusted_html", "binary response")
    lowered = text[:200_000].lower()
    head = text[:200_000]
    verify_shell = (
        "secitptpage/verify.html" in head
        or "完成验证后即可继续访问" in head
        or (len(text) < 100_000 and ("环境异常" in head or "verify.html" in lowered))
    )
    if verify_shell:
        raise WechatPrefetchError("verify_shell", "WeChat verification shell returned")

    parser = _ContentParser()
    try:
        parser.feed(text)
        parser.close()
    except Exception as exc:
        raise WechatPrefetchError("parse_error", str(exc)) from exc
    body, raw_images = parser.result()
    blocks = [block for block in body.split("\n\n") if block.strip()] if body else []
    extraction_mode = "js_content"
    if len(re.sub(r"\s+", "", body)) < MIN_NOENCODE_CHARS or not parser.found:
        decoded = _decode_content_noencode(text)
        if len(re.sub(r"\s+", "", decoded)) >= MIN_NOENCODE_CHARS:
            body = decoded
            blocks = [block for block in re.split(r"\n{2,}", body) if block.strip()]
            raw_images = []
            extraction_mode = "content_noencode"
            parser.found = True
    if not parser.found and not body:
        raise WechatPrefetchError("missing_js_content", "no #js_content or content_noencode payload")
    if extraction_mode == "content_noencode":
        if len(re.sub(r"\s+", "", body)) < MIN_NOENCODE_CHARS:
            raise WechatPrefetchError("body_too_short", f"body has {len(body)} chars")
    elif len(re.sub(r"\s+", "", body)) < MIN_BODY_CHARS:
        raise WechatPrefetchError("body_too_short", f"body has {len(body)} chars")

    metadata = _extract_metadata(text, body)
    if not metadata["title"]:
        raise WechatPrefetchError("missing_title", "article title missing")
    if not re.search(r"[\w\u4e00-\u9fff]", body):
        raise WechatPrefetchError("untrusted_body", "body has no readable text")

    images = _classify_images(raw_images, blocks, len(body))
    candidates = sorted((image for image in images if image["vision_rank"] is not None),
                        key=lambda image: (image["vision_rank"], image["index"]))
    for image in images:
        if image["classification"] == "candidate" and image["vision_rank"] is None:
            image["classification"] = "maybe"
            image["reason"] = "below_top_candidate_limit"
    skipped = [image for image in images if image["classification"] == "skipped"]
    return {
        "url": source_url,
        "title": metadata["title"],
        "author": metadata["author"],
        "author_source": metadata["author_source"],
        "account": metadata["account"],
        "publish_time": metadata["publish_time"],
        "publish_source": metadata["publish_source"],
        "description": metadata["description"],
        "cover_image": metadata["cover_image"],
        "body": body,
        "body_len": len(body),
        "body_visible_chars": len(re.sub(r"\s+", "", body)),
        "paragraph_count": len(blocks),
        "extraction_mode": extraction_mode,
        "html_bytes": len(text.encode("utf-8", errors="ignore")),
        "images": images,
        "image_count": len(images),
        "vision_candidates": [
            {
                "index": image["index"],
                "rank": image["vision_rank"],
                "recommended": image["vision_recommended"],
                "url": image["url"],
                "alt": image["alt"],
                "caption": image["caption"],
                "context_before": image["context_before"],
                "context_after": image["context_after"],
                "width": image["width"],
                "height": image["height"],
                "score": image["score"],
                "reason": image["reason"],
            }
            for image in candidates
        ],
        "image_summary": {
            "total": len(images),
            "candidates": len(candidates),
            "skipped": len(skipped),
            "skipped_reasons": _count_reasons(skipped),
        },
    }


def _count_reasons(images: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for image in images:
        reason = str(image.get("reason") or "unknown").split("_of_")[0]
        counts[reason] = counts.get(reason, 0) + 1
    return counts


def _curl_binary() -> str:
    override = os.environ.get(CURL_BINARY_ENV, "").strip()
    if override:
        return override
    return shutil.which("curl") or "curl"


async def fetch_html_with_curl(url: str, *, timeout: float, dest: Path) -> dict[str, Any]:
    """Run exactly one bounded Chrome-UA curl. Returns status/error metadata."""
    curl = _curl_binary()
    args = [
        curl, "-sS", "-L", "--compressed", "--retry", "0",
        "--connect-timeout", f"{min(5.0, max(0.05, timeout)):.2f}",
        "--max-time", f"{max(0.05, timeout):.2f}",
        "--max-filesize", str(MAX_HTML_BYTES),
        "-A", CHROME_UA,
        "-o", str(dest),
        "-w", "%{http_code}",
        url,
    ]
    proc = None

    async def _run() -> tuple[int, bytes, bytes]:
        nonlocal proc
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        stdout, stderr = await proc.communicate()
        return int(proc.returncode or 0), stdout, stderr

    try:
        code, stdout, stderr = await asyncio.wait_for(_run(), timeout=max(0.05, timeout) + 0.5)
    except asyncio.TimeoutError:
        if proc is not None and proc.returncode is None:
            with suppress(Exception):
                os.killpg(proc.pid, signal.SIGKILL)
            with suppress(Exception):
                await proc.wait()
        return {"ok": False, "reason": "timeout", "error": "curl timed out"}
    except asyncio.CancelledError:
        if proc is not None and proc.returncode is None:
            with suppress(Exception):
                os.killpg(proc.pid, signal.SIGKILL)
            with suppress(Exception):
                await proc.wait()
        raise
    except Exception as exc:
        return {"ok": False, "reason": "curl_failed", "error": str(exc)}

    http_code = 0
    for line in reversed(stdout.decode("utf-8", "replace").splitlines()):
        if line.strip().isdigit():
            http_code = int(line.strip())
            break
    stderr_text = stderr.decode("utf-8", "replace").strip()
    if code != 0:
        reason = "timeout" if code == 28 else "curl_failed"
        return {"ok": False, "reason": reason, "error": stderr_text or f"curl exit {code}", "http_code": http_code}
    if not (200 <= http_code < 300):
        return {"ok": False, "reason": f"http_{http_code}", "error": f"HTTP {http_code}"}
    if not dest.is_file() or dest.stat().st_size == 0:
        return {"ok": False, "reason": "empty_response", "error": "curl returned no body"}
    if dest.stat().st_size > MAX_HTML_BYTES:
        return {"ok": False, "reason": "response_too_large", "error": "response exceeds bound"}
    return {"ok": True, "http_code": http_code}


def _write_secure(path: Path, data: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(data)
    with suppress(OSError):
        os.chmod(path, 0o600)


def _render_material_md(material: dict[str, Any]) -> str:
    image_rows = []
    for image in material["images"]:
        context = " … ".join(part for part in (image["context_before"][-80:],
                                               image["context_after"][:80]) if part)
        caption = image["caption"] or image["alt"] or ""
        size = f"{image['width']}×{image['height']}" if image["width"] and image["height"] else "未知"
        image_rows.append(
            f"| {image['index']} | {image['classification']} | {image['reason']} | "
            f"{image['score']} | {size} | {_clamp_text(caption, 80).replace('|', '/')} | "
            f"{_clamp_text(image['url'], 200).replace('|', '%7C')} | "
            f"{_clamp_text(context, 160).replace('|', '/')} |"
        )
    candidate_lines = []
    for candidate in material["vision_candidates"]:
        candidate_lines.append(
            f"- 候选 {candidate['index']}（ranks={candidate['rank']}, score={candidate['score']}, "
            f"recommended={'yes' if candidate['recommended'] else 'no'}）："
            f"alt={candidate['alt'] or '无'}；图注={candidate['caption'] or '无'}；"
            f"上文={candidate['context_before'] or '无'}；下文={candidate['context_after'] or '无'}；"
            f"URL={candidate['url']}"
        )
    if not candidate_lines:
        candidate_lines.append("- 无高置信候选；如正文明确依赖某图再按需核验。")
    lines = [
        "# 微信预取素材（curl + Python 确定性快照）",
        "",
        f"- 来源 URL: {material['url']}",
        f"- 标题: {material['title']}",
        f"- 作者: {material['author'] or '（未提取到）'}",
        f"- 公众号: {material['account'] or '（未提取到）'}",
        f"- 发布时间: {material['publish_time'] or '（未提取到）'}",
        f"- 正文长度: {material['body_len']} 字（去空白 {material['body_visible_chars']} 字；"
        f"段落块 {material['paragraph_count']}；提取方式 {material['extraction_mode']}）",
        f"- 图片: 共 {material['image_summary']['total']} 张，候选 "
        f"{material['image_summary']['candidates']} 张，跳过 "
        f"{material['image_summary']['skipped']} 张 "
        f"({json.dumps(material['image_summary']['skipped_reasons'], ensure_ascii=False)})",
        f"- 预取时间: {material['fetched_at']}",
        "",
        "## 正文",
        "",
        material["body"],
        "",
        "## 关键图片候选（按正文上下文排序，供 vision 规则参考）",
        "",
        *candidate_lines,
        "",
        "## 全部图片清单（保留原始 URL / data-src / alt / 上下文，未删除）",
        "",
        "| # | 分类 | 原因 | 分 | 尺寸 | 图注/alt | URL | 上下文 |",
        "|---:|---|---|---:|---|---|---|---|",
        *image_rows,
        "",
    ]
    return "\n".join(lines)


async def prefetch_wechat_article(
    url: str,
    *,
    timeout: float,
    workdir: Path,
) -> dict[str, Any]:
    """Fetch + parse one WeChat article into ``workdir``; never raises for data errors."""
    workdir = Path(workdir)
    raw_path = workdir / ".source.html"
    try:
        if workdir.is_symlink() or (workdir.exists() and not workdir.is_dir()):
            raise WechatPrefetchError("unsafe_workdir", "workdir is not a directory")
        workdir.mkdir(parents=True, exist_ok=True)
        with suppress(OSError):
            os.chmod(workdir, 0o700)
        fetched = await fetch_html_with_curl(url, timeout=timeout, dest=raw_path)
        if not fetched.get("ok"):
            raise WechatPrefetchError(str(fetched.get("reason") or "curl_failed"),
                                      str(fetched.get("error") or ""))
        raw = raw_path.read_bytes()
        parsed = parse_wechat_html(raw, url)
        parsed["fetched_at"] = _dt.datetime.now(CST_TZ).isoformat(timespec="seconds")
        material_json = workdir / "material.json"
        material_md = workdir / "material.md"
        body_txt = workdir / "body.txt"
        _write_secure(material_json, json.dumps(parsed, ensure_ascii=False, indent=2) + "\n")
        _write_secure(body_txt, parsed["body"] + "\n")
        _write_secure(material_md, _render_material_md(parsed))
        with suppress(OSError):
            raw_path.unlink()
        return {
            "ok": True,
            "material_json": str(material_json),
            "material_md": str(material_md),
            "body_path": str(body_txt),
            "dir": str(workdir),
            "title": parsed["title"],
            "author": parsed["author"],
            "account": parsed["account"],
            "publish_time": parsed["publish_time"],
            "body_len": parsed["body_len"],
            "image_count": parsed["image_count"],
            "vision_candidates": parsed["vision_candidates"],
            "image_summary": parsed["image_summary"],
        }
    except WechatPrefetchError as exc:
        shutil.rmtree(workdir, ignore_errors=True)
        return {"ok": False, "reason": exc.reason, "error": exc.detail or exc.reason}
    except asyncio.CancelledError:
        shutil.rmtree(workdir, ignore_errors=True)
        raise
    except Exception as exc:
        shutil.rmtree(workdir, ignore_errors=True)
        logger.debug("WeChat prefetch failed", exc_info=True)
        return {"ok": False, "reason": "unexpected_error", "error": str(exc)}
