"""Markdown → 打印 HTML，供 cloudjian-export-pdf-run-api 使用。

只做渲染与清洗，不读环境、不写存储；CDN 域名由调用方传入。
"""

from __future__ import annotations

import html as html_lib
import re
from typing import Any
from urllib.parse import urlparse
from xml.etree import ElementTree as etree

import bleach
import markdown
from defusedxml import ElementTree as SafeET
from markdown.blockprocessors import BlockProcessor
from markdown.extensions import Extension
from markdown.inlinepatterns import InlineProcessor, SimpleTagInlineProcessor
from pygments.formatters import HtmlFormatter

from emoji_shortcodes import EMOJI_SHORTCODES

_MERMAID_RE = re.compile(r"^[ \t]*```mermaid[ \t]*\n(.*?)^[ \t]*```[ \t]*$", re.S | re.M)
_SVG_RE = re.compile(r"^[ \t]*```svg[ \t]*\n(.*?)^[ \t]*```[ \t]*$", re.S | re.M)
_WIKI_RE = re.compile(r"\[\[([^\]\n]{1,200})\]\]")
_IMG_RE = re.compile(r"<img\b[^>]*>", re.I)
_SRC_RE = re.compile(r'\bsrc\s*=\s*"([^"]*)"', re.I)
_ALT_RE = re.compile(r'\balt\s*=\s*"([^"]*)"', re.I)
_TASK_RE = re.compile(r"<li>\s*\[([ xX])\]\s*")
_HIGHLIGHT_RE = r"(==)(?!=)([^=\n]+?)(?<!=)==(?!==)"
_CALLOUT_HEADER_RE = re.compile(
    r"^[ \t]{0,3}>[ \t]?\[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\][ \t]*(.*)$",
    re.I,
)
_CALLOUT_QUOTE_RE = re.compile(r"^[ \t]{0,3}>[ \t]?")
_CALLOUT_TITLES = {
    "note": "Note",
    "tip": "Tip",
    "important": "Important",
    "warning": "Warning",
    "caution": "Caution",
}
_EMOJI_RE = r"(?<![A-Za-z0-9_]):([A-Za-z0-9_+-]+):(?![A-Za-z0-9_])"
_MATH_SPAN_RE = re.compile(
    r"(?<!\\)\$\$[\s\S]+?(?<!\\)\$\$"
    r"|(?<!\\)\$(?![\s$])(?:\\.|[^$\n])+?(?<![\s\\])\$(?!\$)"
)


def _replace_emoji_shortcodes(text: str) -> str:
    """把文本中的 :shortcode: 替换为 Emoji；未知短码保持原样。"""
    if ":" not in text:
        return text
    return re.sub(
        _EMOJI_RE,
        lambda m: EMOJI_SHORTCODES.get(m.group(1).lower(), m.group(0)),
        text,
    )


def _in_math(data: str, index: int) -> bool:
    return any(m.start() <= index < m.end() for m in _MATH_SPAN_RE.finditer(data))


class _EmojiProcessor(InlineProcessor):
    """Emoji 短码 :smile: → 😄，与前端预览同口径；代码与公式内不转换。"""

    def handleMatch(self, m: re.Match[str], data: str) -> tuple[str | None, int | None, int | None]:
        emoji = EMOJI_SHORTCODES.get(m.group(1).lower())
        if not emoji or _in_math(data, m.start()):
            return None, None, None
        return emoji, m.start(0), m.end(0)


class _EmojiExtension(Extension):
    """注册 Emoji 短码行内处理器：位于 HTML / 实体之后、强调与文字高亮之前。"""

    def extendMarkdown(self, md: markdown.Markdown) -> None:  # noqa: N802 - python-markdown 约定
        md.inlinePatterns.register(_EmojiProcessor(_EMOJI_RE), "emoji_shortcode", 70)


class _HighlightExtension(Extension):
    """文字高亮 ==文字== 转 <mark>，与前端预览同口径（三连等号与跨行不匹配）。"""

    def extendMarkdown(self, md: markdown.Markdown) -> None:  # noqa: N802 - python-markdown 约定
        md.inlinePatterns.register(SimpleTagInlineProcessor(_HIGHLIGHT_RE, "mark"), "highlight", 65)


class _CalloutProcessor(BlockProcessor):
    """提示块 > [!NOTE] 等转 callout 容器；正文继续按 Markdown 解析。"""

    def test(self, parent, block: str) -> bool:  # noqa: ANN001 - python-markdown 签名
        return bool(_CALLOUT_HEADER_RE.match(block.split("\n", 1)[0]))

    def run(self, parent, blocks) -> None:  # noqa: ANN001 - python-markdown 签名
        block = blocks.pop(0)
        first, _, rest = block.partition("\n")
        header = _CALLOUT_HEADER_RE.match(first)
        if not header:
            return
        kind = header.group(1).lower()
        title = (header.group(2) or "").strip()
        title = _replace_emoji_shortcodes(title) if title else _CALLOUT_TITLES[kind]
        body = "\n".join(_CALLOUT_QUOTE_RE.sub("", line, count=1) for line in rest.split("\n"))

        container = etree.SubElement(parent, "div")
        container.set("class", f"callout callout-{kind}")
        title_el = etree.SubElement(container, "div")
        title_el.set("class", "callout-title")
        title_el.text = title
        body_el = etree.SubElement(container, "div")
        body_el.set("class", "callout-body")
        if body.strip():
            self.parser.parseChunk(body_el, body)


class _CalloutExtension(Extension):
    """注册提示块块级处理器，优先级高于内置引用块。"""

    def extendMarkdown(self, md: markdown.Markdown) -> None:  # noqa: N802 - python-markdown 约定
        md.parser.blockprocessors.register(_CalloutProcessor(md.parser), "callout", 25)


_ALLOWED_TAGS = [
    "p", "br", "hr", "h1", "h2", "h3", "h4", "h5", "h6",
    "strong", "b", "em", "i", "u", "del", "s", "mark", "blockquote",
    "ul", "ol", "li", "code", "pre", "span", "div",
    "table", "thead", "tbody", "tr", "th", "td",
    "a", "img", "figure", "figcaption", "sup", "sub", "input",
]
_ALLOWED_ATTRS = {
    "a": ["href", "title"],
    "img": ["src", "alt", "title"],
    "code": ["class"],
    "pre": ["class"],
    "span": ["class"],
    "div": ["class"],
    "li": ["class"],
    "figure": ["class"],
    "input": ["type", "checked", "disabled"],
}

_SVG_TAGS = {
    "svg", "g", "path", "rect", "circle", "ellipse", "line", "polyline", "polygon",
    "text", "tspan", "defs", "marker", "use", "title", "desc", "clippath", "lineargradient",
    "radialgradient", "stop",
}
_SVG_ATTR_DROP_PREFIX = ("on",)
_SVG_URL_RE = re.compile(r"url\([^)]*\)", re.I)

PYGMENTS_CSS = HtmlFormatter(style="friendly").get_style_defs(".codehilite")

_CSS = """
@font-face {
  font-family: "Noto Sans CJK SC";
  src: url("file:///opt/fonts/NotoSansCJKsc-Regular.otf") format("opentype");
  font-weight: 400;
  font-style: normal;
}
@font-face {
  font-family: "Noto Sans CJK SC";
  src: url("file:///opt/fonts/NotoSansCJKsc-Bold.otf") format("opentype");
  font-weight: 700;
  font-style: normal;
}
@font-face {
  font-family: "Noto Color Emoji";
  src: url("file:///opt/fonts/NotoColorEmoji.ttf") format("truetype");
  font-weight: 400;
  font-style: normal;
}
@page { size: A4; margin: 18mm 16mm 20mm; }
* { box-sizing: border-box; }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body {
  margin: 0;
  color: #1f2328;
  background: #fff;
  font-family: "Noto Sans CJK SC", "Noto Color Emoji", "Noto Sans", sans-serif;
  font-size: 10.5pt;
  line-height: 1.75;
  overflow-wrap: anywhere;
}
.note { max-width: 100%; }
.note-title {
  font-size: 20pt;
  line-height: 1.35;
  margin: 0 0 6mm;
  padding-bottom: 3mm;
  border-bottom: 1px solid #e5e7eb;
  font-weight: 700;
}
h1, h2, h3, h4, h5, h6 { font-weight: 700; line-height: 1.4; margin: 6mm 0 2.5mm; page-break-after: avoid; }
h1 { font-size: 16pt; }
h2 { font-size: 14pt; }
h3 { font-size: 12pt; }
h4, h5, h6 { font-size: 10.5pt; }
p { margin: 0 0 2.5mm; }
ul, ol { margin: 0 0 2.5mm; padding-left: 6mm; }
li { margin: 0 0 1mm; }
li.task { list-style: none; margin-left: -4mm; }
.task-box {
  display: inline-block;
  width: 3.2mm;
  height: 3.2mm;
  margin-right: 2mm;
  border: 1px solid #9ca3af;
  border-radius: 0.6mm;
  vertical-align: -0.3mm;
}
.task-box.checked { background: #2563eb; border-color: #2563eb; }
blockquote {
  margin: 0 0 3mm;
  padding: 2mm 0 2mm 4mm;
  border-left: 2.5px solid #d1d5db;
  color: #4b5563;
  page-break-inside: avoid;
}
.callout {
  margin: 0 0 3mm;
  padding: 2mm 4mm;
  border-left: 2.5px solid var(--callout-color, #1d4ed8);
  border-radius: 0 1.5mm 1.5mm 0;
  background: var(--callout-bg, #eff6ff);
  page-break-inside: avoid;
  break-inside: avoid;
}
.callout-note { --callout-color: #1d4ed8; --callout-bg: #eff6ff; }
.callout-tip { --callout-color: #15803d; --callout-bg: #f0fdf4; }
.callout-important { --callout-color: #7e22ce; --callout-bg: #faf5ff; }
.callout-warning { --callout-color: #b45309; --callout-bg: #fffbeb; }
.callout-caution { --callout-color: #b91c1c; --callout-bg: #fef2f2; }
.callout-title {
  margin: 0 0 1mm;
  color: var(--callout-color, #1d4ed8);
  font-weight: 700;
  line-height: 1.45;
}
.callout-body > :first-child { margin-top: 0; }
.callout-body > :last-child { margin-bottom: 0; }
.callout-body p { margin: 0 0 2mm; }
.callout-body ul, .callout-body ol { margin: 0 0 2mm; }
code {
  /* 不能加入 Noto Color Emoji：层内无等宽字体时其空格 / 数字 / # / * 字宽 1.245em，会把代码缩进和间隔撑大。 */
  font-family: "DejaVu Sans Mono", "Noto Sans Mono", monospace;
  font-size: 9pt;
  background: #f3f4f6;
  padding: 0.3mm 1mm;
  border-radius: 1mm;
}
pre {
  margin: 0 0 3mm;
  padding: 3mm;
  background: #f6f8fa;
  border: 1px solid #e5e7eb;
  border-radius: 1.5mm;
  overflow: hidden;
  white-space: pre-wrap;
  word-break: break-word;
  page-break-inside: avoid;
}
pre code { background: none; padding: 0; font-size: 8.8pt; line-height: 1.6; }
.codehilite { margin: 0 0 3mm; }
.codehilite pre { margin: 0; }
table {
  width: 100%;
  border-collapse: collapse;
  margin: 0 0 3mm;
  font-size: 9.5pt;
  page-break-inside: avoid;
}
th, td { border: 1px solid #d1d5db; padding: 1.6mm 2mm; text-align: left; vertical-align: top; }
th { background: #f3f4f6; font-weight: 700; }
/* 图片按正文区域等比缩放：高度不超过单页可用高度（A4 297mm - 上下页边距），保证完整落在一页内。 */
img {
  max-width: 100%;
  max-height: calc(297mm - 18mm - 20mm - 6mm);
  width: auto;
  height: auto;
  object-fit: contain;
  page-break-inside: avoid;
  break-inside: avoid;
}
p > img:only-child { display: block; margin: 0 auto; }
figure { margin: 0 0 3mm; text-align: center; page-break-inside: avoid; break-inside: avoid; }
figure img { max-height: calc(297mm - 18mm - 20mm - 16mm); }
figure svg, .mindmap svg { max-width: 100%; height: auto; }
figcaption { font-size: 8.5pt; color: #6b7280; margin-top: 1mm; }
.mermaid-wrap { margin: 0 0 3mm; text-align: center; page-break-inside: avoid; }
pre.mermaid { background: none; border: 0; padding: 0; margin: 0; }
.mermaid svg { max-width: 100%; height: auto; }
.wikilink { color: #2563eb; }
mark { background: rgba(255, 149, 0, 0.3); color: inherit; padding: 0 2px; border-radius: 2px; }
.img-alt { color: #6b7280; font-size: 9pt; }
a { color: #2563eb; text-decoration: none; }
hr { border: 0; border-top: 1px solid #e5e7eb; margin: 4mm 0; }
"""

_SCRIPT = """
(async () => {
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  try {
    if (window.mermaid) {
      mermaid.initialize({
        startOnLoad: false,
        theme: "default",
        securityLevel: "strict",
        fontFamily: '"Noto Sans CJK SC", "Noto Color Emoji", "Noto Sans", sans-serif',
      });
      await mermaid.run({ querySelector: ".mermaid" });
    }
  } catch (err) { console.error("mermaid", err); }
  try {
    if (window.renderMathInElement) {
      renderMathInElement(document.body, {
        delimiters: [
          { left: "$$", right: "$$", display: true },
          { left: "$", right: "$", display: false },
          { left: "\\\\(", right: "\\\\)", display: false },
        ],
        throwOnError: false,
      });
    }
  } catch (err) { console.error("katex", err); }
  const images = Array.from(document.images).map((img) =>
    img.complete ? Promise.resolve() : new Promise((resolve) => {
      img.addEventListener("load", resolve, { once: true });
      img.addEventListener("error", resolve, { once: true });
    })
  );
  await Promise.race([Promise.all(images), sleep(8000)]);
  try { await document.fonts.ready; } catch (err) {}
  window.__pdfReady = true;
})();
"""


def _cdn_host(cdn_domain: str) -> str:
    value = (cdn_domain or "").strip()
    if "://" in value:
        return (urlparse(value).hostname or "").lower()
    return value.split("/")[0].lower()


def _image_allowed(src: str, cdn_host: str) -> bool:
    value = (src or "").strip()
    if value.startswith("data:image/"):
        return True
    if not value.startswith("https://"):
        return False
    host = (urlparse(value).hostname or "").lower()
    return bool(host) and host == cdn_host


def _filter_images(html_text: str, cdn_host: str) -> str:
    def repl(match: re.Match[str]) -> str:
        tag = match.group(0)
        src_match = _SRC_RE.search(tag)
        src = src_match.group(1) if src_match else ""
        if _image_allowed(src, cdn_host):
            return tag
        alt_match = _ALT_RE.search(tag)
        alt = alt_match.group(1) if alt_match else ""
        return f'<span class="img-alt">{html_lib.escape(alt or "图片")}</span>'

    return _IMG_RE.sub(repl, html_text)


def _local_name(tag: str) -> str:
    return tag.split("}")[-1]


def _strip_namespaces(node: Any) -> None:
    node.tag = _local_name(node.tag)
    node.attrib = {
        _local_name(name): value
        for name, value in node.attrib.items()
        if _local_name(name) not in ("xmlns",)
    }
    for child in list(node):
        _strip_namespaces(child)


def _sanitize_svg(source: str) -> str:
    try:
        root = SafeET.fromstring(source.strip())
    except Exception:  # noqa: BLE001 - 非法 SVG 直接丢弃
        return ""
    if _local_name(root.tag).lower() != "svg":
        return ""
    _strip_namespaces(root)

    def clean(node: Any) -> None:
        for child in list(node):
            tag = _local_name(child.tag).lower()
            if tag not in _SVG_TAGS:
                node.remove(child)
                continue
            for name in list(child.attrib):
                local = _local_name(name).lower()
                if local.startswith(_SVG_ATTR_DROP_PREFIX):
                    del child.attrib[name]
                    continue
                if local in ("href", "xlink:href") and not str(child.attrib[name]).startswith("#"):
                    del child.attrib[name]
                    continue
                if local == "style":
                    child.attrib[name] = _SVG_URL_RE.sub("", str(child.attrib[name]))
            clean(child)

    for name in list(root.attrib):
        local = _local_name(name).lower()
        if local.startswith(_SVG_ATTR_DROP_PREFIX):
            del root.attrib[name]
    clean(root)
    return SafeET.tostring(root, encoding="unicode")


def _extract_blocks(source: str) -> tuple[str, list[tuple[str, str]]]:
    blocks: list[tuple[str, str]] = []

    def stash(kind: str, payload: str) -> str:
        index = len(blocks)
        blocks.append((kind, payload))
        return f"\n\n@@CJ_BLOCK_{index}@@\n\n"

    source = _MERMAID_RE.sub(lambda m: stash("mermaid", m.group(1)), source)
    source = _SVG_RE.sub(lambda m: stash("svg", m.group(1)), source)
    return source, blocks


def _render_block(kind: str, payload: str) -> str:
    if kind == "mermaid":
        return f'<div class="mermaid-wrap"><pre class="mermaid">{html_lib.escape(payload)}</pre></div>'
    svg = _sanitize_svg(payload)
    if not svg:
        return '<p class="img-alt">思维导图无法渲染</p>'
    return f'<figure class="mindmap">{svg}</figure>'


def _attr_allowed(tag: str, name: str, value: str) -> bool:
    if name not in _ALLOWED_ATTRS.get(tag, []):
        return False
    if tag == "a" and name == "href":
        return value.startswith(("https://", "#"))
    if tag == "img" and name == "src":
        return value.startswith("https://") or value.startswith("data:image/")
    return True


def build_html(title: str, source: str, cdn_domain: str) -> str:
    cdn_host = _cdn_host(cdn_domain)
    text, blocks = _extract_blocks(source or "")
    text = _WIKI_RE.sub(lambda m: f'<span class="wikilink">{html_lib.escape(m.group(1))}</span>', text)

    rendered = markdown.markdown(
        text,
        extensions=[
            "extra",
            "sane_lists",
            "codehilite",
            _HighlightExtension(),
            _CalloutExtension(),
            _EmojiExtension(),
        ],
        extension_configs={"codehilite": {"guess_lang": False, "css_class": "codehilite"}},
        output_format="html5",
    )
    rendered = _TASK_RE.sub(
        lambda m: '<li class="task"><span class="task-box checked"></span>'
        if m.group(1).lower() == "x"
        else '<li class="task"><span class="task-box"></span>',
        rendered,
    )
    rendered = _filter_images(rendered, cdn_host)
    rendered = bleach.clean(
        rendered,
        tags=_ALLOWED_TAGS,
        attributes=_attr_allowed,
        protocols=["https", "data"],
        strip=True,
    )
    # 图表块在清洗后插回：SVG 不在 HTML 白名单里，由 _sanitize_svg 单独清洗。
    for index, (kind, payload) in enumerate(blocks):
        block_html = _render_block(kind, payload)
        rendered = rendered.replace(f"<p>@@CJ_BLOCK_{index}@@</p>", block_html)
        rendered = rendered.replace(f"@@CJ_BLOCK_{index}@@", block_html)

    safe_title = html_lib.escape(title or "未命名笔记")
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>{safe_title}</title>
<link rel="stylesheet" href="file:///opt/assets/katex/katex.min.css">
<style>{_CSS}
{PYGMENTS_CSS}</style>
</head>
<body>
<article class="note">
<h1 class="note-title">{safe_title}</h1>
{rendered}
</article>
<script src="file:///opt/assets/mermaid.min.js"></script>
<script src="file:///opt/assets/katex/katex.min.js"></script>
<script src="file:///opt/assets/katex/auto-render.min.js"></script>
<script>{_SCRIPT}</script>
</body>
</html>
"""
