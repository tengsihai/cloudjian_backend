"""PDF 清洗管线真实依赖回归测试（审计：stub bleach/markdown 导致清洗行为零覆盖）。

使用真实 bleach / markdown / defusedxml / pygments 导入 `src/cloudjian-export-pdf_run/render.py`，
对恶意 Markdown / HTML / 内联 SVG 样本调用 `build_html` 断言危险标签、事件属性、外部 URL 与
危险协议均被清理。依赖未安装时跳过；CI 在构建 cloudjian-lib 层后以 PYTHONPATH 指向真实依赖运行。
"""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIB_BUILD = ROOT / "layers" / "cloudjian-lib" / "build" / "python"
SRC_DIR = ROOT / "src" / "cloudjian-export-pdf_run"

for _path in (str(SRC_DIR), str(LIB_BUILD)):
    if _path not in sys.path:
        sys.path.insert(0, _path)


def _has_real_module(name: str) -> bool:
    try:
        module = __import__(name)
    except Exception:  # noqa: BLE001 - 缺少依赖时跳过
        return False
    return getattr(module, "__file__", None) is not None


def _load_real_render():
    spec = importlib.util.spec_from_file_location(
        "cj_pdf_render_real_sanitization", SRC_DIR / "render.py"
    )
    if spec is None or spec.loader is None:
        raise ImportError("render.py not found")
    module = importlib.util.module_from_spec(spec)
    sys.modules["cj_pdf_render_real_sanitization"] = module
    spec.loader.exec_module(module)
    return module


HAS_REAL_DEPS = all(
    _has_real_module(name) for name in ("bleach", "markdown", "defusedxml", "pygments")
)
RENDER = _load_real_render() if HAS_REAL_DEPS else None


@unittest.skipUnless(HAS_REAL_DEPS, "真实 bleach/markdown 依赖未安装（CI 在构建 lib 层后运行）")
class RealSanitizationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if RENDER is None:  # pragma: no cover - skipUnless 已保证
            raise unittest.SkipTest("render module unavailable")

    def _article(self, source: str, cdn: str = "cdn.example.com") -> str:
        html = RENDER.build_html("t", source, cdn)
        self.assertIn('<article class="note">', html)
        return html.split('<article class="note">', 1)[1].split("</article>", 1)[0]

    def test_script_event_handlers_and_dangerous_tags_removed(self):
        source = """
<script>alert('script')</script>

<img src="https://evil.example/tracker.png" onerror="alert(1)">

<a href="javascript:alert(1)" onclick="alert(2)">link</a>

<div onmouseover="alert(3)" style="background:url(https://evil.example/bg.png)">text</div>

<iframe src="https://evil.example/frame"></iframe>
<object data="https://evil.example/obj.swf"></object>
<embed src="https://evil.example/embed.swf">
<form action="https://evil.example/post"><input type="text"></form>
"""
        article = self._article(source)
        lower = article.lower()
        for token in (
            "<script",
            "<iframe",
            "<object",
            "<embed",
            "<form",
            "onerror",
            "onclick",
            "onmouseover",
            "javascript:",
            "evil.example",
        ):
            self.assertNotIn(token, lower, f"危险内容未被清理：{token}\n{article}")

    def test_external_images_replaced_and_cdn_images_kept(self):
        source = """
![bad](https://evil.example/x.png)

<img src="https://evil.example/y.png" alt="bad-alt">

<img src="https://cdn.example.com/users/u/assets/public/n/a/f.png" alt="ok-alt">
"""
        article = self._article(source)
        self.assertNotIn("evil.example", article)
        self.assertIn("bad-alt", article)
        self.assertIn('class="img-alt"', article)
        self.assertIn("https://cdn.example.com/users/u/assets/public/n/a/f.png", article)
        self.assertIn("ok-alt", article)

    def test_data_and_javascript_protocols_are_not_allowed(self):
        source = """
[data-link](data:text/html,<script>alert(1)</script>)

[javascript-link](javascript:alert(2))

<a href="data:text/html,<script>alert(3)</script>">raw-data</a>
<a href="https://ok.example/path">ok-link</a>
"""
        article = self._article(source)
        lower = article.lower()
        self.assertNotIn("data:text/html", lower)
        self.assertNotIn("javascript:", lower)
        self.assertNotIn("<script", lower)
        self.assertIn('href="https://ok.example/path"', article)
        self.assertIn("ok-link", article)

    def test_nested_svg_payload_is_sanitized(self):
        source = """
```svg
<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)" style="background:url(https://evil.example/bg.png)">
  <script>alert(2)</script>
  <foreignObject><iframe src="https://evil.example/frame"></iframe></foreignObject>
  <defs><linearGradient id="g"><stop offset="0%" stop-color="red"/></linearGradient></defs>
  <g onclick="alert(3)">
    <rect width="10" height="10" fill="url(https://evil.example/fill.svg#x)"/>
    <rect width="10" height="10" fill="url(#g)"/>
    <a href="javascript:alert(4)"><text>removed</text></a>
    <use href="https://evil.example/sprite.svg#x"/>
    <use href="#local"/>
    <image href="https://evil.example/img.png"/>
    <tool><script>alert(5)</script></tool>
  </g>
</svg>
```
"""
        article = self._article(source)
        lower = article.lower()
        self.assertIn('<figure class="mindmap">', article)
        self.assertIn("<svg", lower)
        for token in (
            "onload",
            "onclick",
            "evil.example",
            "javascript:",
            "<script",
            "<iframe",
            "<foreignobject",
            "<image",
            "url(https",
            "removed",
        ):
            self.assertNotIn(token, lower, f"SVG 危险内容未被清理：{token}\n{article}")
        self.assertIn('href="#local"', article)
        self.assertIn("url(#g)", article)

    def test_whitelist_keeps_safe_html_and_strips_attributes(self):
        source = """
# Title

**bold** [safe](https://example.com/a) <a href="#section">anchor</a>

<input type="checkbox" checked disabled onclick="alert(1)">
"""
        article = self._article(source)
        self.assertIn("<h1>Title</h1>", article)
        self.assertIn("<strong>bold</strong>", article)
        self.assertIn('href="https://example.com/a"', article)
        self.assertIn('href="#section"', article)
        self.assertIn("<input", article)
        self.assertNotIn("onclick", article.lower())

    def test_mixed_case_and_broken_markup_does_not_smuggle_script(self):
        source = """
<ScRiPt>alert(1)</sCrIpT>
<img src=x onerror=alert(2)>
<svg/onload=alert(3)>
<math><mtext><table><mglyph><style><!--</style><img title="--><img src=1 onerror=alert(4)>">
"""
        article = self._article(source)
        lower = article.lower()
        for token in ("<script", "onerror", "onload", "<svg", "<img src=1"):
            self.assertNotIn(token, lower, f"混合/畸形标记绕过清洗：{token}\n{article}")

    def test_colored_highlight_and_sup_sub(self):
        source = """
==默认== =={green}绿== =={blue}**蓝**== =={purple}紫== =={red}红== =={yellow}黄==
=={orange}橙== =={pink}粉== =={cyan}青== =={teal}青绿== =={lime}黄绿== =={indigo}靛蓝== =={brown}棕== =={gray}灰==

=={silver}未知==

H<sub>2</sub>O 与 x<sup>2</sup>

<mark class="mark-green" onclick="alert(1)">safe</mark>
<mark class="evil">stripped</mark>
"""
        article = self._article(source)
        self.assertIn("<mark>默认</mark>", article)
        self.assertIn('<mark class="mark-green">绿</mark>', article)
        self.assertIn('<mark class="mark-blue"><strong>蓝</strong></mark>', article)
        self.assertIn('<mark class="mark-purple">紫</mark>', article)
        self.assertIn('<mark class="mark-red">红</mark>', article)
        self.assertIn("<mark>黄</mark>", article)
        self.assertIn('<mark class="mark-orange">橙</mark>', article)
        self.assertIn('<mark class="mark-pink">粉</mark>', article)
        self.assertIn('<mark class="mark-cyan">青</mark>', article)
        self.assertIn('<mark class="mark-teal">青绿</mark>', article)
        self.assertIn('<mark class="mark-lime">黄绿</mark>', article)
        self.assertIn('<mark class="mark-indigo">靛蓝</mark>', article)
        self.assertIn('<mark class="mark-brown">棕</mark>', article)
        self.assertIn('<mark class="mark-gray">灰</mark>', article)
        self.assertIn("<mark>{silver}未知</mark>", article)
        self.assertIn("H<sub>2</sub>O", article)
        self.assertIn("x<sup>2</sup>", article)
        self.assertIn('<mark class="mark-green">safe</mark>', article)
        self.assertIn("<mark>stripped</mark>", article)
        self.assertNotIn("onclick", article.lower())
        self.assertNotIn('class="evil"', article)

    def test_nested_lists_render_as_nested(self):
        source = """
### 有序列表
1. Node.js
  1. Express
  2. Koa
  3. Sails
2. Go
3. Java

- A
  - B
    - C
- D

```text
1. a
  1. b
```
"""
        article = self._article(source)
        self.assertIn("<li>Node.js<ol>", article)
        self.assertIn("<li>Express</li>", article)
        self.assertIn("<li>Sails</li>", article)
        self.assertIn("<li>Go</li>", article)
        self.assertIn("<li>Java</li>", article)
        self.assertIn("<li>A<ul>", article)
        self.assertIn("<li>B<ul>", article)
        self.assertIn("<li>C</li>", article)
        self.assertIn("<li>D</li>", article)
        # 围栏代码块内的缩进列表样式文本保持原样，不被归一化或渲染为列表
        self.assertIn("1. a\n  1. b", article)


if __name__ == "__main__":
    unittest.main()
