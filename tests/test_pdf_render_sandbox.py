"""PDF 渲染边界回归测试（审计 P2 / PDF 渲染外部请求边界）。

覆盖：
- `_sanitize_svg`：根节点与子节点的 style / presentation attribute 外部 url(...) 剥离，
  本地 `url(#id)` 保留；on* 事件属性、外部 href、script/foreignObject 等标签丢弃；
- `build_html` 生成的 HTML 带 CSP（default-src 'none'，仅允许 CDN 公开图与 file: 层内资产）。

运行：python -m unittest discover -s tests -v
"""

from __future__ import annotations

import importlib.util
import sys
import types
import unittest
from pathlib import Path
from xml.etree import ElementTree as etree

ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT / "src" / "cloudjian-export-pdf_run"

# ---- stub 第三方依赖，使 render.py 可在无 markdown/bleach/pygments/defusedxml 的环境导入 ----
if "defusedxml" not in sys.modules:
    _defused = types.ModuleType("defusedxml")
    _defused.ElementTree = etree
    sys.modules["defusedxml"] = _defused
    sys.modules["defusedxml.ElementTree"] = etree

if "bleach" not in sys.modules:
    _bleach = types.ModuleType("bleach")
    _bleach.clean = lambda html, **kwargs: html
    sys.modules["bleach"] = _bleach

if "markdown" not in sys.modules:
    _md = types.ModuleType("markdown")
    _md.markdown = lambda *args, **kwargs: ""
    _bp = types.ModuleType("markdown.blockprocessors")
    _bp.BlockProcessor = object
    _ext = types.ModuleType("markdown.extensions")
    _ext.Extension = object
    _ip = types.ModuleType("markdown.inlinepatterns")
    _ip.InlineProcessor = object
    _ip.SimpleTagInlineProcessor = object
    _md.blockprocessors = _bp
    _md.extensions = _ext
    _md.inlinepatterns = _ip
    sys.modules["markdown"] = _md
    sys.modules["markdown.blockprocessors"] = _bp
    sys.modules["markdown.extensions"] = _ext
    sys.modules["markdown.inlinepatterns"] = _ip

if "pygments" not in sys.modules:
    _pyg = types.ModuleType("pygments")
    _fmt = types.ModuleType("pygments.formatters")

    class _HtmlFormatter:
        def __init__(self, *args, **kwargs):
            pass

        def get_style_defs(self, *args, **kwargs):
            return ""

    _fmt.HtmlFormatter = _HtmlFormatter
    _pyg.formatters = _fmt
    sys.modules["pygments"] = _pyg
    sys.modules["pygments.formatters"] = _fmt

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

_spec = importlib.util.spec_from_file_location("cj_pdf_render_mod", SRC_DIR / "render.py")
render = importlib.util.module_from_spec(_spec)
sys.modules["cj_pdf_render_mod"] = render
_spec.loader.exec_module(render)


MALICIOUS_SVG = """<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"
  style="background:url(https://evil.example/root-style)"
  fill="url(https://evil.example/root-fill)">
  <defs><linearGradient id="g"><stop offset="0"/></linearGradient></defs>
  <rect style="fill:url(https://evil.example/style)" fill="url(https://evil.example/fill)"
    filter="url(#g)" href="https://evil.example/href" onclick="alert(2)"/>
  <use href="#g"/>
  <script>alert(3)</script>
  <foreignObject><body xmlns="http://www.w3.org/1999/xhtml">x</body></foreignObject>
</svg>"""


class SanitizeSvgTest(unittest.TestCase):
    def test_external_urls_and_events_removed(self):
        out = render._sanitize_svg(MALICIOUS_SVG)
        self.assertTrue(out)
        for needle in (
            "evil.example",
            "onload",
            "onclick",
            "script",
            "foreignObject",
        ):
            self.assertNotIn(needle, out)
        # 本地片段引用保留（渐变 / filter）
        self.assertIn('filter="url(#g)"', out)
        self.assertIn('href="#g"', out)

    def test_root_style_and_presentation_attrs_cleaned(self):
        out = render._sanitize_svg(
            '<svg xmlns="http://www.w3.org/2000/svg" style="background:url(https://evil.example/x)">'
            '<rect fill="url(https://evil.example/y)" width="1"/></svg>'
        )
        self.assertNotIn("evil.example", out)
        self.assertNotIn("url(", out)

    def test_non_svg_root_rejected(self):
        self.assertEqual(render._sanitize_svg("<html><body>x</body></html>"), "")

    def test_csp_allows_only_cdn_images_and_local_assets(self):
        csp = render._csp("cdn.example.com")
        self.assertIn("default-src 'none'", csp)
        self.assertIn("img-src https://cdn.example.com data:", csp)
        self.assertIn("connect-src 'none'", csp)
        self.assertIn("font-src file:", csp)


if __name__ == "__main__":
    unittest.main()
