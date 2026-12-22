#!/usr/bin/env bash
# 构建 cloudjian-pdf 层：Node 渲染依赖、无头 Chromium、中文 / Emoji 字体与图表资产。
# 运行环境需与函数一致：Linux x86_64 + Node 24（CI 内执行）。
# 只服务 cloudjian-pdf-render-api，不挂任何 Python 函数。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC="${ROOT}/layers/cloudjian-pdf"
BUILD="${SRC}/build"
TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# 资产版本与校验和：升级时同步改这里，并确认 mermaid / katex 与前端 package.json 一致。
MERMAID_VERSION="11.17.2"
MERMAID_SHA256="6ad2f42c3fc26bbf9e45cbb6d11898972573ea52b33a5f4ff51952899f950ffd"
KATEX_VERSION="0.16.22"
KATEX_SHA256="e9e0d167db3175481cbadaff38e8d90b130f6a3ddb451a47e43c577fd511f365"
FONT_REGULAR_SHA256="2c76254f6fc379fddfce0a7e84fb5385bb135d3e399294f6eeb6680d0365b74b"
FONT_BOLD_SHA256="b5f0d1a190a7f9b43c310a8850630af12553df32c4c050543f9059732d9b4c0a"
EMOJI_FONT_SHA256="15671215ab769fdc7162a045d56fd7d7e477c51b04e6b3c761d914d8fdd6cc44"
OFL_SHA256="6a73f9541c2de74158c0e7cf6b0a58ef774f5a780bf191f2d7ec9cc53efe2bf2"
OFL_EMOJI_SHA256="500bb1ccf43df7bbb522112f9133a52b16e1c35e809632f5d8609b179152de5b"

fetch() {
  local url="$1" out="$2" sha="$3"
  curl -fsSL --retry 3 --retry-delay 2 -o "${out}" "${url}"
  echo "${sha}  ${out}" | sha256sum -c -
}

command -v node >/dev/null || { echo "node not found: cloudjian-pdf layer needs Node 24" >&2; exit 1; }
command -v npm >/dev/null || { echo "npm not found: cloudjian-pdf layer needs Node 24" >&2; exit 1; }
NODE_MAJOR="$(node -p 'process.versions.node.split(".")[0]')"
if [ "${NODE_MAJOR}" != "24" ]; then
  echo "cloudjian-pdf layer needs Node 24, found $(node --version)" >&2
  exit 1
fi

# 用独立 npmrc，避免构建机上的 proxy / 镜像配置影响产物。
export NPM_CONFIG_USERCONFIG="${TMP}/npmrc"
printf 'registry=https://registry.npmjs.org/\n' > "${NPM_CONFIG_USERCONFIG}"

rm -rf "${BUILD}"
mkdir -p "${BUILD}/nodejs" "${BUILD}/assets/katex/fonts" "${BUILD}/fonts"

# 1. Node 依赖（版本锁在 package-lock.json）
npm ci --prefix "${SRC}" --omit=dev --ignore-scripts --no-audit --no-fund
cp -R "${SRC}/node_modules" "${BUILD}/nodejs/node_modules"

# 2. Mermaid 与 KaTeX 资产
fetch "https://registry.npmjs.org/mermaid/-/mermaid-${MERMAID_VERSION}.tgz" "${TMP}/mermaid.tgz" "${MERMAID_SHA256}"
mkdir -p "${TMP}/mermaid"
tar -xzf "${TMP}/mermaid.tgz" -C "${TMP}/mermaid"
cp "${TMP}/mermaid/package/dist/mermaid.min.js" "${BUILD}/assets/mermaid.min.js"

fetch "https://registry.npmjs.org/katex/-/katex-${KATEX_VERSION}.tgz" "${TMP}/katex.tgz" "${KATEX_SHA256}"
mkdir -p "${TMP}/katex"
tar -xzf "${TMP}/katex.tgz" -C "${TMP}/katex"
cp "${TMP}/katex/package/dist/katex.min.js" "${BUILD}/assets/katex/katex.min.js"
cp "${TMP}/katex/package/dist/katex.min.css" "${BUILD}/assets/katex/katex.min.css"
cp "${TMP}/katex/package/dist/contrib/auto-render.min.js" "${BUILD}/assets/katex/auto-render.min.js"
cp -R "${TMP}/katex/package/dist/fonts/." "${BUILD}/assets/katex/fonts/"

# 3. 中文与 Emoji 字体（SIL OFL 1.1，许可随包）
fetch "https://raw.githubusercontent.com/notofonts/noto-cjk/main/Sans/OTF/SimplifiedChinese/NotoSansCJKsc-Regular.otf" "${BUILD}/fonts/NotoSansCJKsc-Regular.otf" "${FONT_REGULAR_SHA256}"
fetch "https://raw.githubusercontent.com/notofonts/noto-cjk/main/Sans/OTF/SimplifiedChinese/NotoSansCJKsc-Bold.otf" "${BUILD}/fonts/NotoSansCJKsc-Bold.otf" "${FONT_BOLD_SHA256}"
fetch "https://raw.githubusercontent.com/notofonts/noto-cjk/main/Sans/LICENSE" "${BUILD}/fonts/OFL.txt" "${OFL_SHA256}"
fetch "https://raw.githubusercontent.com/googlefonts/noto-emoji/main/2D/fonts/NotoColorEmoji.ttf" "${BUILD}/fonts/NotoColorEmoji.ttf" "${EMOJI_FONT_SHA256}"
fetch "https://raw.githubusercontent.com/googlefonts/noto-emoji/main/LICENSE" "${BUILD}/fonts/OFL-NotoEmoji.txt" "${OFL_EMOJI_SHA256}"

# 4. 清单：排障与校验用，运行期不读
if python3 -c 'pass' >/dev/null 2>&1; then
  PYTHON_BIN=python3
else
  PYTHON_BIN=python
fi
"${PYTHON_BIN}" - "${BUILD}/_pdf_manifest.json" "${MERMAID_VERSION}" "${KATEX_VERSION}" <<'PY'
import json
import os
import sys
from datetime import datetime, timezone

path, mermaid_version, katex_version = sys.argv[1:4]
manifest = {
    "layer": "cloudjian-pdf",
    "commit": os.environ.get("GITHUB_SHA", "local"),
    "built_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "node": os.popen("node --version").read().strip(),
    "packages": {
        "puppeteer-core": "26.1.0",
        "@sparticuz/chromium": "158.0.1",
    },
    "assets": {"mermaid": mermaid_version, "katex": katex_version},
    "fonts": ["NotoSansCJKsc-Regular.otf", "NotoSansCJKsc-Bold.otf", "NotoColorEmoji.ttf"],
}
with open(path, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, ensure_ascii=False, indent=2)
PY

find "${BUILD}" -name '__pycache__' -type d -prune -exec rm -rf {} +
echo "layer built: cloudjian-pdf ($(du -sh "${BUILD}" | cut -f1))"
