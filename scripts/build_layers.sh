#!/usr/bin/env bash
# 构建两个 Lambda Layer。
# - cloudjian-common：只打包 python/cloudjian_common
# - cloudjian-lib：按 requirements.lock 校验 sha256 安装 wheel 到 build/python
# 运行环境需与函数一致：Linux x86_64 + Python 3.14。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMMIT="${GITHUB_SHA:-local}"
NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

COMMON_MANIFEST="${ROOT}/layers/cloudjian-common/python/cloudjian_common/_manifest.json"
cat > "${COMMON_MANIFEST}" <<EOF
{
  "layer": "cloudjian-common",
  "version": 1,
  "commit": "${COMMIT}",
  "built_at": "${NOW}"
}
EOF

LIB_DIR="${ROOT}/layers/cloudjian-lib/build"
rm -rf "${LIB_DIR}/python"
mkdir -p "${LIB_DIR}/python"

LOCK_FILE="${ROOT}/layers/cloudjian-lib/requirements.lock"
python -m pip install \
  --disable-pip-version-check \
  --no-compile \
  --only-binary=:all: \
  --no-deps \
  --require-hashes \
  --upgrade \
  --target "${LIB_DIR}/python" \
  --requirement "${LOCK_FILE}"

cat > "${LIB_DIR}/python/_lib_manifest.json" <<EOF
{
  "layer": "cloudjian-lib",
  "commit": "${COMMIT}",
  "built_at": "${NOW}",
  "packages": $(python -c "import json,pathlib;print(json.dumps([l.strip().split()[0] for l in pathlib.Path('${LOCK_FILE}').read_text().splitlines() if l.strip() and not l.lstrip().startswith('#')]))")
}
EOF

find "${LIB_DIR}/python" -name '__pycache__' -type d -prune -exec rm -rf {} +
find "${ROOT}/layers/cloudjian-common" -name '__pycache__' -type d -prune -exec rm -rf {} +

# cloudjian-pdf：Node 渲染层，只挂 cloudjian-pdf-render-api。
bash "${ROOT}/scripts/build_pdf_layer.sh"

echo "layers built: cloudjian-common, cloudjian-lib, cloudjian-pdf"
