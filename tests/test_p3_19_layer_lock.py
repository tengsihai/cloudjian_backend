"""P3-19 Python Layer 完整锁文件回归测试。

requirements.lock 必须覆盖全部直接依赖与传递依赖，每项固定版本并带 sha256；
build_layers.sh 必须只按 lock 以 --require-hashes --no-deps 安装。
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "layers" / "cloudjian-lib" / "requirements.lock"
REQ = ROOT / "layers" / "cloudjian-lib" / "requirements.txt"
BUILD = ROOT / "scripts" / "build_layers.sh"

LINE_RE = re.compile(r"^([A-Za-z0-9_.-]+)==([^\s]+) --hash=sha256:([0-9a-f]{64})$")


def _requirements(path: Path) -> list[str]:
    result: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        result.append(line)
    return result


class LayerLockTest(unittest.TestCase):
    def test_lock_pins_every_package_with_sha256(self):
        lines = _requirements(LOCK)
        self.assertTrue(lines)
        seen: dict[str, str] = {}
        for line in lines:
            match = LINE_RE.match(line)
            self.assertIsNotNone(match, line)
            name, version, digest = match.groups()
            self.assertNotIn(name, seen)
            seen[name] = version
            self.assertGreaterEqual(len(digest), 64)

        direct = _requirements(REQ)
        for item in direct:
            self.assertIn("==", item)
            name, version = item.split("==", 1)
            self.assertIn(name, seen, f"lock 缺少直接依赖 {item}")
            self.assertEqual(seen[name], version)
        self.assertIn("webencodings", seen, "lock 缺少 bleach 传递依赖 webencodings")

    def test_build_installs_from_lock_with_require_hashes(self):
        script = BUILD.read_text(encoding="utf-8")
        self.assertIn("layers/cloudjian-lib/requirements.lock", script)
        self.assertIn("--require-hashes", script)
        self.assertIn("--no-deps", script)
        self.assertIn("--only-binary=:all:", script)
        self.assertNotIn("--requirement \"${ROOT}/layers/cloudjian-lib/requirements.txt\"", script)


if __name__ == "__main__":
    unittest.main()
