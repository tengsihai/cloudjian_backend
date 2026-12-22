"""P3-20 pyarrow 安全升级（PYSEC-2026-113 / CVE-2026-25087）回归测试。

- requirements.txt / requirements.lock 必须固定 pyarrow >= 23.0.1 且哈希与发布文件一致；
- 当前代码仅使用 pyarrow.parquet，不得引入存在漏洞的 IPC File Reader 调用；
- CI 在构建层后以真实 pyarrow 运行 Parquet 回归（zstd、schema metadata、列裁剪、读回一致）。
"""

from __future__ import annotations

import io
import re
import sys
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

if "botocore.exceptions" not in sys.modules:
    boto3_mod = types.ModuleType("boto3")
    boto3_mod.client = lambda *a, **k: None
    boto3_mod.resource = lambda *a, **k: None
    sys.modules["boto3"] = boto3_mod

    class _Key:
        def __init__(self, *a, **k):
            pass

        def eq(self, *a, **k):
            return self

        def begins_with(self, *a, **k):
            return self

    ddb_cond = types.ModuleType("boto3.dynamodb.conditions")
    ddb_cond.Key = _Key
    sys.modules["boto3.dynamodb"] = types.ModuleType("boto3.dynamodb")
    sys.modules["boto3.dynamodb.conditions"] = ddb_cond

    botocore = types.ModuleType("botocore")
    bc_config = types.ModuleType("botocore.config")

    class _Config:
        def __init__(self, *a, **k):
            pass

    bc_config.Config = _Config
    bc_exc = types.ModuleType("botocore.exceptions")

    class ClientError(Exception):
        def __init__(self, response=None, op=""):
            self.response = response or {}
            super().__init__(op)

    bc_exc.ClientError = ClientError
    sys.modules["botocore"] = botocore
    sys.modules["botocore.config"] = bc_config
    sys.modules["botocore.exceptions"] = bc_exc

sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))
from cloudjian_common import common  # noqa: E402

REQ = ROOT / "layers" / "cloudjian-lib" / "requirements.txt"
LOCK = ROOT / "layers" / "cloudjian-lib" / "requirements.lock"
LINE_RE = re.compile(r"^([A-Za-z0-9_.-]+)==([^\s]+) --hash=sha256:([0-9a-f]{64})$")
MIN_VERSION = (23, 0, 1)
EXPECTED_PYARROW = "23.0.1"
EXPECTED_HASH = "4982d71350b1a6e5cfe1af742c53dfb759b11ce14141870d05d9e540d13bc5d1"


def _version_tuple(value: str) -> tuple[int, ...]:
    return tuple(int(part) for part in value.split(".")[:3])


def _direct_requirements() -> dict[str, str]:
    result: dict[str, str] = {}
    for raw in REQ.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, version = line.split("==", 1)
        result[name] = version
    return result


def _locked_requirements() -> dict[str, tuple[str, str]]:
    result: dict[str, tuple[str, str]] = {}
    for raw in LOCK.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = LINE_RE.match(line)
        if match is None:
            raise AssertionError(f"lock 行格式非法：{line}")
        name, version, digest = match.groups()
        result[name] = (version, digest)
    return result


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj: Any, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class PyarrowUpgradeTest(PatchCase):
    def test_requirements_and_lock_pin_safe_version(self):
        direct = _direct_requirements()
        locked = _locked_requirements()
        self.assertIn("pyarrow", direct)
        self.assertEqual(direct["pyarrow"], EXPECTED_PYARROW)
        self.assertGreaterEqual(_version_tuple(direct["pyarrow"]), MIN_VERSION)
        self.assertIn("pyarrow", locked)
        lock_version, digest = locked["pyarrow"]
        self.assertEqual(lock_version, direct["pyarrow"])
        self.assertEqual(digest, EXPECTED_HASH)
        self.assertEqual(len(digest), 64)

    def test_code_does_not_use_ipc_file_reader(self):
        path_list = list((ROOT / "layers" / "cloudjian-common").rglob("*.py"))
        path_list += list((ROOT / "src").rglob("*.py"))
        self.assertTrue(path_list)
        for path in path_list:
            source = path.read_text(encoding="utf-8")
            for token in ("pyarrow.ipc", "RecordBatchFileReader", "PreBufferMetadata"):
                self.assertNotIn(token, source, f"{path} 不得使用漏洞所在 IPC File Reader 路径：{token}")

    def test_parquet_roundtrip_with_built_pyarrow(self):
        try:
            import pyarrow
            import pyarrow.parquet as pq
        except ImportError as exc:
            self.skipTest(f"pyarrow 未安装（CI 在构建层后用 PYTHONPATH 运行本测试）：{exc}")
        self.assertGreaterEqual(_version_tuple(pyarrow.__version__), MIN_VERSION)

        key = "search/test/segment.parquet"
        rows = [
            {"term": "alpha", "note_id": "note-1", "field": "title", "tf": 2, "op": "upsert"},
            {"term": "beta", "note_id": "note-2", "field": None, "tf": 1, "op": "delete"},
        ]
        store: dict[str, bytes] = {}
        self.patch(
            common,
            "put_bytes",
            lambda object_key, data, *args, **kwargs: store.__setitem__(object_key, data),
        )
        self.patch(common, "get_bytes", lambda object_key, missing_ok=False: store.get(object_key))

        common.write_parquet(key, rows)
        self.assertIn(key, store)

        parquet_file = pq.ParquetFile(io.BytesIO(store[key]))
        metadata = parquet_file.schema_arrow.metadata or {}
        self.assertEqual(metadata.get(b"cloudjian.schema_version"), b"1")
        self.assertEqual(parquet_file.metadata.row_group(0).column(0).compression.upper(), "ZSTD")
        self.assertEqual(set(common.parquet_columns(key) or []), {"term", "note_id", "field", "tf", "op"})

        self.assertEqual(common.read_parquet(key), rows)
        self.assertEqual(
            common.read_parquet(key, columns=["term", "missing_column", "op"]),
            [{"term": row["term"], "op": row["op"]} for row in rows],
        )
        self.assertEqual(common.read_parquet(key, columns=["missing_column"]), [])
        self.assertEqual(common.read_parquet("search/missing.parquet", missing_ok=True), [])
        with self.assertRaises(common.S3NotFound):
            common.read_parquet("search/missing.parquet")


if __name__ == "__main__":
    unittest.main()
