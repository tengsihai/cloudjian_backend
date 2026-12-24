"""GET /dirs 目录查询合法性与回归测试。

覆盖：
- query_all_active_dir_metas 只用分区键等值 Query 逐层遍历（DynamoDB Query 分区键不支持 begins_with）；
- GET /dirs?scope=mine 在笔记目录没有更深层 category 时不再触发非法 Query，返回 200 且 has_children 正确。
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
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

    class _StubKey:
        def __init__(self, *a, **k):
            pass

        def eq(self, *a, **k):
            return self

        def begins_with(self, *a, **k):
            return self

        def __and__(self, other):
            return self

    ddb_cond = types.ModuleType("boto3.dynamodb.conditions")
    ddb_cond.Key = _StubKey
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
from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


DIRS_LIST = _load_route("cj_dirs_list_byparent", "cloudjian-get-dirs_list")
OWNER = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"


class _Condition:
    def __init__(self, name: str, op: str, value: str):
        self.name = name
        self.op = op
        self.value = value


class _Key:
    """记录 Query 条件，供假表按真实 DynamoDB 语义校验。"""

    def __init__(self, name: str):
        self.name = name

    def eq(self, value: str) -> _Condition:
        return _Condition(self.name, "eq", value)

    def begins_with(self, value: str) -> _Condition:
        return _Condition(self.name, "begins_with", value)

    def __and__(self, other: _Condition) -> _Condition:
        return other


class _ValidationException(Exception):
    pass


class _ByParentTable:
    """最小 ByParent 假表：分区键只接受等值条件，begins_with 按 DynamoDB 语义报错。"""

    def __init__(self, items: list[dict[str, Any]]):
        self.items = list(items)
        self.conditions: list[_Condition] = []

    def query(self, **kwargs: Any) -> dict[str, Any]:
        condition = kwargs["KeyConditionExpression"]
        self.conditions.append(condition)
        if condition.op != "eq":
            raise _ValidationException("Query key condition not supported")
        matched = [item for item in self.items if item.get("gsi_parent_pk") == condition.value]
        matched.sort(key=lambda item: str(item.get("gsi_parent_sk") or ""))
        return {"Items": matched}


def _dir_row(owner: str, path: str) -> dict[str, Any]:
    parent = path.rsplit("/", 1)[0] if "/" in path else ""
    name = path.rsplit("/", 1)[-1]
    return {
        "pk": f"DIR#{owner}#{path}",
        "sk": "META",
        "owner_uuid": owner,
        "path": path,
        "name": name,
        "state": const.TARGET_ACTIVE,
        "gsi_parent_pk": f"OWNER#{owner}#PARENT#{parent}",
        "gsi_parent_sk": f"NAME#{name}",
        "created_at": 1,
        "updated_at": 2,
    }


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj: Any, name: str, value: Any) -> Any:
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class QueryAllActiveDirMetasTest(PatchCase):
    def test_walks_root_and_nested_dirs_with_partition_key_equality(self):
        table = _ByParentTable(
            [
                _dir_row(OWNER, "A"),
                _dir_row(OWNER, "B"),
                _dir_row(OWNER, "A/C"),
            ]
        )
        self.patch(ddbx, "Key", _Key)
        self.patch(ddbx, "_table_for", lambda env_name: table)

        metas = ddbx.query_all_active_dir_metas(OWNER)

        self.assertEqual([meta["path"] for meta in metas], ["A", "A/C", "B"])
        self.assertTrue(table.conditions)
        for condition in table.conditions:
            self.assertEqual(condition.name, "gsi_parent_pk")
            self.assertEqual(condition.op, "eq")
        queried = {condition.value for condition in table.conditions}
        self.assertEqual(
            queried,
            {
                f"OWNER#{OWNER}#PARENT#",
                f"OWNER#{OWNER}#PARENT#A",
                f"OWNER#{OWNER}#PARENT#A/C",
                f"OWNER#{OWNER}#PARENT#B",
            },
        )

    def test_handler_lists_mine_without_invalid_begins_with_query(self):
        table = _ByParentTable(
            [
                _dir_row(OWNER, "A"),
                _dir_row(OWNER, "B"),
                _dir_row(OWNER, "A/C"),
            ]
        )
        self.patch(ddbx, "Key", _Key)
        self.patch(ddbx, "_table_for", lambda env_name: table)
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER})
        self.patch(common, "dir_job_conflict", lambda owner, path: None)
        self.patch(common, "read_index_rows", lambda user, missing_ok=True: {})

        event = {"headers": {}, "rawQueryString": "scope=mine&sort=name&sort_dir=asc"}
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = DIRS_LIST.handler(event, None)

        self.assertEqual(response["statusCode"], 200)
        items = json.loads(response["body"])["body"]["items"]
        by_name = {item["name"]: item for item in items}
        self.assertEqual(set(by_name), {"A", "B"})
        self.assertTrue(by_name["A"]["has_children"])
        self.assertFalse(by_name["B"]["has_children"])
        self.assertTrue(all(condition.op == "eq" for condition in table.conditions))


if __name__ == "__main__":
    unittest.main()
