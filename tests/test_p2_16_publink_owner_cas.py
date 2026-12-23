"""P2-16 公开链接 owner 派生索引条件写回归测试。

撤销与在线创建/回滚都会读写 _owners/{user}.json；写侧必须带 If-Match/If-None-Match
并在冲突时重读重试，避免并发读改写丢失其他 token 条目。
"""

from __future__ import annotations

import sys
import types
import unittest
from pathlib import Path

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
from cloudjian_common import common, const  # noqa: E402


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches = []

    def patch(self, obj, name, value):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class RevokePublinkOwnerIndexCasTest(PatchCase):
    def test_owner_index_conflict_retries_and_preserves_concurrent_token(self):
        owner = "owner-1"
        token = "tok-old"
        self.patch(common, "active_index_generation", lambda owner_uuid: const.DEFAULT_INDEX_GENERATION)
        owner_key = common.publish_owner_key(owner)
        token_key = common.publish_key(token)
        now = 1_700_000_000_000

        token_record = {"token": token, "note_id": "n1", "owner_uuid": owner, "status": "active", "expires_at": None}
        owner_reads = [
            ({"owner_uuid": owner, "tokens": [{"token": token, "note_id": "n1", "status": "active"}]}, '"v1"'),
            (
                {
                    "owner_uuid": owner,
                    "tokens": [
                        {"token": token, "note_id": "n1", "status": "active"},
                        {"token": "tok-new", "note_id": "n2", "status": "active"},
                    ],
                },
                '"v2"',
            ),
        ]
        puts = []

        def get_json(key, missing_ok=False):
            if key == token_key:
                return dict(token_record), '"t1"'
            if key == owner_key:
                return owner_reads.pop(0)
            raise AssertionError(key)

        def put_json(key, value, if_match=None, if_none_match=False, **_kwargs):
            puts.append((key, dict(value), if_match, if_none_match))
            if key == token_key:
                return '"t2"'
            if key == owner_key and len([p for p in puts if p[0] == owner_key]) == 1:
                raise common.S3Conflict(key)
            return '"v3"'

        self.patch(common, "now_ms", lambda: now)
        self.patch(common, "get_json", get_json)
        self.patch(common, "put_json", put_json)
        self.patch(common, "clear_publish_by_note_index", lambda note_id, token=None: True)

        common.revoke_publink(owner, token, now=now)

        owner_puts = [p for p in puts if p[0] == owner_key]
        self.assertEqual(len(owner_puts), 2)
        self.assertEqual(owner_puts[0][2], '"v1"')
        self.assertEqual(owner_puts[1][2], '"v2"')
        tokens = {entry["token"]: entry["status"] for entry in owner_puts[1][1]["tokens"]}
        self.assertEqual(tokens, {token: "revoked", "tok-new": "active"})


if __name__ == "__main__":
    unittest.main()
