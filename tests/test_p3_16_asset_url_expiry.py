"""P3-16 图片 CDN 地址过期语义回归测试。

公开图片 URL 是普通 CDN 地址（无签名、无过期参数）：
- GET /assets/{asset_id}/url 与 POST /assets/urls 的 expires_at 必须为 null，不得伪造 future；
- POST /assets/register 返回的 expires_at 同样为 null。
"""

from __future__ import annotations

import contextlib
import importlib.util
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
from cloudjian_common import common, const  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


ASSET_URL_MOD = _load_route("cj_p3_16_assets_url", "cloudjian-get-assets_url")
ASSET_BATCH_MOD = _load_route("cj_p3_16_assets_batch_url", "cloudjian-post-assets_batch_url")
ASSET_REGISTER_MOD = _load_route("cj_p3_16_assets_register", "cloudjian-post-assets_register")

CDN_URL = "https://cdn.example.com/users/owner/assets/public/note/asset/s.png"


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class AssetUrlExpiryTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.owner_uuid = "owner-uuid-0001"
        self.note_id = common.new_ulid()
        self.asset_id = common.new_ulid()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": self.owner_uuid})
        self.patch(common, "find_note_owner", lambda user_uuid, note_id: self.owner_uuid)
        self.patch(
            common,
            "get_note_map",
            lambda owner, note_id, **kw: {"state": const.TARGET_ACTIVE, "category_path": ""},
        )
        self.patch(common, "require_note_access", lambda *a, **kw: None)
        self.patch(
            common,
            "asset_meta",
            lambda owner, asset_id: ({"state": "active", "owner_uuid": owner}, None),
        )
        self.patch(common, "asset_public_url", lambda owner, meta: CDN_URL)
        self.patch(common, "asset_url_for_meta", lambda owner, meta: CDN_URL)

    def test_single_asset_url_expires_at_is_null_not_fake_future(self):
        self.patch(common, "path_params", lambda event: {"asset_id": self.asset_id})
        self.patch(common, "parse_query", lambda event, code=None: {"note_id": self.note_id})
        self.patch(common, "ref_note_ids", lambda owner, asset_id: [self.note_id])

        response = ASSET_URL_MOD.logic({"headers": {}})

        self.assertEqual(response.status, 200)
        self.assertEqual(response.body, {"url": CDN_URL, "expires_at": None})
        self.assertIsNone(response.body["expires_at"])

    def test_batch_asset_urls_expires_at_is_null_not_fake_future(self):
        self.patch(
            common,
            "parse_json_body",
            lambda event: {"note_id": self.note_id, "asset_ids": [self.asset_id]},
        )
        self.patch(common, "read_refs", lambda owner: {"refs": {self.asset_id: [self.note_id]}})

        response = ASSET_BATCH_MOD.logic({"headers": {}})

        self.assertEqual(response.status, 200)
        self.assertEqual(response.body["failed"], [])
        self.assertEqual(
            response.body["items"],
            [{"asset_id": self.asset_id, "url": CDN_URL, "expires_at": None}],
        )
        self.assertIsNone(response.body["items"][0]["expires_at"])

    def test_register_response_expires_at_is_null(self):
        self.assertEqual(
            ASSET_REGISTER_MOD._public_body(self.asset_id, CDN_URL),
            {
                "asset_id": self.asset_id,
                "url": CDN_URL,
                "preview_url": CDN_URL,
                "expires_at": None,
            },
        )

        @contextlib.contextmanager
        def _guard(*args, **kwargs):
            yield

        self.patch(common, "rebuild_conflict", lambda owner: None)
        self.patch(common, "rebuild_write_guard", _guard)
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "asset_meta", lambda owner, asset_id: (None, None))
        self.patch(common, "asset_key_matches", lambda *a, **kw: True)
        self.patch(
            common,
            "head",
            lambda key: {"content_length": 10, "etag": "abc", "content_type": "image/png"},
        )
        self.patch(common, "now_ms", lambda: 1000)
        self.patch(common, "put_json", lambda *a, **kw: None)
        self.patch(common, "add_note_asset_ref", lambda *a, **kw: [self.note_id])
        self.patch(
            common,
            "parse_json_body",
            lambda event: {
                "note_id": self.note_id,
                "asset_id": self.asset_id,
                "key": f"users/{self.owner_uuid}/assets/public/{self.note_id}/{self.asset_id}/s.png",
                "etag": "abc",
                "size": 10,
                "content_type": "image/png",
            },
        )

        response = ASSET_REGISTER_MOD.logic({"headers": {}})

        self.assertEqual(response.status, 201)
        self.assertEqual(response.body["url"], CDN_URL)
        self.assertEqual(response.body["preview_url"], CDN_URL)
        self.assertIsNone(response.body["expires_at"])


if __name__ == "__main__":
    unittest.main()
