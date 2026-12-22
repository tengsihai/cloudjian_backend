"""P2-14 NoSuchBucket 配置错误回归测试。

NoSuchBucket 不得被当作对象不存在/404：
- 所有 S3 包装函数抛出 S3ConfigError；
- NoSuchKey/404 仍按 missing_ok 返回 None/默认值；
- 路由 dispatch 返回 500 INTERNAL_ERROR（不泄露桶名/key），日志码 S3_CONFIG_ERROR，
  并输出 EMF 指标 S3ConfigError。
"""

from __future__ import annotations

import contextlib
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
from botocore.exceptions import ClientError  # noqa: E402

SECRET_KEY = "users/01JCG4A9P3R5S7W9W1Y3Z5B7C1/notes/{{SECRET_note1}}.md"


def _client_error(code: str, status: int = 400) -> ClientError:
    return ClientError(
        {
            "Error": {"Code": code, "Message": f"error {code}"},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "TestOp",
    )


class FakeS3:
    def __init__(self, code: str, status: int = 400):
        self.code = code
        self.status = status
        self.calls: list[str] = []

    def _raise(self, op):
        self.calls.append(op)
        raise _client_error(self.code, self.status)

    def get_object(self, **kwargs):
        return self._raise("get_object")

    def head_object(self, **kwargs):
        return self._raise("head_object")

    def put_object(self, **kwargs):
        return self._raise("put_object")

    def delete_object(self, **kwargs):
        return self._raise("delete_object")

    def delete_objects(self, **kwargs):
        return self._raise("delete_objects")

    def copy_object(self, **kwargs):
        return self._raise("copy_object")

    def list_objects_v2(self, **kwargs):
        return self._raise("list_objects_v2")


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


class S3WrappersConfigErrorTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.fake = FakeS3("NoSuchBucket", 404)
        self.patch(common, "bucket", lambda: "{{SECRET_bucket_name}}")
        self.patch(common, "s3", lambda: self.fake)

    def assert_config_error(self, fn):
        with self.assertRaises(common.S3ConfigError) as ctx:
            fn()
        self.assertEqual(ctx.exception.code, "NoSuchBucket")
        self.assertNotIn("{{SECRET_bucket_name}}", str(ctx.exception))

    def test_all_wrappers_raise_config_error(self):
        self.assert_config_error(lambda: common.get_bytes(SECRET_KEY, missing_ok=True))
        self.assert_config_error(lambda: common.get_object(SECRET_KEY, missing_ok=True))
        self.assert_config_error(lambda: common.head(SECRET_KEY))
        self.assert_config_error(lambda: common.put_bytes(SECRET_KEY, b"x"))
        self.assert_config_error(lambda: common.put_json(SECRET_KEY, {"a": 1}))
        self.assert_config_error(lambda: common.delete(SECRET_KEY, missing_ok=True))
        self.assert_config_error(lambda: common.delete_many([SECRET_KEY]))
        self.assert_config_error(lambda: common.copy_object(SECRET_KEY, "dest"))
        self.assert_config_error(lambda: common.list_prefix("users/"))
        self.assert_config_error(lambda: common.list_all("users/"))
        self.assert_config_error(lambda: common.list_common_prefixes("users/"))
        self.assert_config_error(lambda: common.get_json(SECRET_KEY, missing_ok=True))
        self.assert_config_error(lambda: common.get_doc(SECRET_KEY, missing_ok=True))
        self.assertEqual(
            self.fake.calls,
            [
                "get_object",
                "get_object",
                "head_object",
                "put_object",
                "put_object",
                "delete_object",
                "delete_objects",
                "copy_object",
                "list_objects_v2",
                "list_objects_v2",
                "list_objects_v2",
                "get_object",
                "get_object",
            ],
        )


class S3NotFoundStillMissingTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(common, "bucket", lambda: "bucket")
        self.patch(common, "s3", lambda: FakeS3("NoSuchKey", 404))

    def test_no_such_key_is_not_config_error(self):
        self.assertIsNone(common.get_bytes(SECRET_KEY, missing_ok=True))
        self.assertIsNone(common.get_object(SECRET_KEY, missing_ok=True))
        self.assertIsNone(common.head(SECRET_KEY))
        self.assertEqual(common.get_json(SECRET_KEY, missing_ok=True), (None, None))
        common.delete(SECRET_KEY, missing_ok=True)
        with self.assertRaises(common.S3NotFound):
            common.get_bytes(SECRET_KEY, missing_ok=False)
        with self.assertRaises(common.S3NotFound):
            common.get_json(SECRET_KEY, missing_ok=False)


class DispatchConfigErrorTest(PatchCase):
    def _dispatch(self, logic):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = common.dispatch("test.route", {"headers": {}}, None, logic)
        lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        return response, lines[-1]

    def test_dispatch_maps_s3_config_error_to_500_with_metric(self):
        def logic(event):
            raise common.S3ConfigError("NoSuchBucket")

        response, log = self._dispatch(logic)
        self.assertEqual(response["statusCode"], 500)
        body = json.loads(response["body"])
        self.assertEqual(body["statuscode"], 500)
        self.assertNotIn("NoSuchBucket", response["body"])
        self.assertNotIn("bucket", response["body"].lower())
        self.assertEqual(log["status"], 500)
        self.assertEqual(log["error_code"], const.LOG_CODE_S3_CONFIG_ERROR)
        self.assertEqual(log["error_type"], "S3ConfigError")
        self.assertEqual(log["reason"], "s3_bucket_missing")
        self.assertEqual(log[const.METRIC_S3_CONFIG_ERROR], 1)
        self.assertIn(
            {"Name": const.METRIC_S3_CONFIG_ERROR, "Unit": "Count"},
            log["_aws"]["CloudWatchMetrics"][0]["Metrics"],
        )

    def test_dispatch_generic_error_does_not_emit_s3_config_metric(self):
        def logic(event):
            raise RuntimeError("boom")

        response, log = self._dispatch(logic)
        self.assertEqual(response["statusCode"], 500)
        self.assertNotEqual(log["error_code"], const.LOG_CODE_S3_CONFIG_ERROR)
        self.assertNotIn(const.METRIC_S3_CONFIG_ERROR, log)

    def test_dispatch_s3_wrapper_nosuchbucket_end_to_end(self):
        self.patch(common, "bucket", lambda: "{{SECRET_bucket_name}}")
        self.patch(common, "s3", lambda: FakeS3("NoSuchBucket", 404))

        def logic(event):
            common.get_object(SECRET_KEY, missing_ok=True)
            return common.ok({})

        response, log = self._dispatch(logic)
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(log["error_code"], const.LOG_CODE_S3_CONFIG_ERROR)
        self.assertEqual(log[const.METRIC_S3_CONFIG_ERROR], 1)
        self.assertNotIn("{{SECRET_bucket_name}}", json.dumps(log))


if __name__ == "__main__":
    unittest.main()
