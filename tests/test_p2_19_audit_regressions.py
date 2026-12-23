"""P2/P3 审计修复回归测试（文件库/导出/恢复/凭据/删除期读/refs 并发）。

覆盖：
- 预签名 POST（assets/files）响应 method=POST + fields，并携带精确大小/类型约束；
- 文件库配额（presign 预检 + register 在 rebuild_write_guard 内权威复查）、分页、先删 DDB 再删 S3；
- admin_users_create 遇到 DDB 并发 409 ApiError 时回滚 Cognito 并透传 409；
- 子树导出嵌套目录图片相对路径深度、manifest planned/entries/skipped/failed 语义；
- restore_dir 保留已存在子目录元数据，只给缺失目录写回收站元数据；
- refs（delete_dir×save）并发 CAS 冲突重试不丢更新；
- 账号 deleting 期间公开/共享读入口即时隐藏（public/notes_list/dirs_list/search/files_url 表驱动）。
（bootstrap_admin 接管既有用户、PDF 真实依赖清洗、导出配额退还分别见 p3_18 / test_pdf_render_real_sanitization / p2_12。）
"""

from __future__ import annotations

import contextlib
import copy
import importlib.util
import io
import json
import sys
import threading
import types
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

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
from cloudjian_common import common, const, ddb, ddb_domains as ddbx  # noqa: E402


def _load(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "src" / relative / "lambda_funtion.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


FILES_PRESIGN = _load("cj_p2_19_files_presign", "cloudjian-post-files_presign")
ASSETS_PRESIGN = _load("cj_p2_19_assets_presign", "cloudjian-post-assets_presign")
FILES_REGISTER = _load("cj_p2_19_files_register", "cloudjian-post-files_register")
FILES_LIST = _load("cj_p2_19_files_list", "cloudjian-get-files_list")
FILES_DELETE = _load("cj_p2_19_files_delete", "cloudjian-delete-files_delete")
FILES_URL = _load("cj_p2_19_files_url", "cloudjian-get-files_url")
ADMIN_CREATE = _load("cj_p2_19_admin_create", "cloudjian-post-admin_users_create")
JOBS = _load("cj_p2_19_jobs_run", "cloudjian-jobs_run")
PUBLIC_GET = _load("cj_p2_19_public_get", "cloudjian-get-public_note_get")
NOTES_LIST = _load("cj_p2_19_notes_list", "cloudjian-get-notes_list")
DIRS_LIST = _load("cj_p2_19_dirs_list", "cloudjian-get-dirs_list")
SEARCH = _load("cj_p2_19_search", "cloudjian-get-search_query")

OWNER = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
CALLER = "caller-uuid-0001"
NOTE_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
NOTE_ID2 = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
FILE_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAX"
ASSET_A = "01ARZ3NDEKTSV4RRFFQ69G5FAY"
ASSET_B = "01ARZ3NDEKTSV4RRFFQ69G5FAZ"
JOB_ID = "01ARZ3NDEKTSV4RRFFQ69G5FB0"
OTHER_ID = "01ARZ3NDEKTSV4RRFFQ69G5FB1"
TOKEN = "A" * 22
NOW = 1_700_000_000_000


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

    def invoke(self, module, event):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = module.handler(event, None)
        return response

    @contextlib.contextmanager
    def _patched(self, *pairs):
        with contextlib.ExitStack() as stack:
            for obj, name, value in pairs:
                stack.enter_context(mock.patch.object(obj, name, value))
            yield


class FilesUploadRegressionTest(PatchCase):
    def test_files_presign_returns_post_fields_and_exact_conditions(self):
        calls: list[tuple[Any, ...]] = []
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(ddbx, "query_file_items", lambda owner: [])
        self.patch(common, "new_ulid", lambda: FILE_ID)
        self.patch(
            common,
            "presign_post",
            lambda key, content_type, size, expires=0: (
                calls.append((key, content_type, size, expires))
                or {"upload_url": "https://s3.example/upload", "fields": {"key": key, "Content-Type": content_type}}
            ),
        )
        event = {
            "headers": {},
            "body": json.dumps({"filename": "a.txt", "content_type": "text/plain; charset=utf-8", "size": 123}),
        }
        response = self.invoke(FILES_PRESIGN, event)
        self.assertEqual(response["statusCode"], 200)
        data = json.loads(response["body"])["body"]
        self.assertEqual(data["method"], "POST")
        self.assertEqual(data["fields"], {"key": data["key"], "Content-Type": "text/plain"})
        self.assertNotIn("headers", data)
        self.assertEqual(data["upload_url"], "https://s3.example/upload")
        self.assertEqual(data["file_id"], FILE_ID)
        self.assertEqual(data["key"], common.file_key(CALLER, FILE_ID, "a.txt"))
        self.assertEqual(calls, [(data["key"], "text/plain", 123, const.FILE_PRESIGN_SEC)])

    def test_assets_presign_returns_post_fields(self):
        calls: list[tuple[Any, ...]] = []
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(common, "find_note_owner", lambda user, note_id: OWNER)
        self.patch(common, "get_note_map", lambda owner, note_id: {"state": const.TARGET_ACTIVE, "category_path": ""})
        self.patch(common, "require_note_access", lambda *a, **k: None)
        self.patch(common, "get_note", lambda owner, note_id: (None, {"note_id": note_id}, "", "", None))
        self.patch(common, "count_note_assets", lambda owner, note_id: 0)
        self.patch(common, "new_ulid", lambda: ASSET_A)
        self.patch(
            common,
            "presign_post",
            lambda key, content_type, size, expires=0: (
                calls.append((key, content_type, size, expires))
                or {"upload_url": "https://s3.example/assets", "fields": {"key": key}}
            ),
        )
        event = {
            "headers": {},
            "body": json.dumps({"note_id": NOTE_ID, "filename": "p.png", "content_type": "image/png", "size": 456}),
        }
        response = self.invoke(ASSETS_PRESIGN, event)
        self.assertEqual(response["statusCode"], 200)
        data = json.loads(response["body"])["body"]
        self.assertEqual(data["method"], "POST")
        self.assertEqual(data["fields"], {"key": data["key"]})
        self.assertNotIn("headers", data)
        self.assertEqual(data["asset_id"], ASSET_A)
        self.assertEqual(data["key"], common.asset_object_key(OWNER, NOTE_ID, ASSET_A, "p.png"))
        self.assertEqual(calls, [(data["key"], "image/png", 456, const.ASSET_PRESIGN_SEC)])

    def test_files_presign_quota_blocks_before_presigning(self):
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(ddbx, "query_file_items", lambda owner: [{"size": const.MAX_FILE_TOTAL_BYTES_PER_USER}] * 1)
        self.patch(
            common,
            "presign_post",
            lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not presign over quota")),
        )
        event = {"headers": {}, "body": json.dumps({"filename": "a.txt", "size": 10})}
        response = self.invoke(FILES_PRESIGN, event)
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["FILE_QUOTA_EXCEEDED"][1])

    def test_files_register_rechecks_quota_under_write_guard(self):
        key = common.file_key(CALLER, FILE_ID, "a.txt")
        guard_events: list[str] = []
        puts: list[tuple[str, dict[str, Any]]] = []

        @contextlib.contextmanager
        def guard(owner):
            guard_events.append("enter")
            try:
                yield "token"
            finally:
                guard_events.append("exit")

        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(ddbx, "get_file_item", lambda file_id: None)
        self.patch(common, "head", lambda object_key: {"content_length": 5, "content_type": "text/plain"})
        self.patch(common, "rebuild_write_guard", guard)
        self.patch(ddbx, "query_file_items", lambda owner: [{"size": 10}] * const.MAX_FILE_COUNT_PER_USER)
        self.patch(ddbx, "put_file_item", lambda owner, meta: puts.append((owner, meta)))
        event = {
            "headers": {},
            "body": json.dumps({"file_id": FILE_ID, "filename": "a.txt", "key": key, "content_type": "text/plain", "size": 5}),
        }
        response = self.invoke(FILES_REGISTER, event)
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["FILE_QUOTA_EXCEEDED"][1])
        self.assertEqual(guard_events, ["enter", "exit"])
        self.assertEqual(puts, [])

    def test_files_list_uses_paging_and_returns_has_more(self):
        page_calls: list[tuple[str, int, int]] = []
        item = {"file_id": FILE_ID, "filename": "a.txt", "size": 5, "content_type": "text/plain", "created_at": 10}
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(
            ddbx,
            "query_file_items_page",
            lambda owner, page, page_size: (page_calls.append((owner, page, page_size)) or [item], True),
        )
        self.patch(
            ddbx,
            "query_file_items",
            lambda owner: (_ for _ in ()).throw(AssertionError("must not full-scan files")),
        )
        event = {"headers": {}, "rawQueryString": "page=2&page_size=50"}
        response = self.invoke(FILES_LIST, event)
        self.assertEqual(response["statusCode"], 200)
        data = json.loads(response["body"])["body"]
        self.assertEqual(data["page"], 2)
        self.assertEqual(data["page_size"], 50)
        self.assertTrue(data["has_more"])
        self.assertEqual([row["file_id"] for row in data["items"]], [FILE_ID])
        self.assertEqual(page_calls, [(CALLER, 2, 50)])

        self.patch(ddbx, "query_file_items_page", lambda *a, **k: (page_calls.append(("bad", 0, 0)) or [], False))
        bad = self.invoke(FILES_LIST, {"headers": {}, "rawQueryString": "page=1&page_size=30"})
        self.assertEqual(bad["statusCode"], 400)
        self.assertEqual(json.loads(bad["body"])["error_message"], const.ERRORS["FILE_PARAM_INVALID"][1])

    def test_files_delete_removes_metadata_before_object_and_soft_logs_s3_failure(self):
        order: list[str] = []
        soft: list[dict[str, Any]] = []

        @contextlib.contextmanager
        def guard(owner):
            order.append("guard_enter")
            try:
                yield "token"
            finally:
                order.append("guard_exit")

        meta = {"file_id": FILE_ID, "owner_uuid": CALLER, "storage_key": "users/x/files/a.txt"}

        def get_item(file_id):
            order.append("get")
            return meta

        def delete_object(key):
            order.append("s3_delete")
            raise RuntimeError("s3 unavailable")

        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(common, "path_params", lambda event: {"file_id": FILE_ID})
        self.patch(common, "rebuild_write_guard", guard)
        self.patch(ddbx, "get_file_item", get_item)
        self.patch(ddbx, "delete_file_item", lambda owner, file_id: order.append("ddb_delete"))
        self.patch(common, "delete", delete_object)
        self.patch(common, "record_soft_log", lambda **kw: soft.append(kw))
        response = FILES_DELETE.logic({"headers": {}})
        self.assertEqual(response.status, 204)
        self.assertEqual(order, ["guard_enter", "get", "ddb_delete", "guard_exit", "s3_delete"])
        self.assertEqual(soft, [{"file_object_delete_failed": "RuntimeError"}])

    def test_files_delete_ddb_failure_never_deletes_object(self):
        order: list[str] = []
        meta = {"file_id": FILE_ID, "owner_uuid": CALLER, "storage_key": "users/x/files/a.txt"}
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER})
        self.patch(common, "path_params", lambda event: {"file_id": FILE_ID})
        self.patch(ddbx, "get_file_item", lambda file_id: meta)
        self.patch(
            ddbx,
            "delete_file_item",
            lambda owner, file_id: (_ for _ in ()).throw(RuntimeError("ddb down")),
        )
        self.patch(common, "delete", lambda key: order.append("s3_delete"))
        with self.assertRaises(RuntimeError):
            FILES_DELETE.logic({"headers": {}})
        self.assertEqual(order, [])


class AdminUsersCreateRegressionTest(PatchCase):
    class _Cognito:
        def __init__(self):
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def admin_create_user(self, **kwargs):
            self.calls.append(("create", kwargs))
            return {"User": {"Attributes": [{"Name": "sub", "Value": OTHER_ID}]}}

        def admin_set_user_password(self, **kwargs):
            self.calls.append(("set_password", kwargs))
            return {}

        def admin_add_user_to_group(self, **kwargs):
            self.calls.append(("add_group", kwargs))
            return {}

        def admin_delete_user(self, **kwargs):
            self.calls.append(("delete", kwargs))
            return {}

    def _event(self):
        return {
            "headers": {},
            "body": json.dumps({"username": "newuser", "initial_password": "Abcd1234", "role": "member"}),
        }

    def test_ddb_conflict_api_error_rolls_back_cognito_and_preserves_409(self):
        cognito = self._Cognito()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": "admin"})
        self.patch(common, "user_pool_id", lambda: "pool")
        self.patch(common, "cognito", lambda: cognito)
        self.patch(common, "read_registry", lambda: [])
        self.patch(common, "create_user_records", lambda row: (_ for _ in ()).throw(common.ApiError(409, "USER_EXISTS")))
        response = self.invoke(ADMIN_CREATE, self._event())
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["USER_EXISTS"][1])
        self.assertIn("delete", [name for name, _ in cognito.calls])

    def test_unexpected_record_error_rolls_back_and_returns_cognito_error(self):
        cognito = self._Cognito()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": "admin"})
        self.patch(common, "user_pool_id", lambda: "pool")
        self.patch(common, "cognito", lambda: cognito)
        self.patch(common, "read_registry", lambda: [])
        self.patch(common, "create_user_records", lambda row: (_ for _ in ()).throw(RuntimeError("ddb down")))
        response = self.invoke(ADMIN_CREATE, self._event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["COGNITO_ERROR"][1])
        self.assertIn("delete", [name for name, _ in cognito.calls])


class ExportDepthAndManifestRegressionTest(PatchCase):
    def test_nested_subtree_zip_depth_and_manifest_counts(self):
        seen_urls: list[str] = []
        saved_json: list[tuple[str, Any]] = []
        saved_bytes: list[tuple[str, bytes]] = []
        asset_note_id = OTHER_ID
        asset_storage_key = f"users/{OWNER}/assets/public/{asset_note_id}/{ASSET_A}/pic.png"
        asset_meta = {"note_id": asset_note_id, "filename": "pic.png", "storage_key": asset_storage_key}
        notes = {
            NOTE_ID: (None, {"note_id": NOTE_ID, "category": "a/b", "slug": "slug"}, "body", "", '"e"'),
            NOTE_ID2: None,
        }

        def fake_replace(body, resolver):
            url = resolver(ASSET_A)
            seen_urls.append(url)
            return f"![x]({url})"

        class FakeS3:
            def create_multipart_upload(self, **kwargs):
                return {"UploadId": "upload-1"}

        self.patch(common, "s3", lambda: FakeS3())
        self.patch(common, "bucket", lambda: "bucket")
        self.patch(common, "get_note", lambda owner, note_id: notes.get(note_id))
        self.patch(common, "asset_meta", lambda owner, asset_id: (asset_meta, '"e"'))
        self.patch(common, "replace_asset_placeholders", fake_replace)
        self.patch(common, "get_object", lambda key, missing_ok=True: {"body": b"PNGDATA"})
        self.patch(common, "get_bytes", lambda key, missing_ok=True: b"")
        self.patch(common, "put_json", lambda key, value, **kw: saved_json.append((key, copy.deepcopy(value))))
        self.patch(common, "put_bytes", lambda key, data, *a, **k: saved_bytes.append((key, bytes(data))))
        self.patch(common, "head", lambda key: {"etag": '"e"'})
        self.patch(common, "list_all", lambda prefix, **kw: [])
        self.patch(common, "now_ms", lambda: 1234)

        job = {
            "job_id": JOB_ID,
            "scope": {"kind": "dir", "paths": ["a"], "recursive": True, "note_ids": [NOTE_ID, NOTE_ID2]},
        }
        processed, failed, done, result = JOBS._job_export(OWNER, job, None, JOBS._Budget(None))
        self.assertEqual((processed, failed, done), (2, [], False))
        self.assertEqual(seen_urls, [f"../public/{asset_note_id}/{ASSET_A}/pic.png"])
        state = result["cursor"]
        self.assertEqual((state["exported"], state["skipped"], state["failed"], state["plan_len"]), (1, 1, 0, 2))

        batch_docs = [value for key, value in saved_json if key.endswith(".json") and isinstance(value, dict) and "entries" in value]
        self.assertEqual(len(batch_docs), 1)
        entry_names = [entry[0] for entry in batch_docs[0]["entries"]]
        self.assertEqual(entry_names, ["b/slug.md", f"public/{asset_note_id}/{ASSET_A}/pic.png"])
        self.assertTrue(any("pending" in key for key, _ in saved_bytes))

        manifest: list[dict[str, Any]] = []
        self.patch(
            common,
            "put_json",
            lambda key, value, **kw: manifest.append(value) if key.endswith("_manifest.json") else None,
        )
        final_state = {**state, "phase": "finalize", "parts": [], "offset": 0, "seq": 0}
        processed, failed, done, final_result = JOBS._export_finalize(
            OWNER,
            final_state,
            "exports/u/job/bundle.zip",
            "exports/u/job/_manifest.json",
            f"exports/u/job/_zip/",
            {},
            JOBS._Budget(None),
        )
        self.assertEqual((processed, failed, done), (0, [], True))
        self.assertEqual(len(manifest), 1)
        self.assertEqual(
            {key: manifest[0][key] for key in ("planned", "entries", "skipped", "failed", "total_bytes")},
            {"planned": 2, "entries": 1, "skipped": 1, "failed": 0, "total_bytes": final_result["bytes"]},
        )
        self.assertEqual(manifest[0]["schema_version"], const.SCHEMA_VERSION)
        self.assertEqual(final_result["planned"], 2)
        self.assertEqual(final_result["entries"] if "entries" in final_result else final_result["exported"], 1)


class RestoreDirMetadataRegressionTest(PatchCase):
    def test_existing_subdir_metadata_preserved_and_missing_dir_restored_from_trash(self):
        trashed = [
            {"path": "a/b", "name": "b", "icon": "old-b", "description": "old-b-desc", "created_at": 100, "updated_at": 200},
            {"path": "a/new", "name": "new", "icon": "old-new", "description": "old-new-desc", "created_at": 300, "updated_at": 400},
        ]
        ensure_calls: list[tuple[Any, ...]] = []
        write_calls: list[dict[str, Any]] = []
        deleted_trash: list[str] = []

        def query_trashed(owner, generation=None):
            return [dict(item) for item in trashed]

        def delete_trashed(owner, path, generation=None):
            deleted_trash.append(path)
            trashed[:] = [item for item in trashed if item.get("path") != path]

        def write_meta(owner, path, meta, **kwargs):
            write_calls.append({"owner": owner, "path": path, "meta": dict(meta), "kwargs": dict(kwargs)})
            return "1"

        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "list_all", lambda prefix, **kw: [])
        self.patch(common, "list_all_dir_paths", lambda owner: ["c/b"])
        self.patch(common, "ensure_ancestor_dirs", lambda owner, path, created_by=None: ensure_calls.append((owner, path, created_by)))
        self.patch(common, "write_dir_meta", write_meta)
        self.patch(common, "now_ms", lambda: 5000)
        self.patch(ddbx, "query_trashed_dirs", query_trashed)
        self.patch(common, "delete_trashed_dir_meta", delete_trashed)
        job = {"scope": {"kind": "dir", "paths": ["a"], "target_path": "c"}}
        processed, failed, done, result = JOBS._job_restore_dir(OWNER, job, None, JOBS._Budget(None))
        self.assertEqual((processed, failed, done), (2, [], True))
        self.assertEqual(ensure_calls, [(OWNER, "c/new", OWNER)])
        self.assertEqual(len(write_calls), 1)
        self.assertEqual(write_calls[0]["path"], "c/new")
        self.assertEqual(write_calls[0]["meta"]["icon"], "old-new")
        self.assertEqual(write_calls[0]["meta"]["description"], "old-new-desc")
        self.assertEqual(write_calls[0]["kwargs"].get("state"), const.TARGET_ACTIVE)
        self.assertEqual(sorted(deleted_trash), ["a/b", "a/new"])
        self.assertEqual(result["cursor"].get("preexisting_dirs"), ["c/b"])


class RefsConcurrencyRegressionTest(PatchCase):
    class _Store:
        def __init__(self):
            self.mu = threading.Lock()
            self.doc: dict[str, Any] = {
                "schema_version": const.SCHEMA_VERSION,
                "refs": {ASSET_A: ["01ARZ3NDEKTSV4RRFFQ69G5FB2"], ASSET_B: [OTHER_ID]},
            }
            self.etag = '"e0"'
            self.version = 0
            self.reads = 0
            self.conflicts = 0
            self.barrier = threading.Barrier(2)

        def get_doc(self, key, missing_ok=False):
            with self.mu:
                result = (copy.deepcopy(self.doc), self.etag)
                first = self.reads < 2
                if first:
                    self.reads += 1
            if first:
                self.barrier.wait(timeout=5)
            return result

        def put_doc(self, key, value, if_match=None, if_none_match=False, **kwargs):
            with self.mu:
                if if_match is not None and if_match != self.etag:
                    self.conflicts += 1
                    raise common.S3Conflict(key)
                if if_none_match and self.doc is not None:
                    raise common.S3Conflict(key)
                self.doc = copy.deepcopy(value)
                self.version += 1
                self.etag = f'"e{self.version}"'
                return self.etag

    def test_delete_dir_release_and_save_sync_do_not_lose_ref_updates(self):
        store = self._Store()
        self.patch(common, "get_doc", store.get_doc)
        self.patch(common, "put_doc", store.put_doc)
        self.patch(common, "now_ms", lambda: 1000)
        note_del = "01ARZ3NDEKTSV4RRFFQ69G5FB2"
        note_save = "01ARZ3NDEKTSV4RRFFQ69G5FB3"
        content = (
            f"![img](https://cdn.example.com/users/{OWNER}/assets/public/"
            f"{note_save}/{ASSET_B}/image.png)"
        )
        start = threading.Barrier(2)
        errors: list[Exception] = []
        released: list[str] = []

        def save_thread():
            try:
                start.wait(timeout=5)
                common.sync_note_asset_refs(OWNER, note_save, content, generation="0")
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        def delete_thread():
            try:
                start.wait(timeout=5)
                released.extend(JOBS._release_note_asset_refs(OWNER, {note_del: [ASSET_A]}, generation="0"))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=save_thread), threading.Thread(target=delete_thread)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
            self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(released, [ASSET_A])
        self.assertGreaterEqual(store.conflicts, 1)
        self.assertEqual(store.doc["refs"], {ASSET_B: [OTHER_ID, note_save]})


class DeletingPeriodReadRegressionTest(PatchCase):
    @staticmethod
    def _registry(uid: str):
        if uid == OWNER:
            return {"user_uuid": OWNER, "username": "owner", "status": const.USER_STATUS_DELETING}
        return {"user_uuid": uid, "username": "caller", "status": const.USER_STATUS_ACTIVE}

    def _public_publink(self):
        return {
            "status": const.TARGET_ACTIVE,
            "expires_at": NOW + 60000,
            "owner_uuid": OWNER,
            "note_id": NOTE_ID,
            "token": TOKEN,
        }

    def _check_public(self):
        with self._patched(
            (common, "now_ms", lambda: NOW),
            (common, "client_ip", lambda event: "203.0.113.7"),
            (common, "path_params", lambda event: {"public_token": TOKEN}),
            (common, "consume_rate_limit", lambda *a, **k: (True, 1)),
            (common, "get_json", lambda key, missing_ok=False: (self._public_publink(), None)),
            (common, "registry_row", self._registry),
            (common, "get_note_map", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read note"))),
        ):
            response = self.invoke(PUBLIC_GET, {"headers": {}, "pathParameters": {"public_token": TOKEN}})
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["PUBLIC_NOTE_NOT_FOUND"][1])

    def _check_notes_list(self):
        share = {
            "owner_uuid": OWNER,
            "share_id": "share-1",
            "target_type": "note",
            "target_note_id": NOTE_ID,
            "status": const.TARGET_ACTIVE,
            "level": "read",
        }
        with self._patched(
            (common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER}),
            (common, "list_outgoing_shares", lambda uid: []),
            (common, "list_incoming_shares", lambda uid: [share]),
            (common, "registry_row", self._registry),
            (common, "read_index_rows", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read owner index"))),
        ):
            response = self.invoke(NOTES_LIST, {"headers": {}, "rawQueryString": "scope=shared"})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(json.loads(response["body"])["body"]["items"], [])

    def _check_dirs_list(self):
        share = {
            "owner_uuid": OWNER,
            "share_id": "share-1",
            "target_type": "dir",
            "target_dir": "a",
            "status": const.TARGET_ACTIVE,
            "level": "read",
        }
        with self._patched(
            (common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER}),
            (common, "list_incoming_shares", lambda uid: [share]),
            (common, "registry_row", self._registry),
            (common, "get_share_record", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read share"))),
            (common, "read_index_rows", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read owner index"))),
        ):
            response = self.invoke(DIRS_LIST, {"headers": {}, "rawQueryString": "scope=shared"})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(json.loads(response["body"])["body"]["items"], [])

    def _check_search(self):
        share = {
            "owner_uuid": OWNER,
            "share_id": "share-1",
            "target_type": "note",
            "target_note_id": NOTE_ID,
            "status": const.TARGET_ACTIVE,
            "level": "read",
        }
        publink = {
            "status": const.TARGET_ACTIVE,
            "expires_at": None,
            "owner_uuid": OWNER,
            "note_id": NOTE_ID,
            "token": TOKEN,
        }
        with self._patched(
            (common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER}),
            (common, "list_incoming_shares", lambda uid: [share]),
            (common, "registry_row", self._registry),
            (common, "get_share_record", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read share"))),
            (common, "read_search_postings", lambda owner, terms: ({}, {}, 0)),
            (common, "read_public_search_postings", lambda terms: ({NOTE_ID: {("hello", "body"): 1}}, 0)),
            (common, "publish_by_note_index_ready", lambda: True),
            (common, "read_publish_by_note_index", lambda note_id: {"token": TOKEN, "owner_uuid": OWNER}),
            (common, "get_json", lambda key, missing_ok=False: (publink, None)),
            (common, "read_index_rows", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read owner index"))),
            (common, "get_note", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read note"))),
        ):
            response = self.invoke(SEARCH, {"headers": {}, "rawQueryString": "q=hello"})
        self.assertEqual(response["statusCode"], 200)
        data = json.loads(response["body"])["body"]
        self.assertEqual(data["items"], [])
        self.assertEqual(data["total_hint"], 0)

    def _check_files_url(self):
        meta = {
            "file_id": FILE_ID,
            "owner_uuid": OWNER,
            "filename": "a.txt",
            "size": 1,
            "content_type": "text/plain",
            "storage_key": "users/x/files/a.txt",
            "created_at": 1,
        }
        with self._patched(
            (common, "auth_guard", lambda event, **kw: {"user_uuid": CALLER}),
            (common, "path_params", lambda event: {"file_id": FILE_ID}),
            (ddbx, "get_file_item", lambda file_id: meta),
            (common, "registry_row", self._registry),
            (common, "find_incoming_shares", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read shares"))),
            (ddb, "query_all_notes", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not scan notes"))),
            (common, "presign_get", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not presign"))),
        ):
            response = self.invoke(FILES_URL, {"headers": {}, "pathParameters": {"file_id": FILE_ID}})
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(json.loads(response["body"])["error_message"], const.ERRORS["FILE_NOT_FOUND"][1])

    def test_deleting_owner_reads_are_hidden_across_entries(self):
        entries = [
            ("public_note", self._check_public),
            ("notes_list_shared", self._check_notes_list),
            ("dirs_list_shared", self._check_dirs_list),
            ("search_shared_and_public", self._check_search),
            ("files_url", self._check_files_url),
        ]
        for name, check in entries:
            with self.subTest(entry=name):
                check()


if __name__ == "__main__":
    unittest.main()
