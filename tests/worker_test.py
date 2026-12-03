"""异步任务执行的本地冒烟测试（moto S3，worker 直接调用）。

运行：python -I tests/worker_test.py
"""

from __future__ import annotations

import importlib.util
import io
import json
import os
import sys
import time
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))
sys.path.insert(0, str(ROOT / "tests"))

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_DEFAULT_REGION", "ap-northeast-1")
os.environ.setdefault("AWS_REGION", "ap-northeast-1")
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")

from moto import mock_aws  # noqa: E402
import boto3  # noqa: E402

from cloudjian_common import common, const  # noqa: E402

ADMIN = "11111111-1111-4111-8111-111111111111"
USER = "22222222-2222-4222-8222-222222222222"
BUCKET = "cloudjian-test-bucket"
os.environ["DATA_BUCKET"] = BUCKET
os.environ["CDN_DOMAIN"] = "cdn.example.com"
os.environ["USER_POOL_ID"] = "pool"
os.environ["CLIENT_ID"] = "client"
os.environ["API_ID"] = "api"
os.environ["LAMBDA_ALIAS"] = "live"
os.environ["NOTES_TABLE"] = "cloudjian-notes"
os.environ["DIRS_TABLE"] = "cloudjian-dirs"
os.environ["SHARES_TABLE"] = "cloudjian-shares"
os.environ["JOBS_TABLE"] = "cloudjian-jobs"
os.environ["USERS_TABLE"] = "cloudjian-users"
os.environ["JOBS_WORKER_FUNCTION"] = "cloudjian-jobs-run-api"


def load(name: str):
    path = ROOT / "src" / name / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location("m_" + name.replace("-", "_"), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def event(sub: str, method: str = "GET", path: str = "/", params: dict | None = None, query: dict | None = None, body=None, headers: dict | None = None):
    now = int(time.time())
    raw_query = "&".join(f"{k}={v}" for k, v in (query or {}).items())
    return {
        "requestContext": {
            "requestId": "req-" + method,
            "http": {"method": method, "path": path},
            "authorizer": {"jwt": {"claims": {"sub": sub, "token_use": "access", "iat": str(now), "client_id": "client"}}},
        },
        "rawPath": path,
        "pathParameters": params or {},
        "rawQueryString": raw_query,
        "headers": headers or {},
        "body": json.dumps(body) if body is not None else None,
        "isBase64Encoded": False,
    }


def call(module, ev):
    result = module.handler(ev, None)
    payload = json.loads(result["body"]) if result.get("body") else {}
    payload["_headers"] = result.get("headers") or {}
    return result["statusCode"], payload


def run_worker(job_id: str, owner: str) -> None:
    worker = load("cloudjian-jobs_run")
    assert worker.handler({"job_id": job_id, "reason": "start", "user_uuid": owner}, None)["ok"]


def check(condition, label):
    if not condition:
        raise AssertionError(label)
    print("ok:", label)


def main() -> None:
    with mock_aws():
        boto3.client("s3", region_name="ap-northeast-1").create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "ap-northeast-1"}
        )
        from ddb_tables import create_all_tables

        create_all_tables()
        pool_id = boto3.client("cognito-idp", region_name="ap-northeast-1").create_user_pool(PoolName="cloudjian")["UserPool"]["Id"]
        os.environ["USER_POOL_ID"] = pool_id
        now = common.now_ms()
        common.write_registry(
            [
                {
                    "user_uuid": ADMIN, "username": "admin", "username_lower": "admin", "email": None,
                    "role": "admin", "status": "active", "must_change_password": False,
                    "password_changed_at": None, "created_at": now, "updated_at": now, "last_login_at": None,
                    "disabled_at": None, "disabled_by": None, "delete_job_id": None, "deleted_at": None,
                },
                {
                    "user_uuid": USER, "username": "u2", "username_lower": "u2", "email": None,
                    "role": "user", "status": "active", "must_change_password": False,
                    "password_changed_at": None, "created_at": now, "updated_at": now, "last_login_at": None,
                    "disabled_at": None, "disabled_by": None, "delete_job_id": None, "deleted_at": None,
                },
            ]
        )
        common.write_team_config({"schema_version": 1, "default_note_visibility": "private", "force_private": False, "version": 1, "updated_at": now, "updated_by": ADMIN}, expected_version=None)

        captured: list[tuple[str, str, str]] = []

        def fake_invoke(job_id: str, reason: str = "start", owner_uuid: str | None = None) -> None:
            captured.append((job_id, reason, owner_uuid or ""))

        common.invoke_job_worker = fake_invoke

        dirs_create = load("cloudjian-post-dirs_create")
        notes_create = load("cloudjian-post-notes_create")
        notes_get = load("cloudjian-get-notes_get")
        notes_delete = load("cloudjian-delete-notes_delete")
        dirs_move = load("cloudjian-post-dirs_move")
        dirs_delete = load("cloudjian-delete-dirs_delete")
        dirs_restore = load("cloudjian-post-dirs_restore")
        visibility = load("cloudjian-post-notes_visibility")
        public_note_get = load("cloudjian-get-public_note_get")
        purge = load("cloudjian-post-trash_purge")
        exports_create = load("cloudjian-post-exports_create")
        exports_get = load("cloudjian-get-exports_get")
        admin_delete = load("cloudjian-delete-admin_users_delete")
        jobs_get = load("cloudjian-get-jobs_get")

        def seed_dir(path: str) -> None:
            """直接写入历史嵌套目录，模拟禁止嵌套前已存在的数据。"""
            now = common.now_ms()
            common.write_dir_meta(
                ADMIN,
                path,
                {
                    "schema_version": const.SCHEMA_VERSION,
                    "path": path,
                    "name": path.rsplit("/", 1)[-1],
                    "description": None,
                    "created_at": now,
                    "updated_at": now,
                    "created_by": ADMIN,
                },
            )

        # ---- move_dir ----
        call(dirs_create, event(ADMIN, "POST", body={"path": "", "name": "工作"}))
        seed_dir("工作/项目A")
        call(dirs_create, event(ADMIN, "POST", body={"path": "", "name": "归档"}))
        call(notes_create, event(ADMIN, "POST", body={"title": "归档笔记", "category_path": "归档", "content": "archive"}))
        status, payload = call(
            notes_create,
            event(ADMIN, "POST", body={"title": "搬移测试", "category_path": "工作/项目A", "content": "move me"}),
        )
        check(status == 201, "create note for move")
        note_id = payload["body"]["note_id"]
        status, payload = call(
            dirs_move,
            event(ADMIN, "POST", body={"source_path": "工作/项目A", "target_path": "", "mode": "move"}),
        )
        check(status == 202, "trigger move_dir")
        move_job = payload["body"]["job_id"]
        run_worker(move_job, ADMIN)
        status, payload = call(notes_get, event(ADMIN, "GET", params={"note_id": note_id}))
        check(status == 200 and payload["body"]["category_path"] == "项目A", "moved note category")
        job = common.get_job(ADMIN, move_job)
        check(job["status"] == "done", "move_dir job done")
        status, payload = call(
            dirs_move,
            event(ADMIN, "POST", body={"source_path": "项目A", "target_path": "归档", "mode": "move"}),
        )
        check(status == 400 and payload.get("error_message") == "笔记本不支持嵌套", "reject move into notebook")

        # ---- trash_dir + restore_dir ----
        seed_dir("工作/项目B")
        call(notes_create, event(ADMIN, "POST", body={"title": "回收站", "category_path": "工作/项目B", "content": "trash me"}))
        status, payload = call(dirs_delete, event(ADMIN, "DELETE", body={"path": "工作/项目B"}))
        check(status == 202, "trigger trash_dir")
        trash_job = payload["body"]["job_id"]
        run_worker(trash_job, ADMIN)
        check(common.get_job(ADMIN, trash_job)["status"] == "done", "trash_dir job done")
        rows = common.read_index_rows(ADMIN)
        trashed_rows = [row for row in rows.values() if str(row.get("category_path") or "").startswith("工作/项目B")]
        check(trashed_rows and all(row.get("state") != const.TARGET_ACTIVE for row in trashed_rows), "notes trashed")

        status, payload = call(dirs_restore, event(ADMIN, "POST", body={"scope": "dir", "category_path": "工作/项目B"}))
        check(status == 202, "trigger restore_dir")
        restore_job = payload["body"]["job_id"]
        run_worker(restore_job, ADMIN)
        check(common.get_job(ADMIN, restore_job)["status"] == "done", "restore_dir job done")
        rows = common.read_index_rows(ADMIN)
        check(any(row.get("state") == const.TARGET_ACTIVE and row.get("category_path") == "工作/项目B" for row in rows.values()), "note restored")

        # ---- visibility ----
        status, payload = call(notes_create, event(ADMIN, "POST", body={"title": "公开", "category_path": "工作", "content": "public me"}))
        public_note_id = payload["body"]["note_id"]
        status, payload = call(visibility, event(ADMIN, "POST", params={"note_id": public_note_id}, body={"visibility": "public"}))
        check(status == 202, "trigger visibility")
        vis_job = payload["body"]["job_id"]
        run_worker(vis_job, ADMIN)
        check(common.get_job(ADMIN, vis_job)["status"] == "done", "visibility job done")
        note = common.get_note(ADMIN, public_note_id)
        token = note[1].get("public_token")
        check(note[1].get("visibility") == "public" and token, "note public")
        status, payload = call(public_note_get, event(None, "GET", params={"public_token": token}))
        check(status == 200 and payload["body"]["title"] == "公开", "public note read")
        public_postings, _scanned = common.read_public_search_postings(common.tokenize("公开", unique=True))
        check(public_note_id in public_postings, "public index written by visibility job")

        # ---- purge_note（先共享，验证 purge 会撤销共享）----
        shared_id = common.new_ulid()
        common.write_share_record(
            {
                "schema_version": 1, "share_id": shared_id, "owner_uuid": ADMIN, "owner_name": "admin",
                "grantee_uuid": USER, "grantee_name": "u2", "target_type": "note",
                "target_note_id": public_note_id, "target_dir": None, "level": "read",
                "status": "active", "created_at": common.now_ms(), "updated_at": common.now_ms(),
                "revoked_at": None, "revoked_by": None,
            },
        )
        status, payload = call(notes_delete, event(ADMIN, "DELETE", params={"note_id": public_note_id}))
        check(status == 200, "delete public note")
        status, payload = call(purge, event(ADMIN, "POST", body={"scope": "note", "note_ids": [public_note_id]}))
        check(status == 202, "trigger purge_note")
        purge_job = payload["body"]["job_id"]
        run_worker(purge_job, ADMIN)
        check(common.get_job(ADMIN, purge_job)["status"] == "done", "purge_note job done")
        check(common.get_note_map(ADMIN, public_note_id) is None, "note_map removed")
        check(common.get_object(common.trash_key(ADMIN, public_note_id), missing_ok=True) is None, "trash snapshot removed")
        revoked_share = common.get_share_record(ADMIN, shared_id)
        check(isinstance(revoked_share, dict) and revoked_share.get("status") == "revoked", "purge revokes shares")

        # ---- export_dir ----
        status, payload = call(exports_create, event(ADMIN, "POST", body={"category_path": "归档", "recursive": True}))
        check(status == 202, "trigger export_dir")
        export_job = payload["body"]["job_id"]
        run_worker(export_job, ADMIN)
        check(common.get_job(ADMIN, export_job)["status"] == "done", "export_dir job done")
        status, payload = call(exports_get, event(ADMIN, "GET", params={"job_id": export_job}))
        check(status == 200 and payload["body"]["download_url"], "export job download url")
        with zipfile.ZipFile(io.BytesIO(common.get_object(common.export_bundle_key(ADMIN, export_job))["body"])) as archive:
            exported_md = next(name for name in archive.namelist() if name.endswith(".md"))
            exported_text = archive.read(exported_md).decode("utf-8")
        check("archive" in exported_text and "schema_version" not in exported_text, "export has no frontmatter")

        # ---- 多选导出 ----
        status, payload = call(notes_create, event(ADMIN, "POST", body={"title": "多选 A", "category_path": "归档", "content": "alpha body"}))
        check(status == 201, "create note for multiselect")
        multi_note = payload["body"]["note_id"]
        status, payload = call(exports_create, event(ADMIN, "POST", body={"note_ids": [multi_note]}))
        check(status == 202, "trigger export note selection")
        selection_job = payload["body"]["job_id"]
        run_worker(selection_job, ADMIN)
        check(common.get_job(ADMIN, selection_job)["status"] == "done", "export selection job done")
        with zipfile.ZipFile(io.BytesIO(common.get_object(common.export_bundle_key(ADMIN, selection_job))["body"])) as archive:
            selected_md = next(name for name in archive.namelist() if name.endswith(".md"))
            selected_text = archive.read(selected_md).decode("utf-8")
        check("alpha body" in selected_text and "schema_version" not in selected_text, "selection export body only")

        # 单篇同步导出同样不带 Frontmatter
        status, payload = call(exports_create, event(ADMIN, "POST", body={"note_id": multi_note}))
        check(status == 200 and payload["body"]["download_url"], "export single note")
        single_keys = [item["key"] for item in common.list_all(f"{const.EXPORTS}{ADMIN}/{multi_note}-") if item["key"].endswith(".md")]
        check(bool(single_keys), "single export object written")
        single_text = common.get_object(single_keys[-1])["body"].decode("utf-8")
        check("alpha body" in single_text and "schema_version" not in single_text, "single export body only")

        # ---- delete_user ----
        call(notes_create, event(USER, "POST", body={"title": "u2 note", "category_path": "", "content": "u2"}))
        status, payload = call(
            admin_delete,
            event(ADMIN, "DELETE", params={"user_uuid": USER, "sub": USER}, body={"confirm": "u2"}),
        )
        check(status == 202, "trigger delete_user")
        delete_job = payload["body"]["job_id"]
        run_worker(delete_job, USER)
        check(common.registry_row(USER) is None, "registry row removed")
        status, payload = call(jobs_get, event(ADMIN, "GET", params={"job_id": delete_job}))
        check(status == 200 and payload["body"]["status"] == "done", "admin reads delete_user job")
        check(common.head(common.note_map_key(USER, "whatever")) is None, "user prefix cleaned")

        # ---- rebuild_index：删全量索引 + note_map 后重建 ----
        rebuild_trigger = load("cloudjian-post-admin_index_rebuild")
        common.delete_note_map(ADMIN, note_id)
        status, payload = call(rebuild_trigger, event(ADMIN, "POST", body={"user_uuid": ADMIN}))
        check(status == 202, "trigger rebuild_index")
        rb_job = payload["body"]["job_id"]
        run_worker(rb_job, ADMIN)
        check(common.get_job(ADMIN, rb_job)["status"] == "done", "rebuild job done")
        rebuilt_rows = common.read_index_rows(ADMIN, missing_ok=True)
        check(
            note_id in rebuilt_rows and rebuilt_rows[note_id].get("state") == const.TARGET_ACTIVE,
            "index rows rebuilt",
        )
        check(common.get_note_map(ADMIN, note_id) is not None, "note_map rebuilt")
        rb_result = common.get_job(ADMIN, rb_job).get("result") or {}
        check(int(rb_result.get("scanned") or 0) >= 1 and rb_result.get("users_done") == 1, "rebuild stats recorded")

    print("all worker checks passed")


if __name__ == "__main__":
    main()
