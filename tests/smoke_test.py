"""本地冒烟测试：moto 模拟 S3，按真实事件结构调用各 Lambda。

运行：python -I tests/smoke_test.py
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import time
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
os.environ["JOBS_WORKER_FUNCTION"] = "cloudjian-jobs-run-api"
os.environ["NOTES_TABLE"] = "cloudjian-notes"
os.environ["DIRS_TABLE"] = "cloudjian-dirs"
os.environ["SHARES_TABLE"] = "cloudjian-shares"
os.environ["JOBS_TABLE"] = "cloudjian-jobs"
os.environ["USERS_TABLE"] = "cloudjian-users"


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
                    "user_uuid": USER, "username": "someone", "username_lower": "someone", "email": None,
                    "role": "user", "status": "active", "must_change_password": False,
                    "password_changed_at": None, "created_at": now, "updated_at": now, "last_login_at": None,
                    "disabled_at": None, "disabled_by": None, "delete_job_id": None, "deleted_at": None,
                },
            ]
        )
        common.put_json(const.TEAM_CONFIG, {"schema_version": 1, "default_note_visibility": "private", "force_private": False, "version": 1, "updated_at": now, "updated_by": ADMIN})
        common.put_json(common.profile_key(ADMIN), {"schema_version": 1, "ui_lang": "zh-CN", "tz": "Asia/Tokyo", "theme": "light", "editor_mode": "ir", "list_sort": "updated", "page_size": 20, "version": 1, "updated_at": now})

        notes_create = load("cloudjian-post-notes_create")
        notes_list = load("cloudjian-get-notes_list")
        notes_get = load("cloudjian-get-notes_get")
        notes_save = load("cloudjian-put-notes_save")
        notes_delete = load("cloudjian-delete-notes_delete")
        versions_list = load("cloudjian-get-versions_list")
        versions_get = load("cloudjian-get-versions_get")
        trash_list = load("cloudjian-get-trash_list")
        dirs_create = load("cloudjian-post-dirs_create")
        dirs_list = load("cloudjian-get-dirs_list")
        shares_create = load("cloudjian-post-shares_create")
        shares_list = load("cloudjian-get-shares_list")
        search_query = load("cloudjian-get-search_query")
        profile_get = load("cloudjian-get-profile_get")
        profile_update = load("cloudjian-put-profile_update")
        assets_presign = load("cloudjian-post-assets_presign")
        assets_register = load("cloudjian-post-assets_register")
        assets_url = load("cloudjian-get-assets_url")
        assets_list = load("cloudjian-get-assets_list")
        exports_create = load("cloudjian-post-exports_create")

        status, payload = call(dirs_create, event(ADMIN, "POST", body={"path": "", "name": "工作"}))
        check(status == 201 and payload["body"]["path"] == "工作", "create dir")
        status, payload = call(dirs_list, event(ADMIN, "GET", query={"path": ""}))
        check(status == 200 and any(item["name"] == "工作" for item in payload["body"]["items"]), "list dirs")
        status, payload = call(dirs_create, event(ADMIN, "POST", body={"path": "工作", "name": "2026"}))
        check(status == 400 and payload.get("error_message") == "笔记本不支持嵌套", "reject nested dir")

        status, payload = call(
            notes_create,
            event(ADMIN, "POST", body={"title": "无笔记本", "category_path": "尚未创建", "content": "x"}),
        )
        check(status == 404 and payload.get("error_message") == "笔记本不存在", "create note in missing own dir 404")

        status, payload = call(
            notes_create,
            event(ADMIN, "POST", body={"title": "项目复盘", "category_path": "工作", "content": "# 复盘\n\n结论：先做最小闭环。", "tags": ["复盘"]}),
        )
        check(status == 201, "create note")
        note_id = payload["body"]["note_id"]
        check(len(note_id) == 26, "note id is ulid")

        status, payload = call(notes_list, event(ADMIN, "GET", query={"category_path": "工作"}))
        check(status == 200 and payload["body"]["items"][0]["title"] == "项目复盘", "list notes")

        status, payload = call(notes_get, event(ADMIN, "GET", params={"note_id": note_id}))
        check(status == 200 and "最小闭环" in payload["body"]["content"], "get note")
        etag = payload["_headers"].get("ETag")

        status, payload = call(notes_save, event(ADMIN, "PUT", params={"note_id": note_id}, body={"content": "# 复盘 v2"}, headers={"if-match": etag}))
        check(status == 200 and payload["body"]["version"] == 2, "save note")

        status, payload = call(versions_list, event(ADMIN, "GET", params={"note_id": note_id}, query={"page": "1"}))
        check(status == 200 and len(payload["body"]["items"]) == 1, "versions list")
        ts = str(payload["body"]["items"][0]["ts"])

        status, payload = call(versions_get, event(ADMIN, "GET", params={"note_id": note_id, "ts": ts}))
        check(status == 200 and "最小闭环" in payload["body"]["content"], "version get")

        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "复盘"}))
        check(status == 200 and payload["body"]["items"], "search")
        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "复盘", "page_size": "1"}))
        check(status == 200 and len(payload["body"]["items"]) <= 1, "search page_size honored")
        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "复盘", "page_size": "30"}))
        check(status == 400, "search page_size invalid rejected")

        status, payload = call(profile_get, event(ADMIN, "GET"))
        check(status == 200 and payload["body"]["page_size"] == 20, "profile get")
        etag = payload["_headers"].get("ETag")
        status, payload = call(profile_update, event(ADMIN, "PUT", body={"page_size": 50}, headers={"if-match": etag}))
        check(status == 200 and payload["body"]["page_size"] == 50, "profile update")
        status, payload = call(profile_get, event(USER, "GET"))
        check(status == 200 and payload["body"]["version"] == 0 and payload["body"]["theme"] == "system", "profile defaults when missing")
        status, payload = call(profile_update, event(USER, "PUT", body={"theme": "system"}))
        check(status == 200 and payload["body"]["version"] == 1 and payload["body"]["theme"] == "system", "profile accepts system theme")
        status, payload = call(profile_update, event(USER, "PUT", body={"theme": "dark"}))
        check(status == 200 and payload["body"]["version"] == 2 and payload["body"]["theme"] == "dark", "profile update theme")

        status, payload = call(shares_create, event(ADMIN, "POST", body={"target_type": "note", "target_note_id": note_id, "grantee": USER, "level": "read"}))
        check(status == 201, "share create")
        status, payload = call(notes_get, event(USER, "GET", params={"note_id": note_id}))
        shared_body = payload["body"]
        check(status == 200 and shared_body["title"] == "项目复盘", "grantee get shared note")
        check(
            shared_body.get("level") == "read"
            and shared_body.get("share_id")
            and shared_body.get("owner_name") == "admin"
            and shared_body.get("relative_path") is None
            and shared_body.get("share_root_name") is None
            and shared_body.get("category_path") == "工作",
            "shared note carries relative_path/share_id/owner_name/level",
        )
        status, payload = call(search_query, event(USER, "GET", query={"q": "复盘"}))
        shared_hit = payload["body"]["items"][0] if payload["body"]["items"] else {}
        check(
            status == 200 and shared_hit.get("origin") == "shared",
            "grantee search shared note",
        )
        check(
            shared_hit.get("level") == "read"
            and shared_hit.get("share_id")
            and shared_hit.get("relative_path") is None
            and shared_hit.get("share_root_name") is None
            and shared_hit.get("category_path") == "工作",
            "shared search hit carries path/share fields",
        )

        # 共享笔记本内新建笔记：必须带 share_id 定位共享根；不带 → 403
        call(dirs_create, event(ADMIN, "POST", body={"path": "", "name": "协作"}))
        status, payload = call(
            shares_create,
            event(ADMIN, "POST", body={"target_type": "dir", "target_dir": "协作", "grantee": USER, "level": "edit"}),
        )
        check(status == 201, "share dir to grantee")
        dir_share_id = payload["body"]["share_id"]

        # 共享面板过滤（04 /22 号文档）
        status, payload = call(
            shares_list,
            event(ADMIN, "GET", query={"scope": "outgoing", "target_type": "dir", "target_dir": "协作"}),
        )
        check(
            status == 200
            and payload["body"]["items"]
            and payload["body"]["items"][0]["grantee_uuid"] == USER
            and payload["body"]["items"][0]["grantee_name"] == "someone",
            "shares filter by dir with grantee fields",
        )
        status, payload = call(
            shares_list,
            event(ADMIN, "GET", query={"scope": "outgoing", "target_type": "note", "target_note_id": note_id}),
        )
        check(status == 200 and len(payload["body"]["items"]) == 1, "shares filter by note")
        status, payload = call(
            shares_list,
            event(ADMIN, "GET", query={"scope": "outgoing", "target_type": "dir", "target_note_id": note_id}),
        )
        check(status == 400, "shares filter mismatch rejected")

        status, payload = call(
            notes_create,
            event(USER, "POST", body={"title": "协作笔记", "category_path": "协作", "content": "by grantee", "share_id": dir_share_id}),
        )
        check(status == 201 and payload["body"].get("share_id") == dir_share_id, "grantee create note with share_id")
        collab_note_id = payload["body"]["note_id"]
        status, payload = call(notes_get, event(USER, "GET", params={"note_id": collab_note_id}))
        check(
            status == 200
            and payload["body"].get("level") == "edit"
            and payload["body"].get("relative_path") == ""
            and payload["body"].get("share_root_name") == "协作",
            "dir-share root note keeps empty relative_path with share_root_name",
        )
        status, payload = call(
            notes_create,
            event(USER, "POST", body={"title": "无共享根", "category_path": "协作", "content": "should fail"}),
        )
        check(status == 403, "create in shared dir without share_id forbidden")
        status, payload = call(
            notes_create,
            event(USER, "POST", body={"title": "错根", "category_path": "工作", "content": "x", "share_id": dir_share_id}),
        )
        check(status == 403, "share_id not matching category_path forbidden")

        # 共享树（04 /15 号文档）：roots → 展开真实子树 → 参数校验
        status, payload = call(dirs_list, event(USER, "GET", query={"scope": "shared"}))
        roots = payload["body"]["items"] if status == 200 else []
        check(
            status == 200
            and any(
                root["path"] == "协作"
                and root["relative_path"] == ""
                and root["share_root_name"] == "协作"
                and root["share_id"] == dir_share_id
                for root in roots
            ),
            "shared roots list",
        )
        check(
            any(root["type"] == "note" and root["relative_path"] is None for root in roots),
            "note-level share root has null relative_path",
        )
        collab_root = next(root for root in roots if root["path"] == "协作")
        status, payload = call(
            dirs_list,
            event(USER, "GET", query={"scope": "shared", "path": "协作", "share_id": collab_root["share_id"]}),
        )
        check(
            status == 200
            and any(
                item["type"] == "note"
                and item["relative_path"] == "协作笔记.md"
                and item["share_root_name"] == "协作"
                and item["level"] == "edit"
                for item in payload["body"]["items"]
            ),
            "shared subtree expansion with filename relative_path",
        )
        status, payload = call(dirs_list, event(USER, "GET", query={"scope": "shared", "path": "协作"}))
        check(status == 400, "shared path without share_id rejected")
        status, payload = call(
            dirs_list,
            event(USER, "GET", query={"scope": "shared", "path": "工作", "share_id": collab_root["share_id"]}),
        )
        check(status == 404, "path outside shared root rejected")

        status, payload = call(
            assets_presign,
            event(ADMIN, "POST", body={"note_id": note_id, "filename": "s.png", "content_type": "image/png", "size": 4}),
        )
        check(status == 200, "asset presign")
        key = payload["body"]["key"]
        asset_id = payload["body"]["asset_id"]
        common.put_bytes(key, b"\x89PNG", "image/png")
        head = common.head(key)
        status, payload = call(
            assets_register,
            event(ADMIN, "POST", body={"note_id": note_id, "asset_id": asset_id, "key": key, "etag": head["etag"], "size": 4, "content_type": "image/png"}),
        )
        check(status == 201 and payload["body"]["url"] == f"asset://{asset_id}", "asset register")
        status, payload = call(assets_url, event(ADMIN, "GET", params={"asset_id": asset_id}, query={"note_id": note_id}))
        check(status == 200 and payload["body"]["url"], "asset url")
        status, payload = call(assets_list, event(ADMIN, "GET", query={"note_id": note_id}))
        check(status == 200 and payload["body"]["items"][0]["asset_id"] == asset_id, "asset list")

        status, payload = call(exports_create, event(ADMIN, "POST", body={"note_id": note_id}))
        check(status == 200 and payload["body"]["download_url"], "export single note")
        exported_keys = [item["key"] for item in common.list_all(f"{const.EXPORTS}{ADMIN}/{note_id}-") if item["key"].endswith(".md")]
        check(bool(exported_keys), "single export object written")
        exported_text = common.get_object(exported_keys[-1])["body"].decode("utf-8")
        check("schema_version" not in exported_text, "single export has no frontmatter")

        # 他人公开笔记：设为 public + 写 publink，grantee 无共享也应搜到（origin=public）
        status, payload = call(
            notes_create,
            event(ADMIN, "POST", body={"title": "公开独有词", "category_path": "工作", "content": "公开正文 uniquepub"}),
        )
        check(status == 201, "create note to publish")
        pub_note_id = payload["body"]["note_id"]
        status, payload = call(notes_get, event(ADMIN, "GET", params={"note_id": pub_note_id}))
        pub_etag = payload["_headers"].get("ETag")
        pub_token = common.new_public_token()
        pub_fm = dict(
            {
                "schema_version": 1,
                "note_id": pub_note_id,
                "title": "公开独有词",
                "slug": "公开独有词",
                "category": "工作",
                "tags": [],
                "lang": "unknown",
                "visibility": "public",
                "public_token": pub_token,
                "version": 1,
                "created_at": common.now_ms(),
                "updated_at": common.now_ms(),
                "updated_by": ADMIN,
                "content_sha256": common.sha256_text("公开正文 uniquepub"),
            }
        )
        common.put_bytes(
            common.note_key(ADMIN, "工作", "公开独有词"),
            common.render_document(pub_fm, "公开正文 uniquepub").encode("utf-8"),
            "text/markdown; charset=utf-8",
            if_match=pub_etag,
            cache_control="private, no-store",
        )
        common.put_json(
            common.publish_key(pub_token),
            {"schema_version": 1, "token": pub_token, "note_id": pub_note_id, "owner_uuid": ADMIN, "status": "active", "created_at": common.now_ms(), "revoked_at": None, "visibility_job_id": None},
            if_none_match=True,
        )
        pub_rows = common.read_index_rows(ADMIN, missing_ok=True)
        pub_row = dict(pub_rows[pub_note_id])
        pub_row["visibility"] = "public"
        pub_row["has_public_token"] = True
        common.append_index_row(ADMIN, pub_row)
        common.write_public_search_upsert(pub_note_id, "公开独有词", [], "公开正文 uniquepub")
        status, payload = call(search_query, event(USER, "GET", query={"q": "独有词"}))
        check(
            status == 200 and payload["body"]["items"] and payload["body"]["items"][0]["origin"] == "public",
            "search finds others public note",
        )
        check(
            payload["body"]["items"][0].get("public_token") == pub_token,
            "public search returns public_token for /p/ jump",
        )

        # 标题与正文改词后，旧词的 posting 应被 update 段清掉
        status, payload = call(notes_get, event(ADMIN, "GET", params={"note_id": note_id}))
        etag = payload["_headers"].get("ETag")
        status, payload = call(
            notes_save,
            event(ADMIN, "PUT", params={"note_id": note_id}, body={"title": "迭代记录", "content": "hello 新内容"}, headers={"if-match": etag}),
        )
        check(status == 200, "save note with new words")
        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "复盘"}))
        check(status == 200 and payload["body"]["items"] == [], "old term removed from search")
        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "迭代"}))
        check(status == 200 and len(payload["body"]["items"]) == 1, "new term searchable")

        status, payload = call(notes_delete, event(ADMIN, "DELETE", params={"note_id": note_id}))
        check(status == 200 and payload["body"]["trashed"] is True, "delete note")
        status, payload = call(notes_list, event(ADMIN, "GET", query={"category_path": "工作"}))
        check(
            status == 200 and all(item["note_id"] != note_id for item in payload["body"]["items"]),
            "trashed note hidden",
        )
        status, payload = call(trash_list, event(ADMIN, "GET", query={"path": ""}))
        check(status == 200 and payload["body"]["total"] == 1, "trash list")
        status, payload = call(search_query, event(ADMIN, "GET", query={"q": "迭代"}))
        check(status == 200 and payload["body"]["items"] == [], "trashed note removed from search")

    print("all smoke checks passed")


if __name__ == "__main__":
    main()
