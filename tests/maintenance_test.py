"""维护任务的本地冒烟测试（moto S3）。

运行：python -I tests/maintenance_test.py
"""

from __future__ import annotations

import importlib.util
import os
import sys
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

from cloudjian_common import common  # noqa: E402

ADMIN = "11111111-1111-4111-8111-111111111111"
USER = "22222222-2222-4222-8222-222222222222"
BUCKET = "cloudjian-test-bucket"
os.environ["DATA_BUCKET"] = BUCKET
os.environ["CDN_DOMAIN"] = "cdn.example.com"
os.environ["API_ID"] = "api"
os.environ["LAMBDA_ALIAS"] = "live"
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
        common.write_msgpack_rows(common.index_key(ADMIN), [])

        # 一条 active 共享 + 一条 revoked 共享
        for share_id, status in (("01M8AAAA000000000000000001", "active"), ("01M8AAAA000000000000000002", "revoked")):
            common.write_share_record(
                {
                    "schema_version": 1,
                    "share_id": share_id,
                    "owner_uuid": ADMIN,
                    "owner_name": "admin",
                    "grantee_uuid": USER,
                    "grantee_name": "someone",
                    "target_type": "dir",
                    "target_note_id": None,
                    "target_dir": "工作",
                    "level": "read",
                    "status": status,
                    "created_at": now,
                    "updated_at": now,
                    "revoked_at": now if status == "revoked" else None,
                    "revoked_by": None,
                }
            )

        maintenance = load("cloudjian-maintenance")
        result = maintenance.handler({"source": "aws.events", "task": "daily_reconcile", "schedule": "DailyReconcile"}, None)
        check(result["ok"] and result["status"] == "done", "daily_reconcile")
        rows = common.read_share_inbox()
        check(len(rows) == 1 and rows[0]["share_id"] == "01M8AAAA000000000000000001", "inbox rebuilt without revoked")

        # 造 2 个段并把阈值调到 2，验证段合并进 base
        maintenance.SEARCH_COMPACT_THRESHOLD = 2
        common.write_search_upsert(ADMIN, "01M8AAAA000000000000000003", "标题A", ["t1"], "正文甲")
        common.write_search_upsert(ADMIN, "01M8AAAA000000000000000004", "标题B", ["t2"], "正文乙")
        result = maintenance.handler({"source": "aws.events", "task": "daily_index_check", "schedule": "DailyIndexCheck"}, None)
        check(result["ok"] and result["status"] == "done", "daily_index_check")
        check(common.list_all(common.search_segments_prefix(ADMIN)) == [], "search segments compacted")
        postings, _snippets, scanned = common.read_search_postings(ADMIN, common.tokenize("标题", unique=True))
        check("01M8AAAA000000000000000003" in postings and scanned == 0, "postings merged into base")

        # 分词一致性抽查：自洽 → 0；写入正文没有的脏词 → 报 stale
        note_x = "01M8AAAA000000000000000010"
        title = "抽查标题"
        body = "抽查正文 hello123"
        fm = common.build_frontmatter(
            note_id=note_x, title=title, slug=title, category_path="", tags=["t1"],
            lang="zh-CN", visibility="private", public_token=None, version=1,
            created_at=now, updated_at=now, updated_by=ADMIN, body=body,
        )
        doc = common.render_document(fm, body)
        key = common.note_key(ADMIN, "", title)
        common.put_bytes(key, doc.encode("utf-8"), "text/markdown; charset=utf-8", cache_control="private, no-store")
        common.put_json(
            common.note_map_key(ADMIN, note_x),
            {"schema_version": 1, "note_id": note_x, "key": key, "category_path": "", "slug": title, "state": "active", "updated_at": now},
            if_none_match=True,
        )
        common.append_index_row(ADMIN, common.note_index_row(ADMIN, {"note_id": note_x, "slug": title, "category_path": ""}, fm, len(doc)))
        common.write_search_upsert(ADMIN, note_x, title, ["t1"], body)

        result = maintenance.handler({"source": "aws.events", "task": "daily_index_check", "schedule": "DailyIndexCheck"}, None)
        check(result["ok"] and result["summary"].get("search_term_diffs") == 0, f"search terms consistent got={result['summary'].get('search_term_diffs')} samples={result['summary'].get('samples')}")

        common.write_search_upsert(ADMIN, note_x, title, ["t1"], body + " 假词乙丙")
        result = maintenance.handler({"source": "aws.events", "task": "daily_index_check", "schedule": "DailyIndexCheck"}, None)
        check(result["summary"].get("search_term_diffs", 0) > 0, "stale search term detected")
        check(result["status"] == "partial", "term diffs -> partial")

        result = maintenance.handler({"source": "wrong", "task": "daily_reconcile"}, None)
        check(result["ok"] is False, "bad event rejected")

        # 公开索引段合并
        common.write_public_search_upsert("01M8AAAA000000000000000011", "公开标题", [], "公开正文")
        common.write_public_search_upsert("01M8AAAA000000000000000012", "公开标题二", [], "公开正文二")
        result = maintenance.handler({"source": "aws.events", "task": "daily_index_check", "schedule": "DailyIndexCheck"}, None)
        check(result["summary"].get("public_segments_compacted", 0) >= 2, "public index segments compacted")
        check(common.list_all(common.public_index_segments_prefix()) == [], "public index segments cleared")

    print("all maintenance checks passed")


if __name__ == "__main__":
    main()
