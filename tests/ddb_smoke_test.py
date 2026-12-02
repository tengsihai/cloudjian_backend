"""DynamoDB 笔记索引冒烟测试（moto，不连 AWS）。"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import boto3
from moto import mock_aws

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))

from cloudjian_common import common  # noqa: E402

TABLE = "cloudjian-notes"


def _create_table() -> None:
    client = boto3.client("dynamodb", region_name="ap-northeast-1")
    client.create_table(
        TableName=TABLE,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": name, "AttributeType": "S"}
            for name in (
                "pk",
                "sk",
                "gsi_owner_pk",
                "gsi_owner_sk",
                "gsi_category_pk",
                "gsi_category_sk",
                "gsi_public_pk",
                "gsi_public_sk",
            )
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "ByOwner",
                "KeySchema": [
                    {"AttributeName": "gsi_owner_pk", "KeyType": "HASH"},
                    {"AttributeName": "gsi_owner_sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "ByCategory",
                "KeySchema": [
                    {"AttributeName": "gsi_category_pk", "KeyType": "HASH"},
                    {"AttributeName": "gsi_category_sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "ByPublic",
                "KeySchema": [
                    {"AttributeName": "gsi_public_pk", "KeyType": "HASH"},
                    {"AttributeName": "gsi_public_sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    )


def _row(note_id: str, title: str, category: str, updated: int) -> dict:
    return {
        "note_id": note_id,
        "owner_uuid": "u-me",
        "title": title,
        "slug": note_id.lower(),
        "category_path": category,
        "tags": ["复盘"],
        "lang": "zh-CN",
        "visibility": "private",
        "state": "active",
        "version": 1,
        "created_at": updated,
        "updated_at": updated,
        "size_bytes": 10,
        "content_sha256": "x",
        "has_public_token": False,
        "active_share_count": 0,
    }


def main() -> None:
    os.environ["AWS_REGION"] = "ap-northeast-1"
    os.environ["NOTES_TABLE"] = TABLE
    os.environ["STORAGE_MODE"] = "ddb"
    with mock_aws():
        _create_table()
        common.append_index_row("u-me", _row("01JA", "旧笔记", "工作", 1000))
        common.append_index_row("u-me", _row("01JB", "新笔记", "工作", 2000))

        pointer = common.get_note_map("u-me", "01JB")
        assert pointer and pointer["state"] == "active", pointer
        assert pointer["category_path"] == "工作"

        assert common.find_note_owner("other", "01JB") == "u-me"
        assert common.get_note_row("u-me", "01JB")["title"] == "新笔记"

        rows, has_more, total = common.list_note_page("u-me", "", True, "updated", None, 1, 20)
        assert [row["note_id"] for row in rows] == ["01JB", "01JA"], rows
        assert has_more is False and total == 2

        first, has_more, total = common.list_note_page("u-me", "", True, "updated", None, 1, 1)
        assert [row["note_id"] for row in first] == ["01JB"]
        assert has_more is True and total == 2

        common.mark_index_deleted("u-me", "01JB")
        assert common.get_note_map("u-me", "01JB") is None

    print("ddb_smoke_test: PASSED")


if __name__ == "__main__":
    main()
