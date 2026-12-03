"""测试用 DynamoDB 表定义（moto）。"""

from __future__ import annotations

import boto3

NAMES = {
    "notes": "cloudjian-notes",
    "dirs": "cloudjian-dirs",
    "shares": "cloudjian-shares",
    "jobs": "cloudjian-jobs",
    "users": "cloudjian-users",
}


def _attrs(*names: str) -> list[dict]:
    return [{"AttributeName": name, "AttributeType": "S"} for name in names]


def _gsi(name: str, pk: str, sk: str) -> dict:
    return {
        "IndexName": name,
        "KeySchema": [
            {"AttributeName": pk, "KeyType": "HASH"},
            {"AttributeName": sk, "KeyType": "RANGE"},
        ],
        "Projection": {"ProjectionType": "ALL"},
    }


def create_all_tables() -> None:
    c = boto3.client("dynamodb", region_name="ap-northeast-1")
    base_keys = [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ]
    c.create_table(
        TableName=NAMES["notes"],
        BillingMode="PAY_PER_REQUEST",
        KeySchema=base_keys,
        AttributeDefinitions=_attrs(
            "pk", "sk", "gsi_owner_pk", "gsi_owner_sk",
            "gsi_category_pk", "gsi_category_sk",
            "gsi_public_pk", "gsi_public_sk",
        ),
        GlobalSecondaryIndexes=[
            _gsi("ByOwner", "gsi_owner_pk", "gsi_owner_sk"),
            _gsi("ByCategory", "gsi_category_pk", "gsi_category_sk"),
            _gsi("ByPublic", "gsi_public_pk", "gsi_public_sk"),
        ],
    )
    c.create_table(
        TableName=NAMES["dirs"],
        BillingMode="PAY_PER_REQUEST",
        KeySchema=base_keys,
        AttributeDefinitions=_attrs(
            "pk", "sk", "gsi_parent_pk", "gsi_parent_sk",
            "gsi_trash_pk", "gsi_trash_sk",
        ),
        GlobalSecondaryIndexes=[
            _gsi("ByParent", "gsi_parent_pk", "gsi_parent_sk"),
            _gsi("ByTrash", "gsi_trash_pk", "gsi_trash_sk"),
        ],
    )
    c.create_table(
        TableName=NAMES["shares"],
        BillingMode="PAY_PER_REQUEST",
        KeySchema=base_keys,
        AttributeDefinitions=_attrs(
            "pk", "sk", "gsi_owner_pk", "gsi_owner_sk",
            "gsi_grantee_pk", "gsi_grantee_sk",
        ),
        GlobalSecondaryIndexes=[
            _gsi("ByOwner", "gsi_owner_pk", "gsi_owner_sk"),
            _gsi("ByGrantee", "gsi_grantee_pk", "gsi_grantee_sk"),
        ],
    )
    for key in ("jobs", "users"):
        c.create_table(
            TableName=NAMES[key],
            BillingMode="PAY_PER_REQUEST",
            KeySchema=base_keys,
            AttributeDefinitions=_attrs("pk", "sk"),
        )
