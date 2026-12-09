#!/usr/bin/env python3
"""清理迁移到 DynamoDB 后遗留的 S3 元数据对象。

只删除已经由 DynamoDB 接管、代码不再读写的旧对象；保留当前仍在使用的：
- publinks/{token}.json、publinks/_owners/
- users/{uuid}/assets/_refs.msgpack
- users/{uuid}/assets/by_asset/
- notes/、trash/、versions/、assets/public/、search/、exports/

默认 dry-run，只打印将要删除的数量和样例；确认后加 --apply。

用法：
    python scripts/cleanup_legacy_s3_metadata.py
    python scripts/cleanup_legacy_s3_metadata.py --apply

桶名从 SSM `/cloudjian/bucket` 读取；也可用 --bucket 显式指定。
"""

from __future__ import annotations

import argparse
import os
import sys
from collections import Counter
from pathlib import PurePosixPath

import boto3

DEFAULT_REGION = "ap-northeast-1"
TABLE_KEYS = [
    "dynamodb-notes-table",
    "dynamodb-dirs-table",
    "dynamodb-shares-table",
    "dynamodb-jobs-table",
    "dynamodb-users-table",
]
LEGACY_FILES = {
    "users/_registry.msgpack": "registry",
    "users/_share_inbox.msgpack": "share_inbox",
}
LEGACY_SUFFIXES = {
    "/index.msgpack": "note_index",
    "/index.delta.msgpack": "note_index_delta",
    "/profile.json": "profile",
    "/trash/_dirs.json": "trash_dirs",
}
LEGACY_SEGMENTS = {
    "/index.journals/": "note_index_journal",
    "/note_map/": "note_map",
    "/shares/": "shares",
    "/jobs/": "jobs",
}
LEGACY_BASENAME = ".dir_meta.json"


def ssm_value(client, name: str) -> str:
    return client.get_parameter(Name=name)["Parameter"]["Value"]


def classify(key: str) -> str | None:
    if key in LEGACY_FILES:
        return LEGACY_FILES[key]
    if not key.startswith("users/"):
        return None
    for suffix, kind in LEGACY_SUFFIXES.items():
        if key.endswith(suffix):
            return kind
    for segment, kind in LEGACY_SEGMENTS.items():
        if segment in key:
            return kind
    if PurePosixPath(key).name == LEGACY_BASENAME:
        return "dir_meta"
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", default=None, help="默认从 SSM /cloudjian/bucket 读取")
    parser.add_argument("--region", default=os.environ.get("AWS_REGION", DEFAULT_REGION))
    parser.add_argument("--apply", action="store_true", help="实际删除；不加只做 dry-run")
    args = parser.parse_args()

    ssm = boto3.client("ssm", region_name=args.region)
    bucket = args.bucket or ssm_value(ssm, "/cloudjian/bucket")

    # 旧对象只有在 DynamoDB 表已经存在时才可删除；表名也以 SSM 为准。
    dynamodb = boto3.client("dynamodb", region_name=args.region)
    tables = [ssm_value(ssm, f"/cloudjian/{key}") for key in TABLE_KEYS]
    for name in tables:
        dynamodb.describe_table(TableName=name)

    s3 = boto3.client("s3", region_name=args.region)
    counts: Counter[str] = Counter()
    samples: list[tuple[str, str]] = []
    batch: list[dict[str, str]] = []

    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix="users/"):
        for obj in page.get("Contents") or []:
            key = obj["Key"]
            kind = classify(key)
            if not kind:
                continue
            counts[kind] += 1
            if len(samples) < 20:
                samples.append((kind, key))
            batch.append({"Key": key})
            if args.apply and len(batch) == 1000:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
                batch.clear()
    if args.apply and batch:
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})

    total = sum(counts.values())
    mode = "已删除" if args.apply else "待删除（dry-run）"
    print(f"{mode}: {total} 个对象，bucket={bucket}")
    for kind, count in sorted(counts.items()):
        print(f"  {kind}: {count}")
    if samples:
        print("样例：")
        for kind, key in samples:
            print(f"  [{kind}] {key}")
    if not args.apply and total:
        print("确认无误后加 --apply 执行删除。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
