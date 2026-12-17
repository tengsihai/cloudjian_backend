"""DynamoDB 笔记索引读写。

只负责 `cloudjian-notes` 表的单条读写与查询；权限、正文、搜索仍在各自模块。
表名从 `NOTES_TABLE` 环境变量读取，缺失即失败（与其它配置同口径）。
"""

from __future__ import annotations

import os
import unicodedata
from decimal import Decimal
from typing import Any, Iterable, Mapping

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError

from . import const

_resource: Any = None

_NOTE_META_SK = "META"
_NOTE_UPDATE_SKIP = frozenset({"pk", "sk", "active_share_count"})
_NOTE_UPDATE_REMOVE = ("links", "files", "trashed_at", "purge_after", "gsi_category_pk", "gsi_category_sk")


def _is_conditional_failure(exc: ClientError) -> bool:
    code = str((exc.response or {}).get("Error", {}).get("Code") or "")
    return code == "ConditionalCheckFailedException"


def _table_for(env_name: str) -> Any:
    global _resource
    if _resource is None:
        _resource = boto3.resource(
            "dynamodb",
            region_name=os.environ.get("AWS_REGION") or "ap-northeast-1",
            config=Config(
                retries={"max_attempts": 3, "mode": "standard"},
                connect_timeout=3,
                read_timeout=10,
            ),
        )
    name = os.environ.get(env_name)
    if not name:
        raise RuntimeError(f"{env_name} missing")
    return _resource.Table(name)


def _table() -> Any:
    return _table_for(const.ENV_NOTES_TABLE)


def _plain(value: Any) -> Any:
    """DynamoDB 返回值里的 Decimal 递归转成 int/float，保证可 JSON 序列化。"""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return value


def _note_key(owner_uuid: str, category_path: str, slug: str) -> str:
    relative = f"{const.NOTES}{category_path}/{slug}.md" if category_path else f"{const.NOTES}{slug}.md"
    return f"{const.USERS}{owner_uuid}/{relative}"


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def note_item_from_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """把 S3 index 行映射为 DynamoDB 项目；缺省字段按契约补默认值。"""
    note_id = str(row.get("note_id") or "")
    owner_uuid = str(row.get("owner_uuid") or "")
    category_path = str(row.get("category_path") if row.get("category_path") is not None else "")
    slug = str(row.get("slug") or "")
    updated_at = _int(row.get("updated_at"))
    state = str(row.get("state") or const.TARGET_ACTIVE)
    title = str(row.get("title") or "")

    item: dict[str, Any] = {
        "pk": f"NOTE#{note_id}",
        "sk": _NOTE_META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "note_id": note_id,
        "owner_uuid": owner_uuid,
        "title": title,
        "title_fold": unicodedata.normalize("NFC", title).casefold(),
        "slug": slug,
        "category_path": category_path,
        "tags": [str(tag) for tag in (row.get("tags") or [])],
        "lang": str(row.get("lang") or "unknown"),
        "state": state,
        "version": _int(row.get("version"), 1),
        "created_at": _int(row.get("created_at")),
        "updated_at": updated_at,
        "size_bytes": _int(row.get("size_bytes")),
        "content_sha256": str(row.get("content_sha256") or ""),
        "has_public_token": bool(row.get("has_public_token")),
        "active_share_count": _int(row.get("active_share_count")),
        "key": str(row.get("key") or _note_key(owner_uuid, category_path, slug)),
        "gsi_owner_pk": f"USER#{owner_uuid}",
        "gsi_owner_sk": f"UPDATED#{updated_at:013d}#{note_id}",
    }
    if row.get("links") is not None:
        item["links"] = [str(target) for target in (row.get("links") or [])]
    if row.get("files") is not None:
        item["files"] = [str(file_id) for file_id in (row.get("files") or [])]
    if state == const.TARGET_ACTIVE:
        item["gsi_category_pk"] = f"USER#{owner_uuid}#CAT#{category_path}"
        item["gsi_category_sk"] = item["gsi_owner_sk"]
    for name in ("trashed_at", "purge_after"):
        value = row.get(name)
        if value is not None:
            item[name] = _int(value)
    return {name: value for name, value in item.items() if value is not None}


def note_row_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    """DynamoDB 项目 → 与 S3 index 行同形的 dict（去掉主键/GSI 键）。"""
    skip = {
        "pk",
        "sk",
        "gsi_owner_pk",
        "gsi_owner_sk",
        "gsi_category_pk",
        "gsi_category_sk",
        "title_fold",
    }
    row = {name: value for name, value in item.items() if name not in skip}
    for name in ("version", "created_at", "updated_at", "size_bytes", "active_share_count", "trashed_at", "purge_after"):
        if name in row and isinstance(row[name], Decimal):
            row[name] = int(row[name])
    row["tags"] = [str(tag) for tag in (row.get("tags") or [])]
    if "links" in row:
        row["links"] = [str(target) for target in (row.get("links") or [])]
    if "files" in row:
        row["files"] = [str(file_id) for file_id in (row.get("files") or [])]
    row["has_public_token"] = bool(row.get("has_public_token"))
    return row


def note_pointer_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "note_id": str(item.get("note_id") or ""),
        "key": str(item.get("key") or ""),
        "category_path": str(item.get("category_path") if item.get("category_path") is not None else ""),
        "slug": str(item.get("slug") or ""),
        "state": str(item.get("state") or const.TARGET_ACTIVE),
        "updated_at": _int(item.get("updated_at")),
    }


def get_note_item(note_id: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table().get_item(
        Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return item if isinstance(item, dict) else None


def put_note_row(row: Mapping[str, Any]) -> None:
    """整行覆盖写笔记项；仅索引重建/修复使用，在线写路径用 create_note_item / update_note_item。"""
    if str(row.get("state") or "") == const.TARGET_DELETED:
        delete_note_item(str(row.get("note_id") or ""))
        return
    item = note_item_from_row(row)
    if not item.get("note_id"):
        return
    _table().put_item(Item=item)


def create_note_item(row: Mapping[str, Any]) -> bool:
    """条件新建笔记项：PutItem + attribute_not_exists(pk)；已存在返回 False。"""
    item = note_item_from_row(row)
    if not item.get("note_id"):
        return False
    try:
        _table().put_item(Item=item, ConditionExpression="attribute_not_exists(pk)")
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def update_note_item(row: Mapping[str, Any], expected_version: int | None = None) -> bool:
    """单行条件更新笔记项：UpdateItem，不整行覆盖、不触碰 active_share_count。

    条件：行必须存在；expected_version 给出时要求 version = :expected（乐观锁）。
    新行中缺省的可选字段（links/files/trashed_at/purge_after/gsi_category_*）会被 REMOVE。
    返回 False 表示条件未命中（行不存在或版本已变化）。
    """
    item = note_item_from_row(row)
    if not item.get("note_id"):
        return False
    attr_names: dict[str, str] = {}
    attr_values: dict[str, Any] = {}
    set_parts: list[str] = []
    for index, (field, value) in enumerate(item.items()):
        if field in _NOTE_UPDATE_SKIP:
            continue
        name_key = f"#s{index}"
        value_key = f":s{index}"
        attr_names[name_key] = field
        attr_values[value_key] = value
        set_parts.append(f"{name_key} = {value_key}")
    remove_parts: list[str] = []
    for index, field in enumerate(_NOTE_UPDATE_REMOVE):
        if field in item:
            continue
        name_key = f"#r{index}"
        attr_names[name_key] = field
        remove_parts.append(name_key)
    expressions: list[str] = []
    if set_parts:
        expressions.append("SET " + ", ".join(set_parts))
    if remove_parts:
        expressions.append("REMOVE " + ", ".join(remove_parts))
    if not expressions:
        return False
    clauses = ["attribute_exists(pk)"]
    if expected_version is not None:
        attr_names["#c_version"] = "version"
        attr_values[":c_version"] = int(expected_version)
        clauses.append("#c_version = :c_version")
    try:
        _table().update_item(
            Key={"pk": f"NOTE#{item['note_id']}", "sk": _NOTE_META_SK},
            UpdateExpression=" ".join(expressions),
            ConditionExpression=" AND ".join(clauses),
            ExpressionAttributeNames=attr_names,
            ExpressionAttributeValues=attr_values,
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def add_note_share_count(note_id: str, delta: int) -> bool:
    """单篇共享计数增减：UpdateItem ADD active_share_count :delta（条件 attribute_exists(pk)）。"""
    if not note_id or not delta:
        return False
    try:
        _table().update_item(
            Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_META_SK},
            UpdateExpression="ADD active_share_count :delta",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues={":delta": int(delta)},
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def delete_note_item(note_id: str) -> None:
    if not note_id:
        return
    _table().delete_item(Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_META_SK})


def delete_notes_for_owner(owner_uuid: str) -> None:
    items = query_all_notes(owner_uuid)
    if not items:
        return
    with _table().batch_writer() as batch:
        for item in items:
            batch.delete_item(Key={"pk": item.get("pk"), "sk": item.get("sk")})


def _batch_delete_keys(table: Any, keys: Iterable[Mapping[str, Any]]) -> int:
    """去重后通过 batch_writer（自动重试 UnprocessedItems）幂等删除主键项。"""

    unique: dict[tuple[str, str], dict[str, Any]] = {}
    for key in keys:
        pk = key.get("pk")
        sk = key.get("sk")
        if pk is None or sk is None:
            continue
        unique[(str(pk), str(sk))] = {"pk": pk, "sk": sk}
    if not unique:
        return 0
    with table.batch_writer() as batch:
        for key in unique.values():
            batch.delete_item(Key=key)
    return len(unique)


def delete_notes_for_owner_batch(owner_uuid: str, limit: int = 100) -> int:
    """按 ByOwner GSI 取一批笔记项并批量幂等删除；返回本批处理条数（0 表示已清空）。"""

    items, _ = query_notes(owner_uuid, None, max(1, int(limit)), None)
    keys = [
        {"pk": item.get("pk"), "sk": item.get("sk")}
        for item in items
        if item.get("pk") is not None and item.get("sk") is not None
    ]
    return _batch_delete_keys(_table(), keys)


def query_notes(
    owner_uuid: str,
    category_path: str | None = None,
    limit: int | None = None,
    exclusive_start_key: Mapping[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """按 owner（可选按笔记本）查询；SK 为 UPDATED#，默认按更新时间倒序。"""
    kwargs: dict[str, Any] = {"ScanIndexForward": False}
    if category_path is not None:
        kwargs["IndexName"] = "ByCategory"
        kwargs["KeyConditionExpression"] = Key("gsi_category_pk").eq(
            f"USER#{owner_uuid}#CAT#{category_path}"
        )
    else:
        kwargs["IndexName"] = "ByOwner"
        kwargs["KeyConditionExpression"] = Key("gsi_owner_pk").eq(f"USER#{owner_uuid}")
    if limit is not None:
        kwargs["Limit"] = max(1, int(limit))
    if exclusive_start_key:
        kwargs["ExclusiveStartKey"] = exclusive_start_key
    response = _table().query(**kwargs)
    items = response.get("Items") or []
    last_key = response.get("LastEvaluatedKey")
    return [item for item in items if isinstance(item, dict)], last_key


def query_all_notes(owner_uuid: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    for _ in range(50):
        items, start = query_notes(owner_uuid, None, None, start)
        rows.extend(items)
        if not start:
            break
    return rows
