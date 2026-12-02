"""DynamoDB：笔记本 / 共享 / 任务 / 用户 域的表读写。

notes 表的读写留在 `ddb.py`；这里复用其客户端与类型转换。
"""

from __future__ import annotations

import time
from typing import Any, Mapping

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from . import const
from .ddb import _int, _plain, _table_for

_META_SK = "META"


def _drop_none(item: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in item.items() if value is not None}


# ---------------------------------------------------------------------------
# 笔记本 cloudjian-dirs
# ---------------------------------------------------------------------------


def dir_item_from_meta(
    owner_uuid: str,
    meta: Mapping[str, Any],
    state: str = const.TARGET_ACTIVE,
    trashed_at: int | None = None,
    purge_after: int | None = None,
) -> dict[str, Any]:
    path = str(meta.get("path") or "")
    if not path:
        return {}
    name = str(meta.get("name") or path.rsplit("/", 1)[-1])
    parent_path = path.rsplit("/", 1)[0] if "/" in path else ""
    item: dict[str, Any] = {
        "pk": f"DIR#{owner_uuid}#{path}",
        "sk": _META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "owner_uuid": owner_uuid,
        "path": path,
        "name": name,
        "parent_path": parent_path,
        "description": meta.get("description"),
        "created_at": _int(meta.get("created_at")),
        "updated_at": _int(meta.get("updated_at")),
        "created_by": meta.get("created_by"),
        "state": state,
    }
    if state == const.TARGET_ACTIVE:
        item["gsi_parent_pk"] = f"OWNER#{owner_uuid}#PARENT#{parent_path}"
        item["gsi_parent_sk"] = f"NAME#{name}"
    elif state == const.TARGET_TRASHED:
        item["gsi_trash_pk"] = f"OWNER#{owner_uuid}#TRASH"
        item["gsi_trash_sk"] = f"PURGE_AFTER#{_int(purge_after):013d}#{path}"
    if trashed_at is not None:
        item["trashed_at"] = _int(trashed_at)
    if purge_after is not None:
        item["purge_after"] = _int(purge_after)
    return _drop_none(item)


def dir_meta_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    return _plain(
        {
            "schema_version": _int(item.get("schema_version"), 1),
            "path": str(item.get("path") or ""),
            "name": str(item.get("name") or ""),
            "description": item.get("description"),
            "created_at": _int(item.get("created_at")),
            "updated_at": _int(item.get("updated_at")),
            "created_by": item.get("created_by"),
            "state": str(item.get("state") or const.TARGET_ACTIVE),
            "trashed_at": item.get("trashed_at"),
            "purge_after": item.get("purge_after"),
        }
    )


def get_dir_item(owner_uuid: str, path: str) -> dict[str, Any] | None:
    if not path:
        return None
    response = _table_for(const.ENV_DIRS_TABLE).get_item(
        Key={"pk": f"DIR#{owner_uuid}#{path}", "sk": _META_SK},
        ConsistentRead=True,
    )
    item = response.get("Item")
    return item if isinstance(item, dict) else None


def put_dir_meta(
    owner_uuid: str,
    meta: Mapping[str, Any],
    state: str = const.TARGET_ACTIVE,
    trashed_at: int | None = None,
    purge_after: int | None = None,
    if_none_match: bool = False,
    expected_updated_at: int | None = None,
) -> bool:
    item = dir_item_from_meta(owner_uuid, meta, state, trashed_at, purge_after)
    if not item:
        return False
    kwargs: dict[str, Any] = {"Item": item}
    if if_none_match:
        kwargs["ConditionExpression"] = "attribute_not_exists(pk)"
    elif expected_updated_at is not None:
        kwargs["ConditionExpression"] = "#u = :u"
        kwargs["ExpressionAttributeNames"] = {"#u": "updated_at"}
        kwargs["ExpressionAttributeValues"] = {":u": expected_updated_at}
    try:
        _table_for(const.ENV_DIRS_TABLE).put_item(**kwargs)
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def delete_dir_item(owner_uuid: str, path: str) -> None:
    if not path:
        return
    _table_for(const.ENV_DIRS_TABLE).delete_item(
        Key={"pk": f"DIR#{owner_uuid}#{path}", "sk": _META_SK}
    )


def query_child_dirs(owner_uuid: str, parent_path: str = "") -> list[dict[str, Any]]:
    response = _table_for(const.ENV_DIRS_TABLE).query(
        IndexName="ByParent",
        KeyConditionExpression=Key("gsi_parent_pk").eq(
            f"OWNER#{owner_uuid}#PARENT#{parent_path}"
        ),
        ScanIndexForward=True,
    )
    return [dir_meta_from_item(item) for item in (response.get("Items") or []) if isinstance(item, dict)]


def query_active_dirs(owner_uuid: str) -> list[dict[str, Any]]:
    """列出该用户全部有效笔记本（含所有层级）。

    表的主键是 `DIR#{owner}#{path}`，没有 ByOwner GSI，只能 Scan 后按 pk 前缀过滤；
    规模在百人级、目录表很小，一次 Scan 可接受。
    """
    table = _table_for(const.ENV_DIRS_TABLE)
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    for _ in range(20):
        kwargs: dict[str, Any] = {
            "FilterExpression": "begins_with(#pk, :prefix) AND #state = :state",
            "ExpressionAttributeNames": {"#pk": "pk", "#state": "state"},
            "ExpressionAttributeValues": {
                ":prefix": f"DIR#{owner_uuid}#",
                ":state": const.TARGET_ACTIVE,
            },
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.scan(**kwargs)
        rows.extend(
            dir_meta_from_item(item)
            for item in (response.get("Items") or [])
            if isinstance(item, dict)
        )
        start = response.get("LastEvaluatedKey")
        if not start:
            break
    return rows


def query_trashed_dirs(owner_uuid: str) -> list[dict[str, Any]]:
    response = _table_for(const.ENV_DIRS_TABLE).query(
        IndexName="ByTrash",
        KeyConditionExpression=Key("gsi_trash_pk").eq(f"OWNER#{owner_uuid}#TRASH"),
        ScanIndexForward=True,
    )
    return [dir_meta_from_item(item) for item in (response.get("Items") or []) if isinstance(item, dict)]


def delete_trashed_dirs(owner_uuid: str) -> int:
    metas = query_trashed_dirs(owner_uuid)
    for meta in metas:
        delete_dir_item(owner_uuid, str(meta.get("path") or ""))
    return len(metas)


# ---------------------------------------------------------------------------
# 共享 cloudjian-shares
# ---------------------------------------------------------------------------


def share_item_from_record(record: Mapping[str, Any], ttl: int | None = None) -> dict[str, Any]:
    share_id = str(record.get("share_id") or "")
    owner_uuid = str(record.get("owner_uuid") or "")
    grantee_uuid = str(record.get("grantee_uuid") or "")
    created_at = _int(record.get("created_at"))
    item: dict[str, Any] = {
        "pk": f"SHARE#{share_id}",
        "sk": _META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "share_id": share_id,
        "owner_uuid": owner_uuid,
        "owner_name": record.get("owner_name"),
        "grantee_uuid": grantee_uuid,
        "grantee_name": record.get("grantee_name"),
        "target_type": record.get("target_type"),
        "target_note_id": record.get("target_note_id"),
        "target_dir": record.get("target_dir"),
        "level": record.get("level"),
        "status": record.get("status") or const.TARGET_ACTIVE,
        "created_at": created_at,
        "updated_at": _int(record.get("updated_at")),
        "revoked_at": record.get("revoked_at"),
        "revoked_by": record.get("revoked_by"),
        "gsi_owner_pk": f"OWNER#{owner_uuid}",
        "gsi_owner_sk": f"CREATED#{created_at:013d}#{share_id}",
        "gsi_grantee_pk": f"GRANTEE#{grantee_uuid}",
        "gsi_grantee_sk": f"CREATED#{created_at:013d}#{share_id}",
    }
    if ttl is not None:
        item["ttl"] = _int(ttl)
    return _drop_none(item)


def share_record_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    skip = {
        "pk",
        "sk",
        "gsi_owner_pk",
        "gsi_owner_sk",
        "gsi_grantee_pk",
        "gsi_grantee_sk",
    }
    return _plain({name: value for name, value in item.items() if name not in skip})


def put_share_record(record: Mapping[str, Any], ttl: int | None = None) -> None:
    item = share_item_from_record(record, ttl)
    if item.get("share_id"):
        _table_for(const.ENV_SHARES_TABLE).put_item(Item=item)


def get_share_record(share_id: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_SHARES_TABLE).get_item(
        Key={"pk": f"SHARE#{share_id}", "sk": _META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return share_record_from_item(item) if isinstance(item, dict) else None


def _query_shares(index: str, pk_name: str, pk_value: str) -> list[dict[str, Any]]:
    response = _table_for(const.ENV_SHARES_TABLE).query(
        IndexName=index,
        KeyConditionExpression=Key(pk_name).eq(pk_value),
    )
    return [
        share_record_from_item(item)
        for item in (response.get("Items") or [])
        if isinstance(item, dict)
    ]


def query_shares_by_owner(owner_uuid: str) -> list[dict[str, Any]]:
    return _query_shares("ByOwner", "gsi_owner_pk", f"OWNER#{owner_uuid}")


def query_shares_by_grantee(grantee_uuid: str) -> list[dict[str, Any]]:
    return _query_shares("ByGrantee", "gsi_grantee_pk", f"GRANTEE#{grantee_uuid}")


def scan_all_shares() -> list[dict[str, Any]]:
    table = _table_for(const.ENV_SHARES_TABLE)
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    for _ in range(20):
        kwargs: dict[str, Any] = {
            "FilterExpression": "#sk = :sk",
            "ExpressionAttributeNames": {"#sk": "sk"},
            "ExpressionAttributeValues": {":sk": _META_SK},
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.scan(**kwargs)
        rows.extend(
            share_record_from_item(item)
            for item in (response.get("Items") or [])
            if isinstance(item, dict)
        )
        start = response.get("LastEvaluatedKey")
        if not start:
            break
    return rows


# ---------------------------------------------------------------------------
# 任务与锁 cloudjian-jobs
# ---------------------------------------------------------------------------


def job_item_from_doc(job: Mapping[str, Any], ttl: int | None = None) -> dict[str, Any]:
    job_id = str(job.get("job_id") or "")
    item: dict[str, Any] = {
        "pk": f"JOB#{job_id}",
        "sk": _META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "job_id": job_id,
        "type": job.get("type"),
        "owner_uuid": job.get("owner_uuid"),
        "status": job.get("status"),
        "progress": _int(job.get("progress")),
        "total": _int(job.get("total")),
        "cursor": job.get("cursor"),
        "scope": job.get("scope"),
        "error": job.get("error"),
        "result": job.get("result"),
        "created_at": _int(job.get("created_at")),
        "updated_at": _int(job.get("updated_at")),
        "expires_at": job.get("expires_at"),
        "completed_at": job.get("completed_at"),
    }
    if ttl is not None:
        item["ttl"] = _int(ttl)
    elif job.get("expires_at") is not None:
        item["ttl"] = _int(job.get("expires_at")) + const.RETENTION_MS
    return _drop_none(item)


def job_doc_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    skip = {"pk", "sk", "ttl"}
    return _plain({name: value for name, value in item.items() if name not in skip})


def put_job_doc(job: Mapping[str, Any], ttl: int | None = None) -> None:
    item = job_item_from_doc(job, ttl)
    if item.get("job_id"):
        _table_for(const.ENV_JOBS_TABLE).put_item(Item=item)


def get_job_doc(job_id: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_JOBS_TABLE).get_item(
        Key={"pk": f"JOB#{job_id}", "sk": _META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return job_doc_from_item(item) if isinstance(item, dict) else None


def delete_job_doc(job_id: str) -> None:
    _table_for(const.ENV_JOBS_TABLE).delete_item(
        Key={"pk": f"JOB#{job_id}", "sk": _META_SK}
    )


def acquire_lock(lock_key: str, job: Mapping[str, Any], ttl_sec: int) -> dict[str, Any] | None:
    """抢锁成功返回 None；失败返回现有锁记录（含 job）。"""
    now = int(time.time() * 1000)
    item = {
        "pk": f"LOCK#{lock_key}",
        "sk": _META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "lock_key": lock_key,
        "job": _plain(dict(job)),
        "acquired_at": now,
        "expires_at": now + ttl_sec * 1000,
        "ttl": now // 1000 + ttl_sec,
    }
    try:
        _table_for(const.ENV_JOBS_TABLE).put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk) OR expires_at < :now",
            ExpressionAttributeValues={":now": now},
        )
        return None
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code != "ConditionalCheckFailedException":
            raise
        return get_lock(lock_key)


def get_lock(lock_key: str) -> dict[str, Any] | None:
    response = _table_for(const.ENV_JOBS_TABLE).get_item(
        Key={"pk": f"LOCK#{lock_key}", "sk": _META_SK},
        ConsistentRead=True,
    )
    item = response.get("Item")
    return _plain(item) if isinstance(item, dict) else None


def release_lock(lock_key: str, job_id: str) -> None:
    try:
        _table_for(const.ENV_JOBS_TABLE).delete_item(
            Key={"pk": f"LOCK#{lock_key}", "sk": _META_SK},
            ConditionExpression="job.job_id = :job",
            ExpressionAttributeValues={":job": job_id},
        )
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code != "ConditionalCheckFailedException":
            raise


# ---------------------------------------------------------------------------
# 用户 / 偏好 / 团队配置 cloudjian-users
# ---------------------------------------------------------------------------


def registry_item_from_row(row: Mapping[str, Any]) -> dict[str, Any]:
    item = {
        "pk": f"USER#{row.get('user_uuid')}",
        "sk": "REGISTRY",
        "schema_version": const.SCHEMA_VERSION,
        "user_uuid": row.get("user_uuid"),
        "username": row.get("username"),
        "username_lower": row.get("username_lower"),
        "email": row.get("email"),
        "role": row.get("role"),
        "status": row.get("status"),
        "must_change_password": bool(row.get("must_change_password")),
        "password_changed_at": row.get("password_changed_at"),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
        "last_login_at": row.get("last_login_at"),
        "last_login_ip": row.get("last_login_ip"),
        "disabled_at": row.get("disabled_at"),
        "disabled_by": row.get("disabled_by"),
        "delete_job_id": row.get("delete_job_id"),
        "deleted_at": row.get("deleted_at"),
    }
    return _drop_none(item)


def registry_row_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    return _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})


def get_registry_item(user_uuid: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "REGISTRY"},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return registry_row_from_item(item) if isinstance(item, dict) else None


def put_registry_row(row: Mapping[str, Any]) -> None:
    item = registry_item_from_row(row)
    if item.get("user_uuid"):
        _table_for(const.ENV_USERS_TABLE).put_item(Item=item)


def delete_registry_item(user_uuid: str) -> None:
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "REGISTRY"}
    )


def delete_username_item(username_lower: str) -> None:
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": f"USERNAME#{username_lower}", "sk": _META_SK}
    )


def scan_registry_rows() -> list[dict[str, Any]]:
    table = _table_for(const.ENV_USERS_TABLE)
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    for _ in range(20):
        kwargs: dict[str, Any] = {
            "FilterExpression": "#sk = :sk",
            "ExpressionAttributeNames": {"#sk": "sk"},
            "ExpressionAttributeValues": {":sk": "REGISTRY"},
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.scan(**kwargs)
        rows.extend(
            registry_row_from_item(item)
            for item in (response.get("Items") or [])
            if isinstance(item, dict)
        )
        start = response.get("LastEvaluatedKey")
        if not start:
            break
    return rows


def put_username_item(username_lower: str, user_uuid: str) -> None:
    _table_for(const.ENV_USERS_TABLE).put_item(
        Item={
            "pk": f"USERNAME#{username_lower}",
            "sk": _META_SK,
            "schema_version": const.SCHEMA_VERSION,
            "username_lower": username_lower,
            "user_uuid": user_uuid,
        },
        ConditionExpression="attribute_not_exists(pk)",
    )


def profile_item_from_doc(user_uuid: str, profile: Mapping[str, Any]) -> dict[str, Any]:
    item = {
        "pk": f"USER#{user_uuid}",
        "sk": "PROFILE",
        "schema_version": const.SCHEMA_VERSION,
        "user_uuid": user_uuid,
        "ui_lang": profile.get("ui_lang"),
        "tz": profile.get("tz"),
        "theme": profile.get("theme"),
        "editor_mode": profile.get("editor_mode"),
        "list_sort": profile.get("list_sort"),
        "page_size": profile.get("page_size"),
        "avatar": profile.get("avatar"),
        "version": profile.get("version"),
        "updated_at": profile.get("updated_at"),
    }
    return _drop_none(item)


def get_profile_item(user_uuid: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "PROFILE"},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    if not isinstance(item, dict):
        return None
    return _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})


def put_profile_item(
    user_uuid: str,
    profile: Mapping[str, Any],
    expected_version: int | None = None,
) -> bool:
    kwargs: dict[str, Any] = {"Item": profile_item_from_doc(user_uuid, profile)}
    if expected_version is None:
        kwargs["ConditionExpression"] = "attribute_not_exists(pk)"
    else:
        kwargs["ConditionExpression"] = "#v = :v"
        kwargs["ExpressionAttributeNames"] = {"#v": "version"}
        kwargs["ExpressionAttributeValues"] = {":v": expected_version}
    try:
        _table_for(const.ENV_USERS_TABLE).put_item(**kwargs)
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def team_config_item_from_doc(config: Mapping[str, Any]) -> dict[str, Any]:
    item = {
        "pk": "TEAM#CONFIG",
        "sk": _META_SK,
        "schema_version": const.SCHEMA_VERSION,
        "default_note_visibility": config.get("default_note_visibility"),
        "force_private": bool(config.get("force_private")),
        "version": config.get("version"),
        "updated_at": config.get("updated_at"),
        "updated_by": config.get("updated_by"),
    }
    return _drop_none(item)


def get_team_config_item(consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": "TEAM#CONFIG", "sk": _META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    if not isinstance(item, dict):
        return None
    return _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})


def delete_team_config_item() -> None:
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": "TEAM#CONFIG", "sk": _META_SK}
    )


def put_team_config_item(config: Mapping[str, Any], expected_version: int | None = None) -> bool:
    kwargs: dict[str, Any] = {"Item": team_config_item_from_doc(config)}
    if expected_version is None:
        kwargs["ConditionExpression"] = "attribute_not_exists(pk)"
    else:
        kwargs["ConditionExpression"] = "#v = :v"
        kwargs["ExpressionAttributeNames"] = {"#v": "version"}
        kwargs["ExpressionAttributeValues"] = {":v": expected_version}
    try:
        _table_for(const.ENV_USERS_TABLE).put_item(**kwargs)
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise
