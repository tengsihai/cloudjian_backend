"""DynamoDB：笔记本 / 共享 / 任务 / 用户 域的表读写。

notes 表的读写留在 `ddb.py`；这里复用其客户端与类型转换。
"""

from __future__ import annotations

import time
from typing import Any, Mapping, Sequence

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from . import const
from .ddb import _batch_delete_keys, _int, _is_conditional_failure, _norm_generation, _plain, _table_for, get_active_generation, get_index_generations

_META_SK = "META"


def _drop_none(item: dict[str, Any]) -> dict[str, Any]:
    return {name: value for name, value in item.items() if value is not None}


# ---------------------------------------------------------------------------
# 笔记本 cloudjian-dirs
# ---------------------------------------------------------------------------


def _dir_generation(value: Any | None) -> str:
    return _norm_generation(value)


def _trashed_dir_sk(generation: str) -> str:
    return _META_SK if generation == const.DEFAULT_INDEX_GENERATION else f"GEN#{generation}"


def _trashed_dir_pk(owner_uuid: str, generation: str) -> str:
    if generation == const.DEFAULT_INDEX_GENERATION:
        return f"OWNER#{owner_uuid}#TRASH"
    return f"OWNER#{owner_uuid}#TRASH#GEN#{generation}"


def dir_item_from_meta(
    owner_uuid: str,
    meta: Mapping[str, Any],
    state: str = const.TARGET_ACTIVE,
    trashed_at: int | None = None,
    purge_after: int | None = None,
    generation: str | None = None,
) -> dict[str, Any]:
    path = str(meta.get("path") or "")
    if not path:
        return {}
    name = str(meta.get("name") or path.rsplit("/", 1)[-1])
    parent_path = path.rsplit("/", 1)[0] if "/" in path else ""
    gen = _dir_generation(generation)
    item: dict[str, Any] = {
        "pk": f"DIR#{owner_uuid}#{path}",
        "sk": _META_SK if state == const.TARGET_ACTIVE else _trashed_dir_sk(gen),
        "schema_version": const.SCHEMA_VERSION,
        "owner_uuid": owner_uuid,
        "path": path,
        "name": name,
        "parent_path": parent_path,
        "description": meta.get("description"),
        "icon": meta.get("icon"),
        "deleted_by": meta.get("deleted_by"),
        "created_at": _int(meta.get("created_at")),
        "updated_at": _int(meta.get("updated_at")),
        "created_by": meta.get("created_by"),
        "state": state,
    }
    if state == const.TARGET_ACTIVE:
        item["gsi_parent_pk"] = f"OWNER#{owner_uuid}#PARENT#{parent_path}"
        item["gsi_parent_sk"] = f"NAME#{name}"
    elif state == const.TARGET_TRASHED:
        item["gsi_trash_pk"] = _trashed_dir_pk(owner_uuid, gen)
        item["gsi_trash_sk"] = f"PURGE_AFTER#{_int(purge_after):013d}#{path}"
        if gen != const.DEFAULT_INDEX_GENERATION:
            item["generation"] = gen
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
            "icon": item.get("icon"),
            "deleted_by": item.get("deleted_by"),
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
    generation: str | None = None,
) -> bool:
    item = dir_item_from_meta(owner_uuid, meta, state, trashed_at, purge_after, generation)
    if not item:
        return False
    kwargs: dict[str, Any] = {"Item": item}
    if if_none_match:
        kwargs["ConditionExpression"] = "attribute_not_exists(pk) AND attribute_not_exists(sk)"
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


def delete_trashed_dir_item(owner_uuid: str, path: str, generation: str | None = None) -> None:
    """删除指定代际的回收站目录派生项；active 目录项（SK=META）不受影响。"""
    if not path:
        return
    gen = _dir_generation(generation if generation is not None else get_active_generation(owner_uuid))
    _table_for(const.ENV_DIRS_TABLE).delete_item(
        Key={"pk": f"DIR#{owner_uuid}#{path}", "sk": _trashed_dir_sk(gen)}
    )


def query_child_dirs(owner_uuid: str, parent_path: str = "") -> list[dict[str, Any]]:
    table = _table_for(const.ENV_DIRS_TABLE)
    rows = _query_pages(
        table,
        IndexName="ByParent",
        KeyConditionExpression=Key("gsi_parent_pk").eq(
            f"OWNER#{owner_uuid}#PARENT#{parent_path}"
        ),
        ScanIndexForward=True,
    )
    return [dir_meta_from_item(item) for item in rows]


def query_all_active_dir_metas(owner_uuid: str) -> list[dict[str, Any]]:
    """从 ByParent 根层逐层等值查询 owner 的 active 目录（含历史嵌套数据）。

    DynamoDB Query 的分区键只支持等值条件，不能对 gsi_parent_pk 用 begins_with；
    按已发现的 path 作为父路径队列逐层查询，每个父级一次 Query。
    """

    table = _table_for(const.ENV_DIRS_TABLE)
    metas: list[dict[str, Any]] = []
    queue = [""]
    seen_parents: set[str] = set()
    seen_paths: set[str] = set()
    while queue:
        parent = queue.pop()
        if parent in seen_parents:
            continue
        seen_parents.add(parent)
        rows = _query_pages(
            table,
            IndexName="ByParent",
            KeyConditionExpression=Key("gsi_parent_pk").eq(
                f"OWNER#{owner_uuid}#PARENT#{parent}"
            ),
            ScanIndexForward=True,
        )
        for item in rows:
            meta = dir_meta_from_item(item)
            path = str(meta.get("path") or "")
            if not path or path in seen_paths:
                continue
            seen_paths.add(path)
            metas.append(meta)
            queue.append(path)
    return sorted(metas, key=lambda meta: str(meta.get("path") or ""))


def _trashed_dir_rows(owner_uuid: str, generation: str | None = None) -> list[dict[str, Any]]:
    gen = _dir_generation(generation if generation is not None else get_active_generation(owner_uuid))
    table = _table_for(const.ENV_DIRS_TABLE)
    return _query_pages(
        table,
        IndexName="ByTrash",
        KeyConditionExpression=Key("gsi_trash_pk").eq(_trashed_dir_pk(owner_uuid, gen)),
        ScanIndexForward=True,
    )


def query_trashed_dirs(owner_uuid: str, generation: str | None = None) -> list[dict[str, Any]]:
    return [dir_meta_from_item(item) for item in _trashed_dir_rows(owner_uuid, generation)]


def delete_trashed_dirs(owner_uuid: str, generation: str | None = None) -> int:
    gen = _dir_generation(generation if generation is not None else get_active_generation(owner_uuid))
    rows = _trashed_dir_rows(owner_uuid, gen)
    keys = [
        {"pk": item.get("pk"), "sk": item.get("sk")}
        for item in rows
        if item.get("pk") is not None and item.get("sk") is not None
    ]
    return _batch_delete_keys(_table_for(const.ENV_DIRS_TABLE), keys)


def _query_pages(table: Any, **kwargs: Any) -> list[dict[str, Any]]:
    """Query 全分页；返回原始表项（保留 pk/sk 以便批量删除）。"""

    items: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    while True:
        params = dict(kwargs)
        if start:
            params["ExclusiveStartKey"] = start
        response = table.query(**params)
        items.extend(item for item in (response.get("Items") or []) if isinstance(item, dict))
        start = response.get("LastEvaluatedKey")
        if not start:
            return items


def delete_dirs_for_owner_batch(owner_uuid: str, limit: int = 100) -> int:
    """按 ByParent 根层递归 + ByTrash 收集归属目录项，active 按深度逆序分批幂等删除。

    先删深层子目录再删父目录，避免父项删除后子项无法从 ByParent 根层遍历到。
    """

    table = _table_for(const.ENV_DIRS_TABLE)
    active: dict[tuple[str, str], str] = {}
    seen_parents: set[str] = set()
    queue = [""]
    prefix = f"DIR#{owner_uuid}#"
    while queue:
        parent = queue.pop()
        if parent in seen_parents:
            continue
        seen_parents.add(parent)
        rows = _query_pages(
            table,
            IndexName="ByParent",
            KeyConditionExpression=Key("gsi_parent_pk").eq(f"OWNER#{owner_uuid}#PARENT#{parent}"),
            ScanIndexForward=True,
        )
        for item in rows:
            pk = item.get("pk")
            sk = item.get("sk")
            path = str(item.get("path") or "")
            if not path:
                raw_pk = str(pk or "")
                if raw_pk.startswith(prefix):
                    path = raw_pk[len(prefix) :]
            if pk is not None and sk is not None:
                active[(str(pk), str(sk))] = path
            if path and path not in seen_parents:
                queue.append(path)

    active_keys = [
        {"pk": pk, "sk": sk}
        for (pk, sk), path in sorted(active.items(), key=lambda pair: (-pair[1].count("/") - 1, pair[1]))
    ]
    trashed_keys: list[dict[str, Any]] = []
    seen = {(key["pk"], key["sk"]) for key in active_keys}
    for gen in get_index_generations(owner_uuid):
        for item in _query_pages(
            table,
            IndexName="ByTrash",
            KeyConditionExpression=Key("gsi_trash_pk").eq(_trashed_dir_pk(owner_uuid, gen)),
            ScanIndexForward=False,
        ):
            pk = item.get("pk")
            sk = item.get("sk")
            if pk is None or sk is None or (str(pk), str(sk)) in seen:
                continue
            seen.add((str(pk), str(sk)))
            trashed_keys.append({"pk": pk, "sk": sk})

    batch_size = max(1, int(limit))
    return _batch_delete_keys(table, (active_keys + trashed_keys)[:batch_size])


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
    """整行覆盖写共享项；仅兼容/修复使用，在线创建走 create_share_record、撤销走 revoke_share_doc。"""
    item = share_item_from_record(record, ttl)
    if item.get("share_id"):
        _table_for(const.ENV_SHARES_TABLE).put_item(Item=item)


def create_share_record(record: Mapping[str, Any], ttl: int | None = None) -> bool:
    """条件新建共享项：PutItem + attribute_not_exists(pk)；已存在返回 False。"""
    item = share_item_from_record(record, ttl)
    if not item.get("share_id"):
        return False
    try:
        _table_for(const.ENV_SHARES_TABLE).put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk)",
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def revoke_share_doc(share_id: str, revoked_by: str, now: int, ttl: int) -> bool:
    """条件撤销共享：UpdateItem 条件 status=active，只 SET 撤销字段与 ttl；未命中返回 False。"""
    if not share_id:
        return False
    try:
        _table_for(const.ENV_SHARES_TABLE).update_item(
            Key={"pk": f"SHARE#{share_id}", "sk": _META_SK},
            UpdateExpression=(
                "SET #status = :revoked, revoked_at = :now, revoked_by = :by, "
                "updated_at = :now, #ttl = :ttl"
            ),
            ConditionExpression="attribute_exists(pk) AND #status = :active",
            ExpressionAttributeNames={"#status": "status", "#ttl": "ttl"},
            ExpressionAttributeValues={
                ":revoked": "revoked",
                ":active": const.TARGET_ACTIVE,
                ":now": int(now),
                ":by": revoked_by,
                ":ttl": int(ttl),
            },
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def get_share_record(share_id: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_SHARES_TABLE).get_item(
        Key={"pk": f"SHARE#{share_id}", "sk": _META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return share_record_from_item(item) if isinstance(item, dict) else None


def _query_shares(index: str, pk_name: str, pk_value: str) -> list[dict[str, Any]]:
    rows = _query_pages(
        _table_for(const.ENV_SHARES_TABLE),
        IndexName=index,
        KeyConditionExpression=Key(pk_name).eq(pk_value),
    )
    return [share_record_from_item(item) for item in rows]


def query_shares_by_owner(owner_uuid: str) -> list[dict[str, Any]]:
    return _query_shares("ByOwner", "gsi_owner_pk", f"OWNER#{owner_uuid}")


def query_shares_by_grantee(grantee_uuid: str) -> list[dict[str, Any]]:
    return _query_shares("ByGrantee", "gsi_grantee_pk", f"GRANTEE#{grantee_uuid}")


def delete_shares_for_user_batch(user_uuid: str, limit: int = 100) -> int:
    """ByOwner + ByGrantee 双向查询（含 revoked 项）按 share_id 去重后分批幂等删除。"""

    table = _table_for(const.ENV_SHARES_TABLE)
    keys: dict[tuple[str, str], dict[str, Any]] = {}
    targets = (
        ("ByOwner", "gsi_owner_pk", f"OWNER#{user_uuid}"),
        ("ByGrantee", "gsi_grantee_pk", f"GRANTEE#{user_uuid}"),
    )
    for index, pk_name, value in targets:
        for item in _query_pages(table, IndexName=index, KeyConditionExpression=Key(pk_name).eq(value)):
            pk = item.get("pk")
            sk = item.get("sk")
            if not pk:
                share_id = str(item.get("share_id") or "")
                if share_id:
                    pk = f"SHARE#{share_id}"
            if not pk:
                continue
            sk = sk or _META_SK
            keys[(str(pk), str(sk))] = {"pk": pk, "sk": sk}
    batch_size = max(1, int(limit))
    return _batch_delete_keys(table, list(keys.values())[:batch_size])


def scan_all_shares() -> list[dict[str, Any]]:
    table = _table_for(const.ENV_SHARES_TABLE)
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    while True:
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
        item["ttl"] = const.epoch_sec(_int(job.get("expires_at")) + const.RETENTION_MS)
    return _drop_none(item)


def job_doc_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    skip = {"pk", "sk", "ttl"}
    return _plain({name: value for name, value in item.items() if name not in skip})


def put_job_doc(job: Mapping[str, Any], ttl: int | None = None) -> None:
    """无条件整行覆盖任务项；兼容旧函数包 / 离线重建。

    在线写入一律走 create_job_doc（条件新建）与 update_job_doc（单行条件更新），
    避免并发事件互相覆盖 progress / status。
    """
    item = job_item_from_doc(job, ttl)
    if item.get("job_id"):
        _table_for(const.ENV_JOBS_TABLE).put_item(Item=item)


def create_job_doc(job: Mapping[str, Any], ttl: int | None = None) -> bool:
    """条件新建任务项：JOB#{job_id} 不存在时写入，已存在返回 False。"""
    item = job_item_from_doc(job, ttl)
    if not item.get("job_id"):
        return False
    try:
        _table_for(const.ENV_JOBS_TABLE).put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk)",
        )
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def update_job_doc(
    job_id: str,
    sets: Mapping[str, Any],
    removes: Sequence[str] = (),
    *,
    expected_updated_at: int | None = None,
    expected_progress: int | None = None,
    require_running: bool = False,
) -> bool:
    """单行条件更新任务项：只 SET / REMOVE 指定字段，不整行覆盖。

    条件：行必须存在；expected_updated_at 与 expected_progress 给出时要求与当前值相等（乐观锁）；
    require_running 时要求 status = running（防止并发事件覆盖终态）。
    返回 False 表示条件不满足（记录消失、快照过期或任务已终结）。
    """
    if not job_id:
        return False
    attr_names: dict[str, str] = {}
    attr_values: dict[str, Any] = {}
    remove_fields = list(dict.fromkeys(removes))
    set_parts: list[str] = []
    for index, (field, value) in enumerate(sets.items()):
        if value is None:
            if field not in remove_fields:
                remove_fields.append(field)
            continue
        name_key = f"#s{index}"
        value_key = f":s{index}"
        attr_names[name_key] = field
        attr_values[value_key] = value
        set_parts.append(f"{name_key} = {value_key}")
    remove_parts: list[str] = []
    for index, field in enumerate(remove_fields):
        name_key = f"#r{index}"
        attr_names[name_key] = field
        remove_parts.append(name_key)
    if not set_parts and not remove_parts:
        return True
    expressions: list[str] = []
    if set_parts:
        expressions.append("SET " + ", ".join(set_parts))
    if remove_parts:
        expressions.append("REMOVE " + ", ".join(remove_parts))
    clauses = ["attribute_exists(pk)"]
    if require_running:
        attr_names["#c_status"] = "status"
        attr_values[":c_running"] = const.JOB_STATUS_RUNNING
        clauses.append("#c_status = :c_running")
    if expected_updated_at is not None:
        attr_names["#c_updated"] = "updated_at"
        attr_values[":c_updated"] = int(expected_updated_at)
        clauses.append("#c_updated = :c_updated")
    if expected_progress is not None:
        attr_names["#c_progress"] = "progress"
        attr_values[":c_progress"] = int(expected_progress)
        clauses.append("#c_progress = :c_progress")
    kwargs: dict[str, Any] = {
        "Key": {"pk": f"JOB#{job_id}", "sk": _META_SK},
        "UpdateExpression": " ".join(expressions),
        "ConditionExpression": " AND ".join(clauses),
        "ExpressionAttributeNames": attr_names,
    }
    if attr_values:
        kwargs["ExpressionAttributeValues"] = attr_values
    try:
        _table_for(const.ENV_JOBS_TABLE).update_item(**kwargs)
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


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


def delete_jobs_for_owner_batch(
    owner_uuid: str,
    current_job_id: str | None = None,
    current_lock_key: str | None = None,
    limit: int = 100,
) -> int:
    """Scan 过滤该用户的任务项与 LOCK#{owner}:* 锁项，分批幂等删除（排除当前 delete_user 任务与锁）。

    jobs 表无 GSI；扫描使用服务端 FilterExpression 缩小结果集，Python 侧再次校验归属与排除项。
    """

    table = _table_for(const.ENV_JOBS_TABLE)
    lock_prefix = f"LOCK#{owner_uuid}:"
    current_job_pk = f"JOB#{current_job_id}" if current_job_id else None
    current_lock_pk = f"{lock_prefix}{current_lock_key}" if current_lock_key else None
    batch_size = max(1, int(limit))
    keys: dict[tuple[str, str], dict[str, Any]] = {}
    start: dict[str, Any] | None = None
    while len(keys) < batch_size:
        kwargs: dict[str, Any] = {
            "FilterExpression": (
                "#sk = :meta AND (begins_with(#pk, :lock_prefix) "
                "OR (begins_with(#pk, :job_prefix) AND #owner_uuid = :owner))"
            ),
            "ExpressionAttributeNames": {
                "#sk": "sk",
                "#pk": "pk",
                "#owner_uuid": "owner_uuid",
            },
            "ExpressionAttributeValues": {
                ":meta": _META_SK,
                ":lock_prefix": lock_prefix,
                ":job_prefix": "JOB#",
                ":owner": owner_uuid,
            },
            "ConsistentRead": True,
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.scan(**kwargs)
        for item in response.get("Items") or []:
            if not isinstance(item, dict):
                continue
            pk = str(item.get("pk") or "")
            sk = str(item.get("sk") or "")
            if not pk or not sk or sk != _META_SK:
                continue
            if pk == current_job_pk or pk == current_lock_pk:
                continue
            if pk.startswith("JOB#"):
                if str(item.get("owner_uuid") or "") != owner_uuid:
                    continue
            elif not pk.startswith(lock_prefix):
                continue
            keys[(pk, sk)] = {"pk": pk, "sk": sk}
            if len(keys) >= batch_size:
                break
        start = response.get("LastEvaluatedKey")
        if not start or len(keys) >= batch_size:
            break
    return _batch_delete_keys(table, list(keys.values()))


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


def increment_counter(counter_key: str, ttl_sec: int, amount: int = 1, now_ms: int | None = None) -> int:
    """原子累加共享计数器（PK=RATE#{counter_key}，jobs 表），返回累加后的计数值。

    用于匿名限流与导出配额；TTL 由 DynamoDB TTL 清理，窗口键由调用方按时间分桶。
    """
    now = int(time.time() * 1000) if now_ms is None else int(now_ms)
    ttl = max(1, int(ttl_sec))
    response = _table_for(const.ENV_JOBS_TABLE).update_item(
        Key={"pk": f"RATE#{counter_key}", "sk": _META_SK},
        UpdateExpression="ADD #count :amount SET expires_at = :expires, #ttl = :ttl",
        ExpressionAttributeNames={"#count": "count", "#ttl": "ttl"},
        ExpressionAttributeValues={
            ":amount": int(amount),
            ":expires": now + ttl * 1000,
            ":ttl": now // 1000 + ttl,
        },
        ReturnValues="ALL_NEW",
    )
    attributes = response.get("Attributes") if isinstance(response, dict) else None
    if not isinstance(attributes, dict):
        return int(amount)
    return int(attributes.get("count") or 0)


def decrement_counter(counter_key: str, ttl_sec: int, now_ms: int | None = None) -> int:
    """原子退还 1 次共享计数器（供失败路径退回已扣减配额），返回退还后的计数值。"""

    return increment_counter(counter_key, ttl_sec, amount=-1, now_ms=now_ms)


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


def renew_lock(lock_key: str, job_id: str, ttl_sec: int) -> bool:
    """仅当锁仍归属 job_id 时续期；返回是否续期成功。"""
    now = int(time.time() * 1000)
    try:
        _table_for(const.ENV_JOBS_TABLE).update_item(
            Key={"pk": f"LOCK#{lock_key}", "sk": _META_SK},
            UpdateExpression="SET expires_at = :expires, #ttl = :ttl",
            ConditionExpression="job.job_id = :job",
            ExpressionAttributeNames={"#ttl": "ttl"},
            ExpressionAttributeValues={
                ":expires": now + max(1, int(ttl_sec)) * 1000,
                ":ttl": now // 1000 + max(1, int(ttl_sec)),
                ":job": job_id,
            },
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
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
        "access_logs": row.get("access_logs"),
        "auth_pending": row.get("auth_pending"),
        "auth_pending_at": row.get("auth_pending_at"),
        "disabled_at": row.get("disabled_at"),
        "disabled_by": row.get("disabled_by"),
        "delete_job_id": row.get("delete_job_id"),
        "deleted_at": row.get("deleted_at"),
    }
    return _drop_none(item)


def registry_row_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    return _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})


def username_item_from_row(row: Mapping[str, Any]) -> dict[str, Any]:
    username_lower = str(row.get("username_lower") or "")
    user_uuid = str(row.get("user_uuid") or "")
    if not username_lower or not user_uuid:
        return {}
    return _drop_none(
        {
            "pk": f"USERNAME#{username_lower}",
            "sk": _META_SK,
            "user_uuid": user_uuid,
            "username_lower": username_lower,
            "created_at": row.get("created_at"),
        }
    )


def get_registry_item(user_uuid: str, consistent: bool = True) -> dict[str, Any] | None:
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "REGISTRY"},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return registry_row_from_item(item) if isinstance(item, dict) else None


def put_registry_row(row: Mapping[str, Any]) -> None:
    """整行无条件覆盖；仅限 `write_registry` 的 bootstrap / 离线重建使用。"""
    item = registry_item_from_row(row)
    if item.get("user_uuid"):
        _table_for(const.ENV_USERS_TABLE).put_item(Item=item)


def create_registry_row(row: Mapping[str, Any]) -> bool:
    """条件新建注册表行：该 user_uuid 尚无注册表项时写入，已存在返回 False。"""
    item = registry_item_from_row(row)
    if not item.get("user_uuid"):
        return False
    try:
        _table_for(const.ENV_USERS_TABLE).put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(pk)",
        )
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def _update_registry_item(
    user_uuid: str,
    sets: Mapping[str, Any],
    removes: Sequence[str] = (),
    *,
    condition: str = "",
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
) -> bool:
    attr_names: dict[str, str] = dict(names or {})
    attr_values: dict[str, Any] = dict(values or {})
    remove_fields = list(dict.fromkeys(removes))
    set_parts: list[str] = []
    for index, (field, value) in enumerate(sets.items()):
        if value is None:
            if field not in remove_fields:
                remove_fields.append(field)
            continue
        name_key = f"#s{index}"
        value_key = f":s{index}"
        attr_names[name_key] = field
        attr_values[value_key] = value
        set_parts.append(f"{name_key} = {value_key}")
    remove_parts: list[str] = []
    for index, field in enumerate(remove_fields):
        name_key = f"#r{index}"
        attr_names[name_key] = field
        remove_parts.append(name_key)
    if not set_parts and not remove_parts:
        return True
    expressions: list[str] = []
    if set_parts:
        expressions.append("SET " + ", ".join(set_parts))
    if remove_parts:
        expressions.append("REMOVE " + ", ".join(remove_parts))
    condition_expr = "attribute_exists(pk)"
    if condition:
        condition_expr = f"{condition_expr} AND ({condition})"
    kwargs: dict[str, Any] = {
        "Key": {"pk": f"USER#{user_uuid}", "sk": "REGISTRY"},
        "UpdateExpression": " ".join(expressions),
        "ConditionExpression": condition_expr,
        "ExpressionAttributeNames": attr_names,
    }
    if attr_values:
        kwargs["ExpressionAttributeValues"] = attr_values
    try:
        _table_for(const.ENV_USERS_TABLE).update_item(**kwargs)
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def update_registry_fields(
    user_uuid: str,
    sets: Mapping[str, Any],
    removes: Sequence[str] = (),
    *,
    expected_updated_at: int | None = None,
    forbid_deleting: bool = False,
    expected_status: str | None = None,
    expected_role: str | None = None,
    forbid_auth_pending: bool = False,
    expected_auth_pending: str | None = None,
    expected_auth_pending_at: int | None = None,
) -> bool:
    """单行条件更新注册表：只写指定字段，不整行覆盖。

    条件：行必须存在；给了 expected_updated_at 时要求 updated_at 相等（乐观锁）；
    forbid_deleting 时要求 status != deleting；expected_status / expected_role 要求字段相等；
    forbid_auth_pending 要求 auth_pending 与 auth_pending_at 均不存在；
    expected_auth_pending / expected_auth_pending_at 要求 pending 标记与暂存时间一致（完成/补偿栅栏）。
    返回 False 表示条件不满足（行不存在或被并发修改）。
    """
    names: dict[str, str] = {}
    values: dict[str, Any] = {}
    clauses: list[str] = []
    if expected_updated_at is not None:
        names["#c_updated"] = "updated_at"
        values[":c_updated"] = int(expected_updated_at)
        clauses.append("#c_updated = :c_updated")
    if forbid_deleting:
        names["#c_status"] = "status"
        values[":c_deleting"] = const.USER_STATUS_DELETING
        clauses.append("#c_status <> :c_deleting")
    if expected_status is not None:
        names["#c_status"] = "status"
        values[":c_status"] = expected_status
        clauses.append("#c_status = :c_status")
    if expected_role is not None:
        names["#c_role"] = "role"
        values[":c_role"] = expected_role
        clauses.append("#c_role = :c_role")
    if forbid_auth_pending:
        names["#c_pending"] = "auth_pending"
        names["#c_pending_at"] = "auth_pending_at"
        clauses.append("attribute_not_exists(#c_pending)")
        clauses.append("attribute_not_exists(#c_pending_at)")
    if expected_auth_pending is not None:
        names["#c_pending"] = "auth_pending"
        values[":c_pending"] = expected_auth_pending
        clauses.append("#c_pending = :c_pending")
    if expected_auth_pending_at is not None:
        names["#c_pending_at"] = "auth_pending_at"
        values[":c_pending_at"] = int(expected_auth_pending_at)
        clauses.append("#c_pending_at = :c_pending_at")
    return _update_registry_item(
        user_uuid,
        sets,
        removes,
        condition=" AND ".join(clauses),
        names=names,
        values=values,
    )


def update_registry_last_login(
    user_uuid: str,
    expected_last_login_at: int,
    last_login_at: int,
    last_login_ip: str | None,
    access_logs: Sequence[Mapping[str, Any]],
) -> bool:
    """条件写最近登录与访问记录：last_login_at 自读取后未变才写，避免覆盖并发更新。"""
    sets: dict[str, Any] = {
        "last_login_at": int(last_login_at),
        "access_logs": [dict(entry) for entry in access_logs],
    }
    removes: list[str] = []
    if last_login_ip:
        sets["last_login_ip"] = last_login_ip
    else:
        removes.append("last_login_ip")
    return _update_registry_item(
        user_uuid,
        sets,
        removes,
        condition="attribute_not_exists(#c_last) OR #c_last = :c_last",
        names={"#c_last": "last_login_at"},
        values={":c_last": int(expected_last_login_at)},
    )


def delete_registry_item(user_uuid: str) -> None:
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "REGISTRY"}
    )


def delete_profile_item(user_uuid: str) -> None:
    if not user_uuid:
        return
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": f"USER#{user_uuid}", "sk": "PROFILE"}
    )


def delete_username_item(username_lower: str) -> None:
    if not username_lower:
        return
    _table_for(const.ENV_USERS_TABLE).delete_item(
        Key={"pk": f"USERNAME#{username_lower}", "sk": _META_SK}
    )


# ---------------------------------------------------------------------------
# API Key cloudjian-users（pk=APIKEY#{key_id}/META；owner 索引 USER#{uuid}/APIKEY#{ts}#{key_id}）
# ---------------------------------------------------------------------------

_API_KEY_INDEX_PREFIX = "APIKEY#"
_API_KEY_COUNT_SK = "APIKEY_COUNT"


def api_key_item_from_record(record: Mapping[str, Any]) -> dict[str, Any]:
    key_id = str(record.get("key_id") or "")
    owner_uuid = str(record.get("owner_uuid") or "")
    if not key_id or not owner_uuid:
        raise ValueError("invalid api key record")
    return _drop_none(
        {
            "pk": f"APIKEY#{key_id}",
            "sk": _META_SK,
            "schema_version": const.SCHEMA_VERSION,
            "key_id": key_id,
            "owner_uuid": owner_uuid,
            "name": str(record.get("name") or ""),
            "prefix": str(record.get("prefix") or ""),
            "secret_hash": str(record.get("secret_hash") or ""),
            "scopes": list(record.get("scopes") or []),
            "created_at": _int(record.get("created_at")),
            "expires_at": record.get("expires_at"),
            "last_used_at": record.get("last_used_at"),
            "updated_at": _int(record.get("updated_at")),
        }
    )


def api_key_record_from_item(item: Mapping[str, Any]) -> dict[str, Any]:
    record = _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})
    record["scopes"] = [str(scope) for scope in (record.get("scopes") or [])]
    record["created_at"] = _int(record.get("created_at"))
    record["updated_at"] = _int(record.get("updated_at"))
    if record.get("expires_at") is not None:
        record["expires_at"] = _int(record.get("expires_at"))
    else:
        record["expires_at"] = None
    if record.get("last_used_at") is not None:
        record["last_used_at"] = _int(record.get("last_used_at"))
    else:
        record["last_used_at"] = None
    return record


def _api_key_index_item(owner_uuid: str, key_id: str, created_at: int) -> dict[str, Any]:
    return {
        "pk": f"USER#{owner_uuid}",
        "sk": f"{_API_KEY_INDEX_PREFIX}{const.ts13(created_at)}#{key_id}",
        "key_id": key_id,
        "owner_uuid": owner_uuid,
        "created_at": int(created_at),
    }


def get_api_key(key_id: str, consistent: bool = True) -> dict[str, Any] | None:
    if not key_id:
        return None
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": f"APIKEY#{key_id}", "sk": _META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return api_key_record_from_item(item) if isinstance(item, dict) else None


def list_api_keys(owner_uuid: str) -> list[dict[str, Any]]:
    """列出用户全部 API Key，按 created_at 倒序；索引项与主记录任一缺失时跳过。"""
    if not owner_uuid:
        return []
    table = _table_for(const.ENV_USERS_TABLE)
    items = _query_pages(
        table,
        KeyConditionExpression=Key("pk").eq(f"USER#{owner_uuid}")
        & Key("sk").begins_with(_API_KEY_INDEX_PREFIX),
        ConsistentRead=True,
    )
    records: list[dict[str, Any]] = []
    for item in items:
        key_id = str(item.get("key_id") or str(item.get("sk") or "")[len(_API_KEY_INDEX_PREFIX):].split("#", 1)[-1])
        if not key_id:
            continue
        record = get_api_key(key_id)
        if record and str(record.get("owner_uuid") or "") == owner_uuid:
            records.append(record)
    records.sort(key=lambda record: (int(record.get("created_at") or 0), str(record.get("key_id") or "")), reverse=True)
    return records


def create_api_key(record: Mapping[str, Any]) -> str:
    """事务新建 API Key：计数上限检查 + Key 记录 + owner 索引项。

    返回 "ok" / "limit"（达到每用户上限）/ "conflict"（key_id 或索引项已存在）。
    """
    owner_uuid = str(record.get("owner_uuid") or "")
    key_id = str(record.get("key_id") or "")
    created_at = _int(record.get("created_at"))
    if not owner_uuid or not key_id:
        raise ValueError("invalid api key record")
    table = _table_for(const.ENV_USERS_TABLE)
    try:
        table.meta.client.transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": table.name,
                        "Key": {"pk": f"USER#{owner_uuid}", "sk": _API_KEY_COUNT_SK},
                        "UpdateExpression": "SET #count = if_not_exists(#count, :zero) + :one, updated_at = :now",
                        "ConditionExpression": "attribute_not_exists(#count) OR #count < :max",
                        "ExpressionAttributeNames": {"#count": "count"},
                        "ExpressionAttributeValues": {
                            ":zero": 0,
                            ":one": 1,
                            ":now": _int(record.get("updated_at") or created_at),
                            ":max": const.API_KEY_MAX_PER_USER,
                        },
                    }
                },
                {
                    "Put": {
                        "TableName": table.name,
                        "Item": api_key_item_from_record(record),
                        "ConditionExpression": "attribute_not_exists(pk) AND attribute_not_exists(sk)",
                    }
                },
                {
                    "Put": {
                        "TableName": table.name,
                        "Item": _api_key_index_item(owner_uuid, key_id, created_at),
                        "ConditionExpression": "attribute_not_exists(pk) AND attribute_not_exists(sk)",
                    }
                },
            ]
        )
        return "ok"
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code != "TransactionCanceledException":
            raise
        reasons = (exc.response or {}).get("CancellationReasons") or []
        if (
            reasons
            and isinstance(reasons[0], Mapping)
            and str(reasons[0].get("Code") or "") == "ConditionalCheckFailed"
        ):
            return "limit"
        return "conflict"


def update_api_key(owner_uuid: str, key_id: str, sets: Mapping[str, Any]) -> dict[str, Any] | None:
    """条件更新 API Key 的可改字段（name / expires_at / updated_at）；不存在或非本人返回 None。"""
    if not owner_uuid or not key_id or not sets:
        return None
    table = _table_for(const.ENV_USERS_TABLE)
    names: dict[str, str] = {}
    values: dict[str, Any] = {}
    parts: list[str] = []
    remove_parts: list[str] = []
    for index, (field, value) in enumerate(sets.items()):
        name_key = f"#f{index}"
        names[name_key] = field
        if value is None:
            remove_parts.append(name_key)
            continue
        value_key = f":v{index}"
        values[value_key] = value
        parts.append(f"{name_key} = {value_key}")
    expressions: list[str] = []
    if parts:
        expressions.append("SET " + ", ".join(parts))
    if remove_parts:
        expressions.append("REMOVE " + ", ".join(remove_parts))
    if not expressions:
        return None
    names["#owner"] = "owner_uuid"
    values[":owner"] = owner_uuid
    kwargs: dict[str, Any] = {
        "Key": {"pk": f"APIKEY#{key_id}", "sk": _META_SK},
        "UpdateExpression": " ".join(expressions),
        "ConditionExpression": "attribute_exists(pk) AND #owner = :owner",
        "ExpressionAttributeNames": names,
        "ReturnValues": "ALL_NEW",
    }
    if values:
        kwargs["ExpressionAttributeValues"] = values
    try:
        response = table.update_item(**kwargs)
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return None
        raise
    attributes = response.get("Attributes") if isinstance(response, dict) else None
    return api_key_record_from_item(attributes) if isinstance(attributes, dict) else None


def delete_api_key(owner_uuid: str, key_id: str, created_at: int) -> bool:
    """事务删除 API Key 记录、owner 索引项并扣减计数；不存在或非本人返回 False。"""
    if not owner_uuid or not key_id:
        return False
    table = _table_for(const.ENV_USERS_TABLE)
    try:
        table.meta.client.transact_write_items(
            TransactItems=[
                {
                    "Delete": {
                        "TableName": table.name,
                        "Key": {"pk": f"APIKEY#{key_id}", "sk": _META_SK},
                        "ConditionExpression": "attribute_exists(pk) AND owner_uuid = :owner",
                        "ExpressionAttributeValues": {":owner": owner_uuid},
                    }
                },
                {
                    "Delete": {
                        "TableName": table.name,
                        "Key": _api_key_index_item(owner_uuid, key_id, created_at),
                        "ConditionExpression": "attribute_exists(pk)",
                    }
                },
                {
                    "Update": {
                        "TableName": table.name,
                        "Key": {"pk": f"USER#{owner_uuid}", "sk": _API_KEY_COUNT_SK},
                        "UpdateExpression": "SET #count = if_not_exists(#count, :one) - :one, updated_at = :now",
                        "ExpressionAttributeNames": {"#count": "count"},
                        "ExpressionAttributeValues": {":one": 1, ":now": int(time.time() * 1000)},
                    }
                },
            ]
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code == "TransactionCanceledException":
            return False
        raise


def touch_api_key_last_used(key_id: str, now_ms: int) -> bool:
    """至多每 60 秒更新一次 last_used_at；条件未命中返回 False（不视为错误）。"""
    if not key_id:
        return False
    now = int(now_ms)
    try:
        _table_for(const.ENV_USERS_TABLE).update_item(
            Key={"pk": f"APIKEY#{key_id}", "sk": _META_SK},
            UpdateExpression="SET last_used_at = :now",
            ConditionExpression="attribute_exists(pk) AND (attribute_not_exists(last_used_at) OR last_used_at <= :cutoff)",
            ExpressionAttributeValues={
                ":now": now,
                ":cutoff": now - const.API_KEY_LAST_USED_UPDATE_MS,
            },
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def delete_api_keys_for_user(owner_uuid: str) -> int:
    """删除用户全部 API Key 记录、owner 索引项与计数项（delete_user 收尾阶段幂等调用）。"""
    if not owner_uuid:
        return 0
    table = _table_for(const.ENV_USERS_TABLE)
    items = _query_pages(
        table,
        KeyConditionExpression=Key("pk").eq(f"USER#{owner_uuid}")
        & Key("sk").begins_with(_API_KEY_INDEX_PREFIX),
        ConsistentRead=True,
    )
    deleted = 0
    for item in items:
        key_id = str(item.get("key_id") or str(item.get("sk") or "")[len(_API_KEY_INDEX_PREFIX):].split("#", 1)[-1])
        if key_id:
            table.delete_item(Key={"pk": f"APIKEY#{key_id}", "sk": _META_SK})
            deleted += 1
        if item.get("pk") is not None and item.get("sk") is not None:
            table.delete_item(Key={"pk": item.get("pk"), "sk": item.get("sk")})
    table.delete_item(Key={"pk": f"USER#{owner_uuid}", "sk": _API_KEY_COUNT_SK})
    return deleted


def scan_registry_rows(consistent: bool = False) -> list[dict[str, Any]]:
    table = _table_for(const.ENV_USERS_TABLE)
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    while True:
        kwargs: dict[str, Any] = {
            "FilterExpression": "#sk = :sk",
            "ExpressionAttributeNames": {"#sk": "sk"},
            "ExpressionAttributeValues": {":sk": "REGISTRY"},
            "ConsistentRead": bool(consistent),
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
            return rows


def profile_item_from_doc(user_uuid: str, profile: Mapping[str, Any]) -> dict[str, Any]:
    item = {
        "pk": f"USER#{user_uuid}",
        "sk": "PROFILE",
        "schema_version": const.SCHEMA_VERSION,
        "user_uuid": user_uuid,
        "ui_lang": profile.get("ui_lang"),
        "nickname": profile.get("nickname"),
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


def create_user_records(row: Mapping[str, Any]) -> bool:
    """事务新建用户：用户名唯一项、注册表行、默认偏好三项原子写入。

    三项均带条件 attribute_not_exists(pk)，任一失败全部不落库。用户名唯一项
    条件失败（用户名已被占用）返回 False；注册表/偏好条件失败或其它错误抛出。
    """
    user_uuid = str(row.get("user_uuid") or "")
    registry_item = registry_item_from_row(row)
    username_item = username_item_from_row(row)
    if not user_uuid or not registry_item or not username_item:
        raise ValueError("invalid user records")
    profile = dict(const.PROFILE_DEFAULTS)
    profile["version"] = 1
    created_at = _int(row.get("created_at"), 0) or _int(row.get("updated_at"), 0) or int(time.time() * 1000)
    profile["updated_at"] = created_at
    profile_item = profile_item_from_doc(user_uuid, profile)
    table = _table_for(const.ENV_USERS_TABLE)
    try:
        table.meta.client.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": table.name,
                        "Item": username_item,
                        "ConditionExpression": "attribute_not_exists(pk)",
                    }
                },
                {
                    "Put": {
                        "TableName": table.name,
                        "Item": registry_item,
                        "ConditionExpression": "attribute_not_exists(pk)",
                    }
                },
                {
                    "Put": {
                        "TableName": table.name,
                        "Item": profile_item,
                        "ConditionExpression": "attribute_not_exists(pk)",
                    }
                },
            ]
        )
        return True
    except ClientError as exc:
        code = str((exc.response or {}).get("Error", {}).get("Code") or "")
        if code != "TransactionCanceledException":
            raise
        reasons = (exc.response or {}).get("CancellationReasons") or []
        if (
            reasons
            and isinstance(reasons[0], Mapping)
            and str(reasons[0].get("Code") or "") == "ConditionalCheckFailed"
        ):
            return False
        raise


# ---------------------------------------------------------------------------
# 用户文件库 cloudjian-users（pk=USER#{uuid} / sk=FILE#{file_id}）
# ---------------------------------------------------------------------------


def file_item_from_doc(owner_uuid: str, file: Mapping[str, Any]) -> dict[str, Any]:
    file_id = str(file.get("file_id") or "")
    return _drop_none(
        {
            "pk": f"USER#{owner_uuid}",
            "sk": f"FILE#{file_id}",
            "schema_version": const.SCHEMA_VERSION,
            "file_id": file_id,
            "owner_uuid": owner_uuid,
            "filename": file.get("filename"),
            "size": file.get("size"),
            "content_type": file.get("content_type"),
            "storage_key": file.get("storage_key"),
            "created_at": file.get("created_at"),
        }
    )


def put_file_item(owner_uuid: str, file: Mapping[str, Any]) -> None:
    item = file_item_from_doc(owner_uuid, file)
    # 反向项让任意登录用户都能按 file_id 取到元数据；文件链接只要求登录。
    reverse = {**item, "pk": f"FILE#{item.get('file_id')}", "sk": "META"}
    table = _table_for(const.ENV_USERS_TABLE)
    table.meta.client.transact_write_items(
        TransactItems=[
            {"Put": {"TableName": table.name, "Item": item}},
            {"Put": {"TableName": table.name, "Item": reverse}},
        ]
    )


def get_file_item(file_id: str) -> dict[str, Any] | None:
    response = _table_for(const.ENV_USERS_TABLE).get_item(
        Key={"pk": f"FILE#{file_id}", "sk": "META"},
        ConsistentRead=True,
    )
    item = response.get("Item")
    if not isinstance(item, dict):
        return None
    return _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})


def query_file_items(owner_uuid: str) -> list[dict[str, Any]]:
    table = _table_for(const.ENV_USERS_TABLE)
    kwargs: dict[str, Any] = {
        "KeyConditionExpression": Key("pk").eq(f"USER#{owner_uuid}") & Key("sk").begins_with("FILE#")
    }
    items: list[dict[str, Any]] = []
    while True:
        response = table.query(**kwargs)
        items.extend(
            _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})
            for item in response.get("Items") or []
            if isinstance(item, dict)
        )
        last = response.get("LastEvaluatedKey")
        if not last:
            break
        kwargs["ExclusiveStartKey"] = last
    return items


def query_file_items_page(owner_uuid: str, page: int, page_size: int) -> tuple[list[dict[str, Any]], bool]:
    """按 FILE# SK 倒序取一页文件（ULID 倒序即创建时间倒序），返回 (items, has_more)。"""

    size = max(1, int(page_size))
    offset = max(0, (max(1, int(page)) - 1) * size)
    needed = offset + size + 1
    table = _table_for(const.ENV_USERS_TABLE)
    kwargs: dict[str, Any] = {
        "KeyConditionExpression": Key("pk").eq(f"USER#{owner_uuid}") & Key("sk").begins_with("FILE#"),
        "ScanIndexForward": False,
    }
    items: list[dict[str, Any]] = []
    while len(items) < needed:
        kwargs["Limit"] = needed - len(items)
        response = table.query(**kwargs)
        items.extend(
            _plain({name: value for name, value in item.items() if name not in {"pk", "sk"}})
            for item in response.get("Items") or []
            if isinstance(item, dict)
        )
        last = response.get("LastEvaluatedKey")
        if not last:
            break
        kwargs["ExclusiveStartKey"] = last
    return items[offset : offset + size], len(items) > offset + size


def delete_file_item(owner_uuid: str, file_id: str) -> None:
    table = _table_for(const.ENV_USERS_TABLE)
    table.meta.client.transact_write_items(
        TransactItems=[
            {"Delete": {"TableName": table.name, "Key": {"pk": f"USER#{owner_uuid}", "sk": f"FILE#{file_id}"}}},
            {"Delete": {"TableName": table.name, "Key": {"pk": f"FILE#{file_id}", "sk": "META"}}},
        ]
    )


def delete_all_file_items(owner_uuid: str) -> None:
    for item in query_file_items(owner_uuid):
        file_id = str(item.get("file_id") or "")
        if file_id:
            delete_file_item(owner_uuid, file_id)


# ---------------------------------------------------------------------------
# TTL 历史数据修正（一次性维护任务 repair_ttl）
# ---------------------------------------------------------------------------


def repair_legacy_ttl(table_env: str) -> dict[str, int]:
    """扫描表中毫秒量级的 ttl 属性并原地改为 epoch 秒。

    仅筛选 `attribute_exists(ttl) AND ttl >= const.TTL_LEGACY_MS_THRESHOLD` 的项，
    用单行条件 UpdateItem 只 SET ttl（条件 ttl 仍等于旧值），不覆盖其他字段；
    条件失败计为 conflicts，由下一次执行收敛。返回扫描/修正/冲突计数与页数。
    """
    table = _table_for(table_env)
    scanned = 0
    repaired = 0
    conflicts = 0
    pages = 0
    start: dict[str, Any] | None = None
    while True:
        kwargs: dict[str, Any] = {
            "FilterExpression": "attribute_exists(#ttl) AND #ttl >= :threshold",
            "ProjectionExpression": "pk, sk, #ttl",
            "ExpressionAttributeNames": {"#ttl": "ttl"},
            "ExpressionAttributeValues": {":threshold": const.TTL_LEGACY_MS_THRESHOLD},
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.scan(**kwargs)
        pages += 1
        for item in response.get("Items") or []:
            if not isinstance(item, dict):
                continue
            pk = item.get("pk")
            sk = item.get("sk")
            old_ttl = _int(item.get("ttl"))
            if not pk or not sk or old_ttl < const.TTL_LEGACY_MS_THRESHOLD:
                continue
            scanned += 1
            new_ttl = const.epoch_sec(old_ttl)
            try:
                table.update_item(
                    Key={"pk": pk, "sk": sk},
                    UpdateExpression="SET #ttl = :new_ttl",
                    ConditionExpression="attribute_exists(pk) AND #ttl = :old_ttl",
                    ExpressionAttributeNames={"#ttl": "ttl"},
                    ExpressionAttributeValues={":new_ttl": new_ttl, ":old_ttl": old_ttl},
                )
                repaired += 1
            except ClientError as exc:
                code = str((exc.response or {}).get("Error", {}).get("Code") or "")
                if code != "ConditionalCheckFailedException":
                    raise
                conflicts += 1
        start = response.get("LastEvaluatedKey")
        if not start:
            break
    return {
        "scanned": scanned,
        "repaired": repaired,
        "conflicts": conflicts,
        "pages": pages,
    }
