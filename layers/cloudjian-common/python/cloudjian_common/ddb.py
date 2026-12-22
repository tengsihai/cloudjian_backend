"""DynamoDB 笔记索引读写。

只负责 `cloudjian-notes` 表的单条读写与查询；权限、正文、搜索仍在各自模块。
表名从 `NOTES_TABLE` 环境变量读取，缺失即失败（与其它配置同口径）。

索引按 generation 隔离：
- 代际 0 沿用 `PK=NOTE#{id}` / `SK=META` 与历史 GSI 键；
- 非 0 代际为 `PK=NOTE#{id}` / `SK=GEN#{generation}`，GSI 键带 `GEN#{generation}`；
- 稳定归属项 `PK=NOTE#{id}` / `SK=ROUTE` 记录 owner_uuid；
- 指针项 `PK=INDEX#{owner}` / `SK=ACTIVE` 记录 active generation、previous_generation、generations；
  全局公开索引 owner 使用 `INDEX#__public__`，并记录 building_generation。
"""

from __future__ import annotations

import os
import time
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
_NOTE_ROUTE_SK = "ROUTE"
_NOTE_UPDATE_SKIP = frozenset({"pk", "sk", "active_share_count"})
_NOTE_UPDATE_REMOVE = ("links", "files", "trashed_at", "purge_after", "gsi_category_pk", "gsi_category_sk")
_POINTER_SK = "ACTIVE"
_DEFAULT_GEN = const.DEFAULT_INDEX_GENERATION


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


def _norm_generation(value: Any) -> str:
    if value is None:
        return _DEFAULT_GEN
    text = str(value)
    return text if text else _DEFAULT_GEN


def _note_row_sk(generation: str) -> str:
    return _NOTE_META_SK if generation == _DEFAULT_GEN else f"GEN#{generation}"


def _owner_gsi_prefix(owner_uuid: str, generation: str) -> str:
    if generation == _DEFAULT_GEN:
        return f"USER#{owner_uuid}"
    return f"USER#{owner_uuid}#GEN#{generation}"


# ---------------------------------------------------------------------------
# generation pointers (stored in cloudjian-notes)
# ---------------------------------------------------------------------------


def get_index_generation_state(owner_uuid: str) -> dict[str, Any] | None:
    response = _table().get_item(
        Key={"pk": f"INDEX#{owner_uuid}", "sk": _POINTER_SK},
        ConsistentRead=True,
    )
    item = response.get("Item")
    return _plain(item) if isinstance(item, dict) else None


def get_active_generation(owner_uuid: str) -> str:
    state = get_index_generation_state(owner_uuid)
    return _norm_generation(state.get("generation") if isinstance(state, dict) else None)


def get_index_generations(owner_uuid: str) -> list[str]:
    state = get_index_generation_state(owner_uuid) or {}
    generations: list[str] = []
    for value in state.get("generations") or []:
        gen = _norm_generation(value)
        if gen not in generations:
            generations.append(gen)
    for field_name in ("generation", "previous_generation"):
        value = state.get(field_name)
        if value is not None:
            gen = _norm_generation(value)
            if gen not in generations:
                generations.append(gen)
    if _DEFAULT_GEN not in generations:
        generations.insert(0, _DEFAULT_GEN)
    return generations


def _expected_generation_clause(attr_names: dict[str, str], attr_values: dict[str, Any], expected: str) -> str:
    attr_names["#c_gen"] = "generation"
    attr_values[":c_gen"] = expected
    if expected == _DEFAULT_GEN:
        # 历史代际 0 的项没有 generation 属性；新写的代际 0 也可能带 "0"。
        return "(attribute_not_exists(#c_gen) OR #c_gen = :c_gen)"
    return "#c_gen = :c_gen"


def switch_index_generation(owner_uuid: str, new_generation: str, expected_generation: str) -> bool:
    """条件切换 active generation 指针；保留旧代际并记录 previous_generation / generations。"""
    table = _table()
    new_gen = _norm_generation(new_generation)
    expected = _norm_generation(expected_generation)
    state = get_index_generation_state(owner_uuid) or {}
    generations = [str(g) for g in (state.get("generations") or []) if g]
    if _DEFAULT_GEN not in generations:
        generations.insert(0, _DEFAULT_GEN)
    for value in (expected, new_gen):
        if value not in generations:
            generations.append(value)
    now = int(time.time() * 1000)
    if expected != _DEFAULT_GEN:
        condition = "attribute_exists(pk) AND #g = :expected"
    else:
        # 历史用户可能还没有指针项，缺少指针等价于代际 0。
        condition = "attribute_not_exists(pk) OR attribute_not_exists(#g) OR #g = :expected"
    try:
        table.update_item(
            Key={"pk": f"INDEX#{owner_uuid}", "sk": _POINTER_SK},
            UpdateExpression="SET #g = :new, #prev = :expected, #gens = :gens, #sw = :now, #ua = :now",
            ConditionExpression=condition,
            ExpressionAttributeNames={"#g": "generation", "#prev": "previous_generation", "#gens": "generations", "#sw": "switched_at", "#ua": "updated_at"},
            ExpressionAttributeValues={":new": new_gen, ":expected": expected, ":gens": generations, ":now": now},
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def rollback_index_generation(owner_uuid: str, expected_current: str, target_generation: str) -> bool:
    """仅当指针仍为 expected_current 且 target 是保留代际时，切回 target（保留旧代际数据）。"""
    table = _table()
    expected = _norm_generation(expected_current)
    target = _norm_generation(target_generation)
    state = get_index_generation_state(owner_uuid) or {}
    retained = [str(g) for g in (state.get("generations") or [])]
    previous = state.get("previous_generation")
    if target not in retained and target != previous and target != _DEFAULT_GEN:
        return False
    generations = retained or [_DEFAULT_GEN]
    for value in (expected, target):
        if value not in generations:
            generations.append(value)
    now = int(time.time() * 1000)
    try:
        table.update_item(
            Key={"pk": f"INDEX#{owner_uuid}", "sk": _POINTER_SK},
            UpdateExpression="SET #g = :target, #prev = :expected, #gens = :gens, #sw = :now, #ua = :now",
            ConditionExpression="#g = :expected",
            ExpressionAttributeNames={"#g": "generation", "#prev": "previous_generation", "#gens": "generations", "#sw": "switched_at", "#ua": "updated_at"},
            ExpressionAttributeValues={":target": target, ":expected": expected, ":gens": generations, ":now": now},
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def delete_index_generation_state(owner_uuid: str) -> None:
    _table().delete_item(Key={"pk": f"INDEX#{owner_uuid}", "sk": _POINTER_SK})


def get_public_index_state() -> dict[str, Any]:
    return get_index_generation_state(const.PUBLIC_INDEX_OWNER) or {}


def get_public_index_active_generation() -> str:
    return _norm_generation(get_public_index_state().get("generation"))


def get_public_index_write_generation() -> str:
    state = get_public_index_state()
    building = state.get("building_generation")
    if building:
        return _norm_generation(building)
    return _norm_generation(state.get("generation"))


def begin_public_index_build(job_id: str) -> str:
    """标记公开索引进入 shadow 构建并返回当前 active generation（用于切换期望值）。"""
    table = _table()
    state = get_index_generation_state(const.PUBLIC_INDEX_OWNER) or {}
    active = _norm_generation(state.get("generation"))
    now = int(time.time() * 1000)
    table.update_item(
        Key={"pk": f"INDEX#{const.PUBLIC_INDEX_OWNER}", "sk": _POINTER_SK},
        UpdateExpression="SET #bld = :job, #bs = :now, #ua = :now",
        ExpressionAttributeNames={"#bld": "building_generation", "#bs": "building_started_at", "#ua": "updated_at"},
        ExpressionAttributeValues={":job": str(job_id), ":now": now},
    )
    return active


def cancel_public_index_build(job_id: str) -> bool:
    try:
        _table().update_item(
            Key={"pk": f"INDEX#{const.PUBLIC_INDEX_OWNER}", "sk": _POINTER_SK},
            UpdateExpression="REMOVE #bld, #bs SET #ua = :now",
            ConditionExpression="#bld = :job",
            ExpressionAttributeNames={"#bld": "building_generation", "#bs": "building_started_at", "#ua": "updated_at"},
            ExpressionAttributeValues={":job": str(job_id), ":now": int(time.time() * 1000)},
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def switch_public_index_generation(new_generation: str, expected_generation: str) -> bool:
    """全量重建收尾：条件切换公开索引 active generation，保留旧代际并清除 building 标记。"""
    table = _table()
    new_gen = _norm_generation(new_generation)
    expected = _norm_generation(expected_generation)
    state = get_index_generation_state(const.PUBLIC_INDEX_OWNER) or {}
    current = _norm_generation(state.get("generation"))
    if current == new_gen and state.get("building_generation") in (None, new_gen):
        if state.get("building_generation"):
            try:
                cancel_public_index_build(new_gen)
            except Exception:  # noqa: BLE001 - 清理 building 标记失败不改变已切换事实
                pass
        return True
    generations = [str(g) for g in (state.get("generations") or []) if g]
    if _DEFAULT_GEN not in generations:
        generations.insert(0, _DEFAULT_GEN)
    for value in (expected, new_gen):
        if value not in generations:
            generations.append(value)
    now = int(time.time() * 1000)
    condition = "#bld = :new"
    if expected != _DEFAULT_GEN:
        condition = "#bld = :new AND #g = :expected"
    else:
        condition = "#bld = :new AND (attribute_not_exists(pk) OR attribute_not_exists(#g) OR #g = :expected)"
    try:
        table.update_item(
            Key={"pk": f"INDEX#{const.PUBLIC_INDEX_OWNER}", "sk": _POINTER_SK},
            UpdateExpression="SET #g = :new, #prev = :expected, #gens = :gens, #sw = :now, #ua = :now REMOVE #bld, #bs",
            ConditionExpression=condition,
            ExpressionAttributeNames={"#g": "generation", "#prev": "previous_generation", "#gens": "generations", "#sw": "switched_at", "#ua": "updated_at", "#bld": "building_generation", "#bs": "building_started_at"},
            ExpressionAttributeValues={":new": new_gen, ":expected": expected, ":gens": generations, ":now": now},
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


# ---------------------------------------------------------------------------
# note rows
# ---------------------------------------------------------------------------


def note_item_from_row(row: Mapping[str, Any], generation: str | None = None) -> dict[str, Any]:
    """把索引行映射为 DynamoDB 项目；缺省字段按契约补默认值。"""
    note_id = str(row.get("note_id") or "")
    owner_uuid = str(row.get("owner_uuid") or "")
    gen = _norm_generation(generation if generation is not None else row.get("generation"))
    category_path = str(row.get("category_path") if row.get("category_path") is not None else "")
    slug = str(row.get("slug") or "")
    updated_at = _int(row.get("updated_at"))
    state = str(row.get("state") or const.TARGET_ACTIVE)
    title = str(row.get("title") or "")

    item: dict[str, Any] = {
        "pk": f"NOTE#{note_id}",
        "sk": _note_row_sk(gen),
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
        "gsi_owner_pk": _owner_gsi_prefix(owner_uuid, gen),
        "gsi_owner_sk": f"UPDATED#{updated_at:013d}#{note_id}",
    }
    if gen != _DEFAULT_GEN:
        item["generation"] = gen
    if row.get("links") is not None:
        item["links"] = [str(target) for target in (row.get("links") or [])]
    if row.get("files") is not None:
        item["files"] = [str(file_id) for file_id in (row.get("files") or [])]
    if state == const.TARGET_ACTIVE:
        category_pk = f"{_owner_gsi_prefix(owner_uuid, gen)}#CAT#{category_path}"
        item["gsi_category_pk"] = category_pk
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
    if row.get("generation") is not None:
        row["generation"] = _norm_generation(row.get("generation"))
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


def get_note_route(note_id: str, consistent: bool = True) -> dict[str, Any] | None:
    if not note_id:
        return None
    response = _table().get_item(
        Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_ROUTE_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return _plain(item) if isinstance(item, dict) else None


def put_note_route(note_id: str, owner_uuid: str) -> None:
    if not note_id or not owner_uuid:
        return
    try:
        _table().put_item(
            Item={
                "pk": f"NOTE#{note_id}",
                "sk": _NOTE_ROUTE_SK,
                "schema_version": const.SCHEMA_VERSION,
                "note_id": note_id,
                "owner_uuid": owner_uuid,
            },
            ConditionExpression="attribute_not_exists(pk) OR owner_uuid = :owner",
            ExpressionAttributeValues={":owner": owner_uuid},
        )
    except ClientError as exc:
        if _is_conditional_failure(exc):
            raise RuntimeError("note_route_conflict") from exc
        raise


def get_note_owner(note_id: str) -> str | None:
    route = get_note_route(note_id)
    if route and route.get("owner_uuid"):
        return str(route.get("owner_uuid"))
    response = _table().get_item(
        Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_META_SK},
        ConsistentRead=True,
    )
    item = response.get("Item")
    if isinstance(item, dict) and item.get("owner_uuid"):
        return str(item.get("owner_uuid"))
    return None


def get_note_item(
    note_id: str,
    consistent: bool = True,
    owner_uuid: str | None = None,
    generation: str | None = None,
) -> dict[str, Any] | None:
    if not note_id:
        return None
    if owner_uuid:
        gen = _norm_generation(generation if generation is not None else get_active_generation(owner_uuid))
        response = _table().get_item(
            Key={"pk": f"NOTE#{note_id}", "sk": _note_row_sk(gen)},
            ConsistentRead=consistent,
        )
        item = response.get("Item")
        return item if isinstance(item, dict) else None
    if generation is not None:
        gen = _norm_generation(generation)
        response = _table().get_item(
            Key={"pk": f"NOTE#{note_id}", "sk": _note_row_sk(gen)},
            ConsistentRead=consistent,
        )
        item = response.get("Item")
        return item if isinstance(item, dict) else None
    route = get_note_route(note_id, consistent=consistent)
    if route and route.get("owner_uuid"):
        owner = str(route.get("owner_uuid"))
        gen = get_active_generation(owner)
        response = _table().get_item(
            Key={"pk": f"NOTE#{note_id}", "sk": _note_row_sk(gen)},
            ConsistentRead=consistent,
        )
        item = response.get("Item")
        if isinstance(item, dict):
            return item
        return None
    response = _table().get_item(
        Key={"pk": f"NOTE#{note_id}", "sk": _NOTE_META_SK},
        ConsistentRead=consistent,
    )
    item = response.get("Item")
    return item if isinstance(item, dict) else None


def put_note_row(row: Mapping[str, Any], generation: str | None = None) -> None:
    """整行覆盖写笔记项；仅索引重建/修复与删除标记使用。"""
    if str(row.get("state") or "") == const.TARGET_DELETED:
        delete_note_item(str(row.get("note_id") or ""))
        return
    gen = _norm_generation(generation if generation is not None else row.get("generation"))
    item = note_item_from_row(row, gen)
    if not item.get("note_id"):
        return
    _table().put_item(Item=item)
    put_note_route(str(item["note_id"]), str(item.get("owner_uuid") or ""))


def create_note_item(row: Mapping[str, Any], generation: str | None = None) -> bool:
    """条件新建当前代际笔记项：PutItem + attribute_not_exists(pk)；已存在返回 False。"""
    owner_uuid = str(row.get("owner_uuid") or "")
    gen = _norm_generation(generation if generation is not None else (row.get("generation") or get_active_generation(owner_uuid)))
    item = note_item_from_row(row, gen)
    if not item.get("note_id"):
        return False
    try:
        _table().put_item(Item=item, ConditionExpression="attribute_not_exists(pk) AND attribute_not_exists(sk)")
        put_note_route(str(item["note_id"]), owner_uuid)
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def update_note_item(
    row: Mapping[str, Any],
    expected_version: int | None = None,
    expected_state: str | None = None,
    expected_key: str | None = None,
    generation: str | None = None,
    expected_generation: str | None = None,
) -> bool:
    """单行条件更新笔记项：UpdateItem，不整行覆盖、不触碰 active_share_count。

    条件：行必须存在，且 generation 与预期一致（防止在线写落到旧代际）；
    expected_version / expected_state / expected_key 给出时分别附加。返回 False 表示条件未命中。
    """
    owner_uuid = str(row.get("owner_uuid") or "")
    gen = _norm_generation(generation if generation is not None else (row.get("generation") or get_active_generation(owner_uuid)))
    expected_gen = _norm_generation(expected_generation if expected_generation is not None else gen)
    item = note_item_from_row(row, gen)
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
    clauses = ["attribute_exists(pk)", _expected_generation_clause(attr_names, attr_values, expected_gen)]
    if expected_version is not None:
        attr_names["#c_version"] = "version"
        attr_values[":c_version"] = int(expected_version)
        clauses.append("#c_version = :c_version")
    if expected_state is not None:
        attr_names["#c_state"] = "state"
        attr_values[":c_state"] = str(expected_state)
        clauses.append("#c_state = :c_state")
    if expected_key is not None:
        attr_names["#c_key"] = "key"
        attr_values[":c_key"] = str(expected_key)
        clauses.append("#c_key = :c_key")
    try:
        _table().update_item(
            Key={"pk": f"NOTE#{item['note_id']}", "sk": _note_row_sk(gen)},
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


def add_note_share_count(note_id: str, delta: int, owner_uuid: str | None = None, generation: str | None = None) -> bool:
    """单篇共享计数增减：UpdateItem ADD active_share_count :delta（带 active generation 条件）。"""
    if not note_id or not delta:
        return False
    owner = owner_uuid or get_note_owner(note_id)
    if not owner:
        return False
    gen = _norm_generation(generation if generation is not None else get_active_generation(owner))
    attr_names: dict[str, str] = {}
    attr_values: dict[str, Any] = {":delta": int(delta)}
    gen_clause = _expected_generation_clause(attr_names, attr_values, gen)
    try:
        _table().update_item(
            Key={"pk": f"NOTE#{note_id}", "sk": _note_row_sk(gen)},
            UpdateExpression="ADD active_share_count :delta",
            ConditionExpression=f"attribute_exists(pk) AND {gen_clause}",
            ExpressionAttributeNames=attr_names,
            ExpressionAttributeValues=attr_values,
        )
        return True
    except ClientError as exc:
        if _is_conditional_failure(exc):
            return False
        raise


def delete_note_item(note_id: str) -> None:
    """彻底删除笔记：删除该 note_id 的全部代际行与 ROUTE（全分页）。"""
    if not note_id:
        return
    table = _table()
    keys: list[dict[str, Any]] = []
    start: Mapping[str, Any] | None = None
    while True:
        kwargs: dict[str, Any] = {
            "KeyConditionExpression": Key("pk").eq(f"NOTE#{note_id}"),
        }
        if start:
            kwargs["ExclusiveStartKey"] = start
        response = table.query(**kwargs)
        for item in response.get("Items") or []:
            if isinstance(item, dict) and item.get("pk") is not None and item.get("sk") is not None:
                keys.append({"pk": item.get("pk"), "sk": item.get("sk")})
        start = response.get("LastEvaluatedKey")
        if not start:
            break
    _batch_delete_keys(table, keys)


def delete_notes_for_owner(owner_uuid: str, generation: str | None = None) -> None:
    """仅删除指定代际（缺省 active）的 owner 笔记行，不删除稳定 ROUTE 与其他代际。"""
    gen = _norm_generation(generation if generation is not None else get_active_generation(owner_uuid))
    items = query_all_notes(owner_uuid, gen)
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
    """删除用户任务：跨全部保留代际分批删除笔记行及其 ROUTE 归属项。"""

    batch_size = max(1, int(limit))
    table = _table()
    keys: list[dict[str, Any]] = []
    route_note_ids: set[str] = set()
    for gen in get_index_generations(owner_uuid):
        remaining = batch_size - len(keys)
        if remaining <= 0:
            break
        items, _start = query_notes(owner_uuid, None, remaining, None, gen)
        for item in items:
            if item.get("pk") is None or item.get("sk") is None:
                continue
            keys.append({"pk": item.get("pk"), "sk": item.get("sk")})
            note_id = str(item.get("note_id") or "")
            if note_id:
                route_note_ids.add(note_id)
    for note_id in route_note_ids:
        keys.append({"pk": f"NOTE#{note_id}", "sk": _NOTE_ROUTE_SK})
    return _batch_delete_keys(table, keys)


def query_notes(
    owner_uuid: str,
    category_path: str | None = None,
    limit: int | None = None,
    exclusive_start_key: Mapping[str, Any] | None = None,
    generation: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """按 owner（可选按笔记本）查询当前/指定代际；SK 为 UPDATED#，默认按更新时间倒序。"""
    gen = _norm_generation(generation if generation is not None else get_active_generation(owner_uuid))
    prefix = _owner_gsi_prefix(owner_uuid, gen)
    kwargs: dict[str, Any] = {"ScanIndexForward": False}
    if category_path is not None:
        kwargs["IndexName"] = "ByCategory"
        kwargs["KeyConditionExpression"] = Key("gsi_category_pk").eq(f"{prefix}#CAT#{category_path}")
    else:
        kwargs["IndexName"] = "ByOwner"
        kwargs["KeyConditionExpression"] = Key("gsi_owner_pk").eq(prefix)
    if limit is not None:
        kwargs["Limit"] = max(1, int(limit))
    if exclusive_start_key:
        kwargs["ExclusiveStartKey"] = exclusive_start_key
    response = _table().query(**kwargs)
    items = response.get("Items") or []
    last_key = response.get("LastEvaluatedKey")
    return [item for item in items if isinstance(item, dict)], last_key


def query_all_notes(owner_uuid: str, generation: str | None = None) -> list[dict[str, Any]]:
    gen = _norm_generation(generation if generation is not None else get_active_generation(owner_uuid))
    rows: list[dict[str, Any]] = []
    start: dict[str, Any] | None = None
    while True:
        items, start = query_notes(owner_uuid, None, None, start, gen)
        rows.extend(items)
        if not start:
            return rows
