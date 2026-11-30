#!/usr/bin/env python3
"""把六类存储对象从 Parquet/JSON 迁移为 MessagePack（一次性、幂等）。

对应需求：注册表 / 共享收件箱 / 用户索引 / 图片引用 / 共享记录 / 任务文档。
新对象写在新键（`.msgpack`），旧对象保留不动，读路径先新后旧；稳定后再删旧对象。

用法：
    python scripts/migrate_msgpack.py --dry-run     # 只统计，不写
    python scripts/migrate_msgpack.py              # 执行迁移（已存在的 msgpack 不覆盖）
    python scripts/migrate_msgpack.py --verify     # 校验新旧对象数量与键集合

需要环境变量 DATA_BUCKET（与 Lambda 一致），凭证走默认 AWS 链。
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))

from cloudjian_common import common, const  # noqa: E402


def _users() -> list[str]:
    out: list[str] = []
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if owner and not owner.startswith("_"):
            out.append(owner)
    return out


def _migrate_rows(new_key: str, legacy_key: str, reader: Callable[[], list[dict[str, Any]]]) -> str:
    if common.head(new_key) is not None:
        return "skip-exists"
    rows = reader()
    if not rows and common.head(legacy_key) is None:
        return "skip-missing"
    try:
        common.write_msgpack_rows(new_key, rows, if_none_match=True)
    except common.S3Conflict:
        return "skip-race"
    return f"migrate({len(rows)})"


def _migrate_doc(new_key: str, legacy_key: str, reader: Callable[[], Any]) -> str:
    if common.head(new_key) is not None:
        return "skip-exists"
    value = reader()
    if value is None:
        return "skip-missing"
    try:
        common.put_msgpack(new_key, value, if_none_match=True)
    except common.S3Conflict:
        return "skip-race"
    return "migrate"


def migrate_registry(dry: bool) -> str:
    return _plan(
        dry,
        "registry",
        lambda: _migrate_rows(
            const.REGISTRY, const.LEGACY_REGISTRY,
            lambda: common.read_parquet(const.LEGACY_REGISTRY, missing_ok=True),
        ),
        lambda: "exists" if common.head(const.REGISTRY) is not None else "missing",
    )


def migrate_inbox(dry: bool) -> str:
    return _plan(
        dry,
        "share_inbox",
        lambda: _migrate_rows(
            const.SHARE_INBOX, const.LEGACY_SHARE_INBOX,
            lambda: common.read_parquet(const.LEGACY_SHARE_INBOX, missing_ok=True),
        ),
        lambda: "exists" if common.head(const.SHARE_INBOX) is not None else "missing",
    )


def migrate_user(owner: str, dry: bool) -> list[str]:
    out: list[str] = []
    legacy_index = common.user_key(owner, const.LEGACY_INDEX)
    out.append(
        _plan(
            dry,
            f"index:{owner}",
            lambda: _migrate_rows(
                common.index_key(owner), legacy_index,
                lambda: common.read_parquet(legacy_index, missing_ok=True),
            ),
            lambda: "exists" if common.head(common.index_key(owner)) is not None else "missing",
        )
    )
    legacy_delta = common.user_key(owner, const.LEGACY_INDEX_DELTA)
    out.append(
        _plan(
            dry,
            f"index_delta:{owner}",
            lambda: _migrate_doc(
                common.index_delta_key(owner), legacy_delta,
                lambda: common.get_json(legacy_delta, missing_ok=True)[0],
            ),
            lambda: "exists" if common.head(common.index_delta_key(owner)) is not None else "missing",
        )
    )
    for item in common.list_all(common.user_key(owner, const.INDEX_JOURNALS)):
        key = item["key"]
        if not key.endswith(".json"):
            continue
        new_key = key[: -len(".json")] + ".msgpack"
        out.append(
            _plan(
                dry,
                f"journal:{key}",
                lambda k=key, nk=new_key: _migrate_doc(
                    nk, k, lambda: common.get_json(k, missing_ok=True)[0]
                ),
                lambda nk=new_key: "exists" if common.head(nk) is not None else "missing",
            )
        )

    legacy_refs = common.user_key(owner, const.LEGACY_ASSETS_REFS)
    out.append(
        _plan(
            dry,
            f"refs:{owner}",
            lambda: _migrate_doc(
                common.refs_key(owner), legacy_refs,
                lambda: common.get_json(legacy_refs, missing_ok=True)[0],
            ),
            lambda: "exists" if common.head(common.refs_key(owner)) is not None else "missing",
        )
    )

    for item in common.list_all(common.shares_prefix(owner)):
        key = item["key"]
        name = key.rsplit("/", 1)[-1]
        if name == "_index.json":
            new_key = key[: -len(".json")] + ".msgpack"
            out.append(
                _plan(
                    dry,
                    f"shares_index:{owner}",
                    lambda k=key, nk=new_key: _migrate_doc(
                        nk, k, lambda: common.get_json(k, missing_ok=True)[0]
                    ),
                    lambda nk=new_key: "exists" if common.head(nk) is not None else "missing",
                )
            )
            continue
        if not key.endswith(".json"):
            continue
        new_key = key[: -len(".json")] + ".msgpack"
        if common.head(new_key) is not None:
            out.append(f"share:{key} skip-exists")
            continue
        out.append(
            _plan(
                dry,
                f"share:{key}",
                lambda k=key, nk=new_key: _migrate_doc(
                    nk, k, lambda: common.get_json(k, missing_ok=True)[0]
                ),
                lambda nk=new_key: "exists" if common.head(nk) is not None else "missing",
            )
        )

    for item in common.list_all(common.jobs_prefix(owner)):
        key = item["key"]
        if "/_locks/" in key or not key.endswith(".json"):
            continue
        new_key = key[: -len(".json")] + ".msgpack"
        out.append(
            _plan(
                dry,
                f"job:{key}",
                lambda k=key, nk=new_key: _migrate_doc(
                    nk, k, lambda: common.get_json(k, missing_ok=True)[0]
                ),
                lambda nk=new_key: "exists" if common.head(nk) is not None else "missing",
            )
        )
    return out


def _plan(dry: bool, label: str, migrate: Callable[[], str], probe: Callable[[], str]) -> str:
    if dry:
        return f"{label}: {'to-migrate' if probe() == 'missing' else probe()}"
    return f"{label}: {migrate()}"


def verify() -> int:
    problems = 0
    for label, new_key, legacy_key, count in _verify_pairs():
        new_exists = common.head(new_key) is not None
        legacy_exists = common.head(legacy_key) is not None
        if not new_exists and legacy_exists:
            print(f"MISSING {label}: legacy 存在但 msgpack 未生成")
            problems += 1
            continue
        if not new_exists:
            continue
        if count is not None:
            got = len(common.read_msgpack_rows(new_key) or [])
            want = len(count() or [])
            if got != want:
                print(f"MISMATCH {label}: msgpack {got} 行 / legacy {want} 行")
                problems += 1
    print(f"verify done: {problems} problem(s)")
    return 1 if problems else 0


def _verify_pairs():
    yield (
        "registry",
        const.REGISTRY,
        const.LEGACY_REGISTRY,
        lambda: common.read_parquet(const.LEGACY_REGISTRY, missing_ok=True),
    )
    yield (
        "share_inbox",
        const.SHARE_INBOX,
        const.LEGACY_SHARE_INBOX,
        lambda: common.read_parquet(const.LEGACY_SHARE_INBOX, missing_ok=True),
    )
    for owner in _users():
        yield (
            f"index:{owner}",
            common.index_key(owner),
            common.user_key(owner, const.LEGACY_INDEX),
            lambda o=owner: common.read_parquet(common.user_key(o, const.LEGACY_INDEX), missing_ok=True),
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    if not os.environ.get("DATA_BUCKET"):
        print("缺少 DATA_BUCKET 环境变量", file=sys.stderr)
        return 1
    if args.verify:
        return verify()

    results = [migrate_registry(args.dry_run), migrate_inbox(args.dry_run)]
    for owner in _users():
        results.extend(migrate_user(owner, args.dry_run))
    for line in results:
        print(line)
    moved = sum(1 for line in results if ": migrate" in line or "migrate(" in line)
    print(f"{'dry-run' if args.dry_run else 'migrated'}: {len(results)} object(s), {moved} changed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
