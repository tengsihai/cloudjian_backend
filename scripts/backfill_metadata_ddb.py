#!/usr/bin/env python3
"""把 S3 存量元数据回填到 DynamoDB：dirs / shares / users / jobs。

用法（需 AWS 凭证与 DATA_BUCKET / DIRS_TABLE / SHARES_TABLE / JOBS_TABLE / USERS_TABLE）：

    python scripts/backfill_metadata_ddb.py --dry-run
    python scripts/backfill_metadata_ddb.py --user <user_uuid>

幂等：按主键 PutItem 覆盖，可重复执行。
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))

# 回填读 S3，避免 read_* 在 ddb 模式下读目标表。
os.environ.setdefault("STORAGE_MODE", "s3")

from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402

REQUIRED = ("DIRS_TABLE", "SHARES_TABLE", "JOBS_TABLE", "USERS_TABLE")


def _owners(user: str | None) -> list[str]:
    if user:
        return [user]
    owners = []
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if owner and not owner.startswith("_"):
            owners.append(owner)
    return owners


def _iter_docs(prefix: str, suffix: str):
    for item in common.list_all(prefix):
        key = str(item.get("key") or "")
        if not key.endswith(suffix):
            continue
        value, _ = common.get_doc(key, missing_ok=True)
        if isinstance(value, dict):
            yield key, value


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--user", help="只回填指定 user_uuid")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    missing = [name for name in REQUIRED if not os.environ.get(name)]
    if missing:
        print(f"缺少环境变量：{', '.join(missing)}", file=sys.stderr)
        return 2

    owners = _owners(args.user)
    counts = {"registry": 0, "profile": 0, "team": 0, "share": 0, "dir": 0, "job": 0}

    # 注册表 + 用户名唯一项
    registry = common.read_registry() or []
    for row in registry:
        counts["registry"] += 1
        if not args.dry_run:
            ddbx.put_registry_row(row)
            lower = str(row.get("username_lower") or "")
            if lower:
                try:
                    ddbx.put_username_item(lower, str(row.get("user_uuid") or ""))
                except Exception:  # noqa: BLE001 - 已存在则跳过
                    pass

    # 团队配置
    team, _ = common.get_json(common.team_config_key(), missing_ok=True)
    if isinstance(team, dict):
        counts["team"] = 1
        if not args.dry_run:
            ddbx.put_team_config_item(team, expected_version=None)

    for owner in owners:
        profile, _ = common.get_json(common.profile_key(owner), missing_ok=True)
        if isinstance(profile, dict):
            counts["profile"] += 1
            if not args.dry_run:
                ddbx.put_profile_item(owner, profile)

        for _key, record in _iter_docs(common.shares_prefix(owner), ".msgpack"):
            counts["share"] += 1
            if not args.dry_run:
                ddbx.put_share_record(record)

        dirs_seen: set[str] = set()
        for key, meta in _iter_docs(common.notes_prefix(owner), "/" + const.DIR_META):
            path = str(meta.get("path") or "").strip("/")
            if not path:
                continue
            dirs_seen.add(path)
            counts["dir"] += 1
            if not args.dry_run:
                ddbx.put_dir_meta(owner, meta)

        # 只有笔记路径、没有 .dir_meta.json 的历史笔记本：补空描述项
        for row in common.read_index_rows(owner, missing_ok=True).values():
            category = str(row.get("category_path") or "")
            for path in common.ancestor_paths(category):
                if path in dirs_seen:
                    continue
                dirs_seen.add(path)
                counts["dir"] += 1
                if not args.dry_run:
                    now = common.now_ms()
                    ddbx.put_dir_meta(
                        owner,
                        {
                            "schema_version": const.SCHEMA_VERSION,
                            "path": path,
                            "name": path.rsplit("/", 1)[-1],
                            "description": None,
                            "created_at": now,
                            "updated_at": now,
                            "created_by": owner,
                        },
                    )

        for _key, job in _iter_docs(common.jobs_prefix(owner), ".msgpack"):
            counts["job"] += 1
            if not args.dry_run:
                ddbx.put_job_doc(job)

    print(f"owners={len(owners)} " + " ".join(f"{k}={v}" for k, v in counts.items())
          + (" (dry-run)" if args.dry_run else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
