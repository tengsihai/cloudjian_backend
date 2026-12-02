#!/usr/bin/env python3
"""把 S3 index.msgpack 回填到 DynamoDB cloudjian-notes。

用法（需 AWS 凭证与 DATA_BUCKET / NOTES_TABLE 环境变量）：

    python scripts/backfill_notes_ddb.py --dry-run
    python scripts/backfill_notes_ddb.py --user <user_uuid>

幂等：按 note_id PutItem 覆盖；可重复执行。
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))

# 回填读 S3；不要在 ddb/dual 模式下运行，否则 read_index_rows 会去读目标表。
os.environ.setdefault("STORAGE_MODE", "s3")

from cloudjian_common import common, const, ddb  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill cloudjian-notes from S3 index")
    parser.add_argument("--user", help="只回填指定 user_uuid")
    parser.add_argument("--dry-run", action="store_true", help="只统计，不写 DynamoDB")
    args = parser.parse_args()

    if not os.environ.get(const.ENV_NOTES_TABLE):
        print("NOTES_TABLE 未设置", file=sys.stderr)
        return 2

    owners: list[str] = []
    if args.user:
        owners = [args.user]
    else:
        for prefix in common.list_common_prefixes(const.USERS):
            owner = prefix[len(const.USERS) :].rstrip("/")
            if owner and not owner.startswith("_"):
                owners.append(owner)

    scanned = written = failed = 0
    for owner in owners:
        try:
            rows = common.read_index_rows(owner, missing_ok=True)
        except Exception as exc:  # noqa: BLE001 - 单用户失败不阻断
            failed += 1
            print(f"FAIL read {owner}: {type(exc).__name__}", file=sys.stderr)
            continue
        for row in rows.values():
            scanned += 1
            if args.dry_run:
                continue
            try:
                ddb.put_note_row(row)
                written += 1
            except Exception as exc:  # noqa: BLE001
                failed += 1
                print(
                    f"FAIL write {owner}/{row.get('note_id')}: {type(exc).__name__}",
                    file=sys.stderr,
                )
        print(f"{owner}: rows={len(rows)}")

    print(
        f"done: users={len(owners)} scanned={scanned} written={written} failed={failed}"
        + (" (dry-run)" if args.dry_run else "")
    )
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
