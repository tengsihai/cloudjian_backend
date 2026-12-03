"""DynamoDB 笔记项映射的纯函数测试（不连 AWS）。"""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))

from cloudjian_common import ddb  # noqa: E402


def _row(**overrides):
    row = {
        "note_id": "01JTEST",
        "owner_uuid": "u-me",
        "title": "Q4 复盘",
        "slug": "q4",
        "category_path": "工作/项目A",
        "tags": ["复盘"],
        "lang": "zh-CN",
        "visibility": "private",
        "state": "active",
        "version": 3,
        "created_at": 1000,
        "updated_at": 2000,
        "size_bytes": 42,
        "content_sha256": "abc",
        "has_public_token": False,
        "active_share_count": 1,
        "key": "users/u-me/notes/工作/项目A/q4.md",
    }
    row.update(overrides)
    return row


def test_active_private_item() -> None:
    item = ddb.note_item_from_row(_row())
    assert item["pk"] == "NOTE#01JTEST"
    assert item["sk"] == "META"
    assert item["gsi_owner_pk"] == "USER#u-me"
    assert item["gsi_owner_sk"] == "UPDATED#0000000002000#01JTEST"
    assert item["gsi_category_pk"] == "USER#u-me#CAT#工作/项目A"
    assert "gsi_public_pk" not in item
    assert item["title_fold"] == "q4 复盘"
    assert item["key"].endswith("/q4.md")


def test_public_item_has_public_gsi() -> None:
    item = ddb.note_item_from_row(_row(visibility="public", has_public_token=True))
    assert item["gsi_public_pk"] == "PUBLIC"
    assert item["gsi_public_sk"] == "UPDATED#0000000002000#01JTEST"


def test_trashed_item_drops_category_and_public_gsi() -> None:
    item = ddb.note_item_from_row(
        _row(state="trashed", visibility="public", trashed_at=3000, purge_after=4000)
    )
    assert "gsi_category_pk" not in item
    assert "gsi_public_pk" not in item
    assert item["trashed_at"] == 3000
    assert item["purge_after"] == 4000


def test_row_roundtrip_converts_decimal() -> None:
    item = ddb.note_item_from_row(_row())
    item["version"] = Decimal("3")
    item["updated_at"] = Decimal("2000")
    row = ddb.note_row_from_item(item)
    assert row["note_id"] == "01JTEST"
    assert row["version"] == 3
    assert row["updated_at"] == 2000
    assert "pk" not in row
    assert "gsi_owner_pk" not in row


def test_pointer_from_item() -> None:
    pointer = ddb.note_pointer_from_item(ddb.note_item_from_row(_row()))
    assert pointer["note_id"] == "01JTEST"
    assert pointer["category_path"] == "工作/项目A"
    assert pointer["state"] == "active"
    assert pointer["key"].endswith("/q4.md")


if __name__ == "__main__":
    test_active_private_item()
    test_public_item_has_public_gsi()
    test_trashed_item_drops_category_and_public_gsi()
    test_row_roundtrip_converts_decimal()
    test_pointer_from_item()
    print("ddb_test: PASSED")
