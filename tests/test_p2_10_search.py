"""P2-10 搜索截断与公开链接反查索引回归测试。

覆盖：
- 增量段超过 500 时不截断（最旧段仍参与合并，公开索引同样）；
- 正文校验不再有 200 候选上限，深分页能返回后续有效结果；
- has_more 只反映已校验结果，不把未校验候选算作更多；
- 公开链接优先走 publinks/_by_note/{note_id}.json，不再全量扫描 publinks；
- 未回填标记时回退旧扫描且跳过 _owners/_by_note，过滤失效/过期链接；
- 未合并段超过阈值时输出 SearchSegmentsUncompacted 指标。
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

if "botocore.exceptions" not in sys.modules:
    boto3_mod = types.ModuleType("boto3")
    boto3_mod.client = lambda *a, **k: None
    boto3_mod.resource = lambda *a, **k: None
    sys.modules["boto3"] = boto3_mod

    class _Key:
        def __init__(self, *a, **k):
            pass

        def eq(self, *a, **k):
            return self

        def begins_with(self, *a, **k):
            return self

    ddb_cond = types.ModuleType("boto3.dynamodb.conditions")
    ddb_cond.Key = _Key
    sys.modules["boto3.dynamodb"] = types.ModuleType("boto3.dynamodb")
    sys.modules["boto3.dynamodb.conditions"] = ddb_cond

    botocore = types.ModuleType("botocore")
    bc_config = types.ModuleType("botocore.config")

    class _Config:
        def __init__(self, *a, **k):
            pass

    bc_config.Config = _Config
    bc_exc = types.ModuleType("botocore.exceptions")

    class ClientError(Exception):
        def __init__(self, response=None, op=""):
            self.response = response or {}
            super().__init__(op)

    bc_exc.ClientError = ClientError
    sys.modules["botocore"] = botocore
    sys.modules["botocore.config"] = bc_config
    sys.modules["botocore.exceptions"] = bc_exc

sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))
from cloudjian_common import common, const  # noqa: E402

_SPEC = importlib.util.spec_from_file_location(
    "cj_p2_10_search",
    ROOT / "src" / "cloudjian-get-search_query" / "lambda_funtion.py",
)
SEARCH = importlib.util.module_from_spec(_SPEC)
sys.modules["cj_p2_10_search"] = SEARCH
_SPEC.loader.exec_module(SEARCH)

OWNER = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
USER = "{{SECRET_6b7zwmpd}}"
QUERY = "needle"


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class SearchRouteTestBase(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": USER})
        self.patch(
            common,
            "parse_query",
            lambda event, **kw: dict(event.get("queryStringParameters") or {}),
        )
        self.patch(common, "tokenize", lambda q, unique=False: [QUERY])
        self.patch(common, "find_incoming_shares", lambda user_uuid: [])
        self.patch(common, "registry_row", lambda owner_uuid: {"username": "alice"})

    def invoke(self, page: int = 1, page_size: int = 20, q: str = QUERY):
        event = {
            "headers": {},
            "queryStringParameters": {"q": q, "page": str(page), "page_size": str(page_size)},
        }
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = SEARCH.handler(event, None)
        lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        return response, lines[-1], json.loads(response["body"]).get("body")


class SearchVerificationTest(SearchRouteTestBase):
    def _setup_candidates(self, total: int, first_matching_index: int):
        postings = {f"n{i:03d}": {(QUERY, "body"): 1} for i in range(total)}
        self.patch(common, "read_search_postings", lambda owner, terms: (postings, {}, 1))
        self.patch(common, "read_public_search_postings", lambda terms: ({}, 0))
        self.patch(
            common,
            "read_index_rows",
            lambda owner, missing_ok=True: {
                f"n{i:03d}": {
                    "note_id": f"n{i:03d}",
                    "state": const.TARGET_ACTIVE,
                    "category_path": "",
                    "updated_at": 10000 - i,
                    "title": f"title {i}",
                }
                for i in range(total)
            },
        )

        def get_note(owner, note_id):
            index = int(note_id[1:])
            body = f"contains {QUERY}" if index >= first_matching_index else "no match here"
            return None, {"title": f"title {index}"}, body, "", '"e"'

        self.patch(common, "get_note", get_note)

    def test_verifies_beyond_200_candidates_for_deep_page(self):
        # 第 11 页需要校验到第 221 个候选；旧实现 200 候选上限会返回空页
        self._setup_candidates(total=230, first_matching_index=0)
        response, log, body = self.invoke(page=11, page_size=20)
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(len(body["items"]), 20)
        self.assertEqual(body["items"][0]["note_id"], "n200")
        self.assertEqual(body["items"][-1]["note_id"], "n219")
        self.assertTrue(body["has_more"])
        self.assertEqual(log["candidates"], 230)
        self.assertEqual(log["verified"], 221)

    def test_has_more_false_when_extra_candidates_fail_verification(self):
        self._setup_candidates(total=25, first_matching_index=0)
        # 让后 5 个候选正文不匹配
        base_get_note = common.get_note

        def get_note(owner, note_id):
            if int(note_id[1:]) >= 20:
                return None, {"title": "x"}, "no match here", "", '"e"'
            return base_get_note(owner, note_id)

        self.patch(common, "get_note", get_note)
        _response, log, body = self.invoke(page=1, page_size=20)
        self.assertEqual(len(body["items"]), 20)
        self.assertFalse(body["has_more"])
        self.assertEqual(log["verified"], 20)

    def test_has_more_true_when_verified_next_item_exists(self):
        self._setup_candidates(total=25, first_matching_index=0)
        _response, log, body = self.invoke(page=1, page_size=20)
        self.assertEqual(len(body["items"]), 20)
        self.assertTrue(body["has_more"])
        self.assertEqual(log["verified"], 21)

    def test_fullwidth_space_query_matches_body_after_normalization(self):
        self._setup_candidates(total=1, first_matching_index=0)
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (None, {"title": "title"}, "need\u3000le", "", '"e"'),
        )
        response, _log, body = self.invoke(q="need\u3000le")
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(len(body["items"]), 1)
        self.assertIn("need le", body["items"][0]["snippet"])

    def test_nfd_body_matches_nfc_query(self):
        self._setup_candidates(total=1, first_matching_index=0)
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (None, {"title": "cafe\u0301"}, "cafe\u0301", "", '"e"'),
        )
        response, _log, body = self.invoke(q="caf\u00e9")
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(len(body["items"]), 1)
        self.assertIn("caf\u00e9", body["items"][0]["snippet"])

    def test_page_over_limit_rejected(self):
        self._setup_candidates(total=1, first_matching_index=0)
        response, log, _body = self.invoke(page=101)
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(log["error_code"], "SEARCH_PARAM_INVALID")

    def test_page_at_limit_allowed(self):
        self._setup_candidates(total=1, first_matching_index=0)
        response, _log, body = self.invoke(page=100)
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(body["items"], [])

    def test_uncompacted_segments_emits_metric(self):
        self._setup_candidates(total=1, first_matching_index=0)
        self.patch(
            common,
            "read_search_postings",
            lambda owner, terms: ({"n000": {(QUERY, "body"): 1}}, {}, 501),
        )
        _response, log, _body = self.invoke()
        self.assertEqual(log[const.METRIC_SEARCH_SEGMENTS_UNCOMPACTED], 1)
        self.assertIn(
            {"Name": const.METRIC_SEARCH_SEGMENTS_UNCOMPACTED, "Unit": "Count"},
            log["_aws"]["CloudWatchMetrics"][0]["Metrics"],
        )

    def test_500_segments_does_not_emit_metric(self):
        self._setup_candidates(total=1, first_matching_index=0)
        self.patch(
            common,
            "read_search_postings",
            lambda owner, terms: ({"n000": {(QUERY, "body"): 1}}, {}, 500),
        )
        _response, log, _body = self.invoke()
        self.assertNotIn(const.METRIC_SEARCH_SEGMENTS_UNCOMPACTED, log)


class PublicLinkLookupTest(SearchRouteTestBase):
    def setUp(self):
        super().setUp()
        self.patch(common, "read_search_postings", lambda owner, terms: ({}, {}, 0))

    def _public_note(self, owner_uuid: str, note_id: str):
        return {
            "note_id": note_id,
            "state": const.TARGET_ACTIVE,
            "category_path": "",
            "updated_at": 100,
            "title": "public title",
            "has_public_token": True,
        }

    def test_indexed_lookup_avoids_legacy_publinks_scan(self):
        self.patch(
            common,
            "read_public_search_postings",
            lambda terms: ({"pub1": {(QUERY, "body"): 1}}, 0),
        )
        self.patch(common, "publish_by_note_index_ready", lambda: True)
        self.patch(
            common,
            "read_publish_by_note_index",
            lambda note_id: {
                "note_id": note_id,
                "owner_uuid": OWNER,
                "token": "tok1",
            }
            if note_id == "pub1"
            else None,
        )
        read_keys: list[str] = []

        def get_json(key, missing_ok=False):
            read_keys.append(key)
            if key == common.publish_key("tok1"):
                return (
                    {
                        "status": const.TARGET_ACTIVE,
                        "expires_at": None,
                        "note_id": "pub1",
                        "owner_uuid": OWNER,
                        "token": "tok1",
                    },
                    None,
                )
            return None, None

        self.patch(common, "get_json", get_json)

        def no_legacy_scan(prefix):
            raise AssertionError(f"unexpected list_all({prefix})")

        self.patch(common, "list_all", no_legacy_scan)
        self.patch(
            common,
            "read_index_rows",
            lambda owner, missing_ok=True: {"pub1": self._public_note(owner, "pub1")},
        )
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (None, {"title": "public title"}, f"has {QUERY}", "", '"e"'),
        )
        response, log, body = self.invoke()
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(len(body["items"]), 1)
        item = body["items"][0]
        self.assertEqual(item["origin"], "public")
        self.assertEqual(item["public_token"], "tok1")
        self.assertEqual(item["owner_name"], "alice")
        self.assertEqual(read_keys, [common.publish_key("tok1")])
        self.assertEqual(log["public_segments"], 0)

    def test_legacy_fallback_skips_index_keys_and_invalid_links(self):
        self.patch(
            common,
            "read_public_search_postings",
            lambda terms: (
                {
                    "note1": {(QUERY, "body"): 1},
                    "note_expired": {(QUERY, "body"): 1},
                    "note_revoked": {(QUERY, "body"): 1},
                },
                0,
            ),
        )
        self.patch(common, "publish_by_note_index_ready", lambda: False)
        self.patch(
            common,
            "list_all",
            lambda prefix: [
                {"key": f"{const.PUBLINKS}tok_ok.json"},
                {"key": f"{const.PUBLINKS}tok_expired.json"},
                {"key": f"{const.PUBLINKS}tok_revoked.json"},
                {"key": f"{const.PUBLINKS}_owners/{OWNER}.json"},
                {"key": f"{const.PUBLINKS}_by_note/note1.json"},
                {"key": f"{const.PUBLINKS}readme.txt"},
            ]
            if prefix == const.PUBLINKS
            else [],
        )
        records = {
            f"{const.PUBLINKS}tok_ok.json": {
                "status": const.TARGET_ACTIVE,
                "expires_at": None,
                "note_id": "note1",
                "owner_uuid": OWNER,
                "token": "tok_ok",
            },
            f"{const.PUBLINKS}tok_expired.json": {
                "status": const.TARGET_ACTIVE,
                "expires_at": 1,
                "note_id": "note_expired",
                "owner_uuid": OWNER,
                "token": "tok_expired",
            },
            f"{const.PUBLINKS}tok_revoked.json": {
                "status": "revoked",
                "expires_at": None,
                "note_id": "note_revoked",
                "owner_uuid": OWNER,
                "token": "tok_revoked",
            },
        }
        read_keys: list[str] = []

        def get_json(key, missing_ok=False):
            read_keys.append(key)
            return records.get(key), None

        self.patch(common, "get_json", get_json)
        self.patch(
            common,
            "read_index_rows",
            lambda owner, missing_ok=True: {
                "note1": self._public_note(owner, "note1"),
                "note_expired": self._public_note(owner, "note_expired"),
                "note_revoked": self._public_note(owner, "note_revoked"),
            },
        )
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (None, {"title": "t"}, f"has {QUERY}", "", '"e"'),
        )
        response, _log, body = self.invoke()
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual([item["note_id"] for item in body["items"]], ["note1"])
        self.assertEqual(body["items"][0]["public_token"], "tok_ok")
        # 不读取 _owners / _by_note 下的文件
        self.assertFalse(any("/_owners/" in key or "/_by_note/" in key for key in read_keys))


class SegmentReaderNoTruncationTest(PatchCase):
    def test_owner_search_reads_all_segments_beyond_500(self):
        segment_keys = [f"search/segments/{i:04d}.parquet" for i in range(501)]
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "search_segments_prefix", lambda owner, gen=None: "search/segments/")
        self.patch(common, "search_base_key", lambda owner, shard, gen=None: f"search/base/{shard}.parquet")
        self.patch(common, "search_shard", lambda term: 0)
        self.patch(common, "list_all", lambda prefix: [{"key": key, "size": 0} for key in segment_keys])
        reads: list[str] = []

        def read_parquet(key, columns=None, missing_ok=False):
            reads.append(key)
            if key == segment_keys[0]:
                return [{"term": QUERY, "note_id": "old_note", "field": "body", "tf": 1}]
            return []

        self.patch(common, "read_parquet", read_parquet)
        token = common.begin_log_capture()
        try:
            postings, _snippets, scanned = common.read_search_postings(OWNER, [QUERY])
            soft = common.end_log_capture(token)
        finally:
            token = None
        self.assertEqual(scanned, 501)
        self.assertIn("old_note", postings)
        self.assertIn(segment_keys[0], reads)
        self.assertEqual(len([k for k in reads if k.startswith("search/segments/")]), 501)
        self.assertEqual(soft.get("search_segments_uncompacted"), 501)

    def test_public_search_reads_all_segments_beyond_500(self):
        segment_keys = [f"public/segments/{i:04d}.parquet" for i in range(501)]
        self.patch(common, "public_index_active_generation", lambda: "0")
        self.patch(common, "public_index_segments_prefix", lambda gen=None: "public/segments/")
        self.patch(common, "public_index_base_key", lambda shard, gen=None: f"public/base/{shard}.parquet")
        self.patch(common, "search_shard", lambda term: 0)
        self.patch(common, "list_all", lambda prefix: [{"key": key, "size": 0} for key in segment_keys])

        def read_parquet(key, columns=None, missing_ok=False):
            if key == segment_keys[0]:
                return [{"term": QUERY, "note_id": "pub_old", "field": "body", "tf": 1}]
            return []

        self.patch(common, "read_parquet", read_parquet)
        token = common.begin_log_capture()
        try:
            postings, scanned = common.read_public_search_postings([QUERY])
            soft = common.end_log_capture(token)
        finally:
            token = None
        self.assertEqual(scanned, 501)
        self.assertIn("pub_old", postings)
        self.assertEqual(soft.get("public_search_segments_uncompacted"), 501)


if __name__ == "__main__":
    unittest.main()
