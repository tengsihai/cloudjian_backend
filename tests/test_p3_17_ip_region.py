"""P3-17 IP 归属地私网判断回归测试。

使用 ipaddress 标准地址段判断本机/内网，不能用过宽前缀把 172.2.x.x、172.200.x.x
等公网地址误判为内网。
"""

from __future__ import annotations

import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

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
from cloudjian_common import common  # noqa: E402


class IpRegionTest(unittest.TestCase):
    def setUp(self):
        self._original_lookup = common._lookup_public_region
        self._looked_up: list[str] = []

        def fake_lookup(ip: str) -> str:
            self._looked_up.append(ip)
            return f"公网:{ip}"

        common._lookup_public_region = fake_lookup

    def tearDown(self):
        common._lookup_public_region = self._original_lookup

    def test_public_172_ranges_are_not_misclassified_as_private(self):
        for ip in ("172.2.1.1", "172.200.1.1", "172.15.255.255", "172.32.0.1"):
            with self.subTest(ip=ip):
                self.assertEqual(common.region_of_ip(ip), f"公网:{ip}")

    def test_rfc1918_private_boundaries_are_private(self):
        for ip in (
            "10.0.0.1",
            "10.255.255.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.0.1",
            "192.168.255.254",
        ):
            with self.subTest(ip=ip):
                self.assertEqual(common.region_of_ip(ip), "内网")
        self.assertEqual(self._looked_up, [])

    def test_loopback_and_ipv6_private_ranges(self):
        self.assertEqual(common.region_of_ip("127.0.0.1"), "本机")
        self.assertEqual(common.region_of_ip("127.1.2.3"), "本机")
        self.assertEqual(common.region_of_ip("::1"), "本机")
        self.assertEqual(common.region_of_ip("fc00::1"), "内网")
        self.assertEqual(common.region_of_ip("fd12::1"), "内网")
        self.assertEqual(common.region_of_ip("fe80::1"), "内网")
        self.assertEqual(common.region_of_ip("::ffff:172.2.1.1"), "公网:::ffff:172.2.1.1")
        self.assertEqual(common.region_of_ip("8.8.8.8"), "公网:8.8.8.8")

    def test_region_rules_still_take_precedence_for_documented_examples(self):
        self.assertEqual(common.region_of_ip("203.0.113.10"), "日本 · 东京")
        self.assertEqual(common.region_of_ip("198.51.100.24"), "中国 · 上海")
        self.assertEqual(common.region_of_ip("192.0.2.1"), "中国 · 北京")
        self.assertEqual(common.region_of_ip("100.64.0.1"), "中国 · 深圳")

    def test_access_log_path_never_calls_public_lookup_and_keeps_backfilled_region(self):
        self._looked_up.clear()
        entry = common._access_log_entry({"headers": {}}, 1000, "8.8.8.8")
        self.assertEqual(entry["location"], "未知地区")
        self.assertEqual(self._looked_up, [])
        logs = [{"ip": "8.8.8.8", "location": "日本 · 东京", "accessed_at": 1, "app": "Web", "log_id": "x"}]
        common._upsert_access_log(logs, {"headers": {}}, 2000, "8.8.8.8")
        self.assertEqual(logs[0]["location"], "日本 · 东京")
        self.assertEqual(self._looked_up, [])
        self.assertEqual(common._access_log_entry({"headers": {}}, 3000, "203.0.113.10")["location"], "日本 · 东京")

    def test_to_simplified_zh_converts_place_names(self):
        self.assertEqual(common.to_simplified_zh("日本 · 東京都"), "日本 · 东京都")
        self.assertEqual(common.to_simplified_zh("日本 · 神奈川縣 · 橫濱"), "日本 · 神奈川县 · 横滨")
        self.assertEqual(common.to_simplified_zh("美国 · 聖荷西"), "美国 · 圣荷西")
        self.assertEqual(common.to_simplified_zh("澳大利亚 · 昆士蘭州"), "澳大利亚 · 昆士兰州")
        self.assertEqual(common.to_simplified_zh("未知地区"), "未知地区")
        self.assertEqual(common.to_simplified_zh(""), "")

    def test_access_log_location_normalizes_previous_value(self):
        self.assertEqual(common._access_log_location("8.8.8.8", "日本 · 東京都"), "日本 · 东京都")

    def test_lookup_public_region_normalizes_ipwhois_zh_cn_output(self):
        class _Response:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self, _limit=-1):
                return json.dumps(
                    {
                        "success": True,
                        "country": "美国",
                        "region": "加利福尼亞州",
                        "city": "聖荷西",
                    },
                    ensure_ascii=False,
                ).encode("utf-8")

        common._IP_REGION_CACHE.pop("8.8.8.8", None)
        with mock.patch.object(common.urllib.request, "urlopen", lambda req, timeout=None: _Response()):
            location = self._original_lookup("8.8.8.8")
        common._IP_REGION_CACHE.pop("8.8.8.8", None)
        self.assertEqual(location, "美国 · 圣荷西")


if __name__ == "__main__":
    unittest.main()
