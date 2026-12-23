"""P3-18 bootstrap_admin 凭据输出回归测试。

- 默认只把 username/password/user_uuid 写入 0600 文件并在终端打印路径；
- --show-credentials 仅在交互终端明确输入 yes 后输出一次；
- 创建失败时清理尚未写入的凭据文件，显式文件已存在时拒绝而不做 AWS 写入。
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import os
import stat
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock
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
from cloudjian_common import common  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "cj_p3_18_bootstrap_admin", ROOT / "scripts" / "bootstrap_admin.py"
)
BOOTSTRAP = importlib.util.module_from_spec(_spec)
sys.modules["cj_p3_18_bootstrap_admin"] = BOOTSTRAP
_spec.loader.exec_module(BOOTSTRAP)

USER_UUID = "11111111-2222-3333-4444-555555555555"
PASSWORD = "Abcd1234efgh5678"


class FakeSSM:
    def __init__(self):
        self.calls: list[str] = []

    def get_parameter(self, Name):
        self.calls.append(Name)
        values = {
            "/cloudjian/bucket": "test-bucket",
            "/cloudjian/user-pool-id": "pool-1",
            "/cloudjian/dynamodb-users-table": "users-table",
        }
        return {"Parameter": {"Value": values[Name]}}


class FakeCognito:
    def __init__(self, existing: bool = False):
        self.existing = existing
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def admin_create_user(self, **kwargs):
        self.calls.append(("create", kwargs))
        if self.existing:
            raise BOOTSTRAP.ClientError({"Error": {"Code": "UsernameExistsException"}})
        return {"User": {"Attributes": [{"Name": "sub", "Value": USER_UUID}]}}

    def admin_get_user(self, **kwargs):
        self.calls.append(("get", kwargs))
        return {"Username": kwargs.get("Username"), "UserAttributes": [{"Name": "sub", "Value": USER_UUID}]}

    def admin_set_user_password(self, **kwargs):
        self.calls.append(("set_password", kwargs))
        return {}

    def admin_add_user_to_group(self, **kwargs):
        self.calls.append(("add_group", kwargs))
        return {}

    def admin_delete_user(self, **kwargs):
        self.calls.append(("delete", kwargs))
        return {}


class FakeStream:
    def __init__(self, tty: bool):
        self._tty = tty

    def isatty(self) -> bool:
        return self._tty


class BootstrapCredentialsTest(unittest.TestCase):
    def setUp(self):
        self.ssm = FakeSSM()
        self.cognito = FakeCognito()
        self.patches = [
            mock.patch.object(BOOTSTRAP.boto3, "client", side_effect=self._client),
            mock.patch.object(common, "read_registry", lambda: []),
            mock.patch.object(common, "password_policy_ok", lambda password: True),
            mock.patch.object(common, "create_user_records", lambda row: True),
            mock.patch.object(common, "now_ms", lambda: 1000),
        ]
        for patcher in self.patches:
            patcher.start()
        self.addCleanup(self._stop_patches)

    def _stop_patches(self):
        for patcher in reversed(self.patches):
            patcher.stop()

    def _client(self, service, region_name=None):
        if service == "ssm":
            return self.ssm
        if service == "cognito-idp":
            return self.cognito
        raise AssertionError(service)

    def _run(self, *args: str) -> tuple[int, str, str]:
        out = io.StringIO()
        err = io.StringIO()
        with mock.patch.object(sys, "argv", ["bootstrap_admin.py", *args]):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                code = BOOTSTRAP.main()
        return code, out.getvalue(), err.getvalue()

    def test_default_writes_0600_file_and_does_not_print_secret(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            old_tempdir = tempfile.tempdir
            tempfile.tempdir = tmpdir
            try:
                code, out, err = self._run("--username", "admin", "--password", PASSWORD)
            finally:
                tempfile.tempdir = old_tempdir
            self.assertEqual(code, 0, err)
            files = list(Path(tmpdir).iterdir())
            self.assertEqual(len(files), 1)
            path = files[0]
            mode = stat.S_IMODE(os.stat(path).st_mode)
            self.assertEqual(mode, 0o600)
            content = path.read_text(encoding="utf-8")
            self.assertIn("username: admin", content)
            self.assertIn(f"password: {PASSWORD}", content)
            self.assertIn(f"user_uuid: {USER_UUID}", content)
            self.assertNotIn(PASSWORD, out)
            self.assertNotIn(USER_UUID, out)
            self.assertNotIn(PASSWORD, err)
            self.assertIn(str(path), out)
            self.assertEqual(len(self.cognito.calls), 3)

    def test_takeover_existing_user_does_not_write_unset_password(self):
        self.cognito = FakeCognito(existing=True)
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "credentials.txt"
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--credentials-file", str(path),
            )
            self.assertEqual(code, 0, err)
            content = path.read_text(encoding="utf-8")
            self.assertIn("username: admin", content)
            self.assertIn(f"user_uuid: {USER_UUID}", content)
            self.assertNotIn(PASSWORD, content)
            self.assertIn("既有用户原密码", content)
            self.assertIn("本文件未包含", content)
            self.assertNotIn(PASSWORD, out)
            self.assertNotIn(PASSWORD, err)
            self.assertEqual(
                [name for name, _ in self.cognito.calls],
                ["create", "get", "add_group"],
            )

    def test_takeover_with_reset_flag_applies_and_writes_password(self):
        self.cognito = FakeCognito(existing=True)
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "credentials.txt"
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--reset-password",
                "--credentials-file", str(path),
            )
            self.assertEqual(code, 0, err)
            content = path.read_text(encoding="utf-8")
            self.assertIn(f"password: {PASSWORD}", content)
            self.assertIn(f"user_uuid: {USER_UUID}", content)
            self.assertNotIn(PASSWORD, out)
            self.assertEqual(
                [name for name, _ in self.cognito.calls],
                ["create", "get", "set_password", "add_group"],
            )
            set_call = dict(self.cognito.calls)["set_password"]
            self.assertEqual(set_call["Password"], PASSWORD)
            self.assertTrue(set_call["Permanent"])

    def test_explicit_credentials_file_is_0600_and_not_echoed(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "credentials.txt"
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--credentials-file", str(path),
            )
            self.assertEqual(code, 0, err)
            self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
            content = path.read_text(encoding="utf-8")
            self.assertIn(PASSWORD, content)
            self.assertIn(USER_UUID, content)
            self.assertNotIn(PASSWORD, out)
            self.assertNotIn(USER_UUID, out)
            self.assertNotIn(USER_UUID, err)
            self.assertIn(str(path), out)

    def test_existing_credentials_file_rejected_before_cognito(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "credentials.txt"
            path.write_text("keep", encoding="utf-8")
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--credentials-file", str(path),
            )
            self.assertEqual(code, 1)
            self.assertEqual(path.read_text(encoding="utf-8"), "keep")
            self.assertEqual(self.cognito.calls, [])
            self.assertNotIn(PASSWORD, out)
            self.assertNotIn(PASSWORD, err)

    def test_failure_removes_empty_credentials_file(self):
        self.patches[3].stop()
        self.patches.pop(3)
        self.patches.append(mock.patch.object(common, "create_user_records", lambda row: False))
        self.patches[-1].start()
        with tempfile.TemporaryDirectory() as tmpdir:
            path = Path(tmpdir) / "credentials.txt"
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--credentials-file", str(path),
            )
            self.assertEqual(code, 1)
            self.assertFalse(path.exists())
            self.assertNotIn(PASSWORD, out)
            self.assertNotIn(PASSWORD, err)
            self.assertIn("delete", [name for name, _ in self.cognito.calls])

    def test_confirm_show_credentials_requires_tty_and_yes(self):
        self.assertFalse(
            BOOTSTRAP._confirm_show_credentials(FakeStream(False), FakeStream(True), lambda p: "yes")
        )
        self.assertFalse(
            BOOTSTRAP._confirm_show_credentials(FakeStream(True), FakeStream(False), lambda p: "yes")
        )
        self.assertFalse(
            BOOTSTRAP._confirm_show_credentials(FakeStream(True), FakeStream(True), lambda p: "no")
        )
        self.assertTrue(
            BOOTSTRAP._confirm_show_credentials(FakeStream(True), FakeStream(True), lambda p: "yes")
        )

        def _eof(prompt):
            raise EOFError

        self.assertFalse(
            BOOTSTRAP._confirm_show_credentials(FakeStream(True), FakeStream(True), _eof)
        )

    def test_show_credentials_refuses_non_interactive_without_aws_calls(self):
        with mock.patch.object(BOOTSTRAP, "_confirm_show_credentials", lambda: False):
            code, out, err = self._run("--username", "admin", "--show-credentials")
        self.assertEqual(code, 2)
        self.assertEqual(self.ssm.calls, [])
        self.assertEqual(self.cognito.calls, [])
        self.assertIn("已取消", err)

    def test_show_credentials_prints_once_after_confirmation(self):
        with mock.patch.object(BOOTSTRAP, "_confirm_show_credentials", lambda: True):
            code, out, err = self._run(
                "--username", "admin",
                "--password", PASSWORD,
                "--show-credentials",
            )
        self.assertEqual(code, 0, err)
        self.assertEqual(out.count(PASSWORD), 1)
        self.assertEqual(out.count(USER_UUID), 1)
        self.assertNotIn(PASSWORD, err)


if __name__ == "__main__":
    unittest.main()
