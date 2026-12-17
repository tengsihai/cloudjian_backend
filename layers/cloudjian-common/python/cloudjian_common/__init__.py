"""cloudjian-common Layer 入口。

函数从本层导入公共方法、常量与表访问封装：通用写法
``from cloudjian_common import common, const``；需要直接访问表时可一并导入
``ddb`` / ``ddb_domains``（如 ``from cloudjian_common import common, const, ddb_domains as ddbx``）。
"""

from . import common, const, ddb, ddb_domains  # noqa: F401

__all__ = ["common", "const", "ddb", "ddb_domains"]
