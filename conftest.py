"""pytest 根配置：保证仓库根与生成代码 import 根在 sys.path。"""

from __future__ import annotations

import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent
GEN_ROOT = ROOT / "contracts" / "gen" / "py"

for p in (str(ROOT), str(GEN_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)


def pytest_configure(config):
    """注册自定义 marker，使 `pytest --strict-markers` 不报错。

    `kind`：真集群（kind）控制面闭环集成测试。默认 `pytest tests/` 下该测试会
    因缺少 docker/kind 而 SKIP（CPU-only 跑机不影响）；`pytest -m kind`（或 CI
    kind-e2e 步骤）才会真正运行。
    """
    config.addinivalue_line(
        "markers",
        "kind: 真集群 kind 控制面闭环（tidal-controller 2→5 扩缩容）；"
        "无 docker/kind 时自动 SKIP。用 `pytest -m kind` 运行。",
    )
