"""Python 节点运行时（worker）。

M1 单机闭环：阶段命令分发与门禁、训练/采样/奖励适配器、
权重同步计划与执行、版本门禁与检查点。

规范依据：训推一体化平台开发实施规格 v1.2 第 5 节。
"""

from __future__ import annotations

import pathlib
import sys

# 生成代码的 import 根为 contracts/gen/py（v1 作为顶层包，
# 与 protoc 生成的 `from v1 import xxx_pb2` 互引一致）。
_GEN_ROOT = (
    pathlib.Path(__file__).resolve().parents[1] / "contracts" / "gen" / "py"
).as_posix()
if _GEN_ROOT not in sys.path:
    sys.path.insert(0, _GEN_ROOT)

__all__ = [
    "phase",
    "versions",
    "budget",
    "coordinator",
    "types",
    "train",
    "rollout",
    "reward",
    "sync",
    "checkpoint",
]
