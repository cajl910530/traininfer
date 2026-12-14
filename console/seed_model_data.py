#!/usr/bin/env python3
"""已停用：模型/服务测试数据填充脚本。

历史用途：向 ``console/data/models.db`` 与 ``console/data/model_services.db``
写入虚构的模型清单和"运行中"的服务，供控制台在 Kubernetes 不可用时回退展示。

为什么停用：
* 这些数据从未真实存在，页面却把它们渲染成已部署/运行中的服务；
* ``server.py`` 的 ``model_repo_list()`` 与 ``model_services_list()`` 已移除
  对这两个库的读取，集群不可用时如实返回空列表 / 503；
* 保留一个"随时可能被人重新接回请求路径"的假数据脚本，风险大于收益。

如果确实需要演示数据，请使用显式带 ``source='demo'`` 标记的通道：
``init_profiling_db.py --demo``（收益/画像类）与 ``seed_profiling_data.py --demo``
（设备画像类），它们在 UI 上会加水印，且不会进入自动选型。
"""

from __future__ import annotations

import sys


def main() -> int:
    print(__doc__)
    print("拒绝执行：假数据填充已停用。", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
