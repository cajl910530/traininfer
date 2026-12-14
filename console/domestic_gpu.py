"""国产加速卡适配骨架（P3-6）。

规划里的硬约束：**没有真机就不要写任何昇腾/海光的性能数字**。所以这里
只做一件事——判断"这套栈能不能跑起来"，并且明确区分三种结论：

  * ``ready``        —— 探测到运行时与工具链，且调用方提供了真实跑通的证据
  * ``not_found``    —— 本机没有对应硬件/工具链（不等于不可用，只是没证据）
  * ``blocked``      —— 探测到部分条件但缺关键项（例如有 CANN 没有对应引擎）

任何情况下都不产出吞吐/延迟/性价比。``perf_measured`` 恒为 0，直到有真实
的性能实测记录与之关联。
"""

import os
import shutil
import subprocess
from typing import Any, Dict, List, Optional

PROBE_TIMEOUT = 5

ADAPTERS: Dict[str, Dict[str, Any]] = {
    "ascend-910b": {
        "adapterId": "ascend-910b",
        "vendor": "Huawei",
        "deviceModel": "Ascend 910B",
        "toolkitPaths": ["/usr/local/Ascend/ascend-toolkit/latest", "/usr/local/Ascend/driver"],
        "commands": ["npu-smi", "atc"],
        "pythonModules": ["torch_npu", "vllm_ascend"],
        "note": "需要 CANN + torch_npu；推理引擎通常为 vLLM-Ascend 或 MindIE",
    },
    "hygon-dcu": {
        "adapterId": "hygon-dcu",
        "vendor": "Hygon",
        "deviceModel": "Hygon DCU",
        "toolkitPaths": ["/opt/dtk", "/opt/hyhal"],
        "commands": ["hy-smi", "rocm-smi"],
        "pythonModules": ["torch"],
        "note": "需要 DTK + ROCm 兼容栈；HIP 版 PyTorch 是前提",
    },
}


class DomesticProbeError(ValueError):
    pass


def list_adapters() -> List[Dict[str, Any]]:
    return [dict(ADAPTERS[key], supported=True) for key in sorted(ADAPTERS)]


def _check_command(name: str) -> Dict[str, Any]:
    path = shutil.which(name)
    return {"check": f"command:{name}", "ok": bool(path), "detail": path or "未在 PATH 中找到"}


def _check_path(path: str) -> Dict[str, Any]:
    exists = os.path.isdir(path)
    return {"check": f"path:{path}", "ok": exists, "detail": "存在" if exists else "目录不存在"}


def _check_module(name: str) -> Dict[str, Any]:
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, no shell
            ["python", "-c", f"import {name}, sys; print(getattr({name}, '__version__', 'ok'))"],
            capture_output=True,
            text=True,
            timeout=PROBE_TIMEOUT,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return {"check": f"module:{name}", "ok": False, "detail": f"探测失败：{exc}"}
    ok = proc.returncode == 0
    return {
        "check": f"module:{name}",
        "ok": ok,
        "detail": (proc.stdout or proc.stderr).strip()[:160] or ("可导入" if ok else "不可导入"),
    }


def probe(
    adapter_id: str,
    model: Optional[str] = None,
    node: Optional[str] = None,
    smoke_passed: bool = False,
    smoke_detail: Optional[str] = None,
) -> Dict[str, Any]:
    """Probe one adapter on the *current* host.

    ``smoke_passed`` is the only way to reach ``ready``: it must be supplied by
    a caller that actually generated a token on the device. Tooling presence is
    necessary but never sufficient.
    """
    if adapter_id not in ADAPTERS:
        raise DomesticProbeError(
            f"未知适配器 {adapter_id!r}；可用：{', '.join(sorted(ADAPTERS))}"
        )
    spec = ADAPTERS[adapter_id]

    checks: List[Dict[str, Any]] = []
    checks.extend(_check_command(name) for name in spec["commands"])
    checks.extend(_check_path(path) for path in spec["toolkitPaths"])
    checks.extend(_check_module(name) for name in spec["pythonModules"])
    if smoke_passed:
        checks.append({"check": "smoke:generate", "ok": True, "detail": smoke_detail or "已跑通"})

    hardware_ok = any(c["ok"] for c in checks if c["check"].startswith(("command:", "path:")))
    toolkit_ok = any(c["ok"] for c in checks if c["check"].startswith(("module:", "path:")))

    if smoke_passed:
        status = "ready"
        message = "已在本机跑通该适配器；可以开始性能实测，但当前尚无性能数字"
    elif hardware_ok and toolkit_ok:
        status = "blocked"
        message = "探测到运行时但未取得跑通证据：需在该节点执行一次真实生成后再判定可用"
    elif hardware_ok or toolkit_ok:
        status = "blocked"
        message = "工具链不完整，缺少关键组件，无法判断可运行性"
    else:
        status = "not_found"
        message = "本机未探测到该适配器的硬件或工具链（不代表设备不可用，只是本机无证据）"

    return {
        "adapterId": adapter_id,
        "vendor": spec["vendor"],
        "deviceModel": spec["deviceModel"],
        "model": model,
        "node": node,
        "status": status,
        "message": message,
        "checks": checks,
        "note": spec["note"],
        "perfMeasured": False,
        "perfMessage": "未做性能实测：没有真机跑通的基线数据，禁止输出昇腾/海光性能数字",
    }


def record_probe(result: Dict[str, Any], data_dir) -> Dict[str, Any]:
    """Persist a probe result. Never marks performance as measured."""
    import profiling_store

    profiling_store.record_device_capability(
        {
            "adapter_id": result["adapterId"],
            "vendor": result.get("vendor"),
            "device_model": result.get("deviceModel"),
            "node": result.get("node"),
            "model": result.get("model"),
            "status": result["status"],
            "checks": result.get("checks"),
            "perf_measured": False,
            "source": profiling_store.SOURCE_MEASURED,
        },
        data_dir / "profiling.db",
    )
    return result
