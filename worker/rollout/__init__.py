"""采样（rollout）适配器。

reference：与原型 scripts/single_gpu_loop.py 数值一致的本机引擎（CPU/CUDA 均可）。
vllm：vLLM 引擎封装（drain/sleep/权重分桶加载/KV 初始化/预热），
      需要已验证的 vLLM 版本，缺失能力时作业入场策略选择保守路径。
"""

from worker.rollout.reference import ReferenceRolloutAdapter

__all__ = ["ReferenceRolloutAdapter"]
