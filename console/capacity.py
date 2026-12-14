"""容量记录（Capacity Record）数据结构。

把压测（benchmark）结果固化成结构化、可查询、可被潮汐决策引用的容量记录。
零第三方依赖，仅用标准库。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, fields
from datetime import datetime, timezone


@dataclass
class CapacityRecord:
    """一次压测在某个 (模型版本, 设备, 镜像, 请求集) 组合下达标的容量记录。"""

    id: str = ""
    model_version: str = ""
    device: str = ""
    image_digest: str = ""
    request_set: str = ""
    max_concurrency: int = 0
    target_rps: float | None = None
    qualified_rps: float | None = None
    ttft_p50_ms: float = 0.0
    ttft_p95_ms: float = 0.0
    ttft_p99_ms: float = 0.0
    latency_p50_ms: float = 0.0
    latency_p95_ms: float = 0.0
    latency_p99_ms: float = 0.0
    error_rate: float = 0.0
    slo_ttft_limit_ms: float | None = None
    slo_pass_rate: float | None = None
    benchmark_run_id: str = ""
    created_at: str = ""
    expires_at: str | None = None
    metadata: dict = None  # type: ignore[assignment]

    # ---- Go 潮汐决策契约字段（camelCase，供 /api/capacity 的 Go 消费者使用）----
    # 这些字段与上方 snake_case 字段并存：snake 字段供现有 console 消费者，
    # camel 字段是 operator tidal-decision 的契约锚点（见 tidal.CapacityRecord）。
    # 全部带默认值，保证既有 snake-only 记录/测试继续通过。
    schema_version: int = 1  # json: schemaVersion
    record_source: str = "benchmark"  # json: recordSource
    status: str = "active"  # json: status
    pool: str = ""  # json: pool
    gpus_per_replica: int = 1  # json: gpusPerReplica
    model_name: str = ""  # json: modelName（snake 记录缺省时回填 model_version）
    runtime_image: str = ""  # json: runtimeImage
    runtime_image_id: str = ""  # json: runtimeImageId
    accelerator_model: str = ""  # json: acceleratorModel
    runtime_args_sha256: str = ""  # json: runtimeArgsSha256
    request_sha256: str = ""  # json: requestSha256
    observed_rps: float = 0.0  # json: observedRps
    succeeded: int = 0  # json: succeeded
    requests: int = 0  # json: requests
    run_id: str = ""  # json: runId
    recorded_at: str = ""  # json: recordedAt
    max_age_hours: int = 336  # json: maxAgeHours

    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}

    # ------------------------------------------------------------------
    # 序列化
    # ------------------------------------------------------------------
    def to_json(self) -> dict:
        """返回可直接 json.dumps 的普通 dict（保留所有字段）。"""
        return {f.name: getattr(self, f.name) for f in fields(self)}

    @classmethod
    def from_json(cls, data: dict) -> "CapacityRecord":
        """从 dict 构造 CapacityRecord。

        只接受已知字段（忽略多余键）；缺少字段使用 dataclass 默认值，
        后续由 :func:`validate` 判定完整性。
        """
        if not isinstance(data, dict):
            raise ValueError("capacity 记录必须是 JSON 对象")
        names = {f.name for f in fields(cls)}
        kwargs = {key: value for key, value in data.items() if key in names}
        record = cls(**kwargs)
        if record.metadata is None:
            record.metadata = {}
        return record

    def to_dict(self) -> dict:
        return self.to_json()

    def to_go_json(self) -> dict:
        """返回 Go 潮汐决策器（tidal.CapacityRecord）契约要求的 camelCase dict。

        Go 端 ``fetchCapacity`` 对 HTTP 200 响应做 ``json.Unmarshal(body, &rec)``，
        期望一个**单条** camelCase 记录，随后调用 ``Validate()`` + ``Match()``。
        本方法与 :meth:`to_json`（snake_case，供 console 现有消费者）并存，
        字段一一对应到 Go 结构体的 json tag。

        对 legacy snake-only 记录做回填，使其满足 Go 的 fail-closed 校验：
          - ``modelName`` 缺省 → 取 ``model_version``；
          - ``pool`` 缺省 → 取 ``device``；
          - ``recordedAt`` 缺省 → 取 ``created_at``；
          - ``recordId`` 缺省 → 取 ``id``；
          - ``gpusPerReplica`` 缺省 → 1；
          - ``schemaVersion`` 固定 1、``recordSource`` 固定 "benchmark"、
            ``status`` 固定 "active"（Go ``Validate()`` 的硬性要求）。
        """
        model_name = self.model_name or self.model_version
        pool = self.pool or self.device
        recorded_at = self.recorded_at or self.created_at
        return {
            "schemaVersion": self.schema_version if self.schema_version else 1,
            "recordId": self.id,
            "modelName": model_name,
            "modelRevision": self.model_version,
            "runtimeImage": self.runtime_image or self.image_digest,
            "runtimeImageId": self.runtime_image_id or self.image_digest,
            "pool": pool,
            "acceleratorModel": self.accelerator_model or self.device,
            "gpusPerReplica": self.gpus_per_replica if self.gpus_per_replica else 1,
            "runtimeArgsSha256": self.runtime_args_sha256,
            "concurrency": self.max_concurrency,
            "maxTokens": (self.metadata or {}).get("params", {}).get("maxTokens", 0)
            if isinstance((self.metadata or {}).get("params"), dict)
            else 0,
            "targetRps": self.target_rps,
            "requestSha256": self.request_sha256 or self.request_set,
            "ttftLimitMs": int(self.slo_ttft_limit_ms)
            if self.slo_ttft_limit_ms is not None
            else 0,
            "rpsPerReplica": self.qualified_rps,
            "observedRps": self.observed_rps
            if self.observed_rps is not None
            else self.qualified_rps,
            "ttftMs": {
                "p50": self.ttft_p50_ms,
                "p95": self.ttft_p95_ms,
                "p99": self.ttft_p99_ms,
            },
            "latencyMs": {
                "p50": self.latency_p50_ms,
                "p95": self.latency_p95_ms,
                "p99": self.latency_p99_ms,
            },
            "sloPassRate": self.slo_pass_rate,
            "succeeded": self.succeeded,
            "requests": self.requests,
            "runId": self.run_id or self.benchmark_run_id,
            "recordedAt": recorded_at,
            "recordSource": self.record_source or "benchmark",
            "status": self.status or "active",
            "maxAgeHours": self.max_age_hours if self.max_age_hours else 336,
        }


# ---------------------------------------------------------------------------
# 字段类型 / 取值约束
# ---------------------------------------------------------------------------
_NONNEG_FLOAT_FIELDS = (
    "target_rps",
    "qualified_rps",
    "ttft_p50_ms",
    "ttft_p95_ms",
    "ttft_p99_ms",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "error_rate",
    "slo_ttft_limit_ms",
    "slo_pass_rate",
)
_UNIT_FIELDS = ("error_rate", "slo_pass_rate")  # 必须是 [0, 1] 的比率
_REQUIRED_STR_FIELDS = (
    "id",
    "model_version",
    "device",
    "image_digest",
    "request_set",
    "benchmark_run_id",
    "created_at",
)


def _is_number(value) -> bool:
    """有限数值：int/float，但排除 bool（bool 是 int 的子类）。"""
    if isinstance(value, bool):
        return False
    return isinstance(value, (int, float)) and math.isfinite(value)


def _is_ratio(value) -> bool:
    return _is_number(value) and 0 <= value <= 1


def _parse_iso(value: str) -> datetime | None:
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def validate(record) -> list[str]:
    """校验 CapacityRecord（或 dict），返回错误信息列表；空列表表示通过。"""
    if isinstance(record, dict):
        try:
            record = CapacityRecord.from_json(record)
        except (TypeError, ValueError) as error:
            return [f"无法解析 capacity 记录：{error}"]

    errors: list[str] = []

    for name in _REQUIRED_STR_FIELDS:
        value = getattr(record, name)
        if not isinstance(value, str) or not value.strip():
            errors.append(f"字段 {name} 缺失或为空")

    concurrency = record.max_concurrency
    if type(concurrency) is not int or isinstance(concurrency, bool) or concurrency < 1:
        errors.append("max_concurrency 须为 >=1 的整数")

    qualified = record.qualified_rps
    if qualified is None:
        # Issue 9: 缺少 SLO 实测数据时允许为空（表示 UNKNOWN），
        # 但必须是显式 null，不得由其他吞吐量字段冒充。
        pass
    elif not _is_number(qualified) or qualified < 0:
        errors.append("qualified_rps 须为 >=0 的有限数值（或 null）")

    for name in _NONNEG_FLOAT_FIELDS:
        if name == "qualified_rps":
            continue
        value = getattr(record, name)
        if value is None:
            continue  # 可选字段允许为空
        if not _is_number(value) or value < 0:
            errors.append(f"{name} 须为 >=0 的有限数值（或 null）")

    for name in _UNIT_FIELDS:
        value = getattr(record, name)
        if value is None:
            continue
        if not _is_ratio(value):
            errors.append(f"{name} 须为 0–1 的比率")

    for name in ("created_at", "expires_at"):
        value = getattr(record, name)
        if value is None:
            continue
        if not isinstance(value, str) or _parse_iso(value) is None:
            errors.append(f"{name} 须为 ISO 8601 时间字符串")

    if not isinstance(record.metadata, dict):
        errors.append("metadata 须为对象（dict）")

    return errors


def is_stale(record, current_model_version, current_device, current_params) -> bool:
    """判断容量记录是否相对当前部署已失效。

    任一身份字段（模型版本 / 设备 / 关键参数）变化即视为失效；
    ``current_params`` 可以是 dict（与 record.metadata["params"] 比较，
    忽略 None 值）或标量（直接比较）。
    """
    if (
        current_model_version is not None
        and record.model_version != current_model_version
    ):
        return True
    if current_device is not None and record.device != current_device:
        return True

    stored_params = (record.metadata or {}).get("params")
    if current_params is None:
        return False
    if isinstance(current_params, dict):
        stored = stored_params if isinstance(stored_params, dict) else {}
        effective_current = {k: v for k, v in current_params.items() if v is not None}
        return any(stored.get(k) != v for k, v in effective_current.items())
    # 标量：直接比较 metadata["params"]
    return stored_params != current_params


def utc_now_iso() -> str:
    """当前 UTC 时间的 ISO 8601 字符串（秒级精度，带 Z）。"""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# 跨设备 A/B 比较门禁（CPU-only 核心，供控制台 A/B 页面调用）
# ---------------------------------------------------------------------------
class CompareGateRejection(Exception):
    """当跨设备 A/B 比较门禁拒绝一对记录时抛出（fail-closed）。"""


def compare_device_benchmarks(
    record_a: CapacityRecord,
    record_b: CapacityRecord,
    *,
    current_model_version: str | None = None,
    current_device: str | None = None,
    current_params: dict | None = None,
) -> dict:
    """决定跨设备 A/B 比较的赢家（生产门禁，fail-closed）。

    入参为同一模型、同一请求集、不同设备池的两条容量记录。返回 dict，键为：
      ``admissible`` (bool)、``winner`` / ``winner_device`` / ``loser_device``
      (str 或 None)、``tie`` (bool)、``reason`` (str 或 None)。

    门禁不变量：
      1. 两条记录的 ``model_version``（模型摘要）与 ``request_set``（请求集
         SHA-256）必须一致，否则拒绝。
      2. 每条记录必须携带自身的 ``device`` 身份；缺失即 fail-closed 拒绝。
      3. 任一记录相对当前部署（模型 / 设备 / 关键参数）已失效即拒绝。
      4. 均可比时，赢家为更高的 SLO goodput（``qualified_rps``）；相等时
         按设备名字母序确定性平局决胜，保证结果可复现。

    以下情况抛出 :class:`CompareGateRejection`：
      - 任一记录未通过 :func:`validate`（格式非法），
      - 任一记录缺失 device 身份，
      - 模型摘要或请求集不一致，
      - 任一记录相对当前部署已失效。
    """
    # 1. 两条记录都必须格式合法。
    for label, record in (("A", record_a), ("B", record_b)):
        errors = validate(record)
        if errors:
            raise CompareGateRejection(f"record {label} is malformed: {errors}")

    # 2. 每条记录都必须携带 device 身份（否则 fail-closed）。
    for label, record in (("A", record_a), ("B", record_b)):
        if not record.device or not str(record.device).strip():
            raise CompareGateRejection(
                f"record {label} is missing device identity; "
                "cross-device A/B requires a device on each side"
            )

    # 3. 同一模型摘要 + 同一请求集。
    if record_a.model_version != record_b.model_version:
        raise CompareGateRejection(
            "model digest mismatch: "
            f"A={record_a.model_version!r} B={record_b.model_version!r}"
        )
    if record_a.request_set != record_b.request_set:
        raise CompareGateRejection(
            "request set mismatch: "
            f"A={record_a.request_set!r} B={record_b.request_set!r}"
        )

    # 4. 任一记录不得相对当前部署已失效。
    for label, record in (("A", record_a), ("B", record_b)):
        if is_stale(record, current_model_version, current_device, current_params):
            raise CompareGateRejection(
                f"record {label} is stale against the current deployment"
            )

    # 5. 赢家 = 更高 goodput（qualified_rps）。平局按设备名字母序决胜。
    good_a = float(record_a.qualified_rps)
    good_b = float(record_b.qualified_rps)
    tie = good_a == good_b
    if good_a > good_b:
        winner, loser = record_a.device, record_b.device
    elif good_b > good_a:
        winner, loser = record_b.device, record_a.device
    else:
        # 确定性平局决胜：设备名字母序。
        winner = min(record_a.device, record_b.device)
        loser = max(record_a.device, record_b.device)

    return {
        "admissible": True,
        "winner": winner,
        "winner_device": winner,
        "loser_device": loser,
        "tie": tie,
        "reason": None,
    }
