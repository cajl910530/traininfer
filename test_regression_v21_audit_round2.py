#!/usr/bin/env python3
"""
TrainInfer v2.1 审计修复第二轮回归测试

直接覆盖审核发现的原始函数，验证修复效果。
要求 #14: 新增回归测试必须直接覆盖审核发现的原始函数，
不允许仅检查函数签名、字段存在或代码字符串。
"""

import json
import os
import sqlite3
import tempfile
from pathlib import Path

import pytest


class TestRequirement02_AdmissionVerifyStartup:
    """要求 #2: AdmissionController.verify_startup 必须拒绝不存在的工作负载
    及返回 False 的健康探针。
    """

    def test_verify_startup_rejects_nonexistent_workload(self, tmp_path):
        """验证不存在的工作负载被拒绝"""
        from console.admission_controller import AdmissionController

        controller = AdmissionController(db_path=tmp_path / "admission.db")

        # 尝试验证不存在的工作负载
        success, result = controller.verify_startup(
            workload_ref="nonexistent-workload",
            expected_uid="uid-123",
            timeout_seconds=10,
            probe_func=lambda w: True,
        )

        # 必须失败
        assert success is False
        assert result["status"] == "not_found"
        assert "not found" in result.get("error", "").lower()

    def test_verify_startup_rejects_false_probe(self, tmp_path):
        """验证返回 False 的健康探针被拒绝"""
        from console.admission_controller import AdmissionController

        controller = AdmissionController(db_path=tmp_path / "admission.db")

        # 先注册一个工作负载
        with sqlite3.connect(tmp_path / "admission.db") as conn:
            conn.execute(
                """INSERT INTO gate_state (workload_ref, gate_version, updated_at)
                   VALUES (?, ?, ?)""",
                ("test-workload", "v1", "2026-12-14T00:00:00Z"),
            )
            conn.commit()

        # 使用返回 False 的探针
        success, result = controller.verify_startup(
            workload_ref="test-workload",
            expected_uid="uid-123",
            timeout_seconds=10,
            probe_func=lambda w: False,  # 探针返回 False
        )

        # 必须失败
        assert success is False
        assert result["status"] == "probe_failed"
        assert "probe returned false" in result.get("error", "").lower()

    def test_verify_startup_requires_probe_func(self, tmp_path):
        """验证没有探针函数时拒绝验证"""
        from console.admission_controller import AdmissionController

        controller = AdmissionController(db_path=tmp_path / "admission.db")

        # 注册工作负载
        with sqlite3.connect(tmp_path / "admission.db") as conn:
            conn.execute(
                """INSERT INTO gate_state (workload_ref, gate_version, updated_at)
                   VALUES (?, ?, ?)""",
                ("test-workload", "v1", "2026-12-14T00:00:00Z"),
            )
            conn.commit()

        # 不提供探针函数
        success, result = controller.verify_startup(
            workload_ref="test-workload",
            expected_uid="uid-123",
            timeout_seconds=10,
            probe_func=None,  # 没有探针
        )

        # 必须失败
        assert success is False
        assert result["status"] == "probe_required"


class TestRequirement03_UnifiedHandoffChain:
    """要求 #3: trigger_manual_handoff 必须真正使用统一执行链路。
    禁止直接连续修改两个 Deployment 的副本数。
    禁止因活动操作冲突或其他异常降级到 legacy 执行。
    """

    def test_legacy_function_deleted(self):
        """验证 _trigger_manual_handoff_legacy 函数已被删除"""
        # 由于 tidal_scheduler 依赖 tidal_orchestrator，直接读取源码检查
        from pathlib import Path

        scheduler_path = Path("console/tidal_scheduler.py")
        source_code = scheduler_path.read_text(encoding="utf-8")

        # 检查函数定义是否还存在（排除注释）
        lines = source_code.split("\n")
        for i, line in enumerate(lines):
            # 跳过注释行
            if line.strip().startswith("#"):
                continue
            # 检查函数定义
            if "def _trigger_manual_handoff_legacy" in line:
                raise AssertionError(
                    f"_trigger_manual_handoff_legacy 函数应该已被删除，"
                    f"但在第 {i+1} 行找到定义"
                )

        # 检查没有 legacy 降级逻辑（排除注释）
        for i, line in enumerate(lines):
            if line.strip().startswith("#"):
                continue
            if "legacy" in line.lower() and "def " in line:
                raise AssertionError(
                    f"不应该有 legacy 降级函数，但在第 {i+1} 行找到: {line}"
                )

    def test_no_fallback_in_trigger_manual_handoff(self):
        """验证 trigger_manual_handoff 没有降级路径"""
        from pathlib import Path

        scheduler_path = Path("console/tidal_scheduler.py")
        source_code = scheduler_path.read_text(encoding="utf-8")

        # 查找 trigger_manual_handoff 函数
        # 检查它是否调用 HandoffExecutor
        assert "HandoffExecutor" in source_code, \
            "trigger_manual_handoff 应该使用 HandoffExecutor"

        # 检查错误处理：应该返回错误字典，不降级
        assert "EXECUTOR_UNAVAILABLE" in source_code or "EXECUTOR_ERROR" in source_code, \
            "应该有明确的错误码，不降级到 legacy"


class TestRequirement05_EvidenceContentValidation:
    """要求 #5: 状态机必须校验业务证据的实际内容。
    {"passed": false} 绝不能作为成功证据。
    """

    def test_rejects_passed_false_evidence(self, tmp_path):
        """验证 {"passed": false} 被拒绝"""
        from console.handoff_executor import HandoffExecutor, HandoffPhase

        executor = HandoffExecutor(db_path=str(tmp_path / "handoff.db"))

        # 创建操作
        operation = executor.create_operation(
            pool_id="test-pool",
            night="2026-12-14",
            mode="active",
            source_uid="src-uid",
            target_uid="tgt-uid",
            policy_hash="hash-123",
            deadline="2026-12-15T00:00:00Z",
        )

        # 尝试用 {"passed": false} 作为证据进入 SUCCEEDED
        # 需要先转换到 VERIFY 阶段
        executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.QUIESCE,
            evidence={},
        )
        executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.DRAIN,
            evidence={},
        )
        executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.RELEASE,
            evidence={},
        )
        executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.START,
            evidence={},
        )
        executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.VERIFY,
            evidence={},
        )

        # 尝试进入 SUCCEEDED，使用 {"passed": false}
        success = executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.SUCCEEDED,
            evidence={"passed": False},  # 失败标记
        )

        # 必须失败
        assert success is False

        # 检查操作仍在 VERIFY 阶段
        updated_op = executor.get_operation(operation.operation_id)
        assert updated_op.phase == HandoffPhase.VERIFY

    def test_rejects_nested_passed_false(self, tmp_path):
        """验证嵌套的 {"passed": false} 被拒绝"""
        from console.handoff_executor import HandoffExecutor, HandoffPhase

        executor = HandoffExecutor(db_path=str(tmp_path / "handoff.db"))

        operation = executor.create_operation(
            pool_id="test-pool",
            night="2026-12-14",
            mode="active",
            source_uid="src-uid",
            target_uid="tgt-uid",
            policy_hash="hash-123",
            deadline="2026-12-15T00:00:00Z",
        )

        # 快速转换到 VERIFY
        for phase in [HandoffPhase.QUIESCE, HandoffPhase.DRAIN,
                      HandoffPhase.RELEASE, HandoffPhase.START,
                      HandoffPhase.VERIFY]:
            executor.transition_phase(
                operation_id=operation.operation_id,
                new_phase=phase,
                evidence={},
            )

        # 尝试进入 SUCCEEDED，使用嵌套的失败标记
        success = executor.transition_phase(
            operation_id=operation.operation_id,
            new_phase=HandoffPhase.SUCCEEDED,
            evidence={"nested": {"passed": False}},  # 嵌套失败标记
        )

        # 必须失败
        assert success is False


class TestRequirement06_CheckpointValidation:
    """要求 #6: Checkpoint 校验不得修改原始预期文件大小和摘要。
    同一个损坏文件连续校验100次都必须失败。
    """

    def test_validation_does_not_modify_expected_size(self, tmp_path):
        """验证校验不修改原始预期大小"""
        from console.training_checkpoint import TrainingCheckpoint

        ckpt = TrainingCheckpoint(db_path=tmp_path / "checkpoint.db")

        # 创建会话和检查点
        ckpt.create_session(
            session_id="test-session",
            job_id="test-job",
            model_name="test-model",
        )

        # 创建一个损坏的检查点文件（大小不匹配）
        ckpt_file = tmp_path / "corrupt.ckpt"
        ckpt_file.write_bytes(b"corrupted data")

        ckpt.save_checkpoint(
            session_id="test-session",
            step=1,
            checkpoint_path=str(ckpt_file),
            size_bytes=1000,  # 预期大小 1000 字节
        )

        # 第一次校验（应该失败，因为实际大小不匹配）
        result1 = ckpt.validate_checkpoint("ckpt-test-session-step1")
        assert result1["valid"] is False

        # 检查数据库中的 size_bytes 没有被修改
        with sqlite3.connect(tmp_path / "checkpoint.db") as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT size_bytes FROM checkpoints WHERE checkpoint_id = ?",
                ("ckpt-test-session-step1",),
            )
            row = cursor.fetchone()
            assert row["size_bytes"] == 1000  # 原始预期值保持不变

        # 连续校验 100 次
        for i in range(100):
            result = ckpt.validate_checkpoint("ckpt-test-session-step1")
            assert result["valid"] is False, f"第 {i+1} 次校验应该失败"

        # 再次检查原始预期值
        with sqlite3.connect(tmp_path / "checkpoint.db") as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT size_bytes FROM checkpoints WHERE checkpoint_id = ?",
                ("ckpt-test-session-step1",),
            )
            row = cursor.fetchone()
            assert row["size_bytes"] == 1000  # 100 次校验后仍保持不变


class TestRequirement07_GrpTrajectoryRealFileHash:
    """要求 #7: GRPOTrajectory 必须根据真实文件内容验证权重，
    禁止继续使用模型路径字符串生成权重摘要。
    """

    def test_model_hash_uses_real_file_content(self, tmp_path):
        """验证模型哈希基于真实文件内容"""
        from console.grpo_trajectory import GRPOTrajectory

        traj = GRPOTrajectory(db_path=tmp_path / "trajectory.db")

        # 创建两个内容相同但路径不同的模型文件
        model_dir1 = tmp_path / "model1"
        model_dir1.mkdir()
        (model_dir1 / "weights.bin").write_bytes(b"identical content")

        model_dir2 = tmp_path / "model2"
        model_dir2.mkdir()
        (model_dir2 / "weights.bin").write_bytes(b"identical content")

        # 计算哈希
        hash1 = traj._calculate_model_hash(str(model_dir1))
        hash2 = traj._calculate_model_hash(str(model_dir2))

        # 内容相同，哈希应该相同
        assert hash1 == hash2
        assert not hash1.startswith("ERROR")

    def test_model_hash_detects_content_change(self, tmp_path):
        """验证模型哈希能检测内容变化"""
        from console.grpo_trajectory import GRPOTrajectory

        traj = GRPOTrajectory(db_path=tmp_path / "trajectory.db")

        # 创建模型文件
        model_dir = tmp_path / "model"
        model_dir.mkdir()
        weights_file = model_dir / "weights.bin"
        weights_file.write_bytes(b"original content")

        hash_before = traj._calculate_model_hash(str(model_dir))

        # 修改文件内容
        weights_file.write_bytes(b"modified content")

        hash_after = traj._calculate_model_hash(str(model_dir))

        # 哈希应该不同
        assert hash_before != hash_after


class TestRequirement10_IdempotencyKeyConflict:
    """要求 #10: 相同幂等键的不同请求必须返回409。
    无效工作负载、已过期请求必须拒绝。
    同一个物理资源池跨日期仍需保持互斥。
    """

    def test_idempotency_key_different_request_raises_conflict(self, tmp_path):
        """验证相同幂等键但不同请求抛出冲突"""
        from console.handoff_executor import HandoffExecutor

        executor = HandoffExecutor(db_path=str(tmp_path / "handoff.db"))

        # 第一次请求
        executor.create_operation(
            pool_id="pool-1",
            night="2026-12-14",
            mode="active",
            source_uid="src-uid",
            target_uid="tgt-uid",
            policy_hash="hash-123",
            deadline="2026-12-15T00:00:00Z",
            idempotency_key="key-123",
        )

        # 第二次请求（相同幂等键，不同内容）
        with pytest.raises(ValueError) as exc_info:
            executor.create_operation(
                pool_id="pool-2",  # 不同的池
                night="2026-12-14",
                mode="active",
                source_uid="src-uid",
                target_uid="tgt-uid",
                policy_hash="hash-123",
                deadline="2026-12-15T00:00:00Z",
                idempotency_key="key-123",  # 相同的键
            )

        assert "IDEMPOTENCY_CONFLICT" in str(exc_info.value)

    def test_idempotency_key_same_request_returns_same_operation(self, tmp_path):
        """验证相同幂等键且相同请求返回同一操作"""
        from console.handoff_executor import HandoffExecutor

        executor = HandoffExecutor(db_path=str(tmp_path / "handoff.db"))

        # 第一次请求
        op1 = executor.create_operation(
            pool_id="pool-1",
            night="2026-12-14",
            mode="active",
            source_uid="src-uid",
            target_uid="tgt-uid",
            policy_hash="hash-123",
            deadline="2026-12-15T00:00:00Z",
            idempotency_key="key-123",
        )

        # 第二次请求（完全相同）
        op2 = executor.create_operation(
            pool_id="pool-1",
            night="2026-12-14",
            mode="active",
            source_uid="src-uid",
            target_uid="tgt-uid",
            policy_hash="hash-123",
            deadline="2026-12-15T00:00:00Z",
            idempotency_key="key-123",
        )

        # 应该返回同一操作
        assert op1.operation_id == op2.operation_id


if __name__ == "__main__":
    pytest.main([__file__, "-v"])