# TrainInfer v2.1 快速开始指南

## 概述

TrainInfer v2.1 新增了 9 个核心模块，支持交接策略、设备采样、成本计算、视频工作流、策略评估、影子模式、版本管理和监控告警。

## 启动服务器

```bash
cd E:\trainInfer
python console/server.py --data tmp/console-test --port 8081
```

服务器将在 `http://127.0.0.1:8081` 启动。

## 运行测试

```bash
python test_v21_modules.py
```

## API 使用示例

### 1. 交接策略 (HandoffPolicy)

#### 创建策略
```bash
curl -X POST http://127.0.0.1:8081/api/v2/handoff-policies \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "name": "nightly-handoff",
    "namespace": "gpu-lab",
    "spec": {
      "poolRef": "gpu-pool-1",
      "mode": "observe",
      "timeZone": "Asia/Shanghai",
      "textRef": "text-service",
      "videoRef": "video-service",
      "videoStart": "23:00",
      "videoAdmissionEnd": "07:40",
      "trainStart": "07:40",
      "trainEnd": "18:00"
    }
  }'
```

#### 查询策略
```bash
curl http://127.0.0.1:8081/api/v2/handoff-policies?namespace=gpu-lab
```

### 2. 交接执行器 (HandoffExecutor)

#### 创建交接操作
```bash
curl -X POST http://127.0.0.1:8081/api/v2/handoffs \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "policyId": "policy-123",
    "poolId": "gpu-pool-1",
    "operationType": "text_to_train",
    "scheduledAt": "2026-12-14T23:00:00Z"
  }'
```

#### 查询交接操作
```bash
curl http://127.0.0.1:8081/api/v2/handoffs?poolId=gpu-pool-1
```

### 3. 设备采样 (DeviceSampler)

#### 记录设备样本
```bash
curl -X POST http://127.0.0.1:8081/api/v2/devices/samples \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "deviceUuid": "gpu-001",
    "poolId": "gpu-pool-1",
    "busyPct": 75.5,
    "memoryBytes": 16000000000,
    "powerW": 250.0,
    "temperatureC": 65,
    "owner": "text-service",
    "quality": "healthy"
  }'
```

#### 查询设备样本
```bash
curl http://127.0.0.1:8081/api/v2/devices/samples?deviceUuid=gpu-001&limit=10
```

### 4. 成本计算 (CostCalculator)

#### 计算价值报告
```bash
curl -X POST http://127.0.0.1:8081/api/v2/cost/calculate \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "poolId": "gpu-pool-1",
    "night": "2026-12-14",
    "baselineId": "baseline-001"
  }'
```

#### 查询价值报告
```bash
curl http://127.0.0.1:8081/api/v2/cost/reports?poolId=gpu-pool-1&night=2026-12-14
```

### 5. 视频工作流 (VideoWorkflowManager)

#### 提交视频作业
```bash
curl -X POST http://127.0.0.1:8081/api/v2/video/jobs \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "tenantId": "tenant-001",
    "workflowId": "wan2.1-t2v",
    "deadline": "2026-12-15T08:00:00Z",
    "allowDefer": true,
    "priority": 5,
    "isProbe": false
  }'
```

#### 查询视频作业
```bash
curl http://127.0.0.1:8081/api/v2/video/jobs?tenantId=tenant-001&status=queued
```

### 6. 策略评估 (PolicyEvaluator)

#### 创建策略配置
```bash
curl -X POST http://127.0.0.1:8081/api/v2/policies/config \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "policyId": "policy-001",
    "policyType": "fixed_window",
    "name": "Nightly Training Policy",
    "description": "Use fixed time window for training",
    "enabled": true,
    "config": {
      "video_start": "23:00",
      "video_end": "07:00"
    }
  }'
```

#### 评估策略
```bash
curl -X POST http://127.0.0.1:8081/api/v2/policies/evaluate \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "policyId": "policy-001",
    "startTime": "2026-12-14T23:00:00Z",
    "endTime": "2026-12-15T07:00:00Z",
    "evaluationMode": "observe",
    "currentState": {
      "current_workload": "text",
      "utilization": 0.25,
      "queue_length": 5,
      "available_capacity": 0.8
    }
  }'
```

#### 查询评估结果
```bash
curl http://127.0.0.1:8081/api/v2/policies/evaluations?policyId=policy-001
```

### 7. 影子模式 (ShadowMode)

#### 创建影子会话
```bash
curl -X POST http://127.0.0.1:8081/api/v2/shadow/sessions \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "policyId": "policy-001",
    "baselinePolicyId": "baseline-policy-001",
    "startTime": "2026-12-14T00:00:00Z",
    "endTime": "2026-12-15T00:00:00Z",
    "comparisonMode": "parallel",
    "sampleRate": 1.0
  }'
```

#### 查询影子会话
```bash
curl http://127.0.0.1:8081/api/v2/shadow/sessions?policyId=policy-001
```

### 8. 版本管理 (VersionManager)

#### 注册模型版本
```bash
curl -X POST http://127.0.0.1:8081/api/v2/versions/models \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "versionId": "v1.0.0",
    "modelName": "qwen2.5-7b",
    "baseWeightDigest": "sha256:abc123...",
    "tokenizerDigest": "sha256:def456...",
    "templateDigest": "sha256:ghi789...",
    "precision": "fp16",
    "format": "safetensors"
  }'
```

#### 查询模型版本
```bash
curl http://127.0.0.1:8081/api/v2/versions/models?modelName=qwen2.5-7b&status=validated
```

### 9. 监控告警 (MonitoringAlerts)

#### 系统健康检查
```bash
curl http://127.0.0.1:8081/api/v2/monitoring/health
```

#### 创建告警
```bash
curl -X POST http://127.0.0.1:8081/api/v2/monitoring/alerts \
  -H "Content-Type: application/json" \
  -H "Origin: http://127.0.0.1:8081" \
  -d '{
    "name": "High GPU Temperature",
    "severity": "warning",
    "summary": "GPU temperature exceeded threshold",
    "description": "GPU 001 temperature is 85C, threshold is 80C",
    "poolId": "gpu-pool-1",
    "deviceUuid": "gpu-001",
    "labels": {
      "component": "gpu",
      "metric": "temperature"
    }
  }'
```

#### 查询告警
```bash
curl http://127.0.0.1:8081/api/v2/monitoring/alerts?status=firing&severity=warning
```

## 数据库文件

每个模块都有独立的 SQLite 数据库文件：

- `handoff_policy.db` - 交接策略
- `handoff_executor.db` - 交接执行器
- `device_sampler.db` - 设备采样
- `cost_calculator.db` - 成本计算
- `video_workflow.db` - 视频工作流
- `policy_evaluator.db` - 策略评估
- `shadow_mode.db` - 影子模式
- `version_manager.db` - 版本管理
- `monitoring_alerts.db` - 监控告警

数据库文件位于 `--data` 参数指定的目录中。

## 环境变量

- `TRAININFER_DATA_DIR`: 数据目录（默认: `data`）
- `TRAININFER_PORT`: 服务器端口（默认: `8080`）

## 故障排除

### 端口被占用

如果端口 8081 被占用，可以指定其他端口：

```bash
python console/server.py --data tmp/console-test --port 8082
```

### 数据库错误

如果遇到数据库错误，可以删除数据目录重新初始化：

```bash
rm -rf tmp/console-test
python console/server.py --data tmp/console-test --port 8081
```

### 测试失败

如果测试失败，检查服务器是否正在运行：

```bash
curl http://127.0.0.1:8081/healthz
```

应该返回 `{"status": "ok"}`。

## 下一步

1. 阅读 `V21_IMPLEMENTATION_SUMMARY.md` 了解详细实现
2. 查看 `docs/traininfer-v2/SOLUTION.md` 了解完整设计文档
3. 根据需求集成到前端 UI
4. 配置生产环境的认证和授权

## 支持

如有问题，请查看：
- 服务器日志输出
- 数据库文件内容
- API 响应中的错误信息