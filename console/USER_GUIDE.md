# TrainInfer 平台使用指南

## 🚀 快速开始

### 1. 启动服务器

```bash
cd E:/trainInfer/console
python server.py --data data
```

服务器将在 http://127.0.0.1:8765 启动

### 2. 填充测试数据（可选）

```bash
# 填充性能画像数据
python seed_profiling_data.py

# 填充模型和服务数据
python seed_model_data.py
```

## 📱 主要功能页面

### 首页 - 算力总览
**访问**: http://127.0.0.1:8765/

**功能**:
- 查看集群状态（节点数、GPU、CPU、内存）
- 监控 GPU 使用率
- 查看训练任务状态
- 查看今日收益

### 模型仓库
**访问**: http://127.0.0.1:8765/model-list

**功能**:
- 查看所有模型列表
- 查看模型版本信息
- 查看模型状态（已部署/训练中/未部署）
- 查看模型统计信息

**测试数据**:
- qwen3-35b-a3b-fp8 (v1.2, 已部署)
- llama-3-8b-instruct (v2.0, 已部署)
- chatglm-6b (v1.0, 训练中)

### 模型部署
**访问**: http://127.0.0.1:8765/model-deploy

**功能**:
- 创建新的模型服务
- 选择模型和版本
- 配置 GPU 数量和副本数
- 查看已部署服务列表
- 停止服务

**操作步骤**:
1. 选择模型
2. 选择版本
3. 输入服务名称
4. 配置 GPU 数量和副本数
5. 点击"部署模型"

### 在线推理
**访问**: http://127.0.0.1:8765/model-inference

**功能**:
- 选择服务进行推理测试
- 输入测试文本
- 配置最大生成长度和温度参数
- 查看推理结果和耗时
- 查看服务状态统计

**操作步骤**:
1. 选择一个运行中的服务
2. 输入测试文本
3. 配置参数（可选）
4. 点击"开始推理"
5. 查看推理结果

### 训练任务
**访问**: http://127.0.0.1:8765/training-jobs

**功能**:
- 查看所有训练任务
- 查看任务进度
- 查看任务状态（运行中/已完成/失败）
- 查看任务统计信息

### 训练监控
**访问**: http://127.0.0.1:8765/training-monitor

**功能**:
- 查看 Loss 曲线
- 查看 Reward 曲线
- 查看 Entropy 曲线
- 查看学习率曲线
- 实时查看训练指标

### 性能画像库
**访问**: http://127.0.0.1:8765/performance-profiles

**功能**:
- 查看设备性能画像
- 查看厂商分布
- 查看性能对比图表
- 查看设备详情

**测试数据**:
- NVIDIA RTX PRO 6000 (96GB, 150 RPS)
- NVIDIA A100 80GB (80GB, 100 RPS)
- Hygon DCU Z100 (32GB, 60 RPS)

### 跨设备对比
**访问**: http://127.0.0.1:8765/benchmark-comparison

**功能**:
- 选择多个设备进行对比
- 查看性能对比图表
- 查看自动推荐
- 查看性价比分析

### 潮汐调度
**访问**: http://127.0.0.1:8765/tidal-policies

**功能**:
- 查看当前工作负载
- 查看调度策略
- 查看调度时间轴
- 查看交接记录

### 全链路监控
**访问**: http://127.0.0.1:8765/monitoring

**功能**:
- 实时监控 CPU、内存、GPU 使用率
- 查看资源使用趋势图表
- 监控网络流量
- 查看服务状态和统计
- 查看活跃告警数量

### 告警管理
**访问**: http://127.0.0.1:8765/alerts

**功能**:
- 查看活跃告警列表
- 管理告警规则
- 查看告警统计（活跃、今日、已解决）
- 解决告警
- 编辑告警规则

### 审计日志
**访问**: http://127.0.0.1:8765/audit-log

**功能**:
- 查看操作审计日志
- 按操作类型筛选（部署、停止、训练、配置、删除）
- 按用户筛选
- 按时间范围筛选
- 查看操作统计和异常操作

## 🔧 API 使用

### 模型相关 API

```bash
# 获取模型列表
curl http://127.0.0.1:8765/api/models

# 获取模型详情
curl http://127.0.0.1:8765/api/models/qwen3-35b-a3b-fp8
```

### 服务相关 API

```bash
# 获取服务列表
curl http://127.0.0.1:8765/api/model-services

# 创建服务
curl -X POST http://127.0.0.1:8765/api/model-services \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my-service",
    "model": "qwen3-35b-a3b-fp8",
    "version": "v1.2",
    "gpu_count": 2,
    "replicas": 1
  }'

# 停止服务
curl -X POST http://127.0.0.1:8765/api/model-services/my-service/stop
```

### 训练相关 API

```bash
# 获取训练状态
curl http://127.0.0.1:8765/api/v2/training/active

# 获取训练指标
curl http://127.0.0.1:8765/api/tidal/metrics
```

### 性能画像 API

```bash
# 获取设备画像
curl http://127.0.0.1:8765/api/v2/profiling/devices

# 注册设备画像
curl -X POST http://127.0.0.1:8765/api/v2/profiling/register \
  -H "Content-Type: application/json" \
  -d '{
    "device_model": "NVIDIA H100",
    "vendor": "NVIDIA",
    "vram_gb": 80,
    "peak_rps": 200,
    "qualified_rps": 180
  }'
```

## 📊 数据说明

### 测试数据

平台已预填充以下测试数据：

**模型数据** (3个):
- qwen3-35b-a3b-fp8 - 已部署，2个版本
- llama-3-8b-instruct - 已部署，3个版本
- chatglm-6b - 训练中，1个版本

**服务数据** (3个):
- text-inference-service - 运行中，2 GPU，2 副本
- chat-service - 运行中，1 GPU，1 副本
- embedding-service - 等待中，1 GPU，1 副本

**设备画像** (3个):
- NVIDIA RTX PRO 6000 - 96GB, 150 RPS
- NVIDIA A100 80GB - 80GB, 100 RPS
- Hygon DCU Z100 - 32GB, 60 RPS

### 数据库文件

- `data/models.db` - 模型仓库数据
- `data/model_services.db` - 模型服务数据
- `data/profiling.db` - 设备性能画像数据
- `data/console.db` - 控制台数据

## 🐛 常见问题

### Q: 为什么训练监控页面没有数据？
A: 训练监控需要真实的训练任务运行。当前显示的是示例数据，实际使用时需要启动 GRPO 训练任务。

### Q: 如何连接到真实的 Kubernetes 集群？
A: 需要配置 KUBECONFIG 环境变量，确保可以访问集群。

### Q: 推理测试失败怎么办？
A: 确保服务状态为"运行中"，并且后端推理服务已经正确部署。

### Q: 如何重置测试数据？
A: 删除 `data/` 目录下的数据库文件，然后重新运行填充脚本。

## 🎯 最佳实践

1. **开发环境**: 使用测试数据进行开发和调试
2. **生产环境**: 连接真实的 Kubernetes 集群和监控数据
3. **性能测试**: 使用性能实验室进行跨设备对比
4. **模型管理**: 定期清理不再使用的模型和服务

## 📞 技术支持

如遇到问题，请查看：
- `PHASE1_COMPLETE.md` - 第一阶段完成报告
- `PHASE2_COMPLETE.md` - 第二阶段完成报告
- `PHASE3_COMPLETE.md` - 第三阶段完成报告
- `PROGRESS_SUMMARY.md` - 平台建设进度总结

---

**版本**: v1.0  
**最后更新**: 2026-12-14  
**适用平台**: TrainInfer v2.1