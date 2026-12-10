# 控制台前端

本文是控制台 Web 界面的权威文档。运行 `python console/server.py`，
浏览器打开 http://127.0.0.1:8765。

控制台采用统一设计系统（`console/static/console.css` + `console.js`），
各页面共享顶栏导航、状态徽章、轮询与错误处理。顶栏右侧实时显示
环境状态（集群 / 推理端点 / 潮汐决策是否配置）。

## 页面总览

| 路由 | 页面 | 用途 |
|---|---|---|
| `/` | 本地作业管理 | 提交参考模型 RL / 离线训练作业，轮询日志、查看结果、取消、续跑 |
| `/models` | 模型部署 | 创建推理服务 Deployment，绑定模型产物摘要与设备池，扩缩容、停止 |
| `/cluster` | 集群作业管理 | 管理 TrainInferJob，潮汐准入门禁、决策预览、Worker 日志 |
| `/benchmark` | 推理压测 | TTFT / 延迟 / 吞吐压测，历史记录，跨设备对比分析 |
| `/tidal` | 潮汐编排 | 一键完整潮汐周期、分步操作（部署/停止推理、启动训练）、推理测试 |

另有 `/evaluation`（评估）、`/monitoring`（监控）页面。

## 本地作业管理（`/`）

支持提交参考模型 RL 或离线训练作业、轮询日志、查看结果和取消。
本地执行器一次运行一个作业，用独立 Worker 进程执行，每步保存检查点。
默认数据位于 `tmp/console`，可用 `--data` 改路径。作业和日志会保留，
服务重启时将遗留的非终态作业标记为中断。作业失败或取消后可从检查点续跑。
CUDA 选项需要 CUDA 版 PyTorch。该入口仅监听本机。

页面顶部提供三步工作流引导：部署模型 → 训练后部署 → 推理压测，
直接跳转到对应页面。

### 检查点续跑

本地作业取消、中断或失败后，如果已有检查点且尚未达到目标步数，
详情页会显示「从第 N 步续跑」。续跑沿用作业 ID 和日志，Worker 验证
已提交的检查点后执行剩余步数。续跑摘要的耗时只统计本次重新执行的步骤。

## 集群作业管理（`/cluster`）

部署分布式训练控制器（见 [DISTRIBUTED-TRAINING.md](./DISTRIBUTED-TRAINING.md)）后，运行
`python console/server.py --kube-context <context> --namespace traininfer-training`，
然后进入 http://127.0.0.1:8765/cluster。使用已配置访问权限的本机 kubectl。
页面接收与 deploy/distributed-training/job.example.yaml 等价的 JSON，
展示控制器状态并支持前台级联取消。日志仍从训练日志 PVC 读取。

### 潮汐面板

潮汐面板展示当前冻结的设备池（`traininfer-tidal-admission` ConfigMap），
并提供决策预览：手填负载窗口 JSON 调用 `--tidal-decision` 二进制，
计算扩缩容 / 冻结建议，预览不附带任何 Kubernetes 写入参数。

### 日志读取

集群作业详情可读取运行中训练容器写到 PVC 的日志末尾 64 KiB。
控制台需要列出 Pod 和创建 pods/exec 的权限，训练镜像需提供 tail。
已退出或被回收的 Pod 的日志可按页面所示 PVC 和路径查看。

### 复制与重新提交

集群作业提供「复制配置」入口，失败作业显示「编辑配置重新提交」。
编辑器沿用原 spec，填入新作业名称和当前命名空间。需要续训时，
在提交前按训练镜像要求配置检查点位置和恢复参数。

### 训练产物导出到部署

训练镜像可将可供推理引擎使用的模型导出到共享 PVC（训练容器挂载在
/traininfer-logs）。训练成功后可从作业页跳转到部署页，预填该 PVC。
推理容器以只读方式挂载到 /models，需在镜像启动参数中填写实际的模型
子路径和服务模型名。训练检查点能否直接加载取决于导出格式。

## 推理压测（`/benchmark`）

先部署一个提供 OpenAI 兼容流式接口的推理服务，然后启动控制台：

```powershell
python console/server.py --inference-url http://127.0.0.1:8000/v1/chat/completions
```

打开 http://127.0.0.1:8765/benchmark，填写服务侧模型名、提示词、请求数和并发。
结果包括 TTFT、端到端延迟的 P50/P95/P99、成功请求吞吐和错误数。
输出 token 吞吐依赖响应中的 usage。首 token 以首个非空正文增量到达为准。
吞吐从控制台到配置的目标服务测量，指标包含网络开销。

历史记录保留最近 50 次压测，记录模型摘要、推理镜像、设备池、请求指纹等
条件字段。勾选两条记录可进入对比分析：页面自动检查模型名、模型摘要、
请求集、负载模式与速率、TTFT 目标、并发、请求数、输出上限是否一致，
条件不同时明确提示"仅供参考"。

### TPOT 估算

压测页和历史记录还提供 TPOT。按每个请求的首个到最后一个可见正文增量的
到达间隔除以 completion_tokens 减一估算；仅统计至少两个正文增量且有有效
usage 的请求。服务合并增量或将隐藏推理 token 计入 usage 时，此值是客户端估计，
跨设备比较应保持服务的流式返回和 token 统计口径一致。

## 从模型部署进入压测（`/models` → `/benchmark`）

使用 --kube-context 和 --namespace 启动控制台，在 /models 创建单副本 Kubernetes Deployment。
填写可拉取的推理镜像、镜像启动参数、服务模型名、设备池、设备插件资源名和卡数。
节点需拥有 traininfer.io/accelerator 标签。镜像需提供 8000 端口的 /health 及
/v1/chat/completions。部署就绪后选择「开始压测」。控制台临时执行 kubectl port-forward，
测试结束后自动关闭。延迟包含转发链路，适用于冒烟和基线测试，生产流量口径使用实际网关。
本机集群凭据需具有创建、读取和列出 deployments，以及 Pod 查询和 port-forward 权限。
模型页部署的是独立 Deployment，可从页面停止；该操作需要 deployments 的删除权限。

## 潮汐编排（`/tidal`）

`/tidal` 页面提供一键完整潮汐周期与分步操作（部署推理 / 停止推理 /
启动训练 / 恢复推理），面向真实 GPU 集群的潮汐编排验证。

详细的使用步骤、验证清单与故障排除见：

- [QUICK_START_WEB_UI.md](./QUICK_START_WEB_UI.md) — 三步启动快速验证。
- [WEB_UI_VERIFICATION.md](./WEB_UI_VERIFICATION.md) — 完整验证方案
  （一键潮汐周期、分步操作、API 调用、监控调试）。

## 相关文档

- [场景交付设计](./SCENARIO-DELIVERY.md) — 控制台各页面支撑的三个交付场景。
- [分布式训练部署](./DISTRIBUTED-TRAINING.md) — 集群作业管理页依赖的控制器。
- [平台全景](./PLATFORM-OVERVIEW.md) — 控制台在整体架构中的位置。