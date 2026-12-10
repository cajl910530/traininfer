# 单集群异构训练

本文说明如何在单个 Kubernetes 集群上以 `TrainInferJob` 提交多节点分布式
训练（NVIDIA / 昇腾），包括 Volcano 成组调度、节点标签、设备资源名、
控制器部署、作业提交与生命周期管理。

使用同一个 `TrainInferJob` API。带 `spec.distributedTraining` 的
`OfflineTrain` 由 Kubernetes 控制器执行。每个训练 Pod 请求一整组本地卡，
不同 Pod 必须分布在不同节点，Volcano 为所有 Pod 成组调度。控制器确认
全部训练容器就绪后才开放启动门。未绑定节点的作业可以持续排队；
一旦有成员绑定，默认给整组 600 秒启动时间。

## 部署前准备

- 部署 Volcano（启用 gang、predicates 和 backfill，关闭 preempt、reclaim）。
- 准备同一命名空间可供跨节点写入的日志 PVC。
- 节点已安装驱动和设备插件。使用 `kubectl get nodes` 和节点的
  `status.allocatable` 检查设备资源。

可用节点标签登记卡型号与设备池：

| 标签 | 用途 |
|---|---|
| `traininfer.io/accelerator-model=<型号>` | 登记卡型号；有节点读取权限时，集群压测会将这个标签写入报告 |
| `traininfer.io/accelerator=<设备池名>` | 标记同型号、同运行环境的节点，池名填入 `resources.gpuClass` |

显存等级、网卡或训练作业要求的其他条件可用额外节点标签和
`distributedTraining.nodeSelector` 表达。

## 设备资源名

NVIDIA 请求 `nvidia.com/gpu`，昇腾默认请求 `huawei.com/Ascend910`。
部署时按设备插件实际资源名调整 `ASCEND_RESOURCE`。

## 部署控制器

```sh
kubectl create namespace traininfer-training
kubectl apply -f deploy/crd/traininferjobs.yaml
docker build -f operator/Dockerfile.distributed-training -t traininfer/distributed-training:0.1.0 .
kubectl apply -f deploy/distributed-training/controller.yaml
```

使控制器镜像可被集群拉取。

## 提交作业

复制 `deploy/distributed-training/job.example.yaml`，填入真实镜像、完整训练命令、
设备池和日志 PVC 名称，然后用 `kubectl apply -f <作业文件>` 提交。
昇腾作业将 `deviceType` 改为 `ascend-910b`，命令和镜像需包含对应的
CANN/HCCL 配置。命令在每个节点执行一次，由作业自行启动本地训练进程。

环境变量 `NNODES`、`NPROC_PER_NODE`、`VC_TASK_INDEX`、`MASTER_ADDR`
和 `MASTER_PORT` 可用于分布式启动。日志 PVC 应允许训练镜像用户写入，
训练标准输出和错误输出保存在 `<训练 Pod 名>.log` 中。检查点由训练脚本
负责保存和恢复。

## 查看与取消

用 `kubectl -n traininfer-training get tij <名称> -o yaml` 查看
`status.phase` 和 `status.reason`。用
`kubectl -n traininfer-training delete tij <名称> --cascade=foreground` 取消作业，
Kubernetes 会回收其从属资源，日志 PVC 可继续读取。启动前节点丢失或
驱逐可按 `policy.maxRetries` 重试，默认 0。已放行的作业遇到节点丢失
或训练 Pod 失败时，控制器清理整组，用户可带检查点另行提交。

## 共享队列与公平性

共享队列允许小作业先运行。同一设备池的最老作业排队超过 5 分钟后，
控制器暂停向 Volcano 提交该池的新作业，让已提交作业逐步退出。若队首
作业的资源规格始终无法满足，需取消该作业以释放提交限制。

## 验收清单

用两类设备各跑一个真实的两节点、每节点两卡作业，并验证资源短缺、持续提交
小作业、启动超时、节点故障、取消后的整组释放以及 PVC 日志。

## 相关文档

- [场景交付设计](./SCENARIO-DELIVERY.md) — 三个场景的交付设计与验收不变式。
- [平台全景](./PLATFORM-OVERVIEW.md) — 整体架构与组件交互。