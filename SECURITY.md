# 安全政策

我们感谢每一位帮助改进本项目安全性的研究者与用户。

## 受支持的版本

本项目当前处于 **pre-1.0（v0.x）阶段**，仅支持 `main` 分支的最新代码。
尚未发布正式版本，因此不提供针对历史版本的安全补丁，也不提供 LTS 分支。

| 版本 | 是否支持安全更新 |
|---|---|
| `main`（最新） | ✅ 是 |
| 历史提交 / 旧 tag | ❌ 否 |
| v1.0+ 发布后 | 将按 SemVer 更新此表 |

发布 v1.0 之后，我们会在此处列出各受支持分支及其安全更新承诺窗口。

## 报告漏洞

**请不要为安全漏洞开公开 Issue。** 公开披露会让漏洞在修复前被利用。

请通过 GitHub 的私有漏洞报告通道（Security Advisory）提交：

```
https://github.com/cajl910530/traininfer/security/advisories/new
```

> 如果无法使用 GitHub Security Advisory，也可以通过 GitHub 私信联系维护者
> `@cajl910530`。

请在报告中尽量包含：

- **影响描述**：漏洞类型（权限提升、信息泄露、拒绝服务、供应链等）与影响范围。
- **复现步骤**：从干净环境出发的最小复现路径，包括所用命令与清单。
- **环境信息**：Kubernetes 版本、Go / Python 版本、GPU 型号与驱动、部署方式（Helm / 手工）。
- **相关日志或清单片段**（如已脱敏）。
- **你建议的修复方向**（可选，但很受欢迎）。

### 处理预期

- 我们通常在 **3 个工作日内**确认收到报告。
-  triage 结论与初步影响评估会在 **10 个工作日内**给出。
- 修复时间取决于严重程度与影响范围；我们会在 advisory 中同步进展。
- 在补丁发布前，我们会与你保持沟通，**不代为公开披露**。
- 如果你需要 CVE 编号，我们可以在修复完成后协助申请。

### 致谢

我们会在对应的 Security Advisory 与 [CHANGELOG.md](CHANGELOG.md) 中致谢报告者，
除非你要求匿名。若你希望署名，请在报告中注明你想使用的名字或 GitHub 账号。

## 部署安全注意事项

本项目是一个**集群级调度平台**，其正常工作依赖若干高权限能力。贡献者和部署者
都需要理解其影响范围（blast radius）：

### 特权容器与宿主机命名空间

为完成节点级操作（例如让推理 Pod 复用宿主机上已配置好的 Python/vLLM 环境、
访问 GPU 设备与驱动库），平台的部分组件会以 **privileged + hostPID** 方式运行，
并通过 `nsenter` 进入宿主机命名空间。实现细节与理由见
[`docs/nsenter-approach.md`](docs/nsenter-approach.md)。

这意味着：

- 这些组件一旦被攻破，**影响范围是整个宿主机节点**，而不只是单个 Pod。
- 请为这类组件配置最小必要的 RBAC、NetworkPolicy 与节点选择器，
  并考虑专用节点池 / taint 隔离。
- 贡献代码时请**不要为了省事扩大权限**。新增一个 `privileged: true`、
  `hostPID: true`、`hostPath` 挂载或通配 RBAC 规则的 PR，需要额外说明理由，
  并会被严格审查。
- 请不要把「进入宿主机执行命令」这类能力扩散到控制台、网关等本不需要它的组件上。

### 凭据管理

**绝对不要提交 kubeconfig、token、私钥或任何凭据。**

- `.gitignore` 已排除 `kubeconfig*.yaml`（保留 `deploy/**/kubeconfig*.example.yaml`）、
  `.kubeconfig`、`*.pem`、`*.key`、`*.p12`、`*.pfx`、`id_rsa`、`id_ed25519`、
  `.env`、`secrets.yaml`、`*-secret.yaml` 等模式。
- 但 `.gitignore` 只是最后一道防线，**不是许可**。提交前请自行检查
  `git diff --cached`，确认没有夹带凭据、内网地址或真实集群名。
- 示例与测试请使用占位符（`<NODE_IP>`、`<NAMESPACE>`、`example.invalid`）。
- 生产部署请通过 Kubernetes Secret / 外部密钥管理注入，不要写进 chart 的
  `values.yaml` 默认值。
- 如果你**不小心提交了凭据**：先立即吊销该凭据，再联系维护者。仅靠
  `git revert` 不足以消除风险——凭据已经进入 git 历史。

### 其他

- 平台会接收外部请求与用户提交的清单（控制台、推理网关、作业规格）。
  请对所有外部输入做校验，不要把用户输入直接拼进 shell 命令或 YAML 渲染。
- 依赖升级请走 Dependabot / 手工 PR 流程，注意 `k8s.io/*` 的 minor 版本跳跃
  可能带来行为变化（见 `.github/dependabot.yml` 中的分组与忽略规则）。