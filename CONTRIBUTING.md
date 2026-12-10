# 贡献指南

感谢你有意为「训推一体化平台」贡献代码。本文说明如何搭建开发环境、本地跑通
最小闭环、遵守代码与提交规范，以及本项目特有的几条硬性规则。

在动手之前，请先读一遍：

- [`docs/SPEC-IMPLEMENTATION-v1.2.md`](docs/SPEC-IMPLEMENTATION-v1.2.md) —— 开发实施规格（权威）
- [`docs/DESIGN-DETAIL-v1.1.md`](docs/DESIGN-DETAIL-v1.1.md) —— 详细设计文档（权威）

这两份文档是本项目的**上游规格**。当代码与文档冲突时，以规格为准；若你认为
规格本身有问题，请先在 Issue 里讨论，再提 PR。

## 环境准备

平台由三部分组成：Go 控制面（`operator/`）、Python 节点运行时（`worker/`）、
本地控制台（`console/`，纯标准库）。大部分工作只需要 Go + Python 即可开展。

### 必装

- **Go 1.21+**。控制面是自包含 Go 模块，位于 `operator/go.mod`，
  模块路径为 `traininfer.io/operator`。

  ```bash
  go version                 # 期望 go1.21 或更高
  cd operator && go build ./... && go test ./...
  ```

- **Python 3.11+**（3.11–3.12 为 CI 验证区间）。

  ```bash
  python --version           # 期望 Python 3.11.x
  python -m pip install --upgrade pip
  python -m pip install pytest grpcio protobuf
  ```

- **CPU 版 PyTorch**。默认闭环在 CPU 上跑通，装 CPU wheel 可避免拉取数 GB 的
  CUDA 变体：

  ```bash
  python -m pip install torch --index-url https://download.pytorch.org/whl/cpu
  ```

### 可选

- **kind + Docker**（控制器集成测试、CRD 准入、潮汐 2→5 扩缩容闭环）。
  缺少时相关测试会 SKIP 而非 FAIL。

  ```bash
  docker --version           # 24+
  kind version               # 若无，参考 https://kind.sigs.k8s.io/docs/user/quick-start/#installation
  ```

- **CUDA GPU**（B1–B7 硬件验收套件）。需要 1 张以上 CUDA 卡、
  驱动 ≥ 525.60.13、CUDA 运行时 12.1+。GPU 环境准备与判读见
  [`docs/GPU-ACCEPTANCE.md`](docs/GPU-ACCEPTANCE.md) 与
  [`docs/HARDWARE_BLOCKERS.md`](docs/HARDWARE_BLOCKERS.md)。

- **Helm 3.15+**（chart 校验与本地安装）：`helm lint deploy/helm/traininfer/`。

- **Windows 本地无 make 时**，用等效入口：`powershell -File scripts/make.ps1 <target>`。

## 快速上手

```bash
git clone https://github.com/cajl910530/traininfer.git
cd traininfer

# 查看所有可用目标
make help

# CPU 冒烟：最小闭环原型（独立可运行）
python scripts/single_gpu_loop.py --device cpu --steps 5

# CPU 冒烟：完整契约栈闭环（PhaseCommand/PhaseAck、阶段门禁、
# 版本门禁、同步计划、检查点）
python -m worker.run_loop --device cpu --steps 5

# Python 五类测试 + Go 全部单测
make test-unit
```

`make test-unit` 会先跑 `codegen`（重新生成 `contracts/gen/` 与
`operator/gen/`），再依次执行 `tests/{unit,contract,reference,fault,e2e}`
与 `cd operator && go test ./...`。全部通过即说明你的环境可以正常工作。

常用目标一览（详见根目录 `Makefile`）：

| 目标 | 作用 |
|---|---|
| `make codegen` | 重新生成跨语言桩代码 |
| `make test-unit` | CPU 层全部单测/契约/参考数值/故障注入/端到端 + Go 单测 |
| `make test-kind` | 控制器集成（缺 kind/docker 时 SKIP） |
| `make test-gpu-single` / `make test-gpu-multi` | GPU 冒烟（缺设备时 SKIP） |
| `make test-tidal` | 潮汐决策回放（昼夜/突发/单节点故障） |
| `make ci-local` | 本地完整 CI：codegen + 单测 + Helm 校验 + go build |

## 代码规范

### Python

格式与静态检查统一用 **ruff**，配置在仓库根 [`pyproject.toml`](pyproject.toml)
的 `[tool.ruff]` 段。

```bash
ruff check .      # 静态检查
ruff format .     # 格式化
# 或直接
make lint-python
```

提交前请确保 `ruff check .` 无告警。

### Go

静态检查用 **golangci-lint**，配置在仓库根 [`.golangci.yml`](.golangci.yml)，
作用域限定在 `operator/`。

```bash
make lint-go
# 或
cd operator && golangci-lint run ./...
```

Go 代码统一用 `goimports` 格式化，**本地包前缀为 `traininfer.io/`**，
即导入顺序为：标准库 → 第三方 → `traininfer.io/...`，三段之间空一行。
`golangci-lint` 会检查这一项，不要手工打乱 import 分组。

## 提交规范

提交信息遵循 **Conventional Commits**。类型前缀：

| 前缀 | 用途 | 示例 |
|---|---|---|
| `feat:` | 新功能 | `feat(tidal): 支持按负载曲线预测的提前扩容` |
| `fix:` | 缺陷修复 | `fix(worker): 修正 SIGTERM 宽限期内退出码为 143` |
| `refactor:` | 重构（行为不变） | `refactor(operator): 抽取租约回收为独立包` |
| `docs:` | 仅文档 | `docs: 补充 GPU 验收 B6 的判读标准` |
| `test:` | 仅测试 | `test(contract): 增加 checkpoint 摘要不匹配的负例` |
| `chore:` | 构建/工具/依赖 | `chore(deps): 升级 k8s.io/api 至 v0.29.x` |
| `perf:` | 性能优化 | `perf(sync): 分片传输改为流水线` |

约定：

- 主题行使用**祈使句、现在时**（"add"，而非 "added"/"adds"）。
- 主题行建议**不超过 72 个字符**，中文可按此折算。
- 作用域（括号部分）可选，但建议给出：`tidal` / `worker` / `operator` /
  `console` / `crd` / `helm` / `docs` / `tests`。
- 复杂变更在正文里说明**为什么**这样改，而不仅是改了什么；
  破坏性变更在正文用 `BREAKING CHANGE:` 开头单独说明。

### 签署你的工作（DCO，推荐）

Kubernetes 生态的惯例是在每次提交追加一行 `Signed-off-by`，表示你确认
该变更符合 [DCO 1.1](https://developercertificate.org/)。本项目**推荐但不强制**：

```bash
git commit -s -m "feat(tidal): 支持按负载曲线预测的提前扩容"
```

这会生成：

```
Signed-off-by: 你的姓名 <你的邮箱>
```

若你在企业环境下贡献，请确认雇主政策允许后再签署。

## 生成代码必须提交

这是本项目一条**容易踩坑的硬性规则**。

以下目录中的内容是**生成产物，但必须提交进仓库**：

| 目录 | 生成来源 |
|---|---|
| `contracts/gen/py/` | `contracts/proto/v1/*.proto`（由 `contracts/codegen/gen_python.py` 生成） |
| `operator/gen/` | 同上（Go protobuf 桩，由 `operator/gen/gen.sh` 生成） |
| `deploy/crd/` | CRD 类型定义（`operator/api/v1/`） |
| `deploy/helm/` | Helm chart 模板与 `crds/` 清单 |

原因：消费方（本地开发机、CI、离线环境）需要能在**没有 protoc、没有
controller-gen** 的情况下直接 checkout 并构建。因此生成产物是仓库的一等
公民，不是临时文件。

所以，当你修改了：

- 一个 `.proto` 文件，或
- 一个 CRD 类型（`operator/api/v1/` 下的 Go struct / JSON tag），或
- 一个 Helm 模板 / `values.yaml`

之后，你**必须运行代码生成并把重新生成的输出一起提交**，不能只提交源变更：

```bash
make codegen      # 重新生成 contracts/gen/py 与 operator/gen
git status        # 确认生成产物已一并暂存
git add contracts/gen/ operator/gen/ deploy/crd/ deploy/helm/
```

如果 Go protobuf 桩需要更新而本机缺少 `protoc` / `protoc-gen-go`，
参见 `docs/HARDWARE_BLOCKERS.md` 中的对应阻塞项，并在 PR 描述里注明。

### 验证

提交前用 `make verify` 确认生成产物与源保持一致（工作区应为干净状态，
即「重新生成后没有 diff」）：

```bash
make verify
```

`make verify` 会在 CI 中作为独立步骤运行；本地跑一遍可以避免 PR 上出现
「生成代码未同步」的红叉。注意 `contracts/gen/py/v1/*.py` 顶部带有
`DO NOT EDIT!` 标记——不要手工编辑生成文件，一切修改都回到源头。

## 测试要求

测试分为五类，全部位于 `tests/` 下，与 Go 侧的 `operator/**/*_test.go` 并列：

| 目录 | 覆盖内容 |
|---|---|
| `tests/unit/` | 单元逻辑：阶段门禁、同步计划、检查点、预算、奖励、信号处理、版本门禁等 |
| `tests/contract/` | 跨语言/跨组件契约：proto 往返、CRD 清单、部署清单、模型服务契约、Go 容量契约 |
| `tests/reference/` | 参考数值：逐张量/逐步数值对齐，防止实现漂移 |
| `tests/fault/` | 故障注入：rank 丢失、OOM、超时、抢占、检查点不完整等错误路径 |
| `tests/e2e/` | 端到端：CPU 闭环、gRPC 闭环、控制台、集群作业、孤儿恢复、kind 控制面闭环 |

规则：

1. **新功能必须带测试。** 只加实现不加测试的 PR 不会被合并。
   缺陷修复必须先有一个能复现缺陷的失败测试。

2. **需要真实集群或 GPU 的测试必须优雅 SKIP，不能 FAIL。**
   无设备的开发机与 CI runner 上，`pytest tests/` 必须全绿（SKIP 计入通过）。

   - **kind 集群**：`tests/e2e/test_kind_wiring.py` 打上 `kind` pytest marker，
     并受 `TRAININFER_KIND` 环境变量门控。默认 `pytest tests/` 会 SKIP；
     只有显式选择时才真正运行：

     ```bash
     python -m pytest tests/e2e/test_kind_wiring.py -m kind -v
     TRAININFER_KIND=1 python -m pytest tests/e2e/test_kind_wiring.py -v
     make test-kind        # 缺 docker/kind 时以 SKIP 退出（退出码 0）
     ```

   - **GPU**：验收套件入口为 `scripts/gpu/run_all.sh`（B1–B7 按序执行，
     结果落 `results/`）。在 CPU 机上，依赖 CUDA/K8s 前置条件的步骤
     必须输出 `SKIP:` 标记并以退出码 0 结束，把「失败」与「无设备」区分开：

     ```bash
     bash scripts/gpu/run_all.sh
     ```

   判读标准与各项前置条件见 [`docs/GPU-ACCEPTANCE.md`](docs/GPU-ACCEPTANCE.md)。

3. **不要为通过测试而放宽断言。** 如果测试变红是因为实现真的错了，
   修实现；如果是因为规格变了，先在 Issue 里对齐规格再改测试。

## PR 流程

1. **Fork** 本仓库到你的账号，clone 到本地。
2. **新建分支**：从 `main` 切出，命名建议 `feat/xxx`、`fix/xxx`、
   `docs/xxx`、`refactor/xxx`。
3. **提交**：遵循上面的提交规范；小步提交，一个提交做一件事。
4. **本地自测**：

   ```bash
   make codegen
   make test-unit
   make lint-python && make lint-go
   make verify          # 生成产物已同步
   ```

5. **推送并开 PR**，按 [`.github/PULL_REQUEST_TEMPLATE.md`](.github/PULL_REQUEST_TEMPLATE.md)
   填写模板，包括：做了什么/为什么、关联 Issue、变更类型、检查清单、
   是否使用了 AI 编码助手、以及面向用户的 `release-note`。

合并前需要满足：

- **CI 必须全绿**（`.github/workflows/ci.yml`：Python 测试、Go 测试、
  Docker 构建、Helm 校验、可选 kind e2e）。SKIP 的步骤不算红。
- 检查清单全部勾选。
- 至少一位维护者 approve。涉及规格、CRD 兼容性、潮汐决策语义的变更，
  维护者会要求先在 Issue 中讨论。

如果变更较大或方向不确定，**先开 Issue 讨论再动手**，避免做无用功。

## 文档

- 设计文档与设计讨论位于 [`docs/`](docs/)。
- 两份**权威上游规格**是 [`docs/SPEC-IMPLEMENTATION-v1.2.md`](docs/SPEC-IMPLEMENTATION-v1.2.md)
  与 [`docs/DESIGN-DETAIL-v1.1.md`](docs/DESIGN-DETAIL-v1.1.md)。
  实现与它们不一致时，以实现服从规格为原则；如需变更规格，请单独提 Issue。
- 运维文档在 [`ops/`](ops/)（runbook、SLO、容量、告警、备份恢复、排障）。
- 里程碑状态与硬件阻塞清单在 [`docs/HARDWARE_BLOCKERS.md`](docs/HARDWARE_BLOCKERS.md)。

写文档时请遵守：

- **使用仓库相对路径**（如 `worker/run_loop.py`、`docs/GPU-ACCEPTANCE.md`），
  不要写你自己机器上的绝对路径。
- **使用占位符表示环境相关值**：节点地址写 `<NODE_IP>`，节点名写 `<NODE_NAME>`，
  命名空间写 `<NAMESPACE>`。不要把具体 IP、主机名、集群名写进文档——
  它们既不可移植，也容易泄露内网信息。
- 命令请给出可复制执行的完整形式，并注明前置条件。

## 行为准则

本项目的贡献行为遵循 [Contributor Covenant 2.1](https://www.contributor-covenant.org/version/2/1/code_of_conduct/)，
全文见 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。

---

再次感谢你的贡献。有任何问题，欢迎开 Issue 讨论。