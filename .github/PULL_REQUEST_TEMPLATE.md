<!--
感谢你的贡献！

在提交之前，请确认你已阅读：
  - 贡献指南：CONTRIBUTING.md
  - 行为准则：CODE_OF_CONDUCT.md
  - 上游规格：docs/SPEC-IMPLEMENTATION-v1.2.md 与 docs/DESIGN-DETAIL-v1.1.md

提示：本仓库的模板风格参考了 Kubernetes 生态惯例——先说清「为什么」，
再说「做了什么」，最后给出面向用户的 release note。

安全相关的问题请勿通过 PR 公开披露，参见 SECURITY.md。
-->

#### 这个 PR 做了什么 / 为什么

<!--
必填。请说明：
  - 这个 PR 解决了什么问题，或引入了什么能力；
  - 为什么选择这种实现方式（而不是别的）；
  - 如涉及规格变更，请说明与 docs/SPEC-IMPLEMENTATION-v1.2.md /
    docs/DESIGN-DETAIL-v1.1.md 的对应关系。
-->

#### 关联的 Issue

<!--
每个 PR 必须关联至少一个 Issue（除明显的笔误修复外）。
用 Fixes / Closes / Refs 关键字关联，合并时会自动关闭。
示例：Fixes #123
-->

Fixes #

#### 变更类型

<!-- 勾选所有适用项 -->

- [ ] 🐛 Bug fix（不兼容的缺陷修复）
- [ ] ✨ New feature（不兼容的新增功能）
- [ ] 💥 Breaking change（现有功能会被破坏性修改）
- [ ] 📝 Documentation（仅文档变更）
- [ ] 🔧 Refactor（重构，行为不变）
- [ ] ✅ Tests（仅测试变更）
- [ ] 🚀 Performance（性能优化）

#### 检查清单

<!-- 全部勾选后方可请求 review；不适用的项请说明原因 -->

- [ ] 已为新功能/缺陷修复添加或更新测试（`make test-unit` 全绿）
- [ ] 本地 lint 通过：Python `make lint-python`（或 `ruff check .`），
      Go `make lint-go`（或 `golangci-lint run ./...`）
- [ ] `make verify` 干净——生成代码已同步并提交
      （若改动了 `.proto` / CRD 类型 / Helm 模板，必须一并提交
      `contracts/gen/`、`operator/gen/`、`deploy/crd/`、`deploy/helm/` 的产物）
- [ ] 已更新相关文档（`docs/`、`ops/`、README 等）
- [ ] 未提交任何密钥/凭据/kubeconfig（`git diff --cached` 自查）
- [ ] 需要真实集群或 GPU 的测试在无设备环境下优雅 SKIP，而非 FAIL
- [ ] 提交信息遵循 Conventional Commits（`feat:` / `fix:` / `docs:` …）
- [ ] CI 全绿

#### AI 辅助声明

<!--
vllm / volcano 等项目已采用此惯例：如果本 PR 使用了 AI 编码助手
（Copilot、Claude、Cursor、Codex、ZCode 等）辅助生成或修改代码，请勾选。
我们鼓励使用，但要求你已理解并自行验证了产出的代码。
-->

- [ ] 本 PR 使用了 AI 编码助手辅助（我已审阅并验证其产出）

#### Release Note

<!--
面向用户的变更说明。会进入 CHANGELOG。
如无用户可见变更可留空（内部重构、CI 调整、测试补充等）。
格式：一句话说明「用户能感知到什么变化」，不要写实现细节。
示例：
  潮汐控制器现在支持按负载曲线预测提前扩容，减少峰值前的扩容延迟。
-->

```release-note

```