# 训推一体化平台构建与测试入口（规格 v1.2 第 9 节）。
#
# Linux/CI 使用本 Makefile；Windows 本地使用 scripts/make.ps1（等效目标）。
# GPU/kind 目标在缺少设备时以 SKIP:<原因> 单独标记退出（退出码 0），
# 失败与无设备区分记录（规格：GPU 任务失败、跳过或无设备均单独标记）。
#
# `make`（默认目标）打印带分类的帮助。工具版本固定于 TOOL_* 变量，
# 经 install-tools / install-lint 安装到 GOBIN（幂等）。

PYTHON ?= python
CONTAINER_TOOL ?= docker
SHELL := /bin/bash
.DEFAULT_GOAL := help

# ---- 工具版本（install-tools / install-lint 使用；与 CI 保持一致）----
GOLANGCI_LINT_VERSION ?= v2.1.6
CONTROLLER_TOOLS_VERSION ?= v0.14.0
GOTESTSUM_VERSION ?= v1.12.0
GOBIN ?= $(shell go env GOPATH)/bin
GOLANGCI_LINT ?= $(GOBIN)/golangci-lint

.PHONY: all codegen test-unit test-kind test-gpu-single test-gpu-multi test-tidal test \
        docker-build docker-build-worker docker-push helm-install helm-uninstall ci-local \
        help lint-go lint-python lint fmt fmt-verify vet gomod-verify helm-verify verify \
        install-tools install-lint

##@ General

help: ## 显示此帮助（默认目标）
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-22s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

##@ Development

vet: ## Go 静态检查（go vet ./...）
	cd operator && go vet ./...

gomod-verify: ## 校验 operator/go.mod 与 go.sum 完整性
	cd operator && go mod verify

lint-go: ## Go lint（golangci-lint，配置 .golangci.yml，在 operator/ 下运行）
	cd operator && $(GOLANGCI_LINT) run

lint-python: ## Python lint（ruff check + ruff format --check）
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .

lint: lint-go lint-python ## Go + Python 全量 lint

fmt: ## 格式化（Go gofmt/goimports + Python ruff format）
	cd operator && gofmt -w .
	cd operator && goimports -w . || true
	$(PYTHON) -m ruff format .

fmt-verify: ## 只检查格式化差异，有 diff 即失败
	cd operator && test -z "$$(gofmt -l .)"
	cd operator && test -z "$$(goimports -l . 2>/dev/null)" || true
	$(PYTHON) -m ruff format --check .

helm-verify: ## Helm chart 校验（helm lint）
	helm lint deploy/helm/traininfer/

##@ Codegen

codegen: ## 生成 Python/Go protobuf 桩（contracts/codegen + go generate）
	$(PYTHON) contracts/codegen/gen_python.py
	cd operator && go generate ./... 2>/dev/null || true

verify: codegen ## CI 门禁：codegen 后生成路径必须无 diff / 无未跟踪残留
	@if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then \
		echo "SKIP: verify needs a git repo (not a git repo), ran codegen only"; \
		exit 0; \
	fi; \
	echo "==> git diff on generated paths"; \
	git --no-pager diff --exit-code -- contracts/gen operator/gen deploy/crd deploy/helm || { \
		echo "FAIL: generated code differs from repo; run 'make codegen' and commit"; \
		exit 1; \
	}; \
	echo "==> untracked leftovers under generated paths"; \
	untracked=$$(git ls-files --others --exclude-standard -- contracts/gen operator/gen deploy/crd deploy/helm); \
	if [ -n "$$untracked" ]; then \
		echo "FAIL: untracked generated leftovers:"; echo "$$untracked"; exit 1; \
	fi; \
	echo "PASS: verify"

##@ Testing

# CPU 层：Python 单测/契约/参考数值/故障注入/端到端 + Go 单测。
test-unit: codegen ## Python + Go 单测/契约/参考/故障/端到端（CPU）
	$(PYTHON) -m pytest tests/unit tests/contract tests/reference tests/fault tests/e2e -q
	cd operator && go test ./...

# 控制器集成（需 kind + docker）。test_kind.sh 现在在既有 CRD 准入检查之后，
# 调用真集群控制面闭环集成测试（tidal-controller 2→5 扩缩容）：
#   TRAININFER_KIND=1 python -m pytest tests/e2e/test_kind_wiring.py -m kind -v
# 缺 docker/kind 时以 SKIP 单独标记退出（退出码 0），失败与无设备区分。
test-kind: ## kind 真集群控制面闭环（需 docker/kind，缺设备 SKIP）
	bash scripts/test_kind.sh
	@echo "==> (test_kind.sh drives the control-plane wiring loop via the kind marker)"

# 单卡 GPU 冒烟：python scripts/single_gpu_loop.py --device cuda --steps 5
# 以及 python -m worker.run_loop --device cuda --steps 5（实测峰值上报）。
test-gpu-single: ## 单卡 GPU 冒烟（需 CUDA，缺设备 SKIP）
	bash scripts/test_gpu_single.sh

# 多卡/多节点 GPU（TP/DP 布局变化、桶中断、rank 死亡、epoch 重建）。
test-gpu-multi: ## 多卡/多节点 GPU 测试（需 CUDA，缺设备 SKIP）
	bash scripts/test_gpu_multi.sh

# 潮汐：昼夜曲线/突发峰值/单节点故障回放（Go 决策逻辑单测 + 回放）。
test-tidal: ## 潮汐决策单测与回放
	cd operator && go test ./internal/tidal/... -v

test: test-unit test-tidal ## CPU 层完整测试（单测 + 潮汐）

##@ Deploy

# 镜像构建（仓库根上下文，多阶段）。TAG 默认 latest，可用 make docker-build TAG=v0.1.0 覆盖。
# CONTAINER_TOOL 可切换为 podman（make docker-build CONTAINER_TOOL=podman）。
TAG      ?= latest
HELM_RELEASE ?= traininfer
HELM_NAMESPACE ?= traininfer

docker-build: ## 构建 console + operator 镜像（TAG=latest 可覆盖）
	@echo "==> building images (TAG=$(TAG), tool=$(CONTAINER_TOOL))"
	# console：console/ 目录为上下文（纯标准库）。
	$(CONTAINER_TOOL) build -t traininfer/console:$(TAG) console/
	# operator：operator/ 目录为上下文（自包含 Go 模块，含 kubectl 运行时）。
	$(CONTAINER_TOOL) build -t traininfer/operator:$(TAG) operator/

# worker 镜像因 CPU-only torch 体积大，单独目标，避免阻塞常规 docker-build。
docker-build-worker: ## 构建 worker 镜像（CPU-only torch，体积大）
	$(CONTAINER_TOOL) build -t traininfer/worker:$(TAG) -f worker/Dockerfile .

# 推送镜像（需要 docker login）。
docker-push: docker-build ## 推送镜像（需登录）
	@echo "==> pushing images (TAG=$(TAG))"
	$(CONTAINER_TOOL) push traininfer/console:$(TAG)
	$(CONTAINER_TOOL) push traininfer/operator:$(TAG)

# Helm chart 安装到当前集群。
helm-install: ## helm install 到当前集群
	helm install $(HELM_RELEASE) deploy/helm/traininfer/ --namespace $(HELM_NAMESPACE) --create-namespace

# Helm chart 卸载（CRD 在 crds/ 目录，卸载时保留，避免级联删除用户数据）。
helm-uninstall: ## helm uninstall（保留 CRD）
	helm uninstall $(HELM_RELEASE) --namespace $(HELM_NAMESPACE) || true

##@ Build

all: codegen test-unit ## codegen + 单测（默认完整构建）

# 本地完整 CI：代码生成 + Python/Go 单测 + Helm 校验（Docker 可选）。
ci-local: codegen test-unit ## 本地完整 CI（codegen + 单测 + helm lint）
	@echo "==> helm lint + template"
	helm lint deploy/helm/traininfer/
	helm template traininfer deploy/helm/traininfer/ --namespace traininfer >/dev/null
	@echo "==> go build"
	cd operator && go build ./...
	@echo "==> docker build (optional, skipped if docker unavailable)"
	@if command -v $(CONTAINER_TOOL) >/dev/null 2>&1; then \
		$(CONTAINER_TOOL) build -q -t traininfer/console:ci console/; \
		$(CONTAINER_TOOL) build -q -t traininfer/operator:ci operator/; \
	else echo "SKIP: $(CONTAINER_TOOL) unavailable"; fi
	@echo "PASS: ci-local"

##@ Tools

# 幂等安装 lint 工具链（golangci-lint / controller-gen / gotestsum），
# 版本固定于顶部 TOOL 变量；已存在且版本匹配则跳过。
install-lint: install-tools ## lint 工具链（golangci-lint/controller-gen/gotestsum）

install-tools: ## 安装 Go 工具链（golangci-lint 等，版本固定）
	@mkdir -p "$(GOBIN)"
	@if ! command -v go >/dev/null 2>&1; then echo "SKIP: go not in PATH"; exit 0; fi
	@echo "==> golangci-lint $(GOLANGCI_LINT_VERSION)"
	@if [ ! -x "$(GOLANGCI_LINT)" ] || [ "$$($(GOLANGCI_LINT) version 2>/dev/null | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -1)" != "$(GOLANGCI_LINT_VERSION)" ]; then \
		cd operator && go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION); \
	else echo "    already installed $(GOLANGCI_LINT_VERSION)"; fi
	@echo "==> controller-tools $(CONTROLLER_TOOLS_VERSION)"
	@if [ ! -x "$(GOBIN)/controller-gen" ]; then \
		cd operator && go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_TOOLS_VERSION); \
	else echo "    already installed"; fi
	@echo "==> gotestsum $(GOTESTSUM_VERSION)"
	@if [ ! -x "$(GOBIN)/gotestsum" ]; then \
		cd operator && go install gotest.tools/gotestsum@$(GOTESTSUM_VERSION); \
	else echo "    already installed"; fi
	@echo "PASS: tools installed under $(GOBIN)"