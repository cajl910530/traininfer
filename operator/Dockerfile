# 训推一体化算子镜像（规格 v1.2：潮汐决策 + 推理网关 + 控制面组件）。
#
# 构建（以 operator/ 为上下文，多阶段；与既有 Dockerfile.inference-gateway 约定一致）：
#   docker build -t traininfer/operator:latest operator/
# 等价（仓库根目录，显式上下文）：
#   docker build -t traininfer/operator:latest -f operator/Dockerfile operator/
#
# 本镜像编译全部 5 个 cmd 二进制到 /bin/：tidal-decision（默认入口）、
# inference-gateway、kube-api-server、load-signal-writer、tidal-controller。
# Helm 中 operator/kube-api-server/tidal-controller/load-signal-writer 均以
# `command: ["/bin/<name>"]` 选择各自二进制（镜像复用同一 Dockerfile、不同 tag）。
#   docker build -t traininfer/kube-api-server:ci \
#                -t traininfer/tidal-controller:ci \
#                -t traininfer/load-signal-writer:ci \
#                -t traininfer/operator:ci operator/
FROM golang:1.25 AS build

WORKDIR /src

# 先拷依赖声明以利用层缓存，再拷源码。
# kube-api-server / tidal-controller / load-signal-writer 依赖 client-go（外部依赖），
# 必须拷贝 go.sum 才能 `go build` 时拉取并校验依赖。
COPY go.mod ./
COPY go.sum ./
COPY internal/ ./internal/
COPY api/ ./api/
# pkg/ 必须拷贝：kube-api-server 等依赖 traininfer.io/operator/pkg/kubeapi，
# 缺失时 `go build` 报 "no required module provides package .../pkg/kubeapi"。
COPY pkg/ ./pkg/
COPY gen/ ./gen/
COPY cmd/ ./cmd/

# 五个二进制：潮汐决策器（默认入口）+ 推理网关 + 控制面（kube-api-server /
# load-signal-writer / tidal-controller，经 client-go 直连集群）。
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/tidal-decision ./cmd/tidal-decision/ \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/inference-gateway ./cmd/inference-gateway/ \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kube-api-server ./cmd/kube-api-server/ \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/load-signal-writer ./cmd/load-signal-writer/ \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/tidal-controller ./cmd/tidal-controller/

# alpine + kubectl：tidal-decision 通过 `kubectl` 发布 checkpoint/缩放/恢复指令。
FROM alpine:3.19

ARG KUBECTL_VERSION=v1.29.4
RUN apk add --no-cache ca-certificates \
    && wget -q -O /tmp/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl" \
    && chmod +x /tmp/kubectl && mv /tmp/kubectl /bin/kubectl \
    && kubectl version --client

COPY --from=build /out/ /bin/
USER 65532:65532

ENTRYPOINT ["/bin/tidal-decision"]
