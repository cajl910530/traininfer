#!/usr/bin/env bash
# 生成 Go protobuf 桩（需 protoc + protoc-gen-go）。
#
# 依赖：protoc-gen-go（go install google.golang.org/protobuf/cmd/protoc-gen-go）
# 与 protoc-gen-go-grpc。当前环境缺失时本脚本失败，
# 见 docs/HARDWARE_BLOCKERS.md 阻塞项 B4。Python 桩不受影响
# （contracts/codegen/gen_python.py 离线生成）。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT/contracts"

OUT="$ROOT/operator/gen"
mkdir -p "$OUT"

protoc \
  --go_out="$OUT" --go_opt=module=traininfer.io/operator/gen \
  -I proto \
  proto/v1/phase.proto proto/v1/shard.proto proto/v1/checkpoint.proto proto/v1/service.proto

if command -v protoc-gen-go-grpc >/dev/null 2>&1; then
  protoc \
    --go-grpc_out="$OUT" --go-grpc_opt=module=traininfer.io/operator/gen \
    -I proto \
    proto/v1/service.proto
fi

echo "generated Go stubs under $OUT/v1"
