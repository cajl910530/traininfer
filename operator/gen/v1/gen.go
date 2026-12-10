// Package v1 存放由 contracts/proto/v1 生成的 Go protobuf 桩代码。
//
// 生成：`cd operator && go generate ./...`（调用 ../gen.sh，
// 需 protoc 与 protoc-gen-go；环境缺失时见 docs/HARDWARE_BLOCKERS.md B4）。
// Python 侧桩由 contracts/codegen/gen_python.py 生成，两侧来自同一契约。
package v1

//go:generate bash ../gen.sh
