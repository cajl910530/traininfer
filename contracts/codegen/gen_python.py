"""从 contracts/proto 生成 Python protobuf 桩代码到 contracts/gen/py。

用法：python contracts/codegen/gen_python.py
"""

from __future__ import annotations

import pathlib
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
PROTO_DIR = ROOT / "contracts" / "proto"
OUT_DIR = ROOT / "contracts" / "gen" / "py"


def main() -> int:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    protos = sorted(
        p.relative_to(PROTO_DIR).as_posix() for p in (PROTO_DIR / "v1").glob("*.proto")
    )
    if not protos:
        print("no proto files found", file=sys.stderr)
        return 1
    cmd = [
        sys.executable,
        "-m",
        "grpc_tools.protoc",
        f"-I{PROTO_DIR}",
        f"--python_out={OUT_DIR}",
        f"--grpc_python_out={OUT_DIR}",
    ] + protos
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    sys.stdout.write(result.stdout)
    sys.stderr.write(result.stderr)
    if result.returncode != 0:
        return result.returncode
    # protoc 不生成包标记；补充 __init__.py 使 v1 成为可导入包。
    for init in (OUT_DIR / "v1" / "__init__.py",):
        if not init.exists():
            init.write_text("# generated package marker\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
