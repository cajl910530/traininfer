# 训推一体化作业协调器镜像（规格 v1.2 第 2 节：控制指令经 gRPC 投递给 Python 协调器）。
#
# 构建（仓库根目录，多阶段；torch 使用 CPU-only 版本以减小体积）：
#   docker build -t traininfer/worker:latest -f worker/Dockerfile .
# 或在 worker/ 目录内（等价，COPY 的相对路径与构建上下文一致）：
#   docker build -t traininfer/worker:latest worker/
FROM python:3.11-slim AS deps

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# CPU-only torch（避免拉取数 GB 的 CUDA 变体）。--mount=type=cache 在 buildx 下加速。
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --no-cache-dir \
        torch==2.2.0 --index-url https://download.pytorch.org/whl/cpu \
    && pip install --no-cache-dir grpcio protobuf

FROM python:3.11-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    # worker 包与生成代码同处 /app：/app 提供 `worker.*`，/app/contracts/gen/py 提供 `v1.*`。
    PYTHONPATH=/app:/app/contracts/gen/py

WORKDIR /app
COPY --from=deps /usr/local/lib/python3.11/site-packages/ /usr/local/lib/python3.11/site-packages/
COPY worker/ ./worker/
COPY contracts/gen/py/ ./contracts/gen/py/

ENTRYPOINT ["python", "-m", "worker.run_loop"]
CMD ["--device", "cpu", "--steps", "5"]
