# 训推一体化控制台镜像（规格 v1.2 第 9 节 / 部署）。
# 纯标准库服务，无第三方 pip 依赖。
#
# 构建（以 console/ 为上下文，多阶段）：
#   docker build -t traininfer/console:latest console/
# 等价（仓库根目录，显式上下文）：
#   docker build -t traininfer/console:latest -f console/Dockerfile console/
FROM python:3.11-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
# 服务为纯标准库，无需 pip install。
COPY . ./

# 默认数据目录落在镜像内可写卷（server 默认 --data <repo>/tmp/console，
# 容器内以 /app/tmp/console 对应，可被 K8s volume 挂载覆盖）。
RUN mkdir -p /app/tmp/console

EXPOSE 8765

# 健康检查：服务无独立 /healthz 路由，GET / 返回 index.html（200）。
# 服务绑定 127.0.0.1（server.py），容器内健康检查同机回环可达。
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:8765/', timeout=2)" || exit 1

ENTRYPOINT ["python", "server.py"]
CMD ["--port", "8765"]
