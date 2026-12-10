# GRPO 训练镜像（预装依赖，避免每次 pip install）
# 构建：docker build -t traininfer-grpo:latest .
# 推送到节点本地：docker save | ssh docker load（或直接节点上 build）
FROM nvidia/cuda:12.6.0-runtime-ubuntu22.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3.11 python3-pip \
    && rm -rf /var/lib/apt/lists/*

RUN pip3 install --no-cache-dir \
    torch==2.5.1 \
    transformers==4.48.0 \
    trl==0.14.0 \
    peft==0.14.0 \
    datasets==3.2.0 \
    accelerate==1.2.1 \
    bitsandbytes==0.45.0

WORKDIR /workspace
COPY grpo_train.py /workspace/grpo_train.py

CMD ["python3", "/workspace/grpo_train.py"]