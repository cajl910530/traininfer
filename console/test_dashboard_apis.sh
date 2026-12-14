#!/bin/bash

echo "=== 测试首页 Dashboard APIs ==="
echo ""

echo "1. 测试集群状态 API..."
curl -s http://127.0.0.1:8765/api/v2/cluster/status | python -m json.tool | head -10
echo ""

echo "2. 测试 GPU 使用率 API..."
curl -s http://127.0.0.1:8765/api/v2/devices/gpu-usage | python -m json.tool
echo ""

echo "3. 测试训练状态 API..."
curl -s http://127.0.0.1:8765/api/v2/training/active | python -m json.tool
echo ""

echo "4. 测试收益数据 API..."
curl -s http://127.0.0.1:8765/api/v2/revenue/today | python -m json.tool
echo ""

echo "=== 测试完成 ==="
