#!/bin/bash
# 手动潮汐切换脚本 - 在 K3s 集群故障时使用

KUBECONFIG="E:/trainInfer/kubeconfig-k3s.yaml"
NAMESPACE="gpu-lab"

show_status() {
    echo "=== 当前部署状态 ==="
    kubectl --kubeconfig "$KUBECONFIG" get deployments -n "$NAMESPACE" -l 'app in (sdmai-vllm,sdmai-wan22)' 2>&1
    echo ""
    echo "=== Pod 状态 ==="
    kubectl --kubeconfig "$KUBECONFIG" get pods -n "$NAMESPACE" -l 'app in (sdmai-vllm,sdmai-wan22)' 2>&1
    echo ""
}

# 切换到文本模型
switch_to_text() {
    echo "🔄 切换到文本模型 (sdmai-vllm)..."

    # 停止视频服务
    echo "1. 停止视频服务 (scale to 0)..."
    kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-wan22 -n "$NAMESPACE" --replicas=0 2>&1

    # 等待视频 Pod 终止
    echo "2. 等待视频 Pod 终止..."
    kubectl --kubeconfig "$KUBECONFIG" wait --for=delete pod -l app=sdmai-wan22 -n "$NAMESPACE" --timeout=60s 2>&1 || true

    # 启动文本服务
    echo "3. 启动文本服务 (scale to 1)..."
    kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-vllm -n "$NAMESPACE" --replicas=1 2>&1

    # 等待文本服务就绪
    echo "4. 等待文本服务就绪..."
    kubectl --kubeconfig "$KUBECONFIG" rollout status deployment/sdmai-vllm -n "$NAMESPACE" --timeout=120s 2>&1

    echo "✅ 文本模型切换完成！"
    show_status
}

# 切换到视频模型
switch_to_video() {
    echo "🔄 切换到视频模型 (sdmai-wan22)..."

    # 停止文本服务
    echo "1. 停止文本服务 (scale to 0)..."
    kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-vllm -n "$NAMESPACE" --replicas=0 2>&1

    # 等待文本 Pod 终止
    echo "2. 等待文本 Pod 终止..."
    kubectl --kubeconfig "$KUBECONFIG" wait --for=delete pod -l app=sdmai-vllm -n "$NAMESPACE" --timeout=60s 2>&1 || true

    # 启动视频服务
    echo "3. 启动视频服务 (scale to 1)..."
    kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-wan22 -n "$NAMESPACE" --replicas=1 2>&1

    # 等待视频服务就绪
    echo "4. 等待视频服务就绪..."
    kubectl --kubeconfig "$KUBECONFIG" rollout status deployment/sdmai-wan22 -n "$NAMESPACE" --timeout=180s 2>&1

    echo "✅ 视频模型切换完成！"
    show_status
}

# 暂停 CronJob（防止自动切换干扰）
pause_cronjob() {
    echo "⏸️  暂停 CronJob sdmai-tidal..."
    kubectl --kubeconfig "$KUBECONFIG" patch cronjob sdmai-tidal -n "$NAMESPACE" -p '{"spec":{"suspend":true}}' 2>&1
    echo "✅ CronJob 已暂停（手动模式）"
}

# 恢复 CronJob
resume_cronjob() {
    echo "▶️  恢复 CronJob sdmai-tidal..."
    kubectl --kubeconfig "$KUBECONFIG" patch cronjob sdmai-tidal -n "$NAMESPACE" -p '{"spec":{"suspend":false}}' 2>&1
    echo "✅ CronJob 已恢复（自动模式）"
}

# 主菜单
case "${1:-status}" in
    status)
        show_status
        ;;
    text)
        pause_cronjob
        switch_to_text
        ;;
    video)
        pause_cronjob
        switch_to_video
        ;;
    resume)
        resume_cronjob
        ;;
    *)
        echo "用法: $0 {status|text|video|resume}"
        echo ""
        echo "命令说明:"
        echo "  status  - 查看当前状态"
        echo "  text    - 切换到文本模型（暂停 CronJob）"
        echo "  video   - 切换到视频模型（暂停 CronJob）"
        echo "  resume  - 恢复 CronJob 自动调度"
        exit 1
        ;;
esac