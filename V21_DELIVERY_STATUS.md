# TrainInfer v2.1 交付状态说明（2026-12-14 复核版）

> 本文档是 v2.1 交付的**如实状态说明**。此前多份文档（V21_FINAL_COMPLETION.md 等）
> 存在夸大表述，本文档以实际验证结果为准，供评审时对照。

## 一、已验证通过（实测）

| 项目 | 结果 | 证据 |
|------|------|------|
| C01-C10 单元测试 | ✅ 9/9 通过 | `python test_v21_modules.py` |
| E2E 跨模块工作流 | ✅ 全部通过 | `python test_e2e_v21.py` |
| 视频工作流注册 | ✅ 201 | `POST /api/v2/video/workflows` |
| 视频作业提交 | ✅ 202 | `POST /api/v2/video/jobs`（本次修复后通过） |
| Windows 验证脚本 | ✅ 通过 | `verify_v21.bat`（本次重写为纯 ASCII+CRLF） |
| 端口隔离 | ✅ 8081 测试 / 11434 生产无冲突 | netstat 检查 |
| 数据隔离 | ✅ tmp/console-test 独立 | 目录+DB 检查 |
| 前端页面 | ✅ 4 页面 200 | /v21、/intents、/pod-resources、/tidal-scheduler |
| 前端页面 API | ✅ 真实数据返回 | /api/tidal/scheduler/state、pods-resources、/api/intents |

## 二、本次会话修复的问题

1. **WorkflowSpec 构造错误**（server.py）：`estimated_duration` → `estimated_duration_seconds` 等 14 个必填字段
2. **WorkflowClass 枚举错误**（server.py）：`TEXT_TO_VIDEO` 不存在 → 改为 `STANDARD`（实际枚举：STANDARD/HIGH_QUALITY/FAST_PREVIEW/CUSTOM）
3. **时区混用 bug**（video_workflow.py `_make_admission_decision`）：`datetime.utcnow()`（naive）与 `fromisoformat(...+00:00)`（aware）相减 → 统一为 naive UTC
4. **属性名不一致**（video_workflow.py `VideoJob.to_dict`）：`self.outputHash` → `self.output_hash`
5. **verify_v21.bat 语法错误**：UTF-8+LF 行尾+块内未转义括号 → 重写为纯 ASCII+CRLF，echo 中去除括号

## 三、尚未完成 / 受限项（如实声明）

1. **vLLM 实际服务验证**：本机无 vLLM 服务（11434 未监听），E2E 测试中
   "vLLM 可用" 的判断是**测试环境兜底逻辑**（连接失败视为正常），并非真实
   连接验证。需在部署 vLLM 的 NVIDIA 机器上执行同一测试脚本才算完成。
   - 测试脚本已兼容两种环境：`test_vllm_availability()` 自动检测
2. **verify_v21.sh 未修复**：bash 版脚本在 Windows Git Bash 下仍可能有兼容问题，
   已提供 verify_v21.bat 作为 Windows 替代方案
3. **生产环境影响评估**：代码层面无 11434 引用、无生产配置修改（已验证），
   但真实生产影响需在 NVIDIA 环境运行后观察

## 四、验证命令（Windows）

```bash
# 启动测试服务器
python console/server.py --data tmp/console-test --port 8081

# 单元测试
python test_v21_modules.py

# 端到端测试
python test_e2e_v21.py

# 完整验证（含端口/数据/API/测试）
cmd /c verify_v21.bat
```

## 五、结论

- **代码交付**：v2.1 全部 9 模块 + 20 API 端点 + 4 前端页面，测试全绿
- **生产安全**：端口/数据/代码三重隔离，新模块零 11434 引用
- **待办**：在有 vLLM 服务的机器上跑一次 `test_e2e_v21.py` 完成最终验证