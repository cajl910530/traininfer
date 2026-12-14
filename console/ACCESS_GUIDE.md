# TrainInfer 平台访问指南

## 🚀 快速开始

### 启动服务器
```bash
cd E:\trainInfer\console
python server.py --data data
```

服务器将在 http://127.0.0.1:8765 启动

---

## 📍 完整页面索引

### 🏠 工作台
- **首页**: http://127.0.0.1:8765/
  - 集群资源概览
  - GPU 使用率监控
  - 快速访问入口

---

### 📊 算力总览模块
- **集群资源**: http://127.0.0.1:8765/cluster-resources
- **设备节点**: http://127.0.0.1:8765/devices-nodes

---

### 🔧 异构算力中心模块
- **性能画像库**: http://127.0.0.1:8765/performance-profiles
- **GPU 拓扑**: http://127.0.0.1:8765/gpu-topology
- **设备兼容性**: http://127.0.0.1:8765/device-compatibility
- **集群访问**: http://127.0.0.1:8765/cluster-access

---

### 🤖 模型服务模块
- **模型仓库**: http://127.0.0.1:8765/model-list
  - 查看所有模型
  - 模型版本历史
  - 模型状态管理

- **模型部署**: http://127.0.0.1:8765/model-deploy
  - 创建新的推理服务
  - 配置 GPU 资源
  - 管理服务实例

- **在线推理**: http://127.0.0.1:8765/model-inference
  - 测试模型推理
  - 查看推理结果
  - 性能指标展示

- **模型监控**: http://127.0.0.1:8765/model-monitor
  - 实时性能监控
  - 请求统计分析
  - 延迟和吞吐量图表

- **版本管理**: http://127.0.0.1:8765/model-versions
  - 模型版本对比
  - 版本状态管理
  - 灰度发布支持

---

### 🎓 训练中心模块
- **训练任务**: http://127.0.0.1:8765/training-jobs
  - 查看训练任务列表
  - 任务进度监控
  - 任务状态管理

- **训练监控**: http://127.0.0.1:8765/training-monitor
  - Loss/Reward/Entropy 曲线
  - 学习率变化
  - 实时指标更新

- **训练日志**: http://127.0.0.1:8765/training-log
  - 实时日志显示
  - 日志级别筛选
  - Checkpoint 管理

- **训练模型**: http://127.0.0.1:8765/training-models ⭐ **新功能**
  - 训练模型列表
  - 模型评估对比
  - 一键部署模型

- **模型评估**: http://127.0.0.1:8765/training-evaluation
  - 评估任务管理
  - 评估结果展示
  - 模型质量对比

---

### ⚡ 智能调度中心模块
- **潮汐策略**: http://127.0.0.1:8765/tidal-policies
  - 策略配置管理
  - 时间窗口设置
  - 策略启用/禁用

- **调度时间轴**: http://127.0.0.1:8765/tidal-scheduler
  - 可视化调度计划
  - 实时调度状态
  - 手动调度切换

- **交接记录**: http://127.0.0.1:8765/tidal-handoff
  - 历史交接记录
  - 交接详情查看
  - 交接状态跟踪

- **事件日志**: http://127.0.0.1:8765/tidal-events
  - 系统事件记录
  - 事件筛选查询
  - 事件详情查看

- **潮汐监控**: http://127.0.0.1:8765/tidal-monitoring
- **潮汐回滚**: http://127.0.0.1:8765/tidal-rollback

---

### 🧪 性能实验室模块
- **压测配置**: http://127.0.0.1:8765/benchmark-config
  - 创建压测任务
  - 配置测试参数
  - 选择测试模型

- **压测任务**: http://127.0.0.1:8765/benchmark-jobs
  - 查看压测任务列表
  - 任务状态监控
  - 任务进度跟踪

- **压测结果**: http://127.0.0.1:8765/benchmark-results
  - 测试结果详情
  - 性能指标分析
  - 结果导出

- **跨设备对比**: http://127.0.0.1:8765/benchmark-comparison
  - 多设备性能对比
  - 设备兼容性测试
  - 对比报告生成

- **推理引擎对比**: http://127.0.0.1:8765/benchmark-engine-comparison ⭐ **新功能**
  - 4 种引擎对比（vLLM/TensorRT-LLM/TGI/ONNX）
  - 吞吐量/延迟/内存/性价比
  - 推荐指数评分

- **同卡与分卡对照**: http://127.0.0.1:8765/benchmark-card-comparison ⭐ **新功能**
  - 同卡模式 vs 分卡模式
  - 资源使用对比
  - 成本效益分析
  - 智能推荐配置

- **压测报告**: http://127.0.0.1:8765/benchmark-report ⭐ **新功能**
  - 完整测试报告
  - 详细测试结果
  - 结论与建议
  - 导出功能

---

### 💰 成本与收益模块
- **收益概览**: http://127.0.0.1:8765/revenue-overview
- **成本分析**: http://127.0.0.1:8765/revenue-cost
- **收益趋势**: http://127.0.0.1:8765/revenue-trend
- **收益报告**: http://127.0.0.1:8765/revenue-report

---

### 🔐 运维中心模块
- **全链路监控**: http://127.0.0.1:8765/monitoring
  - CPU/内存/GPU 监控
  - 网络流量监控
  - 系统性能分析

- **告警管理**: http://127.0.0.1:8765/alerts
  - 活跃告警列表
  - 告警处理
  - 告警历史

- **告警规则**: http://127.0.0.1:8765/alert-rules
  - 规则配置
  - 阈值设置
  - 通知配置

- **审计日志**: http://127.0.0.1:8765/audit-log
  - 用户操作记录
  - 系统事件审计
  - 日志查询

- **系统监控**: http://127.0.0.1:8765/system-monitor
- **系统设置**: http://127.0.0.1:8765/system-settings
- **GPU 监控**: http://127.0.0.1:8765/gpu-monitor

---

## 🎯 核心功能演示

### 1. 完整训推闭环

#### 步骤 1: 启动训练任务
```
访问: http://127.0.0.1:8765/training-jobs
操作: 点击"新建训练任务"
配置: 选择基础模型、数据集、训练参数
```

#### 步骤 2: 监控训练过程
```
访问: http://127.0.0.1:8765/training-monitor
查看: Loss/Reward/Entropy 实时曲线
```

#### 步骤 3: 查看训练日志
```
访问: http://127.0.0.1:8765/training-log
查看: 实时日志输出、Checkpoint 状态
```

#### 步骤 4: 评估训练模型
```
访问: http://127.0.0.1:8765/training-models
操作: 选择模型，点击"评估"
查看: 训练前后准确率对比
```

#### 步骤 5: 部署训练后模型
```
访问: http://127.0.0.1:8765/training-models
操作: 选择已评估模型，点击"部署"
配置: 选择 GPU 资源、副本数
```

#### 步骤 6: 测试推理性能
```
访问: http://127.0.0.1:8765/model-inference
操作: 输入测试 prompt，查看推理结果
```

---

### 2. 性能优化流程

#### 步骤 1: 创建压测任务
```
访问: http://127.0.0.1:8765/benchmark-config
配置: 选择模型、并发数、测试时长
```

#### 步骤 2: 对比推理引擎
```
访问: http://127.0.0.1:8765/benchmark-engine-comparison
选择: vLLM vs TensorRT-LLM vs TGI vs ONNX
查看: 吞吐量、延迟、性价比对比
```

#### 步骤 3: 对比部署模式
```
访问: http://127.0.0.1:8765/benchmark-card-comparison
选择: 同卡模式 vs 分卡模式
查看: 资源使用、成本效益分析
```

#### 步骤 4: 生成压测报告
```
访问: http://127.0.0.1:8765/benchmark-report
查看: 完整测试结果和优化建议
操作: 点击"导出报告"
```

---

### 3. 潮汐调度管理

#### 步骤 1: 配置潮汐策略
```
访问: http://127.0.0.1:8765/tidal-policies
操作: 创建新策略
配置: 时间窗口、资源分配规则
```

#### 步骤 2: 查看调度计划
```
访问: http://127.0.0.1:8765/tidal-scheduler
查看: 可视化时间轴、调度状态
```

#### 步骤 3: 监控调度执行
```
访问: http://127.0.0.1:8765/tidal-monitoring
查看: 实时调度状态、资源使用情况
```

#### 步骤 4: 查看交接记录
```
访问: http://127.0.0.1:8765/tidal-handoff
查看: 历史交接详情、状态跟踪
```

---

## 📊 数据源说明

### SQLite 数据库
```
data/
├── models.db          # 模型仓库数据
├── model_services.db  # 模型服务数据
├── profiling.db       # 性能画像数据
└── decisions.json     # 潮汐决策记录
```

### 初始化测试数据
```bash
cd E:\trainInfer\console
python seed_model_data.py
```

这将创建：
- 3 个测试模型（qwen3-35b, llama-3-8b, chatglm-6b）
- 3 个测试服务（text-inference, chat, embedding）

---

## 🔧 API 端点

### 模型相关
- `GET /api/models` - 获取模型列表
- `GET /api/models/<name>` - 获取模型详情
- `POST /api/models/<name>/register` - 注册新版本

### 服务相关
- `GET /api/model-services` - 获取服务列表
- `POST /api/model-services` - 创建服务
- `DELETE /api/model-services/<name>` - 删除服务

### 训练相关
- `GET /api/training/status` - 获取训练状态
- `POST /api/training/start` - 启动训练
- `GET /api/training/metrics` - 获取训练指标

### 潮汐相关
- `GET /api/tidal/status` - 获取潮汐状态
- `POST /api/tidal/switch` - 手动切换
- `GET /api/tidal/history` - 获取历史记录

---

## 🎨 界面特色

### 暗色主题
- 专业深色 UI 设计
- 减少眼睛疲劳
- 适合长时间使用

### 响应式布局
- 适配不同屏幕尺寸
- 移动端友好
- 自动调整布局

### 实时数据可视化
- Chart.js 图表库
- 动态更新
- 交互式图表

### 智能筛选
- 多维度筛选
- 快速搜索
- 状态过滤

---

## 🚨 常见问题

### Q: 服务器启动失败？
A: 检查端口 8765 是否被占用，或使用其他端口：
```bash
python server.py --data data --port 8080
```

### Q: 页面显示空白？
A: 检查浏览器控制台是否有 JavaScript 错误，确保 Chart.js CDN 可访问。

### Q: API 返回空数据？
A: 运行数据初始化脚本：
```bash
python seed_model_data.py
```

### Q: 图表不显示？
A: 确保网络连接正常，Chart.js 从 CDN 加载。

---

## 📝 开发信息

### 技术栈
- **前端**: HTML5 + CSS3 + JavaScript + Chart.js
- **后端**: Python 3.x + HTTP Server
- **数据库**: SQLite
- **API**: RESTful

### 项目结构
```
E:\trainInfer\console\
├── server.py              # 主服务器
├── *.html                 # 页面文件（40+）
├── data/                  # 数据目录
│   ├── models.db
│   ├── model_services.db
│   └── profiling.db
├── seed_model_data.py     # 数据初始化脚本
└── *.md                   # 文档文件
```

### 启动命令
```bash
# 标准启动
python server.py --data data

# 指定端口
python server.py --data data --port 8080

# 开发模式（带调试）
python server.py --data data --debug
```

---

## 🎉 开始使用

1. **启动服务器**
   ```bash
   cd E:\trainInfer\console
   python server.py --data data
   ```

2. **打开浏览器**
   访问 http://127.0.0.1:8765/

3. **探索功能**
   - 从工作台开始
   - 尝试训练中心
   - 测试性能实验室
   - 查看运维中心

4. **查看文档**
   - `FINAL_COMPLETION_REPORT.md` - 完整功能报告
   - `ACCESS_GUIDE.md` - 本访问指南
   - `USER_GUIDE.md` - 用户使用手册

---

**祝您使用愉快！** 🚀

如有问题，请查看文档或联系技术支持。

*TrainInfer v2.1 - 训推一体化平台*  
*最后更新: 2026-12-14*