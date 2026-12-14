# TrainInfer 独立验收与开发交接

基线为 cb979d3。独立验收由审核方维护，业务代码由开发方修改。开发方直接在仓库根目录执行以下命令。建议使用 pytest 9，Windows 缺少时区数据库时安装 tzdata。

```sh
python acceptance/run.py
```

此命令在临时目录中创建数据库，HTTP 使用内存传输和控制台实际 Handler，手动交接使用记录调用的替身。无需启动服务或提供集群凭证。根目录其他脚本可能使用固定地址，不要在连接生产环境的终端直接对所有脚本执行 pytest。

## 可直接发给开发 AI

> 读取 acceptance/README.md 和 docs/traininfer-v2/SOLUTION.md。先运行 python acceptance/run.py，保留退出码和失败列表。修复下表中的实际业务路径，增加开发方自己的正向和故障测试。不要改 acceptance/、独立 CI 作业、失败断言或使用硬编码应答。若接口重构需要更新测试，由审核方独立处理。不得访问生产集群、替换真实检查点或启停 GPU 工作负载。交付时提供基线、提交、原始测试输出、未覆盖项以及回退条件。功能未实现时明确报告，不能靠总是拒绝请求获得通过。

## 缺陷与判定

|业务约束|代码入口|重新验收所需行为|
|---|---|---|
|升级旧库|console/handoff_executor.py|已有幂等表可迁移，旧记录保留，重复初始化可用。全新建库通过不能代替升级验证。|
|同卡互斥|console/handoff_executor.py|活动操作跨业务日期仍独占物理池。并发请求使用原子竞争，活动位不得先查后无条件插入。|
|幂等与输入边界|console/server.py、console/handoff_executor.py|相同请求重放返回原 ID；同键更改目标返回 409 KEY_REUSED；缺键、非法目标、已过期请求拒绝且不落操作。|
|手动交接|console/tidal_scheduler.py、控制器|控制台只提交意图，不直改副本；状态与持久化一致。开发方另证实受理后确有执行者、安全排空、设备释放及最终外部验证。|
|启动与终态|console/admission_controller.py、console/handoff_executor.py|探针必须明确成功并核对 UID、设备和实际服务。失败、缺失和相互矛盾的证据均不得宣告完成。|
|模型一致性|console/grpo_trajectory.py|用当前真实内容与登记时不可变摘要对照。还需证明未修改版本能通过，分片缺失不能发布。|
|夜验和费用|console/nightly_verification.py|按上海跨夜窗口及操作身份匹配，不能复用一个白天事件；只按本池有效归属计量，缺数据标未知。另测完整成功夜与跨池并存。|
|采样查询|console/server.py、console/device_sampler.py|写入后 GET /api/v2/devices/samples 必须能读取原样本，保留真实零值。设备目录另设查询语义。|
|训练恢复|console/training_checkpoint.py|损坏快照连续 100 次都被拒，原始预期清单保持不变。可用快照需另证实恢复后新增提交。|

## 运行结果和复审规则

首次在基线代码执行时，原 12 例通过 2 例，HTTP 6 例通过 2 例，合计 14 例失败。通过项是明确布尔 False 探针被拒、损坏快照重复校验、同键同请求重放可查询、缺键请求被拒。HTTP 重放通过仅证明受理可追踪。

独立 CI 作业为 Independent acceptance (offline)。运行器检查 pytest 退出码和本次生成的 JUnit 报告，required.txt 列出的用例不得漏收。跳过、预期失败或用布尔返回值冒充断言均不通过。直接执行 python -m pytest tests/ 不包含这个独立目录。代码仓库的分支保护另行配置。

审核时对照基线检查 acceptance/、工作流、pytest 配置和测试替身差异，并独立复跑。18 项通过只是必要条件。需要另外核验开发方两轮回归、集成测试，以及真实执行器正向和失败分支。生产接管还需要同一操作链的去标识化真机证据，包含前后工作负载 UID、GPU 归属、入口排空、成品、外部有效响应时间、恢复或回滚结果。无设备时标记未验证，不得用本套离线结果代替。
