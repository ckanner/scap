# HEAD10 持续维护的验收计划

状态：先行设计。固定模型可以执行；生产实现、实际装配及实际 transcript 均未完成。
规范是[continuous-maintenance.md](../../docs/architecture/continuous-maintenance.md)；
数值草案以 [spec.py](spec.py) 为单一入口，发生变化必须生成新 profile/源码身份。

## 交付顺序

1. 独立成本 oracle 和 metadata status 可以先完成，使用现有正式管理 API 装配有限
   多轮合同。这一阶段不具备完整持久自动维护，报告必须明确。
2. 冻结 HEAD10 schema、原始 identity、guard、slot 上界、phase 与原子 cursor；生产
   constructor、服务与 SDK 同步实现；同一候选逐文件四维 unit-only 精确 100%。
3. owner/maintenance 共池调度和跨进程接续完成后，冻结实际命令、fault、HTTP 和 S3
   事件总分母。模型不是装配实际数据库的替身。
4. 记录候选源码、二进制和工具身份；先运行受影响原合同，再运行本 profile 实际与负控。
   失败原件保留，修复后新冻结。未经额外批准不合并或发布。

## 有限模型的精确分母

九个事件：两条相同 original accept 各自的 fresh dispatch 和 invoked CAS delivery、
一次 policy configure、一次 controller local-state loss、一次 fresh recovery、其
phase CAS delivery、一次明确 cancel。要求 dispatch 先于对应 delivery，crash 先于
recovery 再先于 completion，共 15120 个拓扑交错。

该交错集合只使用一个 intent identity、两个 controller 消息及一次 policy 变更；
额外的确定性场景检查后来第二个 intent、原历史已经不可查时的 past-UNKNOWN，两个
retained roots、三个 storage generations、每页两项、最多 64 个 GC step。
已经发出的服务/网络消息可以晚于 controller 本地状态丢失；不是在模型中让死进程凭空
重新派发本地代码。

十一个独立错误策略必须被具体规则拒绝：只改独立 policy journal、legacy 只检查 R、
先推 cursor 后完成 batch、COPY 漏 retained roots、永远跳过曾空 prefix、用新 inspect
ETag 改写旧 DELETE、复用 intent 身份、删除 active generation、只按 g<A 判断退休，
只按相同 proposal serial 把 first winner 误认为 losing original input，以及 cancel 仅
检查存在 pending 却不匹配完整原输入。resume 与 cancel 都必须核验完整原意图。

## 真正需要新增的故障窗口

| 故障窗口 | 必须保留的原件与结果 |
| --- | --- |
| 首次 accept 已到服务但尚未 admission；policy 已变更 | 旧原 body/expected S/policy；late first dispatch 被 guard 拒绝，无新 effect |
| 原 CAS 已 invoke，之后 policy/cancel 赢得 HEAD | 原 ETag、两个候选、实际条件响应；旧 candidate 不刷新条件 |
| intent CAS 接受、响应丢失、controller 全部本地状态丢失 | 相同 durable input/ref/phase；新进程继续原意图，原 HTTP UNKNOWN 保留 |
| snapshot 或 owner descriptor 存在但首个 capture/claim 未接受 | exact original input；不发布额外技术阶段自行改变 descriptor admission S |
| 全 Missing 页、非空 checkpoint 或 disposition clear 后响应丢失 | 同一原页位置和 batch；cursor/effect 必须同 HEAD 原子推进，不依靠磁盘记录 |
| COPY Seal/Promote/Abort 竞争 | 同一原 plan；完整 current/retained roots；中止 target 永不复用 |
| controller 重启后旧 target PUT/旧 DELETE 迟到 | 实际旧 generation/key/ETag；新公平 sweep 找到 orphan，保护 A/T/live roots |
| 一轮曾空的代后来出现低于旧 frontier 的 key | 新轮从起点访问的原 LIST；不得只扫增大的 generation |
| compaction 完成后 owner activate 竞争于后台 sweep | shared budget 原始 grant/归还；激活有明确调度出口，没有永久 storage 阻塞 |
| pause/cancel/configure 与原 pending 并发 | 无旧 policy 新效果、无隐式 release、无旧身份复用；accepted owner pending 先合法终结 |
| 所有 service/controller cache 丢弃 | 原 current、原结果、两个 retained roots 分别恢复；SQL request 不重放 |

HEAD6/7 原 GC checkpoint、条件删除与 final-A 退休，以及 S1/S2 原独立恢复已经覆盖的
基础场景继续作为回归；新 profile 审核它们与持久调度的交互，不另造同名通过结论。

## 真实多轮工作负载草案

四个 Scope、两个 tenant、两个竞争 controller、至少两个服务进程。每 Scope 六个满窗，
每窗 16 个 original Execute，共 384；每 Scope 的首次事务创建 schema 并写 8 MiB seed。
自动 capture 每窗一次、保留最近两个受管点、每窗 compaction。实际首请求 SQL、每次
UNKNOWN 注入、恢复/目录身份及独立核对 query 在首次实际前逐字冻结。

每个 original execute 只派发一次。原成功结果先核对，再按允许的窗口关闭确认哪些
identity 仍可 lookup、哪些应为 RETIRED。对故障注入的 UNKNOWN 使用原 request 查询
或取消，不能把新执行结果拼接进原账本。自动维护自身的观察不产生业务 ACK。

保存每轮与每次 quiescent 资源边界的全部原 HEAD、完整对象库存与原字节闭包。保留
两个不同快照到至少一次 compaction/旧 A GC 之后，再清空全部本地目录，各自以 S2
新 Scope 恢复。确认 provenance 不成为额外当前保护边、恢复目标不依赖已释放源 payload。

## 完整成本与资源报告

库存至少分 active/target/retained payload、退休 backlog、永久 HEAD/Catalogue/
owner/snapshot/restore 历史与未知 key。transport 计数包括 config GET、LIST、exact
inspect/readback、条件 PUT/DELETE、冲突和未知响应，双向实际 body bytes 都记。

以 original ACK、所有 offered originals、所有 management attempts、每闭窗、每
compaction、每全扫轮、实际 deleted bytes 给分母。永久记录斜率与空旧代 LIST 斜率
单列；不将 live roots 上限或 orphan 清零冒充总 bucket 恒定。

整体草案上限为 1800 秒、100000 S3 requests、8192 management POST、4 GiB evidence、
512 MiB backend、启动至少 8 GiB/运行至少 3 GiB 空闲。具体单故障/退出/审计期限及
账本行/字节界在实际 runner 出现前冻结。没有这些退出界不能称为可运行合同。

原 26 GiB 大矩阵与默认 10 GiB 容量门禁保持不变。当前主机不满足任一完整预检就使用
相应 CI，不能通过缩小已有门槛获得通过。真实 AWS/IAM/KMS、长期目标负载、数字成本
和 SLO 由目标配置的独立合同验证，缺失时保持 NOT_RUN。
