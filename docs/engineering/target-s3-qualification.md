# R6：目标 S3、部署故障域与生产验收

状态：**目标环境与数字 SLO 输入未齐，实际 NOT_RUN**。本文件把可以先准备的材料和
必须在明确目标上取得的原始证据分开。它不创建账户、bucket、IAM/KMS 资源，不向现有
业务前缀写数据，不用本地 SeaweedFS 结果替代目标资格。实施基线为 PR #73 的
`4c4b5ce`；最终实际必须绑定整合 R2–R5 后自己的完整候选。

## 1. 先冻结可判定的输入

填写 [target-profile.example.json](../../experiments/target-s3-qualification/target-profile.example.json)，
保留 unknown 为 null；不要把凭据值写入文件。输入检查器只核对形状、关系、固定文件的
SHA 和缺失字段，不读环境中的秘密、不发网络请求，也不输出 AWS/PITR/SLO 的 PASS。
完整输入只得到 `INPUTS_COMPLETE_NOT_RUN`，缺失得到 `INPUTS_INCOMPLETE_NOT_RUN`。

| 输入 | 必须明确的内容 | 缺失后的处理 |
| --- | --- | --- |
| 后端身份 | AWS 账户、区域、general purpose bucket、区域 HTTPS endpoint、bucket policy 和配置原件 | 不选择默认账户、区域或现有 bucket，不运行实际。 |
| 专用命名空间 | 获准的全新 deployment/tenant/database IDs、独立 worker IDs、目录名称；完整精确 key 清单 | 不从 LIST 猜测可删除范围，不以空 bucket 推断所有权。 |
| writer / GC 身份 | 两套短期身份的环境变量名称、角色 ARN、身份和策略原件；GC 与普通 Objects 分离 | 不回退到环境默认凭据、实例 metadata 或 writer 删除权限。 |
| 加密与版本 | SSE-S3 或明确的 KMS key；versioning 当前状态及非当前版本、delete marker、Object Lock 和 lifecycle 原件 | 权威数据不得被生命周期或过期规则提前删除；不可证明的成本单列。 |
| 部署 | 节点/AZ、实际 mountinfo/statfs、overlay 下层、cgroup/tmpfs、故障注入权限与原进程身份 | 文件系统分类单位不等于真实 EFS/NFS 拒绝验收。 |
| 业务与保留 | SQL/参数分布、库大小、活跃/冷热比例、读写混合、保留/trim 政策、持续时间 | 不用临时合成的轻负载代表用户目标。 |
| 数字目标 | offered、original ACK throughput、p99、UNKNOWN 分母、全计算丢失 RTO、已确认事务 RPO、GC backlog 和成本 | 测前固定，不能测后挑选门槛；RPO 的目标是丢失原 ACK 事务数为 0。 |
| 预算 | 最多时长、S3 请求、上下行、增加存储、费用和清理时限 | 超限停止新工作，保留不确定性与原件；不自动扩大额度或重跑业务 SQL。 |
| 连续时间 | 如需 UTC 选择，提供独立 qualified time profile、误差/epoch/闰秒与失效合同 | 默认 None；sequence 能力与 UTC 资格分别报告。 |

当前 service 使用路径式、区域 endpoint，显式 SigV4 凭据且 transport 不自动 retry；
见 [S3 实现](../../crates/scap-object-store/src/lib.rs)与
[配置准备](../../crates/scap-service/src/config.rs)。输入 profile 不是生产配置；
最终生成的 service 配置仍必须经正式 parser 和实际预检。

## 2. 后端合同与权限材料

AWS 官方说明 [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
支持 If-None-Match 和 If-Match，并可能出现 412、409 或并发删除相关的 404。
SCAP 必须保留原错误语义：通用 SDK 文档建议的“读取新 ETag 后 retry”不能用来重新
绑定旧数据库候选或重放 SQL。每次 HEAD body/ETag 必须来自同一次原 exact GET。

生成并核对三种最小角色材料：writer 对分配的 HEAD/永久描述符/不可变对象有 GET 和
受条件约束的 PUT；目录发现只有明确 deployment 内的受限 ListBucket；独立 GC 对
退休 storage object 有 GET/LIST 与原 ETag DELETE。GC 不应删除 HEAD、worker registry、
目录或永久接受证明。首次实验采用显式有限 worker IDs，避免无意共享全 bucket allocator。
角色材料应由最终冻结源码的真实 key 清单生成，不能把任意前缀配置强加给硬编码命名空间。

[条件写 bucket policy](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes-enforce.html)
可以约束 s3:if-match / s3:if-none-match；HEAD 首次创建与后续替换需各自允许的条件，
immutable/永久 key 只允许 create-only。不得只写一条 Allow 就假设其他身份的无条件
写入已被拒绝；实际负控必须确认完整策略叠加后的行为。

[conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html)
只针对当前版本。匹配 ETag 的 DELETE 返回 204、不同 ETag 返回 412，但缺失/并发
变化还需按原后端状态分类。`If-Match:*` 不能代替 GC 的原 exact ETag。
[条件删除策略](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-delete-enforce.html)
和真实拒绝负控必须证明普通身份不能无条件删除。

[Versioning](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html)开启后，
普通 DELETE 可只增加 delete marker，历史版本仍占空间；停止版本控制也不会自动删除
旧版本。SCAP 的 retired-generation payload GC 不等于 bucket 版本清理。首版成本报告
必须同时记录当前对象、非当前版本、delete marker、永久身份、orphan 和过期索引版本，
不能把不可见对象算作零。版本保留/清理需独立明确政策，不得用 age TTL 删除当前权威闭包。

[SSE-KMS](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingKMSEncryption.html)要求
同区域 key，以及 PUT 的 GenerateDataKey 和 GET 的 Decrypt 资格。当前实现依赖 bucket
默认加密，不假装已发送未实现的每请求 KMS 选择头。应保存实际 key/policy、原返回的
加密信息，并分别验证撤权或 KMS 不可用时失败关闭；费用包含 KMS 请求。

## 3. 固定实际检查顺序

每组先冻结完整源码、工具链、正式 release 二进制、原配置、输入 ledger 和预算。任何
实际数据都使用获准的独立命名空间；同一候选失败留下原件，后续修复另起全新 run。

| 阶段 | 真实动作 | 必须保留的判据 |
| --- | --- | --- |
| Q0 来源与身份 | 目标账户/region、有效角色、bucket/KMS/version配置、源码与原binary比对 | 输入、权限和对象路径必须属于同一获准目标；不是本地配置推断。 |
| Q1 条件创建 | 两个原调用竞争同一 immutable key，并试验不同内容、丢响应、readback错误 | 条件、完整 bytes/hash、原响应与不确定性；不得转无条件PUT。 |
| Q2 HEAD 竞争 | 两个不同候选只用同一个原 body/ETag；测试迟到旧writer和网络分割恢复 | 最多一个原条件成功；loser无新ETag、无SQL replay，原结果原子归属。 |
| Q3 durable ACK | 原对象PUT/readback与HEAD前后切断连接、杀进程，全部本地缓存丢失 | 原ACK不丢；UNKNOWN仍按原身份查证，迟到观察不计原ACK。 |
| Q4 权限失效 | 原 IAM/KMS/revoke/过期身份/服务ACL故障，恢复凭据后新调用 | 无本地写回退、无权限缓存授权；变更精确限定本次身份。 |
| Q5 GC 与迟到请求 | 原退休证明、stale ETag DELETE、缺失对象、迟到 PUT、二次扫 | 原保护闭包完整；仅准确退休对象，条件失败不盲删，全部成本入账。 |
| Q6 本地介质 | 正式启动在真实 NFS/EFS/不明 overlay 下层拒绝；本地合格卷的ENOSPC/OOM | 原daemon、mount namespace、PID/start time、syscall、cgroup和退出均绑定。 |
| Q7 故障域 | 失去全部计算/缓存、单节点/AZ故障，明确不同新worker接续 | RTO按首次丢失到首个已验证业务成功，区分检测、下载、native与排队。 |
| Q8 容量与持续负载 | 冻结库规模、冷热混合、热点、唤醒风暴、保留/GC循环 | offered/ACK/拒绝/UNKNOWN、原p99与settlement、FD/tasks/RSS/cgroup和backlog。 |
| Q9 历史恢复 | R5 完整候选的trim、原点固定、S2、源清除与目标冷启；UTC另验资格 | 已保留连续区间和原完整publication；缺链/过期/时间歧义不能舍入。 |
| Q10 成本/试运行 | 按固定持续时间核对对象/版本/请求/传输/KMS账本及预算 | 月费只由明示价格/用量假设估算；试运行与发行仍需独立批准。 |

Q6 对 NFS 风险的答案是拒绝共享 SQLite 执行目录并验证私有目录的实际介质；跨机器
排序依靠 S3 协议。SQLite 官方的[网络文件说明](https://sqlite.org/useovernet.html)
指出文件锁与同步可靠性取决于网络实现；[WAL 说明](https://sqlite.org/wal.html)要求
共享同一数据库 WAL 的进程在同一主机。这不等于任意本地 SQLite 引擎都没有缺陷。
冻结的 libSQL/SQLite 版本、补丁与连接/检查点用法应另做适用性核对；正式 SCAP 每个
私有 image 的执行和 checkpoint 串行，reader pool 使用独立 image，不能改成多个
writer 或外部进程同时打开同一 WAL 来增加吞吐。

## 4. 输出、停止与清理

原请求/响应、ETag、body hash、逐事务原结果与相同身份 observation 都保留。公开原件
不得含 Authorization、session token 或秘密配置；凭据载体与实验输入分开。所有
报告必须同时绑定源码与二进制；模型、单位、loopback、本地兼容端点和目标 AWS
分别列结果。失败的目标环境测试不能被新的本地 PASS 覆盖。

停止发送新业务不代表在途 UNKNOWN 已取消。仍可在冻结预算内观察/取消原身份；不得
换ID重发SQL。清理只通过已验证退休协议处理本次已分配 namespace；若权限撤回或服务
失败无法完成，输出准确残留 key/版本/费用与待处理原因，不执行宽前缀递归删除。

进入非关键业务试运行前，R1–R5 所有受影响门禁、Q0–Q10目标实际、观测/报警、升级时
未知格式拒绝、回滚与运维责任均需有可审查结果。填完profile、准备权限材料或建立
CI任务本身，不表示本项或整个产品完成。
