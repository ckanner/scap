# R2：单次 Execute 内的不可变对象读取复用

状态：**设计已审；候选默认关闭；生产实现尚未验收，候选实际实验 NOT_RUN**。

基线为 `4c4b5ce726038da62d073cb70879e11c312cf6d9`，继承已经验收的
[R1 调用阶段观测](invocation-stage-observation.md) 与原始负载、故障、资源门槛。
本文只提出一个候选：在同一次同步 Execute 尝试的原 authority snapshot 下，
复用已经成功 GET、校验且消费过的 immutable object 原始字节。
它不改变对象存储的 authority、SQL 事务边界、HEAD 格式或 SDK 重试协议。

## 1. 当前证据能说明什么

原始探索资料为本轮证据目录
`evidence/r2-original-io-analysis/source-receipt.json`、
`exploratory-duplicate-reads.json` 与四个 `rate-*/s3.jsonl`；这些是外部验收原件，
不随仓库提交。探索按每个 HEAD PUT 切段，并允许先前 PUT 的精确 readback
填入模拟缓存，并采用 32 项 / 256 KiB 的 LRU 淘汰；模拟结果如下。

| 固定到达率 | 原 load GET | 模拟可复用 GET |
| --- | ---: | ---: |
| 12/s，两次 on 原件 | 每次 2,703 | 每次 739 |
| 32/s，第一次 on 原件 | 4,433 | 3,691 |
| 32/s，第二次 on 原件 | 4,433 | 3,710 |

这些数字是探索性候选上界，不是真实 ObjectContext 命中率，也不是已经测得的性能收益。
本候选进一步限制 scope，**不从 PUT readback 填充**，采用填满旁路而非 LRU，
并把固定元数据算进 256 KiB。
因此不得把上表当作实现后的预期命中数、减少量或验收下限。

## 2. 沿真实生命周期选择边界

[ObjectContext](../../crates/scap-object/src/object_context.rs) 既用于普通 Execute，
也用于 session 初始化、恢复、lookup、管理、COPY、GC 等操作；仅凭它的名称或
注释，无法证明它就是一次 invocation。
[Session](../../crates/scap-object/src/lib.rs) 还会把 `AttemptContext` 暂存到长期
`Publication.context` 中。若执行展开异常而未运行正常返回清理，context 可以比
本次 API 调用活得更久。长期 context 本身不能持有可继续使用的缓存能力。

候选增加私有 `ReuseScope`，且仅在以下三个同步公开入口创建。

| 入口 | scope 终点 | 可绑定的 context |
| --- | --- | --- |
| `Database::execute` | 本次返回、Err 或 unwind | 本次 fresh HEAD 派生的唯一 AttemptContext |
| `Session::execute` | 本次返回、Err 或 unwind | 本次 fresh HEAD 派生的唯一 AttemptContext |
| `Session::execute_group` | 本次 group 返回、Declined、Err 或 unwind | 本次唯一 GroupContext，涵盖所有实际尝试成员 |

一个 scope 只允许绑定一个 context；绑定是一次性的私有能力。context 保存 Weak，
guard 保存唯一长期 Arc 强引用。内部使用 Arc/Mutex/atomic，保留 ObjectContext
既有的 Send/Sync；记录创建线程，其他线程使用该能力时立即永久旁路。生产工作仍在
原调用线程同步完成，新增机制不 spawn、不把 R1 stage 搬到其他线程。
关闭先设置 atomic false。关闭或 guard 析构后，长寿命 Session 中残留的 context
不能重新获得能力；正常返回、Err 或 unwind 时 arena 释放，不等待 Session、Engine
或 actor 被淘汰。Weak 可能暂时保留固定控制块，不能保留 arena。
group Declined 后普通单条 fallback 必须创建全新 scope。

一次访问可以临时 upgrade Arc，并在回调期间借用 arena slice。只有这些同步访问
结束后最后一个临时强引用才释放。关闭发生在借用中时，资格立即失效，持有者在回调
返回/展开后释放 bytes；不能宣称仍被借用的内存已经释放。所有 arena 操作使用
`try_lock`，嵌套占用时旁路而不等待；poison 只关闭并释放优化状态，不恢复资格。
命中返回私有、非泛型的 `CachedBytes` guard，原 callback 仍在 ObjectContext 执行。
guard 的 Drop 在仍持有原 mutex guard 时清除已关闭的 arena；展开异常会先永久关闭。
这个借用 guard 的实际 `size_of` 同样纳入固定 4 KiB 元数据预留，miss 不新建分配。

`Database::session` 的独立冷恢复 context、session 自恢复、lookup/query/control、
owner recovery、snapshot、COPY/GC 与 bootstrap 不接收该能力。直接
`Database::execute` 在其已绑定 AttemptContext 上进行的本次 restore 仍属于同一次
Execute；这不允许独立恢复 API 或服务预先创建 Session 的路径继承 scope。
没有 TLS 隐式继承、全局 memo、跨线程 task、timer、后台刷新或跨请求池。

## 3. 唯一可省略的 I/O

只在绑定 context 的 `with_raw` 内考虑命中。第一次 load 保持原实际 GET、最大对象
上限、SHA-256、Envelope/version/Scope 校验和 callback。只有完整成功返回后才允许
把原始 bytes 拷入 arena；保留原始 bytes，不缓存 decoded payload、结果、权限或 ETag。
后续命中仍重新执行原 frame/decode/callback，typed payload 的校验路径不变。

缓存的有效键是固定 context namespace（同 backend、完整 Scope、storage generation、
原 snapshot）加内容 hash。不能把同 hash 当作跨 namespace 许可。固定 context 不可
克隆；第二个 context 无法绑定同一 scope，即便 Scope 或 hash 恰好相同。

以下操作全部保持真实 I/O：

- 每次公开调用的 fresh HEAD GET、权限检查和原 body/ETag 配对。
- 每个 immutable PUT 的原 `Condition::Absent`，包含 Conflict 后的处理。
- 每次 PUT 后的 exact GET/readback。它不能命中缓存，也不能向缓存填充。
- CAS 前的独立 Manifest GET。进入 `publish_manifest` **先永久关闭并清空 scope**，
  再校验 Manifest；先前 GET 或 readback 不能代替这一检查。
- 原 `PreparedHead` 的原 ETag 条件 PUT；不重绑 ETag，不重试 CAS，不重放 SQL。
- 所有第一次 load、未进入缓存的超大对象、达到容量后的 miss，以及非绑定 context。

普通实际 GET 对应的 R1 `object_read` 和每次 PUT/readback 对应的两个 leaf 计数不变。
命中没有实际 GET，因此不能人为增加 `object_read.calls`。查表、frame 解码及拷贝成本
仍处于原同步调用栈和原 parent stage；不增加跨线程计时或修改 exclusive 归属。

## 4. 关闭与失败语义

每次命中之前重新检查：原 context 的首次截止时间、failed、共享 quarantine、该
generation 的已知 incident/retired，以及 scope 的本地 invalidation epoch。
命中不得延长 deadline，不得越过任一已知失败，且错误本身从不缓存。

| 事件 | 处理 |
| --- | --- |
| 本次任何返回 / 普通 Err / unwind | guard 结束；arena 释放；Weak 失效 |
| 原 deadline 到期、GET/PUT/readback/callback 失败、UNKNOWN | 本 scope 永久关闭；保留原错误协议 |
| 本地已知 quarantine / generation incident / retirement | 命中前关闭；转原失败或真实读取诊断路径 |
| 进入本次 Manifest publication 检查 | 先关闭；独立 GET 与原 CAS 均保留 |
| 同 Database lineage 的其他 fresh HEAD 尝试或 HEAD PUT 尝试 | 共享 epoch 前进；旧 scope 永久失效 |
| epoch 饱和 | 永久不再复用；不回绕、不形成 ABA，也不扩大业务错误面 |

epoch 只否定优化资格，不产生 authority。HEAD GET 失败也不能使旧 scope 恢复。
与 scope 绑定的 epoch 在发出原 fresh HEAD GET **之前**由同一次 invalidation 返回，
且只记录一次。取得原 body/ETag、鉴权之后才能给 context 绑定 Weak；后续只接受
完全相同且未饱和的值。不能在 GET 返回后重新读取 epoch 作为 admission stamp，
否则会漏掉 GET 与绑定之间发生的本地 publication。若这段时间另一次 fresh HEAD
或 publication 先改变 epoch，则本次从第一次 load 起旁路且不能重新打开。
实际 publication 之前推进 epoch，因而成功、412、UNKNOWN 都不能留下跨 publication
可继续使用的旧 scope。跨对象错误的共享知识仍沿既有 Knowledge/quarantine 协议。

正常 hot single 路径为 `scope → fresh HEAD/stamp → authorize → resolve → native SQL
→ data tree/result/index → close → Manifest GET → 原 CAS → drop`；正常 group 路径
在同一 stamp 下先逐成员 resolve，再运行实际 SQL 前缀并生成一次最终 publication。
这些路径在 close 前没有第二次 fresh HEAD；`align` 使用原 snapshot，不重新 GET。
因此 admission 与 append、group 不同成员之间的重复小型 index GET 存在实际可用的
生命周期。必须用正常单条和 group 单位原 GET 计数证明开关已接通且有真实减少，
不能把永远旁路的候选称为已实现优化。独立控制请求引发 invalidation 会减少收益，
这是既定安全边界，不能为改善实验数字取消。

本地不可能在零额外 I/O 下即时获知另一个进程刚发布的 HEAD 或 retirement。
此候选不声称拥有这种能力，也不把缓存当 lease。已经取得的 hash-valid immutable
字节仍只是原 snapshot 的计算输入；远端新 authority 与退休状态由下一次真实读取、
既有物理故障诊断和原 HEAD CAS 围栏决定。不能以缓存命中承认新权限、跨 generation
继续执行、绕过原 CAS 或伪造成功。已知退休必须马上终止复用；未知远端变化不授权 ACK。

## 5. 固定容量与原资源 envelope

新增布尔配置 `execution.invocation_object_read_reuse`，省略时 false。
已有 `execution.result_memory_bytes` 保持原语义；旧配置不变。直接 core
`Options` 中的同名布尔字段也默认 false。候选没有可调 entries/bytes 参数，
字符串、数字、null、未知字段均按原 strict 配置协议拒绝。

每个打开且已绑定的 scope 最多 32 entry，总请求 allocation/capacity 上界为
262,144 B。采用单 arena，无逐项 Vec/String 分配、无淘汰、无后台复制。

| 项目 | 硬上界 |
| --- | ---: |
| arena 容量 | 258,048 B（252 KiB） |
| 固定 entry 表、Vec/Mutex/atomic、Arc/Weak 控制、线程标识及 guard 元数据预留 | 4,096 B |
| 总量 | 262,144 B（256 KiB） |
| entry 数 | 32 |

entry 使用固定 hash 与 offset/length，所有 metadata 的 `size_of` 与固定工具链
Arc 布局必须落入 4 KiB 预留并用编译期/单位断言验证。固定 Rust 1.90.0 的
[`ArcInner`](https://github.com/rust-lang/rust/blob/1.90.0/library/alloc/src/sync.rs)
是 repr(C) 的两个 atomic usize 和 inner value，blob
`b8925f4544f44528a61c058205460b7d2aac0ed0`；计算包含控制块的对齐与尾部 padding，
以及 guard、Weak 和临时 Arc handle，不能仅以 `size_of::<Arc<_>>()` 代表堆上对象。
Vec 一次 exact reserve 的固定工具链前提继承
[结果容量证明](result-output-budget.md#capacity-保证的准确前提)。arena 只从空 Vec 一次
`try_reserve_exact` 固定容量，禁止增长；在分配前决定是否满足项数和字节上限。
arena reserve 失败或放不下即旁路优化，执行原 GET 结果，不变成业务拒绝。
allocation port 返回后还必须检查实际 capacity 恰为 258,048 B 且 len 为零；较大、
较小或非空缓冲区一律丢弃旁路，不能按 len 冒充容量或让短缓冲区在填充时增长。
异常 port 负控必须覆盖这三个分支。事后拒绝异常容量不能替代固定工具链分配前
requested Layout 的证明，变更工具链/allocator 时仍需重新验证。
Arc 固定控制块的 `Arc::new` 使用标准全局分配，与既有 Rust 容器遵守相同 OOM
行为；本方案不承诺全局 OOM 可恢复。scope 构造在 fresh HEAD/admission/SQL 之前。
不能收取 256 KiB 后另外留下元数据。

同一时刻只保留一份缓存 arena；命中借用其中的不可变 slice，不另复制 raw bytes。
GET 原缓冲区、原 typed decode 和缓存 arena 同时存在时，arena 全额计入新增驻留。
缓存不持有 callback 返回的 decoded graph。固定控制块在最后 Weak 释放前仍占额；
临时 upgrade 只增加引用计数，不生成第二份 entry 表或 arena。fill-first/no-eviction 保证没有淘汰对象
仍被读者持有而新 arena 又重复占额的路径；嵌套借用无法插入时直接旁路。

上界是 Rust 请求的分配容量与固定元数据，不把 malloc 元数据、页粒度或 RSS 说成
256 KiB。所有实际开销仍处于原 service RSS/cgroup envelope，不能放宽原资源门槛。
同一 actor 的 SQLite 写路径同步串行；固定实验 2 actor 的新增缓存请求上界为
512 KiB，其他池仍不能创建 scope。直接 core 调用方应按并发 Execute 数累计，
没有凭一个 per-invocation cap 推导全进程硬 RSS 的承诺。

## 6. 必要单位与负控

生产单位继续独立满足每文件 line/function/region/branch 精确 100%；不得把真实 S3、
native、HTTP 或模型结果算成生产单位覆盖。候选测试至少包括下列行为。

1. 默认关闭、首 GET、第二次命中、frame 再解码、32 项/252 KiB 边界、超大对象和
   无淘汰旁路；metadata 与实际 capacity 计账，分配失败不改变原成功结果。
2. scope 返回/Err/unwind 后 Weak 失效；长期 Session.state 保留 context 的展开异常
   反例；新 invocation 重新 GET；group Declined/fallback 不能继承。
3. 相同 hash 的不同 backend/Scope/generation、嵌套 namespace、第二次绑定均不能
   共享；session 初始化与恢复、lookup/control/COPY/GC 没有优化能力。
4. 原截止时间到期、不同调用传入更晚 deadline、callback Err、GET/PUT/readback
   UNKNOWN、hash/Envelope/Scope 错误、quarantine、incident 与已知 retirement。
5. 本地 HEAD 读取与 publication 的 epoch 改变、饱和不 ABA；失败 HEAD 尝试也关闭。
6. 每次 create-only PUT 和 exact readback 的方法/条件/次数不变；readback 从不填充。
   CAS 前独立 Manifest GET 始终发生，故障可阻止 CAS；关闭后禁止再填充。
7. 同一真实单条与 group SQL 在 on/off 两种配置都保持 original receipt、nonce、
   sequence、原子前缀、group 一次 HEAD CAS 与 ACK 后持久闭包；注入原 412/UNKNOWN
   不产生额外 SQL 重放或替换 ETag。
8. R1 actual GET/PUT leaf 计数与 Memory 后端实际方法对账；原 stage exclusive 总和、
   returned/censored 语义不变。默认 off 的既有单位与协议故障继续通过。

原始失败日志必须保留。必要单位及合同负控通过后才可冻结候选源码并进入实际实验。

## 7. 正式 paired ABBA 合同

新版本目录为 `experiments/invocation-object-read-reuse/`。静态复用原 Cell、SDK、
S3 relay、原始字节存储、资源采样及独立 oracle；不能在运行期替换生产算法或
monkeypatch 审计函数。新配置 validator 完整接纳并比较两个 execution 字段，
不能删除字段后假装通过旧配置校验。复用的原件和完整 source/build 清单全部绑定。

两档分别固定 `12/s` 与 `32/s`，每档四个独立数据库按下表执行，同一源码、同一
binary、同一工具链与工具 SHA。每 cell 干净私有缓存和全新后端目录；无自动重跑。

| 次序 | object read reuse | R1 invocation stages | group commit |
| --- | --- | --- | --- |
| off-1 | false | true | 固定 on，cap 8 |
| on-1 | true | true | 固定 on，cap 8 |
| on-2 | true | true | 固定 on，cap 8 |
| off-2 | false | true | 固定 on，cap 8 |

每 cell 仍先 256 个 seed INSERT、4/s、64 s；load 32 s，因此分别 384/1,024 个
load INSERT；所有业务 SQL、payload、request identity、到达时点、12 个 status 控制、
最终查询、original ACK 核对与 settlement 都继承原固定合同。每 tenant data intake
40 / 总 80、队列、actor、输出、运输、deadline 均不变。R1 两端诊断在两臂均 200，
不额外增设命中计数 endpoint 或诊断轮询。

| 原门槛 | 数值（每 cell，除注明外） |
| --- | --- |
| SDK POST | ≤ 5,139；单次 client 65,000 ms / recovery 70,000 ms |
| lifecycle GET / invocation GET | ≤ 16 / 精确 2；invocation 单次 2 s、64 KiB、两次 128 KiB |
| S3 请求 / 原 trace | ≤ 60,000 / 240,000 行、384 MiB；单 body ≤ 64 MiB |
| 原始 bytes / 后端 bytes | 各 ≤ 2 GiB |
| 资源采样 | ≤ 15,000、100 ms、合计 ≤ 64 MiB |
| service / node / backend / observer RSS | 2 / 1 / 2 / 1 GiB |
| service / node / backend / observer FD | 2,048 / 1,024 / 2,048 / 1,024 |
| service / node / backend / observer tasks | 256 / 64 / 512 / 128 |
| seed / load / settlement / audit deadline | 100 / 90 / 600 / 90 s |
| cell / matrix / matrix audit | 900 / 7,200 / 120 s |
| matrix 原件容量 / inode | ≤ 24 GiB / 200,000 |
| startup free / runtime free / startup free inode | ≥ 26 GiB / 2 GiB / 220,000 |

所有原 workload、fresh HEAD、原条件 PUT、精确 readback、持久闭包、native 重放、
original ACK、lifecycle、资源、source/toolchain/binary 绑定及独立负控保留。
诊断时间窗内仍不允许新业务 POST 或 S3 请求，不能用额外采样获得更有利结果。
每臂保留所有原始配置 bytes；新增布尔值与其余固定字段都必须被原件 SHA 绑定。
source 清单包含新增生产 `.rs`、workspace/package manifest、锁文件及新实验适配源。

另外以显式版本化配置运行候选 on 的原 R1 专门 S3 fault-v1，保持 13 SQL / 37
business POST / 16×双诊断边界、600 s、原 gate 10 s、原请求 deadline、事件与
磁盘预算；继续保留 fresh HEAD、group HEAD、immutable PUT 和其 exact readback
的原 gate 与独立原件审计。不得把模型或单位称作这次 actual，也不得以此替代其他
受影响旧 group-commit/owner/reclamation 故障门槛。

## 8. 结论与阶段交付口径

本候选不预设性能一定改善。正式报告分别呈现两档每个 cell 的 offered、original
ACK、原窗口内 ACK、拒绝、持久提交、group 实际组成、实际 GET/PUT/readback、字节、
原延迟分布与 R1 stage 时间；比较保留四个单独原件，不把不同成功分母混在一起。
实际 trace 中省掉多少 GET 是观察结果，不能从探索模拟或差分自行声称逐项 cache hit。

正确性、资源、原请求 deadline 或任何负控失败，候选即 FAIL；不得为通过降低业务量、
扩大预算或删除失败 cell。即使全部正确性通过，收益是否足以改变默认值也必须另根据
完整同 binary ABBA 原件审查。此次实现的默认值始终 false。

阶段顺序：设计先提交审查；生产候选与单位；新版本 fixture 与负控；源码/工具链冻结；
真实 candidate ABBA 与专门故障；受影响旧合同回归；独立审计和原件归档。阶段之间
如需改变本文边界或硬数值，先修改设计再跑 actual，不追认已运行的不同合同。
