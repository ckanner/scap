# 写入 invocation 的有界分阶段耗时观测

状态：**生产实现与单位门禁已完成；新实际故障合同和开关性能矩阵尚未完成。**
更新：2026-11-30（纽约）。基线为 PR #72 合并提交
`ed4e40e961b4365eb92355ec2053c6402cc537f1`。本工作按设计、实现、验收阶段提交；
本轮未经维护者另行批准不合并、不发布。当前产品范围和未完成项另见
[11 月 30 日状态账本](../engineering/status-2026-11-30.md)。

## 1. 要回答的问题

[组宽 8/4 实测](../engineering/group-width-validation-2026-11-23.md)的原件审计通过，
性能采用条件却只有本地 2/4、CI 0/4 配对达标。较小组的调用更短、调用次数更多，
高档四对的排队均值都增加，S3 requests/ACK 增加约 2%。不能据此增加 intake，
也不能把减少单次调用时间解释成吞吐改善。

现有 [lifecycle v1](admission-lifecycle-diagnostics.md)记录 lease 的 body、queue、
invocation、encoding 和实际释放；本设计只补充同步写入 invocation 内部的归属。
先测量 native SQL、对象构造、对象 I/O、请求索引和 HEAD 发布，再判断固定小并发
的独立对象 I/O 是否值得另行设计。并发本身不属于本阶段已实现或已通过的结论。

## 2. 不能直接把 SQLite COMMIT 称为 SQL 时间

普通写入的 `sql::commit` 同步进入 WAL `insert_frames`、`CommitGate`、对象持久化
及 HEAD CAS；远端接受后才继续原生 frame publication。它的整个 elapsed 时间包含
S3，不能与 S3 elapsed 相加。

组提交先把各事务提交到不可见的私有镜像，随后完成远端发布，最后进行本地
checkpoint/finalization。这条路径的 staging frame 写入发生在远端发布之前。
因此固定阶段命名采用 `native_frames` 和 `native_checkpoint`，不把两条路径的
全部 native frame 时间都叫作“远端接受后的 publication”。时序仍由原协议和故障
账本证明；计时计数不能证明客户端收到 ACK。

每个阶段同时提供 inclusive 和 exclusive 纳秒：inclusive 包括其嵌套阶段，exclusive
只累积该阶段处于栈顶的时间。**只有 exclusive 可以跨阶段求和。** 时间是 monotonic
wall time，包含调度等待、系统调用和观测成本，不是 CPU 时间，也不是网络纯 RTT。

## 3. 范围、开关与兼容

在现有可选 `lifecycle_diagnostics` 配置中增加布尔字段 `invocation_stages`，缺省
为 false。`version: 1`、独立 token digest 及未知字段拒绝规则保留。只有 lifecycle
配置存在且该字段为 true，才创建进程级 invocation registry 并开启 root capture。

本版固定两个 cohort：

| cohort | 实际边界 | 不包含的工作 |
| --- | --- | --- |
| `single_execute` | scheduler 真正调用 worker 的一条 Execute 到该调用返回/展开退出 | 入站 body、queue、最终 HTTP 编码和传输 |
| `group_attempt` | 已选择组的 `execute_group` 调用，包括随后返回 Declined 的尝试 | 组前排队；Declined 后另一次普通 Execute |

Query、control、catalogue、restore 不启动本版 root；恢复和权限检查在它们属于一次
被观测的写入调用时可以成为子阶段。组按一次调用记账，不把同一 S3 时间复制给每个
成员；成员选择/消费数量仍以原 lifecycle group 账本和原 HEAD 发布为准。

`GET /diagnostics/invocation` 返回固定 schema 1 快照。关闭时为 404；开启时使用
现有独立诊断 token、先认证再取得导出额度。它与 `/diagnostics/lifecycle` 共用同一
个导出 semaphore 和 **65536 bytes** 响应上限，额度跟随实际 response bytes 最后
所有者释放。原 lifecycle v1 JSON 不增加字段，不改变旧 SDK 或业务 HTTP 格式。
新端点不读写 S3，不扫描 cache，不触碰原生连接，不提供重置计数入口。

## 4. 固定阶段表

阶段只允许以下 20 项；不以 tenant、数据库、SQL、请求 ID、对象 key、摘要或错误
字符串作为标签。阶段可以重复或嵌套，零次到达不是“零耗时成功”。

| 阶段 | 记录边界与解释 |
| --- | --- |
| `other` | root 专用的未分类残差；inclusive 为整个已观测 root 前缀，不允许业务显式创建同名子阶段 |
| `admission` | 原预 SQL 身份、权限、当前 HEAD 与组资格判断 |
| `recovery` | 写入调用内必要的原镜像恢复/物化 |
| `history_verify` | 原 retained result/history 校验 |
| `native_sql` | 原 SQLite 事务语句执行 |
| `result_encode` | 原事务结果编码 |
| `native_commit` | 原 native commit；inclusive 可以包含远端 gate |
| `native_frames` | 原 page collect、gate 与 wrapped insert_frames；exclusive 才扣除嵌套持久化 |
| `native_checkpoint` | 原 checkpoint/finalization，不改变 FULL 或受检 TRUNCATE |
| `data_tree` | 原数据树更新，含它自己的对象子操作 |
| `result_store` | 原 StoredResult 构造和保存 |
| `request_index` | 原请求索引追加，含树读取/编码/写入子阶段 |
| `object_encode` | 原 envelope 编码及摘要构造 |
| `object_read` | 已覆盖写入路径中除 immutable readback 外的实际 Objects::get 调用，含 fresh HEAD GET |
| `immutable_put` | 原 create-only Objects::put 调用 |
| `immutable_readback` | 原 exact GET 调用；原字节校验仍执行且归入父阶段自身时间 |
| `manifest_verify` | 原最终 Manifest 校验范围，保留 exact GET |
| `head_prepare` | 原 HEAD scope、版本、serial 校验和编码；完整依赖验证仍由原调用链负责 |
| `head_cas` | 原 HEAD 条件 PUT 调用，不刷新旧候选 ETag |
| `result_decode` | 原结果解码，含 service 的 group 结果转换入口 |

对象 GET 的借用式 `ValidatedFrame` 不因观测改成 owned decode，不新增 payload
复制；hash、parse 与字节比较归调用方父阶段的 exclusive。没有埋点的工作保留
在父阶段或 `other`，不能根据名字把这些时间全解释成本地 CPU。实际覆盖到的
源码入口与未覆盖入口随实现和验收明确记录。

## 5. 固定状态与计数合同

新增仅依赖标准库的 `scap-observe` crate，供 object、object-sqlite、service 使用。
不让低层库依赖 service，不把观测字段写入对象格式或数据库。核心接口为固定
`Cohort`/`Stage` 枚举、`Registry::start`、`Invocation::returned`、
`measure(Stage, FnOnce)` 及只读 `Registry::snapshot`。

每个线程只有一个可选 capture；子阶段活动栈最多 **16 帧**（根 other 不占子阶段栈），capture 固定大小不超过
**8192 bytes**。stage guard 和 root guard 不可 Send、不跨 await，不持有业务
lease、request、response、native connection、对象 body 或可增长集合。两个 cohort
和 20 个阶段均使用固定数组；完整聚合状态不超过 **16384 bytes**，由实际类型大小
和最坏响应单位测试检验，超出时须修正设计后才实现新的上限。

关闭时 stage hook 只检查无 capture 并调用原闭包，不调用时钟。开启时用 monotonic
Instant，在 stage 切换处累计整数纳秒，不在每个小段先截断成微秒。root 退出先清除
TLS，再在一个短聚合锁内合并固定计数；快照在锁内复制，JSON 编码在锁外完成。
root 启动、封口合并和导出的开销不都落在阶段总和内；总体观测增量成本由同一
候选的开/关对照报告，不能仅用阶段总和证明观测没有开销。

| 层级 | 固定计数 |
| --- | --- |
| root/cohort | started、returned、incomplete、active、observed_ns、returned_ns、returned duration histogram |
| stage | calls、returned、censored、reached_invocations、inclusive_ns、returned_inclusive_ns、exclusive_ns、returned inclusive histogram |

所有 u64 在 HTTP JSON 中编码成十进制字符串，避免 JavaScript 精度损失。直方图
沿用 lifecycle 的 19 个固定边界量级，单位改为纳秒：100us、500us、1ms、5ms、10ms、
50ms、100ms、500ms、1s、2.5s、5s、10s、30s、60s、300s、1800s、1d、7d、u64::MAX。
普通桶为上界包含，最后一个桶为溢出范围桶；计数器算术溢出不是落入该桶的理由。

结构有效且 quiescent 的快照必须满足：

1. `started = returned + incomplete + active`，且可做完整差分时 `active = 0`。
2. 每个阶段 `calls = returned + censored`；直方图桶和等于 returned，不把 censored
   前缀计为完整时延样本；`reached_invocations` 以 root 去重，不按嵌套次数增长。
3. 每个已关闭 root 的 20 个 exclusive 纳秒之和精确等于 observed_ns；两者逐 root
   checked 累计，不能用百分比容差掩盖重叠或丢失。
4. inclusive 不小于对应 exclusive；`other` 的 inclusive 等于 observed_ns。
5. 活动 root 不导出半成品阶段；snapshot 的 active 只说明仍有未封口调用，不能与
   已封口 stage 的差分混成完成分母。

returned_ns 和 returned_inclusive_ns 分别只累计完整返回样本，直方图范围校验使用
这两个分母；observed/inclusive 与它们的差值保留未完成样本的已观察前缀。完整
性能归因还要求 incomplete 与 censored 均为零；故障观测可以结构 valid 但属于
partial，不能把一次业务 panic 等同于计时内部结构损坏。

## 6. 错误、panic 与观察失效

`measure` 的闭包正常返回（包括 Result::Err）就是 returned；不捕获、不改写该
闭包原有的错误或 panic。stage guard 在展开时记 censored；root 只有显式 returned
才记可信返回，否则记 incomplete。对于原代码内部捕获的 panic，应把相应 stage
放在原 catch 的闭包内：例如 `native_frames` 必须位于 `ffi_guard` 的回调内部。
这样可保留“内层 censored、外层返回原 SQLite 错误”的事实。

censored/incomplete 的纳秒只表示截至 guard 退出的已观测前缀，不代表后续资源
已经释放或客户端收到结果。进程被 SIGKILL 时内存诊断可以全部丢失；不得补造
最后一份快照，也不得以缺失快照否定已经持久化的原始结果。

显式嵌套 other、嵌套 root、深度溢出、错序 guard、TLS 借用冲突、逆序时钟、u64 加减溢出、聚合
锁 poison 都令诊断 sticky `valid=false`。诊断失效不成为一次业务重试，不修改
原结果，不触发 SQL replay 或无条件 HEAD PUT。后续调用不得继承旧 TLS capture。
无效诊断样本被审计拒绝，不能清零后继续冒充有效的同一份累计序列。

## 7. 验收顺序

### 7.1 单位、回归与资源所有权

先完成新 crate 的确定性时钟、嵌套、正常 Err、panic/catch、root 重入、16 层边界、
溢出、逆时、错序 drop、TLS 冲突、线程隔离和 poison 测试。生产 hooks 继续使用
原函数和原 fault ports；不能为提高覆盖率把算法复制到实验目录。

原生/核心单位分别覆盖普通写、no-op gate、成功组、短前缀 SQL 错误、fatal 组、
原 HEAD 412、PUT 已接受但响应丢失、exact readback 损坏，以及远端接受后本地
checkpoint 失败的 CBU。验证计时返回/展开与原结果、原 SQL 次数、原 HEAD 条件一致。

service 验证开关缺省/开启/非法配置、独立认证、默认 404、重复认证头、共用导出
permit、response clone/slice/断开后的实际归还、最坏 u64 编码小于 64KiB、队列关闭、
receiver 消失、worker panic、group Declined 之后另一次 single capture、已消费前缀。

第一方每个生产文件的行、函数、region、branch 必须由 fresh unit-only LLVM profile
精确达到 100%；新 test 文件进入既有测试源清单，不排除生产源码，不混集成 profile。
原 Node/SDK、native/HTTP/S3/崩溃恢复合同按受影响调用链复测并保留原失败。

### 7.2 新实际与负控

先行设计后的独立 fixture 再冻结完整 plan/source manifest，分别执行：

- 真实 HTTP/S3 的有界故障合同：对 immutable PUT、readback 和 HEAD CAS 注入不同的
  有界延迟/响应丢失/条件冲突/损坏，验证对应阶段的归属、原 ACK/UNKNOWN/CBU、
  cold lookup 和 native publication 顺序。诊断只作观测，原件闭包审计仍独立存在。
- 同一候选 binary 的观测开/关对照：group 始终开启、cap8 固定，12/s 与 32/s
  各按 off→on→on→off；全新 cell、256 seed @4/s、32 秒开环、每租户 intake40（总 data intake80），保留
  equal-seed 的 SQL、原身份、队列、期限、对象和资源预算。不开人工凑组等待。
- 独立 oracle 检查所有成功诊断原始 body、配置、请求/响应时间及首次 quiescent
  边界；验证差分守恒、schema、全部阶段和 cohort、原 PUT/CAS 分母与原 ACK。
  负控必须各自命中确定规则，原正例复核通过；synthetic 只能用于明确标记的负控。

原八 cell 合同要求启动空闲 26GiB、matrix 24GiB、保留空闲 2GiB；本地本轮总盘
约 20.96GB，不能满足。完整矩阵安排 CI；本地不降低该合同限额、不冒称已运行。
较小的专用故障合同、额外诊断访问/原件预算和验证命令在 fixture 设计中先冻结。
正式 actual 之前，所有新增条目的数值/推导都必须填齐；此时新 actual 仍为 NOT_RUN。

新增端点的矩阵观测固定为：每个 cell 在原 lifecycle baseline/end 首次 quiescent
轮询后各一次 GET，共 2 次/cell、16 次/matrix，不增加业务请求。每次最多 65536
bytes、2 秒 timeout，并包含在原 seed/load deadline 中；新增 body 总计最多
131072 bytes/cell，新增 ledger 最多 8192 bytes/cell，全部计入原 raw/matrix 总预算。
off 臂必须得到 404，on 臂必须得到结构有效、active=0 的 200。两臂访问次数相同，
失败不临时增加轮询或延长 deadline，原始 body/摘要/鉴权摘要/时间/status 全部保留。

复用旧 Cell、SDK probe 和原闭包/资源审计时采用初始化完成的固定模块绑定。新
配置审计必须校验包含布尔开关的完整原配置及其 SHA；旧配置校验只接受两个字段，
因此用版本化适配器显式编排原独立审计函数，不能删除新字段后冒充旧配置通过，
不能在运行期 monkeypatch 审计器或生产行为。

### 7.3 专用故障合同 v1 的冻结预算

独立 `experiments/invocation-stages` 故障合同复用既有 group-commit 的小型服务
配置，组上限固定为 **4**；它不替代上一节 cap8 的开关性能矩阵。真实 SeaweedFS
使用两个 64MiB volume，观测始终开启。先冻结源码/工具/二进制与本合同，再执行，
失败保留原件，不自动重跑或临时延长期限。

| 原 SQL 身份 | 固定动作 | 原响应要求 |
| --- | --- | --- |
| 1 | 建表 seed | ACK |
| 11 | INSERT 11；阻塞原 HEAD 条件 PUT | 释放前无 ACK，释放后 ACK |
| 12 | INSERT 12；阻塞原 immutable PUT | 释放前无 ACK，释放后 ACK |
| 13 | INSERT 13；先拦截原 PUT 取得 key/serial，再阻塞同 key 的 exact readback GET | 释放前无 ACK，释放后 ACK |
| 14 | 重复 INSERT 11 | ENGINE |
| 20 | SELECT 20；阻塞该 worker 以形成既有队列 | ACK |
| 31、32、33、34 | 四条各自 INSERT，作为一次实际 group 调用；阻塞最后 nonce 34 的原 HEAD PUT | 四个原 ACK 均晚于释放 |
| 39 | SELECT 999；上述四条占满普通队列时的一次额外请求 | 原 BACKPRESSURE |
| 41 | INSERT 41；fresh GET 转发前 S3 blackhole | UNKNOWN |
| 51 | INSERT 51；持久接受后的 HTTP 原响应丢失 | UNKNOWN |

固定 **13 个原 SQL 身份**，预期 9 ACK、1 ENGINE、1 BACKPRESSURE、2 UNKNOWN。
不能为了等待队列状态额外发送 SQL、重放原请求或悄悄增加诊断轮询。若固定请求
没有形成要求的队列/组，合同失败并保留该次原件。HTTP/S3 gate 必须匹配原请求
serial、对象 key 和原条件；对应 returned inclusive 纳秒差分至少覆盖 relay 实际
hold 区间，原响应 ledger 单独证明 ACK 在 gate release 之后。

原进程结束后杀死全部服务、删除所有本地 cache、用同一 binary 与新 worker 身份
重启；status、takeover、activate 后逐一 lookup 全部 13 个原身份。14、39、41
执行 cancel 并确认 lookup；最终应为 **10 committed、3 cancelled**。每轮精确
**37 次业务 POST**：13 SQL + 2 create/activate + 3 resume + 13 lookup +
3 cancel + 3 confirm lookup。复用 SDK helper 的隐含请求也必须进入原账本，不能
在 oracle 中从分母删除。第一次进程预期 single_execute 8 次、group_attempt 1 次；
四个组成员不重复计成四个 root，入队拒绝不产生 root。重启后的 lookup/control
不会启动本版写入 root，因此 fresh_restart 与 after_settlement 均保持零 root。

固定 16 个诊断边界，每个依次执行一次 invocation GET 和一次 lifecycle GET：
`seed_end`、`head_held`、`head_end`、`put_held`、`put_end`、`readback_held`、
`readback_end`、`sql_error_end`、`queue_held`、`group_head_held`、`group_end`、
`s3_error_end`、`response_loss_end`、`before_crash`、`fresh_restart`、
`after_settlement`。合计 **32 GET**；每次至多 65536 bytes、2 秒 timeout，
不改变上述业务 POST 分母。每个端点原 body 至多 1MiB，两端点共 2MiB；
合并诊断 ledger 至多 64KiB。活动 root 的阶段不导出半成品；held 快照验证 active，
阶段延迟用之后已返回快照差分核对。

| 资源或期限 | v1 硬上限 |
| --- | --- |
| 全轮 wall time | 600 秒 |
| 单个 SDK probe command | 35 秒 |
| 单个 gate / 启动每 worker / shutdown / kill wait | 10 / 20 / 15 / 10 秒 |
| S3 attempts / 原 ledger rows / 原 ledger bytes | 5000 / 20000 / 128MiB |
| 事件 rows / bytes | 10000 / 16MiB |
| SDK 硬保护 POST 数 | 256；实际合同仍必须精确 37 |
| 单个 HTTP 或 S3 body | 4MiB |
| 每个 child log | 1MiB |
| 全轮 evidence / backend | 1GiB / 256MiB |
| 启动空闲 / 运行中保留空闲 | 4GiB / 2GiB |

资源观察器以 100ms 为目标间隔，把每次 evidence/backend 实际分配字节、可用磁盘
和 owned child log 大小写入原事件账本，不能只保存峰值摘要。固定最大采样跨度、
起始间隔及首尾覆盖 gap 均为 1000ms；结束时另取一次样本覆盖最后一个 owned backend
退出。600 秒内至多 6000 次常规采样加一次终采样，计入原 10000 rows/16MiB 事件
预算。独立 oracle 从原样本重算峰值、最低空闲和 gap，并拒绝缺行、遗漏首尾或
改写摘要。采样间仍可能瞬时越界，这些记录不冒充 kernel hard cap。

这些是独立小型故障合同的预算，不是对原 26GiB 启动矩阵的降级。panic、计数器
溢出与 censored 前缀使用确定性单位验证，不伪造进程被杀后的实际诊断。原 native、
HTTP/S3 条件冲突、回读损坏和 CBU 合同仍按受影响范围复测；本轮固定故障序列
只对列出的场景提供新增实际阶段归因。

## 8. 性能解释与后续决策

开/关对照测量的是同一候选中启用采集的增量成本，不自动证明关闭后的新 binary
与 PR72 binary 完全等价，也不能用一次低载尾延迟波动宣称改善。报告完整原 ACK、
窗口 ACK、成功/control p99、S3 requests/bytes 每 ACK 与全轮总量、资源/CPU和所有
原始失败；没有实际组时不伪造组阶段观测。

本阶段不采用 cap4，不提高 intake/队列/timeout，不减少 final Manifest GET。
只有有效原件显示可独立的对象 I/O 是足够大的串行区间，才先提交固定小并发方案：
明确依赖 DAG、同时活跃对象/字节/线程数、原 deadline、失败后 join/清理、所有
依赖完成并回读后才发布原 HEAD。其 correctness、资源和性能必须另验。

S3 仍是唯一持久权威，活动 SQLite/WAL/SHM 仍是本地私有镜像。既有 ACK、UNKNOWN、
原 ETag CAS、当前权限、新强读、身份/取消屏障、native publication 与资源所有权
合同继续生效。AWS Standard、跨 AZ、长期运行成本和生产数字 SLO 不由本地兼容
后端或本次观测自动证明。
