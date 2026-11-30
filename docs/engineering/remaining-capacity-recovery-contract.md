# 当前候选的容量与资源恢复合同

状态：设计和独立夹具实现完成，当前候选实际执行均为 **NOT_RUN**。本合同承接
[资源组合计划](resource-recovery-stress-plan.md)和[整体台账 R3](status-2026-11-30.md)，
版本化输入位于 [resource-recovery-stress/spec.py](../../experiments/resource-recovery-stress/spec.py)。
本设计及 spec 已先行提交，再实现新夹具；不修改既有实验，不把历史通过结果转给新候选。

实现核对补充：旧 capacity 的逐次 `session_info` 和 `authority_info` 响应未完整保留，
不足以独立证明默认 10 GiB 填充循环的页边界及 quota 拒绝前后 HEAD 相等。
新装配只继承原 Capacity 并 override `new_worker`，构造直接 exec 同一正式二进制的
TeeWorker。原 `stdin.write`、`stdout.readline` 逐字 UTF-8 JSON 行由薄 tee 保存，
绑定原 owned PID、worker、单调时刻和方向序号；不重新序列化解析后的值冒充原件。
不改旧模块全局 Worker，不增加任何 session_info/HEAD GET/SQL 调用，不改原循环。
pipe 单行64MiB、总256MiB、100,000条，超出即保留失败；另外每个观测日志限128MiB。
新增负控分别伪造原 page_count 和 quota 前后 authority，须在更新外层 hash 后由语义
guard 拒绝。小组合的 SDK 命令限10,000个、并行16，正式工作量保持上表值。
容量原历史另有4GiB/4,000,000行观察上限；新的独立 reader 流式核对每次 S3 请求、
转发、上游和下游响应，至多保留64个未完成请求，仅归档必要的 HEAD/Result 原见证及
冷恢复键集合。该上限约束观察文件和 reader，不缩小10GiB数据库或改动生产网络预算。

## 1. 要关闭的缺口与结论边界

交付包含三个独立实际入口：

| 入口 | 固定工作 | 可以得到的结论 |
| --- | --- | --- |
| `permits-v1` | 32 MiB 高熵数据库；recovery permits 1/2、冷恢复竞争者 2/3；COPY、S2、cold 的六个持有/竞争排列 | 这些实际顺序下共享恢复额度、热库和短 control 的隔离、额度实际释放 |
| `daemon-faults-v1` | 正式 `scapd` 的两个真实 group OOM 切点、HEAD 后真实私有卷 ENOSPC、冷物化 ENOSPC；每例全部计算缓存消失后重新查证原身份 | 内核确实作用于处理 SQL/S3 的 daemon，先前 ACK 及原 UNKNOWN 在指定故障后按权威闭包恢复 |
| `capacity-gib1-v1` / `capacity-default-quota-v1` | 不改动既有 object-capacity 的 `gib1` / `default-quota` 实际工作量、默认 Options 和全量恢复核对；新增独立组合审计及固定 CI job | 同一候选的实际 1 GiB 用户数据与默认 10 GiB SQLite 主文件边界 |

容量入口复用正式 core 的薄 worker；并发和硬故障入口执行正式 daemon、公开 HTTP/Node SDK。
不把薄 worker 的 10 GiB 结果写成 daemon 在 256 MiB cgroup 中完成 10 GiB 恢复。
本矩阵没有暗含所有规模、所有故障、所有负载的笛卡尔积，也不证明设备冷缓存、AWS、
跨 AZ、主机断电、每租户 OS 隔离或生产 SLO。已有开环过载、read-pool 和生命周期合同
仍独立运行；本合同不改写其参数或合并其样本。

## 2. 真实生产入口与可观察边界

[Engine::session](../../crates/scap-service/src/engine.rs) 在开始缺失镜像的恢复前取得共享
`recovery` permit；`CompactCopy` 和 GC 使用同一个 semaphore。
[S2 Worker::resume](../../crates/scap-service/src/restore.rs) 在确认处于 Copying、检查
镜像预算后取得同一个 permit，再取得 staging bytes、创建私有目录和复制。
S2 取得 permit **以前**会 exact GET 有限 intent/状态元数据。因此超额竞争的判据是：
不读源 payload、不创建目标 payload、不创建本地恢复 image，而不是禁止所有 S3 GET。
oracle 根据实际观察的 SCAPOBJ2 frame kind 和永久键区分元数据与 payload，不能只凭
控制器给出的阶段名称。
Copying 阶段的 S2 前置读还须同时满足：只读该原 restore 的 descriptor/binding、
同创建身份的 abort-proof/restore-completion 元数据（包含实际404）与目标 HEAD、
至多32次/1MiB；源数据树 chunk/node/manifest 和任何 target PUT
均不得出现在被拒绝的调用中。这个小上界是观察合同，不会改动生产预算。

cold/COPY 的暂停点是已到达透明代理、尚未转发的实际 chunk GET；S2 也暂停实际源
payload GET。普通写的暂停点是原 HEAD 条件 PUT：分别在转发前，以及上游已实际返回
200、下游尚未收到该响应时暂停。代理不替换 body、ETag、条件头或成功状态。
gate 超时、未命中目标或错误请求命中都失败，不改成延迟一个无关请求。

## 3. 冻结预算

数据库全部使用原默认 Options：10 GiB quota、4096 个原请求、256 MiB 保留结果、
64 MiB 输入/脏页、64 MiB SQLite cache 目标、30 秒普通操作和 1800 秒恢复预算。
服务预算是本实验明确的有限部署输入，不是新的产品默认值：

| 项目 | 固定值 |
| --- | --- |
| daemon actors / 每租户 / control workers | 8 / 8 / 2 |
| queue total / tenant / database / reserved controls | 64 / 48 / 8 / 4 |
| data / control / recovery intake | 8 / 8 / 8 |
| HTTP body | 4 MiB；每次 bulk 为 32 × 64 KiB BLOB，16 次组成一个 32 MiB 数据库 |
| cache retained pages / parallel recoveries | 2,621,440 / 当前 case 的 1 或 2 |
| server ordinary / recovery / S3 | 30,000 / 1,800,000 / 30,000 ms |
| SDK ordinary / recovery | 35,000 / 1,810,000 ms |
| gate 总持有上限 / 到达上限 / gate 内短探针上限 | 20,000 / 10,000 / 5,000 ms |
| S2 workers / queue / intake | 3 / 16 / 8；不让专用 worker 或 intake 成为争用瓶颈 |
| S2 image / 全局 staging / 每租户 staging | 64 MiB / 3 × (64 MiB + 8 MiB) / 相同全局值 |
| S2 每方向 GET/PUT 次数及 body 字节 | 各 32,768 次、256 MiB；source GET、target PUT、target GET 分别计量 |
| 32 MiB 组合实际运行总上限 | permits 1800 秒；daemon faults 1200 秒；每个原 case 只执行一次 |
| 原始 body / 事件 / S3 请求 / sampler | 4 GiB / 500,000 条 / 200,000 次 / 每 100 ms，最多 40,000 条 |
| 组合启动空闲 / 运行空闲保护 | 16 GiB / 4 GiB，仅检查本实验实际使用的文件系统 |

daemon采样在原正式exe验证及syscall observer附着后开始。作为测量资格，最大实际sample
gap与ready/terminal两端slack均固定2,000ms；reader独立检查首末样本和全跨度。原进程终止态
RSS不可用单列，不能填0；至少一个正式daemon RSS/HWM/线程样本必须有效，样本最大值仍不是硬峰。

HTTP transport、output pool、S2 admission 和所有总量同时冻结在 spec；运行 config 必须
逐字段相等。禁用 group commit、read-pool、owner controller、自动重试和 GC DELETE，
以免不同调度路径改变本合同的分母。实例登记使用明确的全新永久 worker ID，旧 ID
不复用；新进程取得写权时只使用正式 status/takeover/activate 原 revision 流程。

## 4. 恢复额度与混合竞争：十例

独立高熵库 cold-a/b/c、copy-source、s2-source 各 32 MiB，另有一个 4 KiB 热库。
每个库的原始输入 SHA-256、完整 Request 与非确定性原结果在调用前后各自同步记录。
各例使用新实例和空 cache，先单独热开 hot；不会把前例完成的 cold image 当冷恢复。

| case | permits | 按门控到达顺序提出的原操作 | 接受 / 拒绝 |
| --- | --- | --- | --- |
| cold-p1-n2 | 1 | cold-a、cold-b | 1 / 1 |
| cold-p1-n3 | 1 | cold-a、cold-b、cold-c | 1 / 2 |
| cold-p2-n2 | 2 | cold-a、cold-b | 2 / 0 |
| cold-p2-n3 | 2 | cold-a、cold-b、cold-c | 2 / 1 |
| mixed-p1-copy | 1 | COPY、S2、cold-a | 1 / 2 |
| mixed-p1-s2 | 1 | S2、cold-a、COPY | 1 / 2 |
| mixed-p1-cold | 1 | cold-a、COPY、S2 | 1 / 2 |
| mixed-p2-copy | 2 | COPY、S2、cold-a | 2 / 1 |
| mixed-p2-s2 | 2 | S2、cold-a、COPY | 2 / 1 |
| mixed-p2-cold | 2 | cold-a、COPY、S2 | 2 / 1 |

先让前 K 个操作分别真实到达 chunk gate，再发剩余 N-K 个竞争者；不是靠 sleep 猜测
permit 已占用。所有竞争者只发送一次，拒绝必须是明确 `RECOVERY_BUSY`，不能接受
INTAKE/QUEUE/BUSY 等其它层拒绝冒充共享 permit。两个 gate 均持有时，持续观察不出现
第三个 payload 流，并证明每个原接受操作尚未结束。
每例都记录绑定原 daemon 的文件 syscall 轨迹；禁止image创建由实际 open/mkdir
见证核对，不以100ms目录采样没有碰巧看到文件作为证明。观测器不记录read/write正文，
它的版本/可执行文件摘要和全部原参数也属于冻结证据。

在 gate 内固定发送 4 次 hot 强读、2 次同库 status、2 次跨租户 status，所有原响应
必须在 gate release 前、各自 5 秒限内完成；热读必须读 fresh HEAD，不能下载 chunk。
随后一次性释放 gate；接受者完成后，对每个原拒绝操作再安排一个**显式的后续管理调用**，
验证额度可用。Open/COPY/S2 resume 是继续可查证管理状态，不是重放任何业务 Execute；
两次调用分别进入总分母。S2 每次 resume 的固定阶段均保留，不能伪装成一次 RPC。

COPY 在 BEGIN 后只能按固定 COPY、ABORT 做清理，避免改变后续基准的 storage generation；
S2 为每个 case 分配全新 name 与 restore operation ID，精确核对 completion、target
Scope、sequence=0、inactive 与空请求窗口，并逐行核对目标全量数据。S2 操作阶段若与
冻结预期不符，保留失败，不无限 resume 直至通过。固定推进为 prepare 后两次 resume
得到 reserved、copying；竞争的第三次 resume 得到 copied，之后两次得到 bound、ready。
RECOVERY_BUSY 后只在 gate release 后显式再次提出 copying 阶段那一次 resume。
cold 完成后逐行核对其 512 个 BLOB。

## 5. 正式 daemon 的真实内核故障：四例

每例先正常提交 schema 和 16 个 2 MiB bulk，共 **17 个原 ACK**，每个 bulk 带一条
`SELECT random()` 作为原结果见证。然后结束 seed daemon、移除全部 cache，启用全新
victim 实例。故障写是一个独立原 Request：更新一个 64 KiB BLOB 并返回随机见证。
原始身份和输入先 fsync；任何 UNKNOWN 都不得再次 Execute。

### 5.1 `oom-before-head` 与 `oom-after-head`

正式 scapd 独占随机 systemd unit，实际 `memory.max=268435456`、swap=0、
`cpu.max=200000 100000`、pids.max=256、oom.group=1，固定私有 tmpfs cache 64 MiB、
/tmp 16 MiB、/var/tmp 16 MiB。resource_envelope 声明与实际配置一致；没有其它业务
进程混入组。声明不将 SQLite cache 软目标误写成 RSS 上限。

同一 owned unit 内只有一个另行归属的有界故障注入进程；它等待实际 HEAD gate 的
单次触发文件，再最多分配并逐页触碰 512 MiB。它只触发内核压力，不执行 SQL、不充当
daemon，也不能提供数据库恢复的 PASS。oracle 要求：gate 前正式 daemon 已处理原 SQL；
原 cgroup `memory.events.oom_kill` 与 `oom_group_kill` 增长；原 systemd Result=oom-kill；
正式 scapd 原 PID/start ticks/可执行文件身份对应的实际 SIGKILL 退出；整个组最终为空。
仅助手死亡、controller SIGKILL、helper 打印成功、未实际 OOM 都是失败。
助手由owned pre-exec observer在已经配置好的unit namespace内启动，随后observer原PID
直接exec正式scapd；不借助另一个ExecStartPost命令猜测挂载是否共享。原助手PID、start ticks、
argv、cgroup、mount namespace inode与父PID均保留，reader核对与daemon同一组/namespace。
每个fault unit恰好一个助手，recovery unit无助手；helper提前失败使原例失败，unit整体回收。

转发前切点要求 HEAD 未改变，原 pending Request 的冷 lookup 为 Unknown；之后可以
对**同一身份**执行一次正式 cancel，确认屏障。HEAD 上游 200 切点要求未将200转发给
daemon，原调用结束为 UNKNOWN，冷 lookup 为 Committed，完整 receipt 和 retained
encoded result 等于故障前实际 PUT/回读的原 Result 对象。两例都保留先前17个ACK并全量核对。

### 5.2 `enospc-after-head`

正式 daemon 使用 1 GiB 独占 cgroup、相同 96 MiB 私有 tmpfs 总量，避免把内存失败
误叫磁盘失败。故障写的原 HEAD 上游200被门控后，同 mount namespace 内的有界助手
只分配本例 cache 下自己创建的填充文件，最多64MiB；真实 fallocate/write 直到 errno28，
并记录 statvfs 可用块耗尽。随后释放原200，native WAL/publication 在真实空间不足下继续。

必须有绑定正式 daemon PID/TID 的实际文件 syscall ENOSPC 证据；助手自己的 ENOSPC
或 `df` 不能代替。使用外部 owned strace 观察原 daemon，固定只记录文件路径、fd、
syscall、返回码及时间；write/pwrite/writev 参数用 raw 地址，禁止记录数据库/凭据正文。
fd 必须由实际 open/dup/close 关系绑定到本例私有 SQLite/WAL 文件，不能接受无关日志写满。
HTTP 应返回带原 receipt 的 `COMMITTED_BUT_UNAVAILABLE`，或在原 deadline 内形成明确
UNKNOWN；两者分别计数，均须冷 lookup 到同一个原 Committed 结果。禁止换身份重试。

### 5.3 `enospc-cold-image`

新 victim 空 cache 先请求 Open；第一条实际 chunk GET 到达 gate 证明 ImageBuilder 已
创建原私有目录/空文件。此时由 owned filler 实际占用可用块，再释放该 chunk GET。
不能在 Open 前填满目录而只得到 mkdir 失败。正式 daemon 的 ImageBuilder 文件写入须出现真实 ENOSPC，
Open 返回原错误且不写 HEAD。清理完成后以一个不同 scope 的 4 KiB 冷恢复验证 permit
已经归还；原失败调用不得仍持有恢复资格。随后整个 victim 退出、所有 cache 消失，新的
空 cache daemon 完整恢复原32MiB库和17个原ACK。填充文件在探针前明确删除并核对空间
恢复；不能把调大挂载或内存预算当作同例成功。

### 5.4 每例通用恢复证据

kernel/systemd 的原始退出、所有 owned 进程/助手结束、原 mount namespace 与 cache
实例结束、cache 路径不存在或 namespace 销毁、全新实例/空目录、S3 exact GET 重新
下载闭包、最终强读及原身份 lookup 必须按序同时成立。代理、后端、Node、注入助手和
daemon 的资源分别记录。原 daemon 用 pre-exec /proc/self 目录 fd 与 nonce 证明，
不直接假定父进程 Popen.pid 可在另一 namespace 的 /proc 下采样。

## 6. 默认 10 GiB 是固定实际 CI 工作

新增独立 `.github/workflows/resource-recovery.yml`，在 pull_request 和 main push 上
定义 `capacity-gib1`、`capacity-default-quota`、`recovery-permits`、`daemon-resource-faults`
四个 job；default-quota **不是**输入默认关闭的 workflow_dispatch，也不是 tiny/smoke 别名。
capacity 两 job 分别调用原 object-network release build 和未修改的 object-capacity runner；
daemon 两 job 使用原 object-service release build。所有 action、Rust 1.90.0、Node22.16.0、
SeaweedFS4.51归档摘要沿用仓库固定版本，版本/构建源码/二进制与native archive独立归档。

default-quota 启动要求 **64 GiB 实际可用空间**，运行保留原4GiB磁盘保护；整个实际
profile上限10800秒，job上限240分钟。gib1启动16GiB、实际上限3600秒、job120分钟。
不删除宿主已有SDK、缓存或其它工作目录来伪造空间；只创建/清理本 job 自己的路径。
普通 ubuntu-24.04 runner 若缺少足够空间或内核权限，必须在构建/实际加载前写明
`NOT_RUN`、实际 statvfs/权限证据并非零退出，保留artifact；不得自动缩规模、放宽预算、
只执行 config check、沿用历史证据，或在成功 step 中吞掉缺环境结果。
拥有足够资源的 runner 标签/池是部署输入；未提供时不虚构该池存在。

10GiB必须实际达到2,621,440个4096-byte页，主体为超过9GiB独立随机BLOB，仅至多64个
真实小表补尾部；满额同尺寸UPDATE成功、额外页分配DiskFull且原HEAD/Manifest不变。
全部计算进程、所有计算cache消失并重启四个原后端后，对每个ACK receipt/原encoded
result和每行64KiBBLOB独立哈希逐项核对。原超配额Request仍为Unknown，失败表不存在。
gib1保持原39次业务attempt及38ACK+1原UNKNOWN查证的历史固定合同，以原输入实际
重算；default-quota的最终行数/批次数由真实页边界算法决定，不抄历史363ACK数字。
新oracle独立验证固定步进、32MiB批上界、尾部≤64、全量集合和唯一超配额attempt，
不信任runner summary的计数或 passed 字段。
旧容量代理保留全部请求/响应的长度和hash，未保存所有对象正文；新审计不能据此宣称
独立重建了完整S3对象图。结束并确认全部owned进程退出后，以独立SQLite只读访问已
闭合的恢复镜像，做完整integrity_check并重新计算每行BLOB哈希；期望集合仍来自调用前
输入与原ACK。镜像前后完整hash、原sidecar闭合状态、读取范围和逐行清单另外归档，
镜像不用于执行恢复、不提交进Git；若公共证据不包含该大镜像，离线复审限制必须明示。

## 7. 独立证据、分母与负控制

每次运行创建不可覆盖的新目录：计划/spec、完整fixture源归档、正式构建收据、原
config的非秘密字段、输入/Request账本、SDK原请求/响应/错误、S3 request/response配对、
gate时序、systemd/cgroup/mount/strace原文、进程/缓存生命周期和100ms资源轨迹。
原JSON禁止重复键、非有限数字和截断行；64位身份与时间保持十进制字符串。
凭据、Authorization、签名、私有配置、数据库/后台卷不进入公共artifact。

oracle不导入runner或生产codec/SDK；可读冻结spec及独立格式reader，逐项核对当前
源码与归档原字节。业务期望值只能从执行前输入与已观察原ACK/已查证原UNKNOWN推导。
不能从恢复数据库反推期望，也不能删掉失败请求。所有原attempt、额外管理调用、实际
HTTP/S3次数/全部body字节、拒绝、超时、原UNKNOWN、已查证结果分别给出分母。
inclusive timing或controller summary不构成授权、资源持有或提交事实。

固定负控至少覆盖：删原请求/慢响应；改Request/随机原结果/一行BLOB；超额恢复触碰
payload或创建image；短control在release后才完成；热读
偷偷恢复；permit未归还；修改恢复/内存/磁盘预算；helper替代daemon；伪造OOM或混用PID；
未触发group OOM；只有filler ENOSPC；ENOSPC来自无关fd；HEAD前后切点混淆；丢失原
UNKNOWN或重放Execute；旧worker ID复用；残留cache/owned进程；错误binary/native/source；
漏采样/填0；默认10GiB缩规模、稀疏/重复BLOB、遗漏尾部/超配额请求、漏核对一个ACK。
正控改变全部无权威summary而结论不变，并接受S2确实存在但受界的前置元数据GET。
语义负控同步修复外围hash/序号，必须命中指定语义规则；不能只因无关结构错误而通过反例。

## 8. 实现顺序及退出

本设计/spec先提交。随后实现新目录的bounded runner/proxy、SDK probe、owned unit
launcher和压力注入、原始采集、独立oracle、定向controls及独立CI；不移入产品逻辑。
先以明确 `SYNTHETIC_NOT_ACTUAL` 的结构单元核对审计器及负控制，完整actual oracle必须
拒绝合成记录；不运行诊断缩规模后给正式profile盖章。最终冻结新候选，再分别执行四job。
任何超时、OOM未发生、ENOSPC未命中、空间保护、observer错误或未清理进程都保留失败。

缺少AWS账户/区域/资格、设备冷启动环境或业务数字SLO时，对应项始终NOT_RUN；本地
四job通过也不能填写 production_slo_passed=true。源码/实验/预算变化后新建证据并重跑
受影响合同。阶段性提交和PR由父任务管理；未经另行批准不合并、不发布。
