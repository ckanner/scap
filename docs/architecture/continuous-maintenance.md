# HEAD10：可恢复的持续维护与完整成本账本

状态：**HEAD10 生产实现草稿；单位验证进行中，真实维护合同 NOT_RUN。** 首版设计
与独立模型基线为 `57a9e4d`，设计已先行提交；后续生产源码须单独冻结和验收。
已验收的格式基线仍是 `initial_head_format=6`、`supported_head_formats=[6,7,8,9]`；
本 PR 的 HEAD10 类型、原意图与各 typed 阶段是待验收的新能力，创建格式仍为 6。
本文不认证 AWS Standard、生产 SLO、长期成本收敛或连续历史/PITR。

本方案承接[当前 R4 目标](../engineering/status-2026-11-30.md)，复用
[HEAD6](head6-compaction-gc.md)、[终态退休](terminal-storage-retirement.md)、
[S1/S2](retained-snapshot-restore.md)和[owner controller](owner-controller-v2.md)。
HEAD10 只增加维护协议。连续历史及时间选择由后续 **HEAD11** 独立设计；后者必须
继承本维护字段及保护规则，不能提前把 HEAD10 称为 PITR。

## 1. 要交付的完整能力

在明确授权的有限 Scope 集合中，操作者可以配置满窗口关闭、受管保留点、物理复制、
退休世代清扫与 owner 激活协作。任意 controller 进程及其本地目录全部丢失后，
新进程从 fresh HEAD 恢复**同一个已接受意图和同一分页位置**。既不重新执行 SQL，
也不需要操作员从日志抄回一个可能已丢失的首次管理请求。

完整交付同时包括：

1. 当前容量、保留量、满窗口及维护状态的准确、只读管理视图。
2. 每次首次意图的持久化、相同意图的有限阶段推进、明确取消及策略变更围栏。
3. 对既有 CopyPlan/SweepCheckpoint 的原样接续，包括新旧 controller 竞争。
4. 多轮、从起点公平重扫的 GC 游标；空页和全 Missing 页也有持久进度。
5. 与 owner 共用的进程预算和调度，以及 compaction 后重新激活的可观察出口。
6. 原 ACK/UNKNOWN、原结果、取消屏障、active/retained roots、缓存全失恢复和完整成本证据。

一个 `while` 循环、一次人工 compaction 或仅能报告 `InspectOnly` 的进程不满足上述
交付。自动维护缺省关闭；自动化对普通用户结果保留期的影响属于显式政策，不是隐藏默认值。

## 2. 已有实现与真实缺口

| 已有入口 | 可以直接复用的语义 | 本片真正新增的部分 |
| --- | --- | --- |
| [Window::full](../../crates/scap-object/src/format.rs)、[close_full](../../crates/scap-object/src/lib.rs) | 数量满，或剩余字节不足以承诺最大结果；保留当前及两个完整闭窗 | 管理状态投影；满窗口调度；持久原意图和 serial 围栏 |
| [reclamation.rs](../../crates/scap-object/src/reclamation.rs) | 完整 CopyBasis、原帧复制、sealed/promote/abort、原 ETag GC batch、最多 32 项 | 跨调用编排；同 HEAD 原子推进的轮次和 frontier；首次调用丢失后的恢复 |
| [storage.rs](../../crates/scap-object/src/storage.rs) | `1 <= g <= M && g != A && g != T` 的退休证明；终态允许最终 A | 公平重新访问旧代；世代数量和扫描成本的运营界限 |
| [snapshot.rs](../../crates/scap-object/src/snapshot.rs) | 显式准备、capture、proof、release、bounded retained roots | 受管点的明确所有权、按提交顺序保留的政策；不动其他人的点 |
| [owner controller](../../sdk/node/src/controller.js)、[fleet](../../sdk/node/src/controller_fleet.js) | 原 descriptor、未知结果处理、guarded target、有限 routes、共享 owner tick 资源 | 与维护共用同一个预算池；激活优先窗口；维护状态互锁 |
| [GC transport](../../crates/scap-object-store/src/gc.rs) | 独立授权、后台配置检查、typed Missing、原 ETag 条件 DELETE | 多轮原始请求/字节/永久记录的成本审计 |

HEAD6 的迟到 PUT 后重扫、迟到 DELETE、32 项 checkpoint、跨保留窗口的原结果，
以及 S1 的多个 retained roots、COPY/GC 后缓存丢失、最后保留点释放才可终态退休，
已有专门测试。新测试验证**组合后的新不变量和新故障窗口**，不把这些原实现重写到实验中。

## 3. 持久状态放在哪里

### 3.1 两种候选的比较

| 选择 | 优点 | 必须处理的问题 | 结论 |
| --- | --- | --- | --- |
| 独立 controller S3 对象，以自己的 CAS 存策略/游标 | 可不扩 HEAD；调度器容易恢复本地知识 | 与数据库 HEAD 不是同一原子域；无法撤销已经排队、尚未首次派发的旧管理请求；动作和游标之间还有第二个丢响应窗口 | 可以缓存调度知识，不能充当本版数据库操作授权或完成证明 |
| HEAD 内有界维护 slot | 策略、意图、原 plan/batch 与游标在一个 exact HEAD/ETag 上排序；旧请求有永久 guard | 扩格式；所有构造器和消费者必须验证并保留；每次进度发布消耗 HEAD CAS | **采用 HEAD10** |

具体反例：旧 controller 持有 `closeFull(expected_revision=7, nonce=n)` 尚未派发；
独立 journal 已 CAS 到关闭或另一政策，但 HEAD 的业务 revision 仍为 7。随后旧请求
首次到达服务器，会重新读取 HEAD，并且可能合法关闭窗口。即使中间有技术 GC 把 S
从 20 推到 23，也没有改变 R=7。检查 journal 后再调用旧 API 同样存在检查到使用的
窗口；用时钟、客户端 abort 或“原进程已死”补不上这条围栏。

`snapshot_release(ref)` 也没有原期望 S；仅在 pending 时阻断旧入口不够。HEAD10
一旦接受，相关旧式入口必须**永久拒绝**，关闭自动维护也不能重新开放它们。

独立 S3 journal 若再增加 HEAD token、同 HEAD 原子完成记录、原候选 fencing 和
跨两个 CAS 的恢复协议，已不再是较小实现。首版不同时引入两个权威状态机。

### 3.2 HEAD10 的固定字段

HEAD10 保留 HEAD9 的全部字段语义，并新增必填 `maintenance`。既有 HEAD6–9 必须
完全省略它；不能靠缺字段默认值让旧代码接受新协议。首次显式 configure 升级为 10，
之后不得降级。新建数据库仍保持原初始格式，未 configure 时无自动维护。

下列是逻辑结构，实际 strict codec 在实现前冻结；所有 u64 wire 值使用规范十进制字符串：

```text
maintenance = {
  policy_epoch, policy, policy_digest, enabled,
  issued_through,
  pending: null | { intent_serial, policy_epoch, intent_hash, kind, phase, original, reference },
  last: null | { intent_serial, policy_epoch, intent_hash, kind, terminal_serial, outcome },
  progress: {
    closed_through_epoch, captured_through_epoch, compacted_through_epoch,
    snapshot_attempts, activation_attempts, need_activation,
    gc: { round, through_generation, generation, after, at_round_end }
  },
  managed_snapshots: [exact SnapshotRef]
}
```

`policy` 至多 4096 bytes；完整 maintenance slot 至多 **32768 bytes**，包括最多 64 个
完整受管 ref。HEAD 仍受原 **256 KiB** 总上限约束，不提高它；预留清理空间与最大合法
HEAD 的编码须单位测试验证。不能把 32 KiB slot 说成整个 HTTP 响应或进程 RSS 上界。
CopyBasis、SweepCheckpoint 不在 slot 内复制一份，pending 只绑定其原完整身份及阶段；
原输入只有有界枚举、计数、hash、snapshot ref，不保存 SQL、URL、凭据、任意 key 或 body。

核心不变量：

- 每 Scope 最多一个 pending；`intent_serial` 是接受意图后的 S，且不大于
  `issued_through <= head_serial`。相同 Scope 的 serial 永不复用，policy 也不能清零它。
- policy_epoch 严格递增。pending 保留其接受时的完整政策承诺；任何新意图只接受当前
  policy_epoch。重配不把旧意图解释成新政策授权。
- 完整 IntentRef 为 `{policy_epoch,intent_serial,intent_hash}`。hash 采用独立域分隔
  `SCAPMAINTENANCE1`、NUL、完整 Scope/serial/政策/kind/规范 original 输入；不能只按
  S+1 认领。两个 controller 在同一 S 选择不同合法动作时只接受一个 first winner；
  loser 的原 UNKNOWN 不属于 winner。observe/SDK brand 先比对完整原请求及 reference。
- pending 与其原 CopyPlan、SweepCheckpoint、snapshot input/ref 必须一致。不存在
  “storage 的动作已推进，维护 cursor 还未推进”的合法发布构造器。
- 当前 A、当前 T、当前数据根、全部 retained windows 和全部 retained snapshot roots
  沿用原闭包保护。策略不构成允许删除 protected root 的新理由。
- `managed_snapshots` 是当前 live snapshots 的 exact-ref 子集。只按 label、creator
  或同名最新点推断管理归属均不合法；release 同时从两处删除同一个完整 ref。
- ordinary SQL/ACL/quota/owner/restore 等不拥有这些字段；保留或按明确的维护 guard
  拒绝。terminal seal 后允许改变的新增内容仅为维护政策/进度/清扫记录；A/M/R、原
  tombstone、owner 历史和 terminal serial 继续不可变。
- 首意图 admission 为至少一次取消/清理保留 S 空间；多阶段动作还按实际最大完成
  路径预留。允许的 ACL 等插入动作不得耗尽最后清理空间。R、epoch、policy_epoch、
  round、累计尝试数均 checked；不能 wrapping、saturating 或重置后继续冒充同一历史。

`last` 只保留最近一个已观察到的管理终态，不是永久管理 ACK 日志。旧 receipt 被替换
以后返回 `HISTORY_UNAVAILABLE`/过去 UNKNOWN；`issued_through` 与持久 policy_epoch
仍永久关闭旧意图的未来效果。业务请求、原结果和取消屏障继续由原请求索引提供，不能
借这个有界管理记录缩短或伪造业务结果合同。

## 4. 政策与默认行为

进程配置只选择有限 Scope、可信 endpoint/worker registry、凭据来源和本地资源上界。
数据库当前 ADMIN 通过显式 API 接受有界政策；政策不包含秘密和服务器提供的路由。
新进程 fresh 读到它后仍须核对本地允许的 Scope、authority、principal 和资源上限。
同一原 Scope/政策可由多个 controller 执行，唯一效果来自 HEAD CAS，无须 controller leader。

全部自动模式缺省 false。操作者需明确给出以下值；本文的实验值不成为生产默认值：

| 政策部分 | 精确含义 |
| --- | --- |
| `close_full` | 只关闭按 `Window::full` 真正已满的窗口；不改变现有 retention 配额和三个窗口规则 |
| `capture_every_closed_windows` | null 表示不自动捕获；正整数表示在相应满窗关闭前，捕获此时已提交的完整根 |
| `keep_last_managed_points` | 按 capture_serial 保留最近 N 个本协议受管点；不是 N 天，不释放其他点 |
| `compact_every_closed_windows` | null 关闭；正整数按 durable request_epoch 进度触发，不凭本地 tick 次数计算 |
| `gc`、`sweep_interval_ms` | 显式开启已有 GC 能力；间隔只控制调度成本，不证明对象年龄或无在途写入 |
| `owner_policy_digest`、`activate_after_compaction` | 固定已批准 owner 政策；维护本身不能发 SQL、复用 worker incarnation 或选任意 endpoint |
| `max_allocated_generations`、`max_snapshot_attempts`、`max_activation_attempts` | 本政策允许的新历史成本界；达到后报告明确 `POLICY_LIMIT`，不能隐式扩预算 |
| `step_timeout_ms`、`recovery_timeout_ms`、每 tick 调用/字节预算 | 不超过服务与共享 fleet 上限；一个 attempt 不因状态阶段变化延长绝对期限 |

count-based 保留必须在用户接受之前说明：连续关闭窗口会使旧 request_epoch 退出结果
索引。UNKNOWN 客户端必须使用原 request lookup/cancel；维护不会为了替客户端查证而
执行 SQL。业务需要的查询窗口、最久断连时间、保留天数及 RPO 需另行决定。这里不声称
三个窗口等于某个时间长度。

自动 capture 后再释放超出 N 的旧受管点。configure 须检查至少一个新点的数量余量；
每次 capture 仍检查实际 gross bytes 与 snapshot_limits。没有余量时阻断捕获并报告，
不能先悄悄释放一个旧点来取得空间。当前 A、未释放点、CopyBasis 都保留完整保护。

`captured_through_epoch` 只表示已成功捕获的**满窗关闭前边界**。Capture accept 从原
窗口派生 `trigger_epoch`：真实 `Window::full` 时为当前 epoch，否则必须 null；完成
时只有非 null 才原子推进该进度。显式在半窗提前 capture 仍产生正常受管快照，但不
消耗后来满窗的自动捕获资格。自动 close 在当前 cadence 已到且这个满窗尚未被捕获时
必须阻断；不能只依赖本地 controller 恰好先选择 capture。进度留在同 HEAD，重启后
也不会因重抓同一满窗永久阻止 close。

## 5. 管理状态与 API

### 5.1 `maintenance_status`

新增 metadata-only、当前 ADMIN 的 fresh exact HEAD 投影，独立于普通 `status` DTO，
保持旧 SDK 严格 schema 不变。可查询 Ready、Maintenance、Deleted；不打开 SQLite，
不 LIST、不读 payload、不把 ETag 或对象 key 发给客户端。

它返回完整 Scope、R/S、lifecycle、owner/pending 摘要、A/M/T/terminal、retention 与
当前窗口的 epoch/count/result_bytes/`full`、最多三窗的数量/字节、live 和 managed 点数/
gross logical bytes、政策和 pending 原输入、原 plan/batch 摘要、durable cursor、累计
尝试数及 reason。`full` 直接复用生产 `Window::full`，包括最大结果预留，不能只比较 count。
不导出推测的提交墙钟。读取无自动配置或变更副作用。

元数据可读不等于 Deleted named 库有退休授权。真正 `retire_named_storage` 仍须从原
Creation/删除或取消 proof 构造现有 `VerifiedDeletionSource`；名称后来复用、ForeignOccupied
均不能提供 losing Scope 的 final-A 清扫权。最终活动世代的 seal 只接受 explicit
RetireStorage 决定；`gc=true` 不扩大成这项授权。Deleted 尚未 seal 时，自动 controller
报 `BLOCKED_NEEDS_RETIRE_DECISION`。管理员先接受携带原 direct/named 删除身份的
持久意图后，新 controller 才能接续同一意图，完成 seal 并公平清扫；不必从本地日志
找回丢失的首次退休命令。

### 5.2 封闭的新入口

| API | 原始条件与作用 |
| --- | --- |
| `maintenance_configure` | 当前 ADMIN、原 expected S/旧 policy_epoch、完整新政策；仅无 pending/owner pending 时接受。首次升级可显式绑定并收养当前 plan 或 batch |
| `maintenance_accept` | 原 expected S、policy_epoch、固定 kind；服务从这个 fresh HEAD 派生并原子保存完整 intent，不能接受任意 root/key/ETag。自动 kind 须满足当前政策 |
| `maintenance_advance` | 完整 IntentRef；fresh 核验当前同一 pending，至多推进一个有界阶段。返回 observation，不重放首次 accept |
| `maintenance_pause` | 原 expected S/policy_epoch；同 HEAD CAS 关闭新意图 admission，已有意图保留，后续只接续该固定意图或取消 |
| `maintenance_cancel` | 原 expected S、exact pending ref；同 HEAD CAS 关闭原 intent 的未来效果，按下文清理其 plan/batch。不能把取消解释成过去未发生 |

普通自动 controller 只可调用 status、上述受管入口及既有 owner 白名单；没有 execute、
query、任意对象端口。显式管理员单步操作也通过新 guard 接受一个 typed intent；policy
关闭不禁止当前 ADMIN 作出新的显式决定，但旧 controller 请求不能自动变成显式 override。

一旦 HEAD10 存在，legacy `close_full`、snapshot prepare/capture/release、compact 和
GC mutation 入口对该 HEAD 永久失败关闭。读与历史 inspect 保留。生产实现应抽取原
私有算法和验证 capability 供新入口复用，不能通过先调用旧 mutation 再写维护 journal
实现。服务 wire、SDK、CLI、所有 HEAD 构造器、目录与独立原件判定器一起升级。

同一 effect 的已 invoke 候选永久绑定它原 exact GET 的 ETag。`advance` 是新的协议阶段
尝试：只有 fresh HEAD 仍显示相同 intent 与允许 phase，才可基于这个 fresh base 构造
自己的候选；它不能给内存中的旧 candidate 换 ETag，也不改变旧 RPC 的 UNKNOWN 结果。

## 6. 每类意图如何完成

| kind / 阶段 | 必须持久化的原输入 | 有界推进与原子完成条件 |
| --- | --- | --- |
| CloseFull | 原 request_epoch、完整当前 window、retention、派生 nonce | 建新空索引；同一次业务 HEAD CAS 旋转窗口、推进 epoch、更新 closed progress 并结束 intent。R/transition 按原规则推进 |
| Capture | 专用 creator、operation=intent_serial、原 R/S、label、完整点及政策 | 首次 descriptor PUT 前已有完整 input；按原 immutable prepare/exact readback/capture 验证；capture CAS 同时把 exact ref 加入 managed 集合并结束 intent |
| Release | 一个确切受管 SnapshotRef，不使用 label 重新解析 | 保全原 accepted-snapshot proof 后，release CAS 同时移除 live/managed ref 并结束 intent；proof 不是删除对象授权 |
| CompactBegin/Copy/Promote | 原 CopyBasis、source/target、plan serial 及触发 epoch | accept 与分配 plan 同 CAS；COPY 沿原完整闭包和预算，完整验证才 Seal；Promote 切 A、清 plan、更新 compacted progress、置 need_activation、结束 intent，同一次技术 CAS |
| OwnerActivate | 完整 owner activate-only input，target 固定为当前 owner；原 owner policy digest | owner_prepare 前 reserve 一次 activation_attempt，并以接受后的 S 派生原 operation/input；原 Claim/Active 保留维护 slot，Active CAS 同时完成相同维护 intent。不是直接返回历史 Active marker |
| GcPage / Discover | 固定 round/M_cut/generation/after；原下一页位置 | 原 LIST 和 exact inspect 最多 32 项；非空候选的 checkpoint 与 intent phase 同 CAS，未授权 DELETE |
| GcPage / Dispose | 同一 batch serial、原完整 key/hash/ETag/disposition | 沿原 fresh checkpoint 条件删除；确定 disposition 先持久化并 exact 观察；clear checkpoint、推进 cursor、结束 intent 必须同一次 HEAD CAS |
| GcPage / Empty | LIST 页虽为空或候选全 Missing，但原输入仍固定 | **仍做一条 HEAD CAS** 持久 next_after/exhausted 与完成记录；不能沿用现有 gc_prepare 的“无 checkpoint 所以不写 HEAD”作为新游标证据 |
| RetireStorage | explicit 决定中的原 direct Scope 或经核实的 named Creation/删除证明 | Automatic 首次 admission 拒绝；既有 exact pending 可接续；有 retained points 时失败关闭；seal 和受管完成记录同 CAS |

Capture 和 OwnerActivate 的 `original.expected_head_serial` 是**accept 后的 S**，不是
accept 前的 S；operation 同样固定为 intent_serial。descriptor 的 admission body/ETag
来自实际接受后的 exact HEAD。prepare 的 immutable PUT/readback 不再单独写一个 HEAD
“prepared”阶段，否则会自行废掉 descriptor 的原 admission。重启从固定 identity 精确读取
并核对 descriptor；首次 capture/claim 在同一原 admission 上竞争。ACL 或其他合法更新
已经废掉 admission 时，明确取消这个 intent，再作新决定，不替换旧 descriptor 的 base。

Copy 的本地遍历 cursor 仍不是完成证明。重启的新 COPY attempt 从当前相同 CopyBasis
重新验证闭包，已有目标 immutable 只在 exact readback 后复用。首版没有新增“磁盘
半拷贝恢复”；大库若无法在固定恢复预算内完整完成，报告 LIMIT/期限不足，不能偷偷
扩大原 attempt。默认 10 GiB 容量和完成预算仍要相应 CI 实际证据。

CloseFull/Capture/Release 的短 intent 在需要固定根、窗口或 descriptor admission
S 时阻止冲突写入和根变更；查询与已确定原结果读取按现有权限继续。ACL 撤权始终可以
优先发生，它可使该 intent 的原 admission 失效；此时必须取消/终结这个固定 intent，
再接受新的政策决定，不能更新旧 input 的 R/S 或 descriptor。阻塞时长和恢复预算计入实际。

GC 只涉及永久退休代；可以保留既有普通写可竞争 HEAD 的规则。每个 GC attempt 的
对象删除 authorization 和原 ETag 不因 SQL/ACL 推进而扩大。cursor CAS 失败不能提前
对外报告该页已完成，新的同意图推进只处理 still-pending checkpoint。

### 6.1 已有 pending 的接续

首次 configure 可由 ADMIN 显式接受 `adopt_current`，绑定 fresh HEAD 上唯一原
CopyPlan 或 SweepCheckpoint，完整输入仍留在原权威字段中。升级的同一 CAS 安装
新 intent、policy 和 HEAD10 guard。后续进程不需要原本地命令。

无法识别的 plan/foreign managed identity、相互矛盾的 descriptor、目录来源不足，
必须具体报告并停止相应 mutation。已有 owner pending 先走原 owner resume/abort，
不能借维护升级取消它；升级前的新旧 API 原候选由原 ETag 竞争，升级成功后新请求
只能走新 guard。原 legacy UNKNOWN 历史继续 UNKNOWN，接续结果不是它的 ACK。

### 6.2 取消不丢失安全闭包

- 尚未产生业务效果的短 intent：清 pending、保留完成为 cancelled、推进 S。迟到
  immutable descriptor/index PUT 只可能成为计费 orphan；旧 HEAD publication 已被 fence。
- Copying/Sealed：同 CAS 清原 plan、保留旧 A、target 永久退休、owner inactive。
  晚到 target PUT 仍只写旧 target；下一轮扫。不能把 abort 解释成目标从未有对象。
- GC：取消可以清当前 checkpoint，但明确记录 `cancelled_past_unknown`，不把 Pending
  填成 Applied；cursor 不前移，下一次从同 frontier 或代起点重新观察。已 invoke
  DELETE 仍只拥有原退休 key/ETag，晚到也不影响 A/T。
- Capture 已经接受或 Release 已经生效时，effect 与 terminal record 同 CAS，当前已无
  这个 pending；取消返回当前观察，不伪造“该效果被撤销”。
- OwnerActivate 的 descriptor 尚未 accepted 时，清维护 intent 的原 HEAD CAS 会 fence
  原 Claim。已经 Claimed/Cancelling 时，先按原 owner_abort 完成原终态，再同该终态
  发布结束维护 intent；不能只抹掉维护字段留下仍可激活的 accepted owner 计划。这个阶段
  pause 返回 `OWNER_PENDING`；cancel 可显式带 `pause_after=true`，在原 owner abort 的
  R+1/S+1 CAS 中同时关闭新 admission，不能另插一条 S-only pause。
- 终态存储屏障没有取消。当前 pending 若在它之前可取消；terminal 一旦发布保持原不可逆语义。

暂停、取消、policy configure 都推进同一个 S。取消后才可接受不兼容新 policy_epoch，
绝不重用 intent_serial、managed identity 或已分配 target。保留旧 live managed refs 时
必须显式继承 exact refs，或在原授权下逐一 release；policy 变更不隐式删除保留点。

## 7. UNKNOWN、首次派发与跨进程恢复

controller 每次尝试保留 immutable request body/ref 和原绝对 deadline；网络适配器
每次最多发一个 POST，不自动重试。失去响应后先做 fresh `maintenance_status`：

| 实际观察 | 可做的新决定 | 不能声称 |
| --- | --- | --- |
| exact 同 pending/ref/phase | 新一次 advance 同一 intent，或明确 cancel | 原 RPC 曾返回成功；原 intent 未执行 |
| exact last terminal/ref | 报告当前终态证据；按政策决定下一 intent | 原客户端收到了 ACK |
| 当前 S 已超过原 admission，原 intent 不再 current/last | 旧首次效果已被 fence；保留过去 UNKNOWN，新观察当前状态 | 旧操作 NotApplied；以新 S 重发原 accept |
| fresh HEAD 仍等于原 admission，但没有 intent | 尚不能区分未派发与在途；允许同一 deterministic original accept 竞争相同首次条件，或发明确 fence/cancel-admission | 换 kind、policy、nonce 或 identity 作为原调用的重试 |
| S3/权限/记录不可得或矛盾 | 有界退避或明确 blocked；无 mutation | 通过 LIST、本地日志或等待时长恢复操作权 |

相同 proposal serial 下若实际 first winner 的 kind/original/hash 不同，报告
`OTHER_FIRST_WINNER`，不把它作为原 accept 的完成。自动 controller 可以在 fresh 核验
同一已批准 policy 后明确收养实际 winner 的完整原输入；不能给 loser 的 SavedInput
换 hash 或 brand。尚未拿到服务派生 hash 的 UNKNOWN 保存逐字原请求，先比较该请求
所有字段及原 admission S，再以实际 canonical original 建立新的 continuation capability。

最后一行之前的“同一 original accept”不是 HTTP 自动重试：它是当前 ADMIN 在 fresh
原 base 仍相同条件下，明确继续**同一个 intent 身份与逐字原输入**的新协议尝试。
首次意图 ID 固定为原 S+1。两个请求最多一个 CAS 接受；另一个看见 exact intent 后只
报告观察。若 API 要取消尚未观察到的首次 admission，必须对原 exact HEAD CAS 发布
一个持久 skipped/cancelled admission marker，从而推进 issued_through/S；只清本地
队列或返回 NOT_FOUND 没有这种能力。该 `cancel-admission` 是 `maintenance_cancel`
的严格独立 tagged input，不能在当前 S 已变化后另写一个新围栏声称旧调用未发生。

跨进程恢复不从某个历史 receipt 重新构造 mutation brand。只从当前 HEAD 内的原 input
及 still-current phase 构造新的 resume capability。actor/HTTP 超时不撤销服务已 invoke
的对象操作，也不提前返还原 native/recovery/response 资源。资源实际结束才退款。

## 8. 公平扫代、迟到 PUT 与保留点

GC 一轮开始时持久固定 `through_generation=M_cut`；从 g=1、after=null 逐代处理。
一页最多 32 项，一 tick 只推进一个阶段。当前 active/target 只能经 fresh HEAD 证明
受保护而跳过；跳过也明确推进 cursor。已中止 target 可能 **大于 A**，必须包含在退休集合。

每个代的 exhausted 只结束当前遍历。到达 M_cut 后持久增加 round，下一轮重新固定
当前 M，从 g=1/after=null 开始。不得为曾空的 prefix 写永久“已经清空”标记，不能只
扫描 `g > last_swept_generation`。旧 PUT 可能晚到上轮已扫过的 hash 前面；新轮才能发现。

本协议只保存一个当前 frontier，没有随 M 增长的 per-generation map。公平性条件明确：
每个退休代只有有限个旧在途操作，后端最终可用，单个 bounded phase 最终可完成，
调度/CAS 最终有机会成功。每轮 M_cut 有限，且轮次不跳过代，因此每个固定退休代会
重复从起点访问。对无限新增迟到对象或持续无法成功 CAS 的历史不许承诺固定清空时限。

保留点只按明确 capture_serial/sequence 边界管理；Result.data_root 和 restore provenance
不是持续历史的额外保留边。COPY 必须携带当时所有 live snapshots；释放之后，下次
复制可省去已无引用的旧数据，但任何依然 active/retained 的根都不能因“超过周期”删除。
真实合同至少在同一当前 A 内保留两个不同根，回收前一个 A，并在本地目录全失后分别恢复。

## 9. owner 激活、预算与调度公平性

Promote/Abort 后设置 durable `need_activation`。在 Ready/inactive 状态，禁止先开始
下一次 compaction 或安装新 sweep，把 owner controller 留在永远被维护阻断的循环中。
controller 先给已批准 owner policy 一次推进机会；已 accepted owner plan 继续原阶段，
未知 policy/route、权限不足、worker rank 耗尽报告具体 blocked，不借维护选新 owner。

既有 owner_prepare/claim/resume/abort 的原 descriptor/ETag 协议保留。它们的 HEAD10
构造器只在允许的 maintenance phase 中执行并保持 slot；owner pending 与 copy/sweep
不共存。受管 activate-only 在 prepare 前先持久 reserve 身份/成本；owner Active 的 CAS
同时结束匹配的维护意图并清 need_activation，但不伪造 native Session 句柄。其他已批准
V2 owner 操作仅在维护 pending=None、实际合法原 Active publication 将当前 Ready HEAD
从 inactive 推到 active 时，于**同一 sealed owner capability 的 CAS** 清 need_activation。
不增加 S-only reconcile 操作，不从 status 或历史 Active marker 推断；不改 enabled、
不生成维护 receipt、不计入维护 activation_attempt，其成本仍单独记在 owner 域。
CAS 冲突/UNKNOWN 不得本地提前清持久标志。旧策略下未接受的 owner descriptor 继续由原完整 admission
S/ETag/hash fence；policy 变更不能直接改写它。

owner 与维护使用**同一** fleet admission/transport/recovery 池，不各自创建一个“全局
最多 1 个恢复”。首片沿用现有上限：128 个 lifetime Scopes、256 个 lifetime worker
incarnations、合计配置历史 64 KiB、8 个全局 tick、每租户 4 个、全局 1 个 recovery。
每 Scope 只有一个归属明确的 tick；每 tick 最多 8 个 HTTP、1 个 mutation phase；
请求 16 KiB、响应 64 KiB，普通 tick 30 秒，recovery 不超过原 1800 秒硬界。

已 accepted intent 的恢复、需要激活的 owner 和新后台维护分别排队，采用有限 Scope
round-robin 与固定轮流授予，不采用可被持续新故障占满的无限高优先队列。同一 Scope
先完成 pending 或需要的 owner 激活；inactive 的等待不会占 recovery permit。跨 Scope
在连续两个成功 recovery grant 机会内，各有 eligible 工作时至少给 owner 和维护各一次；
进程内只有最后报告，不能每 tick 无界追加 Promise/数组/事件。

活跃数据的满窗关闭可以优先解除 admission 阻断；在两个可开始后台动作的机会间不得
无限重复“仅观察”。COPY 一旦开始按原 fixed deadline 完成或失败，不强行中途让出
native/context 归属。所有公平性是**成功 grant/完整 bounded attempt 的次数边界**，
不是后端停机时仍保证几秒 RTO。多 controller 进程的本地池不能称为整个部署的全局硬限额；
服务既有 intake、actor 和 recovery semaphore 仍约束实际执行。

policy 中的运行间隔用单调时钟作当前进程调度；重启丢失这些定时器不损失持久 cursor。
不把本地墙钟写成提交时间，也不把退避当 lease。动态 fleet reload 仍须停止接纳、join
原 tick/实际网络资源后再换配置；不能用 HTTP timeout 作为物理工作已结束的证据。

## 10. 完整成本必须怎样计数

### 10.1 三类库存与所有原请求

每次 quiescent 边界独立分类以下库存，并分别记对象数、实际字节和新增/删除量：

1. 当前 A、Copy target、全部 retained roots/请求窗口可达的 payload 闭包。
2. 退休代中的 backlog/orphan，包括迟到 PUT 和中止的高代号 target。
3. 永久 HEAD、Catalogue descriptor/name/control/proof、owner descriptor/proof、snapshot
   descriptor/proof、restore completion，以及无法归为 payload 的未知 key。未知不归零。

LIST 只用于库存候选；正确性基于原对象字节/hash、实际 HEAD 链及保留闭包。完整 HTTP/S3
原件必须包含 config GET、失败/冲突、UNKNOWN、LIST、DELETE、readback、HEAD body 与
所有 response/request bytes。按原 ACK、每 offered original、每闭窗、每 compaction、
每 retired byte 和每个全扫轮次分别给分母，不只给成功 DELETE 的平均数。

### 10.2 不能隐去的增长项

当前 GC adapter 对 healthy present 候选的 prepare inspect、resume inspect、delete
各做 backend 配置检查；通常一项合计约 **9 次 transport 请求、2 次完整对象 GET**，
再加 LIST、HEAD 读/CAS、失败及重试尝试。实际报告以原件为准，不能把 DELETE API 一次
调用当作一次计费请求。[对应实现](../../crates/scap-object-store/src/gc.rs)的每调用
配置检查不会因本文模型而省掉。

HEAD 内 slot 固定大小，覆盖更新不增加一条每意图的 controller journal；但原 S1/owner
协议的永久历史仍增长。一个 snapshot descriptor 上限 16 KiB、proof 上限 8 KiB；owner
相同量级。反复 compaction 后 activate-only 会产生新的 owner operation；覆盖 terminal
marker 前要保全旧 proof。`keep_last=2` 只限制 live payload roots，不能限制这些历史对象数。

若 C 个 compaction、P 次 snapshot prepare、O 次 owner prepare、R 个 sweep round，
永久记录上界要显式按各身份域计为 O(P+O+catalogue/restore history)，不能用 C 直接替代
实际 O：失败、取消、policy 冲突也可能留下 descriptor。每轮即使退休代全空，仍至少有
一次每代 LIST；累积请求成本包含 `sum(round 的退休代数)`。新空页 cursor CAS 又增加
明确的 HEAD 请求和字节。轮次越多不意味着每轮成本自动变小。

`max_allocated_generations`/累计 prepare 预算给当前 policy 一个真实的有限运营边界。
它们耗尽后必须停止新增相关身份并报告，不擦掉计数、不自动扩大。服务外人工管理员、
其他 owner 故障转移、bucket versioning 的历史不能纳入这个局部上界。新协议未实现
owner/snapshot 永久身份回收、旧 generation 扫描域压缩或跨代 pack，因此**不承诺整个
bucket 在无限生命周期中无条件有界**。这些机制若需要，须额外证明晚到首次请求、历史
查询和退休 tombstone 都被安全 fence，不能靠 TTL 删除。

## 11. 与连续历史/PITR 的关系

本片可以在只有显式 S1 点的系统中工作；R4 不依赖先实现连续历史。它保护当前所有
正式 live roots，保证有限政策下原结果及保留点可恢复。

未来 HEAD11 若承诺连续历史区间，必须**先**把该区间全部恢复依赖纳入 HEAD/COPY/GC
保护，再开放相应维护/释放；不能先删对象后用 receipt 的 data_root 补造 PITR。
时间选择应使用可证明的提交时间区间；客户端 ACK 时间、S3 LastModified、本地墙钟均
不是精确提交时刻。一个 group 的原子 publication 序列区间在时间选择上不能拆开；
明确 sequence 的逻辑中间恢复点若支持，须由历史格式另外保存其完整根。

HEAD10 code/fixture 不接受未来 history 字段、不默认空历史；HEAD11 必须审查本文件列出
的每个消费者、slot 保留、snapshot release、copy basis 和 terminal seal 的新组合。

## 12. 分阶段落地与文件分工

| 阶段 | 实现范围 | 可独立验收的出口 |
| --- | --- | --- |
| R4.0 | 新 management status；完整成本分类器与固定多轮原件合同，先装配现有正式 API | 状态计数来自真实 HEAD；原 ACK/结果/roots 与全部请求分母正确；不得称自动维护已完成 |
| R4.1 | HEAD10 strict codec、private transition capability、configure/accept/pause/cancel/advance、所有 legacy guard | 独立模型反例均被关闭；逐生产文件四维 unit-only 100%；同 HEAD 原子 intent/cursor 与 late first dispatch 测试 |
| R4.2 | 严格 HTTP/Node SDK、有界 controller、owner 共池、原意图跨进程恢复 | 每个首次及阶段 UNKNOWN 后无 SQL replay；全部本地状态丢失可接续；foreign policy 明确退出；公平性与实际资源归还 |
| R4.3 | 冻结多 Scope/多轮真实 native/HTTP/S3 故障与成本合同，持续运行再按目标环境扩展 | 完整原件和负控、全部边界库存、两保留根恢复、迟到 PUT 重扫；生产数字 SLO/AWS 仍单列 |

生产入口涉及 `scap-object::{format,storage,head_publication,reclamation,snapshot,owner}`、
Catalogue 的 retirement/restore 构造器、`scap-service` 的 strict wire/config/engine/lane、
`sdk/node/src` 的独立维护客户端及 owner/fleet 预算。格式/私有 capability 的修改由一个
core owner 负责；service/SDK 可以在冻结 schema 后并行。成本 oracle 与环境装配独立。

不得为了复用轻量 stage 实验而降低既有容量、资源、覆盖或负控门槛。R3 的 26 GiB 矩阵
和默认 10 GiB 容量仍在原受支持 CI；本片小合同只认证自己声明的范围。

## 13. 固定验证合同

设计目录为 [object-maintenance-runtime](../../experiments/object-maintenance-runtime/README.md)。
本次只提交有限模型、spec 与模型检查，不放生产替身或可假冒实测的 controller runner。

### 13.1 有限模型和必须杀死的错误策略

模型区分 request queued、fresh admission、CAS invoked、CAS accepted、response lost、
crash/restart；校验 policy/S fence、原 identity 不重用、effect/cursor 同原子域、原 ETag
DELETE、active/retained closure 及空页/迟到 PUT 的公平新轮。对照错误策略分别删掉 guard、
只看 R、先前移 cursor、跳过 retained root、永久记空、刷新 DELETE ETag，必须出现具体
反例。有限状态穷举不是 S3、native 或无限历史证明。

### 13.2 第一份真实多轮合同草案

spec 中冻结四个 Scope、两个 tenant、两个竞争 controller、至少两个服务进程、六个满窗
周期/Scope、每窗 16 个 original Execute（合计 384），每 Scope 首次事务含 schema 与
8 MiB seed；后续每个原身份只发一次 execute。固定 capture 每窗、保留两个受管点、
每窗 compaction；最终尚保留的原结果和每个预期退出窗口的 RETIRED 都独立核对。
16 是此实验显式 retention 配置，不修改产品默认或既有大容量门禁。

包含首次 accept/COPY/GC clear 响应丢失、已接受 intent 后 controller 退出、两个
controller 竞争、暂停后旧首派发迟到、旧 target PUT 迟到、GC DELETE 迟到、全 Missing
页、policy 变更、owner 激活争用、全部 cache 丢失、两个 retained points 各自新 Scope
恢复；所有 UNKNOWN 先按原身份查证，原执行不重放。每个原输入和 fault ID 在运行前固定。

整体最多 1800 秒、100000 S3 请求、8192 管理 POST；每单步/恢复沿服务原期限，响应与
原件各有字节界。首片证据总分配上限 4 GiB、backend 512 MiB，启动至少 8 GiB 空闲、
运行至少 3 GiB。预检不满足则换 CI，不能调低本合同或原 26 GiB 门槛。具体 HTTP/S3
事件数及退出/清理期限在生产实现后、首次实际之前冻结，任何修改产生新 spec 身份。

验收报告分别列 protocol safety、resume/liveness under assumptions、finite payload
库存、永久历史斜率、扫描成本斜率、original ACK/UNKNOWN/RETIRED、资源峰值。通过小
合同不等于长期成本达到业务目标；长周期、更多世代、更多库及真实 AWS 用独立新合同。

### 13.3 必须由操作者决定的生产输入

目标 AWS/兼容后台、region、bucket/prefix、独立 DELETE IAM/KMS/版本策略，实际 Scope
数量、日写入/空闲分布、允许的 compaction 暂停、最大断连与结果保留时间、snapshot/PITR
RPO、数字吞吐/p99/RTO、每库成本上限、维护 principal/owner policy 和政策变更窗口。
这些参数缺失时仍可以完成协议与固定本地验证；对应云端资格和生产成本结论保持 NOT_RUN。

## 14. 实现冻结附录：类型、端口与发布守卫

本附录给 core/service/SDK 并行实现使用；HEAD11 或未列出的 action 不属于这个版本。
持续维护算法留在正式 `scap-object`；实验模型不成为生产依赖。

### 14.1 Rust 与持久格式

新增 `maintenance_format.rs` 定义下列 `Clone + Debug + Eq + PartialEq + Serialize +
Deserialize` 类型。所有 struct 与内部 tagged enum `deny_unknown_fields`；tag 固定
`kind`、variant 使用 snake_case。除 Head 的前版本省略规则外，nullable 字段必须显式
出现；缺失不能默认为关闭、空集合或未知阶段。HEAD 中的 u64 延续现有无符号 JSON
整数；**HTTP** u64 才使用 Decimal 字符串。不得混用这两个 codec。

```rust
pub struct IntentRef {
    pub policy_epoch: u64,
    pub intent_serial: u64,
    pub intent_hash: String,
}

pub struct Maintenance {
    pub version: u32,                    // exactly 1
    pub policy_epoch: u64,
    pub policy: MaintenancePolicy,
    pub policy_digest: String,
    pub enabled: bool,
    pub issued_through: u64,
    pub pending: Option<MaintenanceIntent>,
    pub last: Option<MaintenanceReceipt>,
    pub progress: MaintenanceProgress,
    pub managed_snapshots: Vec<SnapshotRef>,
}

pub struct MaintenanceIntent {
    pub reference: IntentRef,
    pub original: OriginalIntent,
    pub work: MaintenanceWork,
}

pub struct OriginalIntent {
    pub admission: AcceptMaintenance,
    pub accepted_revision: u64,
    pub payload: OriginalWork,
}

pub struct MaintenanceReceipt {
    pub reference: IntentRef,
    pub terminal_serial: u64,
    pub outcome: MaintenanceOutcome,
}

pub struct MaintenanceProgress {
    pub closed_through_epoch: u64,
    pub captured_through_epoch: u64,
    pub compacted_through_epoch: u64,
    pub snapshot_attempts: u64,
    pub activation_attempts: u64,
    pub need_activation: bool,
    pub gc: GcCursor,
}

pub struct GcCursor {
    pub round: u64,
    pub through_generation: u64,
    pub generation: u64,
    pub after: Option<String>,
    pub at_round_end: bool,
}
```

`MaintenancePolicy` 按 §4 表字段顺序编码：`version:u32=1, creator:u64, close_full:bool,
capture_every_closed_windows:Option<u64>, keep_last_managed_points:u32,
compact_every_closed_windows:Option<u64>, gc:bool, sweep_interval_ms:u64,
owner_policy_digest:Option<String>, activate_after_compaction:bool,
max_allocated_generations:u64, max_snapshot_attempts:u64, max_activation_attempts:u64,
step_timeout_ms:u64, recovery_timeout_ms:u64`。数量/周期有非零条件；累计预算不能低于
已消耗值，capture 开启时 keep 至少 1 且保留一个新点槽。所有模式在构造器默认关闭，
wire 不设隐式字段默认值。R4 不引入后台 DELETE 默认授权。

`MaintenanceOutcome` 为 `completed | cancelled_past_unknown | cancelled_admission`。
管理 observation 不使用 Applied/NotApplied 表达原 HTTP 历史。

`MaintenanceWork` 和 `OriginalWork` 的合法配对如下；无任意 `String kind`、任意
root/path/body。enum 中的小 phase 仍是 strict tagged enum，不允许无关 optional 字段：

| Work kind | 固定 original payload | 合法 phase / 外部权威 |
| --- | --- | --- |
| `close_full` | 原 request_epoch、完整 Window、retention、派生 nonce=intent_serial | 单阶段；原窗口身份不变 |
| `capture` | 完整 PrepareSnapshotInput、原 SnapshotPoint、effective SnapshotLimits、`trigger_epoch:null|u64` | 单阶段；prepare 的 immutable 记录不另改 HEAD；半窗 capture 不推进满窗进度 |
| `release` | 一个 exact SnapshotRef | 单阶段；显式模式可释放非受管点，自动模式只释放 managed 子集 |
| `compact` | plan serial、source、target、CopyBasis canonical hash、触发 epoch、adoption 标志 | `storage.plan.phase` 是唯一 copying/sealed phase，不再存第二份 |
| `gc_page` | 完整原 GcCursor | `discover` 或 `batch { batch_serial }`；Pending/Disposed 从原 checkpoint 条目判定 |
| `owner_activate` | 完整 PrepareOwnerInput、owner policy digest | 原 descriptor/owner marker 是唯一 prepared/claimed/cancelling/active/aborted authority |
| `retire_storage` | `direct` 或原完整 named Creation 与删除来源引用 | 单阶段；每次执行重新构造 VerifiedDeletionSource |

policy 和 intent 的 hash 使用固定顺序的 **HTTP canonical 投影**（大整数为字符串），
分别以 `SCAPMAINTENANCEPOLICY1\0` 和 `SCAPMAINTENANCE1\0` 域分隔。后者包含完整
Scope、IntentRef 中两个整数、policy digest 和整个 OriginalIntent，**不包含自己的 hash、
后续 work phase 或易变当前 HEAD**。Rust/Node 必须共享固定向量，包括大于 2^53 的值；
不得直接 hash serde 的持久数值 JSON，再让 Node hash 字符串 JSON。

具体 strict 类型位于 `maintenance_format.rs`，有序 HTTP 投影位于
`maintenance_canonical.rs`。顶层 identity preimage 字段顺序固定为 `scope, policy_epoch,
intent_serial, policy_digest, original`；各嵌套对象顺序与公开 Rust 类型声明一致，tagged
enum 先 `kind` 再声明字段。JSON 使用 UTF-8、无空白、无换行；不对键重排序。u32 字段
`version/count/page_count/max_entries/max_points/keep_last_managed_points/adopted_from_format` 保留
JSON 整数；全部 u64 按 canonical Decimal 编为字符串，nullable 必须显式 null。
`CopyAdoption={adopted_from_format:u32,original_basis_hash:String}` 记录升级来源，
规范化后的 hash 为同一个 Compact payload 的 `basis_hash`。Capture 的 `trigger_epoch`
参与原 intent hash，不能在恢复时从后来窗口状态重新推断。
Capture label 固定为 `maintenance:{policy_epoch}:{intent_serial}`。受管 owner 的 nonce
按 intent_serial 派生为 claim=S、cancel=S+1、activate=S+2、abort=S+3；checked 算术
和全局 reserve 保证可表示，恢复不得重新选 nonce。CopyBasis commitment 单独使用
`SCAPCOPYBASIS1\0` 加有序持久 numeric JSON；其 hash 作为不透明 hash 进入 HTTP original，
SDK 不从局部 status 反推完整 CopyBasis。

Head 新字段是严格的 `Option<Maintenance>`：6–9 必须省略，10 必须 present 且非 null。
HEAD10 的 snapshot family 全部 present，owner_plan 保留既有可省略语义，restore_origin
保持 explicit null/已实现 Copied provenance 的原合同。首次 configure 从 6–8 升级时，
请求必须显式给 `initial_snapshot_limits`，安装 empty snapshots 和 null restore_origin；
已有 HEAD9 时该参数必须 null，原字段不得被 configure 替换。

唯一旧 CopyBasis 规范化例外：首次显式 adopt 一个 HEAD6–8 CopyPlan 时，原 HEAD 与
basis 都必须没有 snapshot family；新 HEAD 和 basis **同时**补同一 empty snapshots 与
显式 initial limits。根、窗口、R、sequence、quota、retention、原 plan serial/source/target
均保持；记录 `adopted_from_format` 及规范化前后 basis hash。旧 candidate 的原 ETag
已被升级 CAS fence；新 COPY 以这个明确的等价空闭包继续。不能借此修改已有 HEAD9
保留点或 limits，也不能声称旧 basis 字节未变。必须有独立前后 closure 等价单位测试。

### 14.2 请求/响应及 service lane

core 的首个只读端口固定为：

```rust
pub fn maintenance_status(&self, principal: u64, deadline: Instant)
    -> Result<Head, Error>;
```

它 fresh exact GET 后只检查当前 ADMIN；Provisioning 也可看 metadata，但没有据此
推进维护或退休的权力。服务新增独立 DTO，旧 `wire::status` 不增字段：

```text
{
  version: 1,
  status: <原 wire::status(head)>,
  head_format: u32,
  current_window: {epoch: Decimal, count: u32, result_bytes: Decimal, full: bool},
  windows: [<同一四字段，最多 3 项>],
  snapshots: {
    count: u32, managed_count: u32, gross_logical_bytes: Decimal,
    limits: null | {max_points: u32, max_logical_bytes: Decimal}
  },
  maintenance: null | <strict Maintenance HTTP canonical projection>
}
```

current_window 必须等于 windows[0]；`full` 直接调用 `Window::full`；gross 为 checked
`sum(page_count * 4096)`。旧格式没有持久 snapshot limits 时返回 null，不能用 Options
默认值冒充已有政策。不会输出 ETag、checkpoint key 或完整对象 body。

公共请求均沿 `/v1` 原 `{version,scope,operation}` envelope，新增字段如下：

| operation | 额外 strict 字段 | lane |
| --- | --- | --- |
| `maintenance_status` | 无 | control |
| `maintenance_configure` | `expected_head_serial, expected_policy_epoch:null|Decimal, policy, enabled, initial_snapshot_limits:null|Limits, adoption` | control |
| `maintenance_accept` | `input:{expected_head_serial,policy_epoch,mode,action}` | control；Capture accept 最多读取一个实际 manifest 元数据 |
| `maintenance_advance` | `intent:IntentRef,step:AdvanceStep` | 由明确 step 分类，不能由客户端谎称轻量 step 来触发 COPY |
| `maintenance_pause` | `expected_head_serial,policy_epoch` | control |
| `maintenance_cancel` | `expected_head_serial,target:CancelTarget,pause_after:bool` | control |

`adoption = none | copy{plan_serial} | sweep{batch_serial}`；首次升级的 exact 原 storage
引用须相等。已有 HEAD10 的重配必须 `none`，pending/owner pending 为零，保留累计计数
及 exact managed refs。`mode = automatic | explicit`；自动 controller 固定只发 automatic。
`action = close_full | capture | release{reference} | compact | gc_page | owner_activate |
retire_storage{source}`；参数之外的 original 值从原 fresh HEAD、当前政策和受检 manifest
派生。explicit 不等于无 guard，仍绑定 policy_epoch/expected S/当前 ADMIN。

`AdvanceStep` 固定为 `close_full | capture | release | compact_copy | compact_promote |
gc_discover | gc_dispose | owner_prepare | owner_claim{expected_worker_instance} |
owner_resume{expected_worker_instance} | retire_storage`。`compact_copy/gc_discover/gc_dispose/
owner_resume` 进入 recovery；其余 control。step 必须匹配 actual pending kind/phase；
不匹配返回 CONFLICT，不替调用者选择另一步。

`CancelTarget = accepted{intent:IntentRef} | admission{input:AcceptMaintenance}`。
accepted 必须比较完整 ref 和 actual original；不能仅因存在 pending 就取消它。
admission 只允许原 S/政策仍未接受时发布 skipped marker；若原 accept 已先赢，返回
CONFLICT，让新的明确取消携带实际 full ref。取消不能借同 S+1 的不同 first winner 换输入。

core 不引入需要同时传全部端口的万能函数。公共 typed 方法为 configure/accept/pause/
cancel，以及 `maintenance_close_full/capture/release/compact_copy/compact_promote/
gc_prepare/gc_resume/owner_prepare/owner_claim/owner_resume/retire_storage`。短方法返回
`Result<Head,Error>`；owner_prepare 返回原 `PreparedOwner` 与 Head；owner_resume 返回
`(Head, Option<Session>)`，Session 只属于本次真实恢复。GC 方法额外借用原 Listings/
Garbage，owner_resume 借用原恢复目录；目录验证能力由 Catalogue wrapper 重新提供。
所有方法保留原绝对 deadline，不把 HTTP DTO、任意 ETag 或 scope 外 capability 注入 core。

### 14.3 每个状态的计数预留

下表从**已经接受意图后的当前 HEAD**计算最坏还需的发布次数；immutable PUT、GET、
完整 COPY 的重新遍历不消费 S，但仍消费 deadline/I/O 预算。不能把最后一列当作每次
调用必定发布这么多次。普通 metadata/control 仍是一次 +1，group 是实际 members 的 +k。

| 当前状态 | 完成所需 ΔS / ΔR | 取消所需 ΔS / ΔR | 必须保留的 phase reserve |
| --- | --- | --- | --- |
| CloseFull，admission 仍匹配 | 1 / 1，另 request_epoch+1 | 1 / 0 | S=1、R=1、epoch=1 |
| Capture | 1 / 0，新增一个 live point | 1 / 0 | S=1，并为新增点预留未来 2S release |
| Release | 1 / 0 | 1 / 0 | S=1 |
| Compact Copying | 2 / 0：Seal、Promote | 1 / 0 | S=2 |
| Compact Sealed | 1 / 0 | 1 / 0 | S=1 |
| GC Discover | 最多 3 / 0：checkpoint、disposition、clear+cursor；空页为 1 | 1 / 0 | S=3 |
| GC batch 含 Pending | 2 / 0 | 1 / 0 | S=2 |
| GC batch 全部确定 disposition | 1 / 0 | 1 / 0 | S=1 |
| OwnerActivate 尚未 Claim | 2 / 2：Claim、Active；prepare 0 | 1 / 0：只 fence 未接受 admission | S=2、R=2 |
| OwnerActivate Claimed/Cancelling | 1 / 1：Active 或原 Aborted | 1 / 1：原 owner_abort | S=1、R=1；禁止 S-only pause |
| RetireStorage | 1 / 0 | 1 / 0 | S=1 |

首个 accept 自己另消耗 1S；首次 compact accept 同时分配 plan，不再额外写一个 begin。
Capture/OwnerActivate 的累计 attempt 在这个 accept CAS 中 checked 增加，失败的 descriptor
准备也不退回计数。configure/pause/未观察 admission fence 自己各消耗 1S；policy_epoch、
GC round 和每类累计计数也分别 checked，不从 saturating 值继续。

所有 HEAD10 candidate 统一检查 `maintenance_validation::room(next)`，静态 decode 也检查
同一条件。安全的全局 debt 为表中 phase reserve，加 `2 * future_live_points`（HEAD10
显式 release 需要 accept+release）、独立 pending owner 的 1S/1R、尚需的生命周期删除
1S/1R，以及尚需的 retire accept+seal 2S。pending Capture 的 future_live_points 包括
待新增一点；正在受管 owner 阶段不重复加独立 owner debt。named 删除还保留 owner_epoch+1。
这保留完成或取消当前意图后 release/delete/seal 的安全出口；**不声称 u64 耗尽之前
还能处理任意数量未来 orphan 或任意多个新 GC 页**。每个新页重新检查它自己的 reserve。

`PreparedHead::bound_step` 必须在实际 `next.head_serial=base.S+members` 后统一检查
room(next)，不能只假定 +1 或只在 maintenance API 检查。ACL/quota/group 等任何允许
插入的发布都保持剩余 reserve；实际新候选空间不足返回 LIMIT，不能耗掉清理最后一步。
HEAD6–9 的既有 cleanup_room 合同保持，不通过新 checker 将旧格式回溯判坏。

### 14.4 pending 期间的冲突矩阵

表中的“ACL”只代表现有当前 ADMIN 的权限更新。撤权一直允许按原 CAS 竞争；已 invoke
的合法对象调用不能被撤销。所有读/lookup 必须继续原权限和结果语义，不能绕过原 lifecycle。

| pending | 新 SQL/group、Unknown cancel 追加 | ACL / quota | snapshot roots/limits、lifecycle、另一维护/owner | pause 与恢复出口 |
| --- | --- | --- | --- | --- |
| CloseFull/Capture/Release | 阻断；已确定 lookup/cancel 可只读返回 | ACL 允许；quota 阻断 | 阻断 | pause 或 ACL 推进原 S/R 后 admission 不再匹配，advance 明确 BLOCKED/CONFLICT；exact cancel 1S 后才可接受新 intent |
| Compact Copying/Sealed | 阻断 | ACL 允许；quota 阻断并保留 CopyBasis | 阻断 | S-only pause 允许；原固定 CopyBasis 在 current ACL 下仍可完整 resume 或 abort |
| GC Discover/batch | 原普通写与 Unknown cancel 可竞争；必须保留 slot/cursor | ACL/quota 允许 | roots/limits/lifecycle/owner/其他维护阻断 | S-only pause 允许；同 batch 原 ETag resume 或 cancel；cursor 不提前移动 |
| OwnerActivate，未 Claim | 阻断 | ACL 允许；quota 阻断 | 只允许 exact 本意图的 owner prepare/claim | pause/ACL 使原 descriptor admission 失效后只能 exact cancel，再重新决定 |
| OwnerActivate，Claimed/Cancelling | 阻断 | ACL/quota 按原 R+1/S+1 metadata 规则允许 | 只允许原 owner resume/abort | pause 返回 OWNER_PENDING；cancel 以原 owner_abort R+1/S+1 完成，可原子 pause_after |
| RetireStorage | 原 Deleted 已拒绝 | 沿原 Deleted metadata 权限限制 | 不新增 retained point，不改原删除身份；其他维护阻断 | S-only pause 可 fence 此首意图；需 exact cancel 或在原来源仍合法时新决定 |

短 intent 的 static HEAD 可以显示 admission 已被允许的 ACL/pause fence，这不是 corrupt；
status 必须给出 `ADMISSION_CHANGED`，advance 不重新绑定原 S1 descriptor、原 close 输入
或新的 point。仅靠重试同一个 advance 不会自行恢复；明确 cancel 是完整运营出口。

即使 owner_plan 尚未出现，HEAD10 也永久拒绝 legacy `activate/takeover`：否则维护取消
只推进 S 后，旧 R-only activation 仍可能首次到达。后续所有权操作用原 V2 计划及新 guard。
OwnerPlan 已有 `ΔR == ΔS` 的 pending/phase 断言不放宽；GC cursor、pause、configure
不能插入这个阶段。当前 ADMIN 的 exact cancel 不能取消 foreign original，只能先 fresh
观察 actual plan/intent，再明确提交它的完整身份。

### 14.5 共享构造器与并行所有权

| core 文件/入口 | 必须同步的改动 |
| --- | --- |
| `format.rs::{Head,validate,encode_head,decode_head}`、`lib.rs::initial_head` | 新字段 presence；initial 仍 6；10 strict 验证；旧格式省略；默认 None |
| 新 `maintenance_format.rs`、`maintenance.rs` 及其私有子模块 | 类型/hash/room；accept、phase、cancel、upgrade；唯一 VerifiedMaintenanceTransition 构造权 |
| `head_publication.rs::{new,owner,technical,snapshot,restore,group,bound_step}` | ordinary slot 相等；每种 sealed capability 的 permitted delta；统一 room(next)，实际 group +k |
| `lib.rs::{writer,admit,control,cancel,close_full,set_lifecycle,set_quota,publish_metadata,legacy_owner}` | 短 intent admission；已确定原结果先返回；永久 legacy guard；允许的 ACL/quota 保留 slot 和 reserve |
| `group.rs::{group_context,VerifiedGroupTransition}` | before-SQL 与最终候选双重 guard；slot 不变；+members 后仍有 reserve |
| `reclamation.rs::{publish_technical,compact_*,gc_*,retire_*}`、`storage.rs::{Storage,CopyBasis}` | 私有算法复用；plan/checkpoint 与维护阶段同 CAS；原 basis/代号/ETag；唯一 upgrade 空闭包规范化 |
| `snapshot.rs`、`snapshot_format.rs` | 10 不降成 9；原 prepare/capture/release 私有 capability；managed exact refs；新 room/debt；snapshot_limits 显式 guard |
| `owner.rs::{owner_admission,owner_start,owner_publish,owner_abort,owner_resume}`、`owner_format.rs` | 10 不降成 8；exact managed owner admission；terminal 同 CAS 结束维护；保留原 ΔR/ΔS/proof |
| `restore_format.rs`、`catalogue/restore.rs` | 10 源可按现有 S1/S2 读；新目标仍是自己的 HEAD9 初始流程且 maintenance=None；不从源复制策略 |
| Catalogue 的创建/删除/取消/terminal publication 与 `closure.rs` | 继承 slot 或明确拒绝 pending；原 named proof；全部 retained roots；不得遗漏间接 HEAD 发布 |

普通业务、技术、owner、snapshot、restore、group 的 candidate 都必须经过统一发布 guard；
不能仅在 service 某一 operation 分支拒绝。所有生产 Head 字面量、旧格式 fixture、独立
解析器的升级也进入源码清单。测试数据可由各文件 owner 配合更新，不能绕过 strict 解码。

core agent 独占 object 的格式、能力、guard、重用算法及单位测试；root 独占 service 的
strict DTO/lane/engine 和 Node SDK/controller/共享 fleet。R4.0 status 可先并行，暂时
只投影真实 HEAD6–9 的 `maintenance:null`；不增加接受 HEAD10 的假占位。新类型冻结后
接 strict slot 投影。实验成本 oracle/真实 runner 是第三块，待生产候选接口完整再装配。
