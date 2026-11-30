# 连续恢复历史与可审计的时间点选择

状态：**H0 模型及 H1 的格式基础已提交；其余实现与实际验收仍在进行，尚不支持 PITR。**
更新：2026-11-30（纽约）。原设计基线 `57a9e4d`，已有 HEAD6–9、S1/S2 与独立事务
group commit；本分支已同步 `4eb58f2` 的 **HEAD10 持续维护候选**，该前置仍须独立验收。
本方案分配 **HEAD11**，目前未开放该格式的数据库升级或历史写入。
本阶段属于[剩余目标 R5](../engineering/status-2026-11-30.md)，按设计、模型、生产
实现、实际证据分别提交；未经维护者另行批准不合并、不发布。

## 1. 要交付的行为

在明确开启、容量有界、完整保留的连续区间内，管理员能选择一个已经持久提交的
sequence，或一个可以无歧义映射到提交边界的 UTC 时刻，将其完整数据恢复到全新
Scope。原库继续保存自己的请求身份、权限和取消屏障；恢复库不收养这些业务身份。
权限变化、缺失历史、超出保留区间和时间不确定均明确拒绝，不能选择“最近还能读到
的旧根”来冒充成功。

以下能力分别验收：

1. **连续 sequence 恢复**：从明确的起点到当前 HEAD，每次成功数据提交都有完整
   可验证的历史记录与受 GC 保护的数据闭包；不是事后从 receipt 猜测历史数据。
2. **UTC 时间选择**：使用有明确误差界的时间证据，返回唯一确定的已提交边界，或
   返回 `TIME_AMBIGUOUS` / `TIME_UNAVAILABLE`，不捏造物理提交时刻。
3. **完整独立恢复**：选点固定后沿现有 S2 新 Scope 复制、重封装、原生校验、权限
   与取消协议执行；源点在复制期间释放仍按已有永久接受证明处理。

普通本机 `SystemTime`、HTTP ACK 时刻、对象 GET 时刻、S3 Last-Modified 都不能
单独证明事务的精确线性化时刻。本设计不把“写入前记录的墙钟”改名为精确提交时间。
部署没有合格时间源时，sequence 能力仍可使用，严格墙钟选择保持不可用。

## 2. 当前代码为什么还不能提供这个能力

[StoredResult](../../crates/scap-object/src/format.rs) 保存的 `data_root` 属于原结果
身份。当前[闭包遍历](../../crates/scap-object/src/closure.rs)不把这些根全部当作
历史保留边；[COPY/GC](../../crates/scap-object/src/reclamation.rs)只保护当前树、
保留请求窗口、原结果，以及明确的 S1 retained roots。未显式保留的旧数据可以被
合法回收，因此不能在开启 PITR 之后追溯补齐先前历史。

现有 S1 的 64 个显式保留点也不能直接变成每事务快照：它的每个 descriptor/proof
是永久管理身份，逐事务复用会产生永久线性元数据和很小的实际保留窗口。
连续历史应使用可回收的有界 payload 索引；只有用户选定需要独立恢复的点，才创建
原有永久 S1/S2 管理身份。

## 3. 权威与格式扩展

HEAD11 完整继承 HEAD10 的必填 `maintenance`、政策 epoch、不可复用 intent serial、
pending guard、永久 legacy guard、COPY/GC 与 terminal cleanup 规则。HEAD11 新增必填
`history: null | HistoryV1`；HEAD6–10 必须省略该字段。未升级的库保留原格式；显式
abandon 后仍是 HEAD11，不能降级或移除维护字段。旧二进制按未知格式拒绝。

完整 history slot 至多 **4096 bytes**，时间源配置至多 **256 bytes**；完整 HEAD 的
**256 KiB** 上限不变，HEAD10 maintenance 的 **32 KiB** 上限不变。编码完整候选超限
即失败，不能用省略默认字段或降低旧保护级别挤进上限。

`history` 是同一数据库 HEAD 的组成部分，包含：

| 字段 | 作用 |
| --- | --- |
| version / epoch | version=1；epoch 等于首次 enable 接受后 HEAD serial，不单独重置计数器 |
| policy_digest / limits | 经管理员接受的 capacity、reserved_index_bytes、max_gross_logical_bytes 与时间源政策 |
| first_sequence / last_sequence | 当前连续区间，包含起始状态 |
| first_publication / last_publication | 原 HEAD 发布序号及 batch 边界 |
| index_root / entries / encoded_bytes / gross_logical_bytes | 有界历史索引和空间计量 |
| time_source / time_coverage | 固定源身份/epoch，live publication 的 Open/Sealed/Unavailable 数；计数不代表整段 UTC 都无歧义 |
| phase | active 或 sealed；不得在不记录历史时继续声称 active |

索引使用当前 generation 的内容寻址对象，经过条件创建与 exact readback。节点在
现有 SCAPOBJ2 envelope 中增加严格 `history_index` payload；完整 Scope 在每个
envelope 内，history epoch/capacity/节点坐标在 payload 内。旧对象 kind 的格式不变。

条目区分 `Anchor` 与 `Commit`。两者都绑定 sequence、data_root、page_count、
source_revision，以及 publication 的首末 sequence、**最终** HEAD serial 和有序
成员摘要。Commit 另存原 request 与 receipt 的规范摘要；Anchor 绑定 enable 时的
源 HEAD hash/serial，不要求已过期的旧请求结果仍存在。成员摘要覆盖每个成员的
sequence/root/page_count/source_revision/provenance；publication 摘要覆盖完整 Scope、
history epoch、首末 sequence、最终 S 及成员摘要。它们不引用包含自身的新 HEAD hash，
避免循环哈希。最终新 HEAD hash/ETag 只属于原发布观察与后续时间封口证明。

`sequence` 连续；publication 的 HEAD serial 只要求按原发布顺序增长，不能要求相邻
差为 1：权限、维护和时间封口会消耗 S，group 还一次消耗多个成员的 S/R。
完整冷验证拒绝空洞、重复、跨 Scope/epoch、错误 group 边界、溢出或未知版本。

### 3.1 固定三层循环索引

固定布局的唯一可配置宽度为 `C ∈ {64,128,...,65536}`，必须显式提供，无默认开启。
live 范围为闭区间 `[first_sequence,last_sequence]`，`entries=last-first+1 <= C`。
绝对 sequence 只 checked 递增，不循环；物理 slot 为 `sequence & (C-1)`：

| 层 | 坐标与容量 | 完整对象字节上限 |
| --- | --- | --- |
| Root | coordinate=0，至多 64 个 Branch 引用，按坐标排序 | 32768 |
| Branch | coordinate=slot>>10，至多 32 个 Leaf 引用 | 32768 |
| Leaf | coordinate=slot>>5，至多 32 个条目，按 slot&31 排序 | 65536 |
| 内嵌条目 | canonical JSON 最多 1536 bytes；非 tail 的 time 为 Member | 不单独增加一个对象 |

不存在的坐标必须缺席，不使用 null 子节点。每条边绑定目标 hash、坐标与完整 summary；
访问时检查层级严格下降、坐标前缀、epoch、capacity、summary 与 envelope。Leaf 中
绝对 sequence 必须映射到其原 slot，不能把同余的旧 sequence 当成当前成员。
当前物理索引也是一段连续的已写序号：Root 的 min/max/count 必须满足
`max==last_sequence`、`count==max-min+1<=C`、`min<=first_sequence`；trim 不暗中删除
中间 stale 条目。它与 live 范围是两个不同的区间，不能用只验证 live 来接受元数据缺链。

每个 child summary 包含实际 stored count、min/max sequence、gross bytes、整个子树
encoded bytes/nodes、publication/Open/Unavailable 数，以及 Sealed tail 的最小 U 和
有 lower 的 tail 的最大 L。只有 tail 计入 publication/time summary，Sealed 数由
publication-Open-Unavailable 推导。各计数及求和全部 checked；完整遍历重算 summary，
查询路径不能将 summary 不匹配当作空结果或转成全库重试扫描。

上限包括 **20-byte SCAPOBJ2 frame、envelope、Scope、payload tag、分隔符和索引字段**，
不是只计数组。`spec.py::wire_size_bounds()` 对最大标量宽度编码：最大条目为 1508 bytes，
32 条的完整 Leaf 小于 64 KiB；按各层合法子树计数上限构造的 Root/Branch 小于 32 KiB。
Entry 增字段、token 变长或修改任何节点容量必须先升级合同及字节验证。

节点数量与保留预算为：

```
N_leaf = C / 32
N_branch = ceil(N_leaf / 32)
N_total = N_leaf + N_branch + 1
B(C) = N_leaf*65536 + (N_branch+1)*32768
```

`C=65536` 时是 **2048 Leaf + 64 Branch + 1 Root = 2113 个对象**，
`B(C)=136347648 bytes`。`C=64` 时是 4 个对象、196608 bytes。
enable 固定 `reserved_index_bytes=B(C)`；HEAD 中 `encoded_bytes` 是当前可达索引
对象的实际字节总数。最大 Sealed 条目已计入保留预算，不能因后续封口临时放宽政策。
`gross_logical_bytes` 只计算 live 条目各自 `page_count*4096` 的和，相同 root 也按点
重复计费；与索引物理字节、实际去重后的 payload 字节分别统计。
同一 epoch 的 capacity、policy digest、limits 和 time-source 身份/epoch 固定；修改
部署配置不能重新解释既有 slot。首版换政策须明确 abandon，再以新 epoch enable，
不能在原 epoch 内悄悄将 C 翻倍或更换时间尺度。

append 仅能写不存在的 slot 或已经落在 live floor 之前的 slot，绝不覆盖 live 条目。
trim 不重建整棵树，而是按原 HEAD CAS 收紧 floor；有限 expired slot 元数据留在索引
中供后续覆盖。它们仍计入 encoded bytes，**它们的 data_root 不再是保留边**。此方案
不承诺 trim 会缩小索引元数据；**当前 HEAD 可达**索引元数据在整个 epoch 内始终不超过
B(C)。它不包括旧不可变 index 版本、未发布 orphan、退休 generation、迟到 PUT 或后端
bucket versioning 历史；没有经过 R4/H5 COPY/GC 与成本验收，不能将 B(C) 宣称为 bucket
物理总量上限。每次 append/time-seal 的实际新增字节和全部旧版本扫描/回收成本都要入账。

COPY 必须复制当前索引可达的所有节点，包括含 expired slot 的 Leaf；其数据树遍历
只对 live 范围进行。独立负控必须同时拒绝“遗漏 live 中间 group 根”和“把所有 expired
slot 又当成数据保留边”。后者会阻止回收，不能以“更保守”掩盖无限 payload 保留。

边类型必须写入 codec/closure：当前 index_root 及节点 child hash 是索引边，live
entry.data_root 是数据边；accepted 的旧 index_root/HEAD hash、provenance 中的
request/receipt 摘要、members_digest 以及 V2 descriptor 中的旧 index_root 均是**绑定
摘要**，不是递归 object 边。否则一次时间封口就会重新保留整个旧索引版本，破坏 trim。
完整已接受证明的验证不能要求 GC 后再读取这些旧 index 版本。

### 3.2 固定 I/O 与内存边界

I/O 指 `Objects` 层的原始操作次数，conditional PUT 与 exact readback GET 分开计数；
一个失败后最多再有 1 次现有 physical-fault HEAD GET。以下是成功路径上限，不包含
既有 SQL/data tree/result/request-index 工作。service 的 cold catalogue/discovery
依赖仍纳入其原总预算，不能把本表伪装成完整 HTTP 请求的所有 S3 成本。

| 操作 | 索引工作推导 | 成功路径上限 |
| --- | --- | --- |
| enable Anchor | fresh HEAD、当前 manifest、初始 Leaf/Branch/Root 各 PUT+readback、原 HEAD CAS；HEAD10 configure 为独立前置 | **9** |
| 普通/group append 的新增开销 | ≤64 个相邻序号最多跨 3 Leaf、2 Branch、1 Root；旧路径最多读 6 个，新路径各 PUT+readback | 6 GET + 6 PUT + 6 exact GET = **18** |
| sequence observation | 1 fresh HEAD + Root/Branch/Leaf + 1 exact unchanged-HEAD/auth barrier | **5 GET** |
| prefix trim | 删除范围最多 2 个物理区间；range aggregate≤9 GET，floor/preceding tail/kept publication tail 各≤3 GET | 1 HEAD GET + 18 index GET + 1 原 HEAD CAS = **20** |
| seal history / abandon | 各自 fresh HEAD 与一个原条件 HEAD CAS，无 index 写入 | 各 **2** |
| 一个 publication 的时间封口 | 1 fresh HEAD + tail 路径3 GET；改 Leaf/Branch/Root 各 PUT+readback | **11**（4 GET、3 PUT、3 readback GET、1 HEAD CAS） |
| UTC observation | 两个有 summary 的定向查询各≤14 index GET；首尾 HEAD 各一次 | **30 GET** |

已读节点只在该原调用内复用，缓存缺失不放宽计数。prefix aggregate 对完全覆盖的子树
使用经边绑定的 summary，只读取最多两个区间的边界路径；共享 Root 后最多 9 个节点。
定向查询每个物理区间最多两个边界路径加一个结果路径，即最多 7 次 GET；至多两个
区间为 14。遇到损坏/缺失立即失败，不能在所有子节点之间进行补救搜索。

append 的新/旧节点工作集最多 3*64KiB+3*32KiB=288KiB，每个方向计数；请求级所有
历史元数据缓冲（含新旧节点、解码暂存和 proof）设 **8 MiB** 硬上限。完整 COPY 仍按
原有 bounded cursor 分步，不把 136347648 bytes 一次读入内存。该 I/O 表不增加原单请求
deadline，不承诺最大 C 下某次操作一定在网络 deadline 内成功；超时沿原 Unknown/
观察失败合同处理，不能自动重新绑定 HEAD。
完整 metadata traversal 至多读取 N_total 个索引对象，即最大 2113 GET；这是整个遍历
的界，不能把它塞进一次维护 advance 或在统计时忽略每个原 cursor step 的额外 HEAD。

### 3.3 与普通和 group 提交原子绑定

普通写入在原私有 native 事务生成新 data_root 后，形成该 sequence 的历史项、
索引更新和计数，所有依赖完成并回读后，随原结果/请求索引一起经**原 HEAD CAS**
发布。原 native publication 之后才可 ACK。任何历史失败都不得单独 ACK 数据。

group 每个实际已消费且成功的事务保留自己的逻辑 sequence 和数据根，但所有成员
同时发布在一个原 HEAD CAS 中。索引明确记录这个 publication 的整个序列区间：

- sequence 选择可以返回其中一个完整逻辑事务边界。
- 严格墙钟选择只能返回这个原子 publication 的末尾，不能把同一物理发布拆成
  若干不同的物理提交时刻。
- SQL 错误、未开始后缀、取消、lookup、控制操作不虚构新的 SQL 历史项。
- UNKNOWN 继续用原身份查证；历史完整不允许 SQL replay，不把迟到观察改为原 ACK。

group admission 对 scheduler 已选出的全部 `n` 个请求保留 `n` 个历史 slot；若
`free<n`，在任何 native SQL 前返回原 `Fallback`，只让原 queue head 进入单执行，
不临时缩组。特别是 C=64 的初始 Anchor 已占 1 槽，64 成员组必须前置 Fallback。
单执行 `free=0` 也在 native SQL 前失败。实际追加数只计成功并发布的 prefix，
`consumed` 中第一个 SQL 错误不生成条目，未开始 suffix 不生成条目。

gross bytes 使用私有事务完成后得到的实际 page_count，在原 HEAD CAS 前统一检查。
若超政策，拒绝整个尚未发布的 prefix，不能 ACK 其中成员；这不同于可以在 SQL 前
确定的 slot 容量检查。编码/写入/回读失败也只能放弃原未发布候选。历史的根验证与
native publication/CBU 边界必须保留原行为，不能为了可观测性改变提交结果。

### 3.4 容量与生命周期

开启时固定完整 Anchor 及其已有 sequence，不能承诺起点之前的数据。active 状态
要求每次新提交继续记录；满容量时在可确定的边界失败，不能静默丢弃尚在承诺区间内
的历史。capacity、索引保留字节和 gross bytes 政策为必填部署输入，缺失时不启用。
首版按显式 sequence/publication floor trim；“保留时长”若以后用于调度，也不能成为
TTL 删除授权，必须另行通过合格时间证据和原 HEAD 转换得到确切 floor。

trim 是管理员显式技术转换，绑定原 history epoch、明确保留起点和原 HEAD 条件。
首版只允许保留起点等于某个完整 publication 的 **first_sequence**，因此保留的首个
group 也完整存在；不能 trim 到一个 group 的中间或只留下其 tail。初始化 Anchor
是单成员 publication。它只收紧一个已有完整前缀；不能跨缺链修复成“连续”，不能回退 floor，不得删除已
固定 S1 点仍需要的闭包。新的保留承诺不能追溯覆盖已经退休的历史。

关闭记录必须持久化 sealed 区间并明确后续缺口，或通过显式放弃保留转换清空历史；
不能只改本地配置让不同 writer 对同一库是否记历史产生分歧。Deleted 的 terminal
seal 必须等待历史保护边已明确释放，有限清理所需 serial 空间进入格式检查。

最小版本同一 HEAD 只保留 **一个 epoch**。sealed 后普通 SQL 可以继续，历史
`last_sequence` 停在原位置，不再等于当前 sequence，也不声称后续连续。重新 enable
必须先显式 abandon 旧区间，再以新的当前状态建立 Anchor；不隐式删除旧承诺、不拼接
缺口，也不默认保存无限个 sealed epochs。新的 epoch=该次 enable 接受后的 S，HEAD
绝不降级，因此 abandon 后无需另一个会重置或无限增长的 epoch 日志来保证不复用。

Active 或 Sealed 均允许一次原条件技术 CAS abandon；这一 CAS 只移除历史保护边，
不移除 S1 retained roots。HEAD11 cleanup_room 在原 HEAD10 有限债务之上，对非 null
history **额外保留 1 个 abandon serial**。时间封口可失败、可放弃，不要求对每个 Open
条目先完成封口才能删除，因此不形成每条历史项一个永久清理身份或强制 serial 债务。
统一 `room(next)` 必须在所有候选（包括 group 实际 `+members` 后）叠加这项债务，
不能只在 history 管理入口检查而让普通 SQL、owner 或维护转换耗尽清理空间。

## 4. 时间证据与唯一选择

时间证据表示**区间**，不表示一个未经证明的精确时刻。合格时间源每次观测返回
UTC 下界/上界、不可复用的源身份和连续 epoch；允许时钟跳变，但不能把已失去误差
保证的值继续当作可信输入。时间源是受信部署能力，普通客户端字段不能提供证明。

H0 的数值域为非负 `u64` 纳秒；H4 的 source profile 必须明确 UTC 文本到该数值域的
转换、闰秒/平滑规则、误差保证、源 epoch 连续性以及失败行为。没有这个资格合同不能
将普通 SystemTime 包装成合格实现。sample 的规范字段固定为
`source_digest,epoch,token,lower_ns,upper_ns`；两个 digest/token 均为 64-byte 十六进制
字符串，epoch 与时间为 checked u64。token 是已验证源证据的绑定摘要，本身不赋予
任意客户端构造可信时钟的权限。

每个原子 HEAD publication 的线性化时刻 `t_i` 满足 `L_i <= t_i <= U_i`：

- 下界来自原条件 PUT 发出之前、属于同一调用的可信时间观测。
- 上界只能来自原 PUT 接受后的可信观测，或之后一个 exact HEAD 观察能证明已经
  接受该 publication 的可信观测。丢失回包时不能假设原 deadline 就是接受上界。
- 无法得到的上界保持未知，不用下一次重试时间或 local cache 填补。
- 后来的证据只能收紧合法区间，不可改写原 request/receipt 或声称原 UNKNOWN 变 ACK。

### 4.1 Open → Sealed 的单独持久协议

提交前写完的不可变历史对象不可能已经包含提交后才取得的上界。首版明确分成两次
不同语义的转换，不能把它们画成一个不存在的原子时间采样：

1. 普通/group 的 tail 在原调用内取得 `before`，随后保存历史依赖，以原数据 HEAD CAS
   发布 `Open{before}`。其余成员为 `Member`。缺少合格 before 或提供者换 epoch 时
   发布 `Unavailable`，sequence 历史仍可提交；它以后不能凭事后采样补造一个 lower。
   Anchor 的 before 在 enable CAS 之前取得，表示保留承诺的起点，不是补造旧 SQL 时间。
2. 原数据 ACK 仍只依赖原 HEAD 接受和原 native publication，**不等待时间封口**。
   响应丢失仍为 UNKNOWN，native publication 失败仍为原 CBU。
3. 独立 `HistoryTimeSeal` 技术操作先读 fresh HEAD，核验同一 epoch 中 tail 的 index
   membership。只有原 HEAD 引用的完整 publication 才是接受证据，孤立不可变对象、
   local result cache、请求 deadline 或不存在的原回包都不能作为证据。
4. 在这个接受观察之后取得合格 `after`，原 before/source/epoch 必须一致。
   建立 `Sealed{before,after,accepted}`，accepted 绑定 observed HEAD serial、完整 HEAD
   hash、原 ETag 的摘要、原 index_root 和 publication 摘要；实际候选仍保留原 ETag
   完整值作 CAS 条件，不能使用摘要代替条件。新 Leaf/Branch/Root 完成 PUT+exact
   readback 后，**只用这次 fresh HEAD 的原条件** CAS 发布新索引、计数和 S+1。
5. 该技术转换保持 sequence、业务 revision、data_root、请求结果和原回复不变，且完整
   保留 HEAD10 maintenance。owner/maintenance pending、COPY/sweep、terminal 或撤权
   等原 guard 不允许时拒绝；不调用已经被 HEAD10 永久禁用的 legacy mutation。
   CAS 412/丢包/写失败不会回退已接受数据，也不使其 ACK 依赖这次技术操作。
6. 已 Sealed 的条目仅可将 U 收紧到更小且合法的 after.upper；before 完全不可改写，
   不能扩大区间、拼接源 epoch 或改 publication 成员。首版不提供 lower 更新。

首版统一使用上述 fresh HEAD membership 路径，即表中的 **11 次操作上限**；原 PUT
回包后的更紧上界若以后要直接复用，需另行冻结其持久绑定，不能悄悄作为另一条实现。
丢失这次技术响应后只能观察当前同一条目的 evidence；新的显式技术操作可以从新 HEAD
提出新候选，但不能更换原候选的 ETag 或把原业务 UNKNOWN 改写为 ACK。

时间封口只重写 tail 的一条 Leaf 路径，不新增永久 descriptor、per-transaction proof
key 或无限 evidence 链。新 index_root 与原 before 一起保留当前最强有效 upper。
full COPY basis 包含这个 exact index_root/time_source/coverage，因此封口与 COPY 原计划
不能相互遗漏。原 profile 的 1536-byte entry 上限已经包含两个 sample 和 accepted 绑定。

### 4.2 唯一选择与有界查询

给定目标 `T`，只有能够证明 publication `i` 已在 `T` 前完成，且下一个 publication
在 `T` 后才发生，才选择 `i`。固定端点规则为 `t <= T`：需要 `U_i <= T` 且
`T < L_(i+1)`。候选与其紧邻边界的证据不能确定切点时为 `TIME_AMBIGUOUS`；
不能因为无关的更早 publication 缺 upper 就否定后来已经独立证明的切点。不满足完整历史、
当前授权或时间源合同，则分别返回过期/损坏/权限/时间不可用。

最新 publication 的选择还需一个可信的、fresh HEAD 观察屏障证明目标时刻已过去，
且完整索引延伸到该次观察的当前 sequence。严格顺序为：**可信 sample 的 lower > T，
随后才发出 fresh exact HEAD GET**，再验证该 HEAD 的完整历史与当前 sequence；
GET 后的读钟不能补成这个前置屏障。`lower == T` 仍不够。
具体反例：GET 在 5 读到旧 P1，P2 在 9 接受，目标 T=10，GET 在 12 返回，返回后读钟
为 13；仅检查“13 已过 T”会误选 P1。合格前置屏障排除这个交错。
它不能把未来时刻预先映射到“现在最新”。
初始化点之前、已退休时间区间和中断重启后的无证据区间不得自动舍入。

时间上下界未必单调，不能直接对 L/U 做普通二分。用每个已验证 subtree 的
`minimum_upper_ns` 找**逻辑顺序中最后一个** `U<=T` 的 Sealed tail，用
`maximum_lower_ns` 找**逻辑顺序中第一个** `L>T` 的 tail。候选必须是相邻完整
publications，source/epoch 相同；若存在中间未知 publication，明确 ambiguous。
没有 successor 时，候选还必须是 fresh HEAD 的最后一个完整 publication，并满足
上述前置屏障。这个 summary 查询每次至多两个 ring 区间、最多 14 GET；两次加首尾
HEAD 得到表中的 30 GET。返回前再次验证原 HEAD/auth barrier，不对变化的 HEAD 重选。

实现必须先用独立有限模型覆盖所有区间端点、相邻不确定区间、重叠、单/多成员
publication、缺失上界、时间源 epoch 改变、墙钟回退、溢出、future target 及更新
证据的交错。只有这个合同成立后才接入生产时间源；默认 `None` 拒绝墙钟模式。

## 5. 选点固定、COPY 与恢复

查询选择结果是观察，不能直接成为一个跨后续 GC 的长期 pin。正式恢复准备必须
绑定完整 selector、history epoch、选择所得 sequence/root/publication 与原 HEAD
body/ETag；创建永久 descriptor 后仅按其原候选捕获。若保留被并发 trim 或权限撤销，
按原 S1 的接受/未接受/已释放语义收敛，不刷新 ETag 把原意图改选到另一个点。

### 5.1 严格 V2 descriptor 与 HistoryCapture

现有 `SnapshotDescriptor` v1 不能直接承担历史点：它要求
`point.source_revision == base.revision`，`matches()` 要求 point 等于当前 HEAD 的
root/sequence，capture 又读取当前 root 的 manifest。直接往这个接口塞一个旧 root
会被拒绝；放松 v1 的原验证则会损害已有 S1 协议。

新增严格 V2 descriptor，`Source::History` 显式包含 selector、history epoch、原
index_root、所选 publication 身份及历史 point；另一个独立字段保存**当前** admission
的 R/S、HEAD hash 与原 ETag。永久 first-winner identity/key 保持原语义，v1 与 v2
不能用不同 namespace 绕过同一个 creator/operation 的首次赢家。整个 descriptor
仍受原 **16 KiB** 上限，不能将新增字节转移到未计量的旁路对象。

HEAD11 增加 typed `HistoryCapture` 短 intent：先由 fresh 原 HEAD 派生并原子接受
完整 selector/point，再以 **accept 后的 S 与 exact HEAD** 创建 V2 descriptor。
immutable prepare 不再插入额外的 HEAD prepared phase，以免自己废掉原 admission。
准备阶段不能收任意客户端 data_root，当时的路径 proof 必须同时证明序号、完整 group
边界、epoch、page_count 与索引 membership。UTC selector 还绑定原时间证据与屏障。

专用 `VerifiedHistoryCapture` 验证历史 manifest，并按原 descriptor 条件把普通
SnapshotEntry 加入 retained roots。pending 期间阻止冲突根/窗口/history 变化；ACL
撤权仍可优先生效并 fence descriptor。失败后取消原 intent，再以新身份作新决定，
不能刷新原 descriptor 的 S/ETag。选择后、intent 接受前发生 trim 时，原选择同样被
fence；capture 与 trim 不能在两个独立权限通道里同时成功。
HistoryCapture 不推进 R4 的 `captured_through_epoch`：该字段仅代表满窗前的 Capture，
历史点或半窗点不能据此跳过原满窗维护。永久 descriptor 的 attempt 成本、是否属于
managed 集合及其 release 条件在 H3 接口开放前显式冻结，不能借用自动 keep_last
悄悄释放用户选定的历史 pin。

共用 descriptor decoder、inspect、proof 验证、release 与 S2 source 消费者必须完整
区分 v1/v2。SnapshotEntry/原永久接受 proof 的身份语义不变；有 v2 descriptor 的
新来源必须通过同样的已接受/已释放证明，不能仅凭一次历史 GET 启动 S2。

被接受后，点进入同一个 HEAD 的明确 retained roots，后续 S2 可以沿现有独立复制
协议恢复。全缓存丢失、源 payload 删除后的目标独立性仍要重验；新来源类型不能
绕过原 S2 已接受证明、完整重封装、原生 integrity_check、completion 或取消屏障。

### 5.2 COPY/GC 闭包与格式消费边界

COPY basis 必须固定完整 history epoch/phase、容量与政策、floor/tail、index_root、
time_source/coverage；HEAD10 维护授权继续由原 IntentRef 与
OriginalWork::Compact 中的 basis_hash 绑定，不能把整份 maintenance slot 嵌回 CopyBasis，
否则会把含 basis_hash 的意图递归纳入自身摘要。时间封口不能在 COPY 期间隐式改变被复制
的 evidence。遍历全部索引节点、**live** 历史点的数据树
及原有当前/结果/S1 闭包。只有全部验证复制后才可 Seal/Promote；GC 不基于时间
TTL 判断对象安全。历史 trim 产生的旧 payload 仍需后续 COPY/退休/有界原 ETag
DELETE 才能物理回收。

点查询只提供原已发布 Merkle 路径下的观察，不等于重新读取全部 payload。完整冷恢复、
COPY closure、选中点的原生恢复分别执行原完整验证；任何已观察到的缺失/腐坏继续走
原 quarantine/physical-fault 语义，不能作为“无历史”绕过。historical result 字节
仍属于原请求身份，不能让其偶然 data_root 字段额外扩大 GC 保留闭包。

H1 先完成 HEAD11 `history:null` 的全部消费者、保留 capability、格式、索引、闭包与
统一清理余量，再允许内部 non-null enable。H2 尚未接通 append 时，active history 上
的普通/group 写必须在 SQL 前拒绝，不能写入而漏记连续历史。下表中的
H3 V2/S2 和 H4 时间能力必须在各自入口开放前完成全部消费者，不能用宽松 parser
预先接收任意“未来类型”：

| 消费点 | 必须新增的检查/保留 |
| --- | --- |
| `format.rs`、HEAD validator、object codec | HEAD11 required history、HEAD10 必填维护、node/entry 严格 kind、全部尺寸/计数/坐标 |
| 所有 HEAD 构造器与 `PreparedHead` 私有 capability | 原 history/maintenance 默认精确保留；仅 typed append/trim/seal/abandon/capture 可以改各自授权字段 |
| `group.rs::VerifiedGroupTransition` | 仅授权成功 prefix 对应的 history delta，全部其他 HEAD 字段仍相等 |
| `storage.rs::CopyBasis`、storage plan validator | 固定上述完整 history basis，避免遗漏 time-seal 或恢复旧政策 |
| `closure.rs` 与 `reclamation.rs` | 有界索引 cursor、完整 summary/组边界验证、live 历史根、expired metadata 与 data edge 的区分 |
| cleanup/terminal/owner/restore | 保留 HEAD10 guards 与新 abandon 债务；HEAD11 不降级；新 Scope 恢复不收养源业务身份或历史 epoch |
| snapshot 与 catalogue restore 消费者 | 严格 V2 来源与原接受证明；历史 revision 与当前 admission revision 分开 |

原 closure 固定路径数组不能因新增索引层越界，也不能把当前树的六层上限盲目扩成
无限递归。最小实现让 history metadata cursor 与原 data-tree cursor 顺序切换；每次
只保留三层 index path 与原有六层 data path，复用原 StepBudget 与取消/截止时间。
同一个 root 被多个点引用时 gross 计量按点重复，物理 copy 去重与每次实际访问成本
按原 receipt 分开审计；不能因复用 hash 而跳过某个条目的 page_count 验证。

建议最小生产边界为：`history_format.rs` 负责 slot/entry/node/summary 严格验证，
`history_index.rs` 负责 fixed path、append、range proof 与 bounded cursor，
`history_transition.rs` 提供无法由一般 HEAD builder 伪造的 private capability。
H2 再接普通/group 与只读 sequence observation，H3 增加 descriptor v2 与 capture
adapter，H4 才接 source-qualified time capability。原 result、request index 和数据树
均保持自己的格式；不以复制旧模块后删验证的方式完成适配。

## 6. 分阶段实现与退出条件

| 切片 | 代码与验证出口 |
| --- | --- |
| H0 | HEAD11 分配、上述固定环形索引/大小/I/O、连续区间与时间区间的独立模型；原子 batch、原条件、GC 边与 latest barrier 负控 |
| H1 | 严格格式、有限索引、完整保留/trim 状态与 GC/COPY 闭包；每个生产文件四维精确单位覆盖 |
| H2 | 普通/group commit 接线与 sequence 选择；原 412/UNKNOWN/CBU、缺链、损坏、quota、重启的真实合同 |
| H3 | 原选点固定与 S1/S2 恢复，撤权/trim/cancel/进程丢失交错，独立目标全冷完整验证 |
| H4 | 受信时间源、可信区间封口、严格 UTC 选择；无法证明时拒绝，实际源资格和跳钟合同独立验收 |
| H5 | 与周期维护组合：多轮保留/trim/COPY/GC/迟到 PUT，完整原身份、历史范围和全部成本入账 |

实现缺少 H1–H4 任一必要部分时不能写成“任意时间 PITR 已完成”。代码可以在默认
关闭的候选中提交审查；生产时长、RPO、时间误差、吞吐及目标 S3 资格仍由真实部署
的冻结参数和实际证据决定。

### 6.1 本提交的精确归属

[object-history-runtime](../../experiments/object-history-runtime/README.md) 目前只有
`spec.py`、独立 `model.py`、模型单位与 `check_model.py`。模型用 flat publication 顺序
和独立的真实时间 ghost 检验区间选择；不导入生产代码，不执行 S3、SDK 或 SQLite。
8 类操作长度为 4 的全部 **4096** 个词检验原条件与保护边；另有整数时刻与不确定区间
穷举、容量/换槽/叶分裂路径预算验证及具名 unsafe projection 反例。

原 `f7b6473` 只记为 **H0 MODEL**，没有生产历史行为。
有限模型通过不能代替逐生产文件四维精确单位覆盖，也不能代替真实 412、响应丢失、
CBU、revoke/trim/pin、COPY/GC 与合格时钟源故障证据。下一步先在已实现 HEAD10 基础上
完成 H1 的 codec/index/闭包/guard，再按 H2–H5 各自冻结原件、业务/S3 请求、时间、磁盘、
内存与成本预算后做 actual；本目录不授权运行一个未冻结的物理实验。

### 6.2 H1 第一阶段：纯格式基础

[history.rs](../../crates/scap-object/src/history.rs) 已实现有界的 history slot、publication、
Anchor/Commit、时间证据、三层 index 节点和 summary 类型，以及显式域分离的政策、
成员、publication 摘要。`8f6bfa4` 中该模块只验证值，不提供 authority、保留 pin、S3 I/O 或数据库
升级入口；该历史切片尚未接入正式 `Payload` 和 HEAD 解码。下一切片的变化另记于 6.3，
闭包消费者完成之前仍不会允许持久化不受保护的历史。

11 项定向 Rust 单位验证所有支持的容量、196608/136347648-byte 保留界、最大 1508-byte
条目及完整 frame 大小、wrap 后的物理槽位顺序、group 成员身份与 source revision、
时间源和原 accepted publication 绑定、live 区间及 active tail、严格字段和必填 null。
严格 Clippy 与格式检查通过。范围和原日志摘要见
[阶段凭证](../evidence/history-format-foundation-2026-11-30.json)。

这仍是 **H1 PARTIAL**：四维精确覆盖尚未运行，正式对象编码、HEAD11 全消费者、
bounded index I/O、COPY/GC 闭包和管理 capability 尚未完成。H2–H5 尚未实现/运行。


### 6.3 H1 第二阶段：正式 codec 与 HEAD11 空历史兼容

正式 `Payload::HistoryIndex` 已接入 `SCAPOBJ2` codec。除严格字段、坐标、摘要和序列
检查外，decoder 对**实际接收 frame 字节数**施加每层 32/64 KiB 上限，不能用重新编码
后的较短 JSON 绕过空白填充的内存界；非 chunk 的 raw body 仍必须为空。

HEAD11 必须显式携带 `history:null`；HEAD6–10 必须省略 history 字段。当前 decoder
仍拒绝 HEAD11 非空历史，没有数据库升级或历史启用入口。COPY basis 保留字段的
缺席/null 区别；普通、owner、snapshot、维护、technical、group 与 restore 的共同
`PreparedHead` 边界禁止降级格式或私自改动 history。维护重配保留 HEAD11，清理余量
函数为未来非空 history 预留一次 abandon serial。SDK 的状态与 controller 接受格式 11，
版本 12 继续拒绝；机器合同和仓库检查同步更新。

本阶段通过 555 项核心、354 项 service、1 项 daemon 单位；238 项 SDK 单位和全部
28 个生产 JS 模块的精确单位覆盖；80 项 tooling 单位及 424 statements / 190 branches
全覆盖；严格 Clippy、TypeScript、格式与仓库检查。保留原 Clippy 的等价 range 风格
失败和 rustfmt 差异，修正后的检查单独记录。源码与原日志摘要见
[阶段凭证](../evidence/history-head11-null-2026-11-30.json)。Rust 四维精确覆盖与本阶段
native/S3 actual 仍为 NOT_RUN；这些单位不代表完整历史验收。

H1 仍待有界 index I/O、完整 cold/COPY/GC cursor 和 typed 管理 capability。随后按
H2–H5 接通普通/group append、sequence/S1/S2 恢复和受信时间源；它们不由空历史
兼容检查代替。
