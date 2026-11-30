# HEAD10 持续维护：生产实现阶段

本片承接已提交的[HEAD10 设计](../architecture/continuous-maintenance.md)与
[R4.0 管理状态](maintenance-status.md)，将持久维护意图接入 core、HTTP、Node SDK 和
现有 owner fleet。**这是可审查的实现草稿，R4 尚未完成。** Rust 每文件四维精确覆盖
仍有缺口，真实 HTTP/S3 多轮维护与成本合同尚未执行；不能把单位或模型结果当作通过。

## 1. 已实现的行为

显式 configure 在一次 fresh HEAD、当前 ADMIN 和原 ETag 条件发布下晋升为 HEAD10。
初次建库仍写 HEAD6；旧 HEAD6–9 完全省略 maintenance，HEAD10 必须带完整 slot。
政策、首次原意图、阶段引用、受管快照集合、关闭/复制/激活进度与 GC 游标共享同一个
HEAD 原子域。停用自动维护不降级格式，也不重新开放绕过新 serial 围栏的旧管理入口。

| 层 | 实现与行为 |
| --- | --- |
| [核心格式与规范编码](../../crates/scap-object/src/maintenance_format.rs) | 所有 u64 使用规范十进制字符串；政策与意图分别域分隔哈希；严格字段和跨字段验证；slot 最多 32 KiB、政策 4 KiB、受管点 64 个，HEAD 仍最多 256 KiB。 |
| [意图控制](../../crates/scap-object/src/maintenance_control.rs) | configure、accept、pause、cancel；每 Scope 一个 pending，完整原输入绑定政策 epoch、serial 和 intent hash；取消原意图或尚未接受的原输入均有持久围栏。 |
| [短阶段](../../crates/scap-object/src/maintenance_short.rs) | 满窗关闭、受管 capture/release；只释放准确的受管 ref 子集；完整窗口在关闭前捕获；半窗口 capture 不冒称完整窗口已保留。 |
| [存储阶段](../../crates/scap-object/src/maintenance_storage.rs) | 原 CopyPlan 复制与 promote、明确授权的终态退休、分页 GC；保留全部 active/retained roots，每轮固定 M_cut，从起点重新公平扫描；空页和全 Missing 页也发布进度。 |
| [owner 协作](../../crates/scap-object/src/maintenance_owner.rs) | prepare/claim/resume 绑定原意图和可信 worker；只有真正 native 恢复成功才安装 Session；compaction 后优先恢复 owner，再允许新的维护动作。 |
| [目录退休](../../crates/scap-object/src/catalogue/terminal.rs) | Named 删除从原不可变 create descriptor 重建 Creation，验证原 deletion proof 和名称双读；调用方 DTO 不授予删除能力。 |
| [HTTP 接线](../../crates/scap-service/src/engine/maintenance.rs) | 五个维护 action、十一种 typed advance；复用原 control/recovery lane、原期限和恢复 permit，实际复制/GC/native 清理结束后才归还资源。 |
| [SDK 与 fleet](../../sdk/node/src/maintenance_controller.js) | 严格解析完整状态与 intent；网络不确定保留完整原请求；owner 与维护共用同一 controller、transport 和 fleet 预算。 |

普通 SQL、ACL、quota、owner 与 restore 仍遵守原权限和发布协议。允许的插入动作必须
保留维护取消/清理所需的 serial 空间。group 在任何 SQL 之前按实际最大前缀核对余量；
不足时回到原单条 admission，不能先执行 SQL 再发现无法完成维护清理。

## 2. 多进程与资源边界

两个 controller 可竞争同一意图；first winner 由同一 HEAD CAS 确定。loser 不换 ETag，
不把自己的 UNKNOWN 绑定到 winner，也不重放 SQL。controller 本地状态和全部本地
SQLite 缓存可以丢失；下一进程先读取 fresh HEAD 的原 pending/阶段，不重新发明意图。

Node 维护直接使用现有 OwnerControllerFleet：128 个生命周期 Scope、256 个 worker、
64 KiB 合并历史、全局 8 / 单租户 4 个 tick、一个 recovery；每 tick 最多 8 次 HTTP、
一个变更阶段。owner 和维护两个 recovery 类别轮换，并各自维护公平游标，不建立另一套
独立池。join 只等待已经派发的 tick，不能隐式发请求或关闭 fleet。

S-only 或 storage-only 进度不会凭空累计 owner 故障次数。只有其余权威身份完全一致时
才保留已有故障窗口；原 candidate/Prepared、revision、sequence、ACL 或 marker 改变
均使原证据失效。历史维护 owner 的终态兼容验证只允许下一次独立 owner 决策，不制造
已经过期的意图归属、Session 或原 UNKNOWN 的成功证明。

数据库文件、WAL 和 SHM 继续只存在于私有本地执行目录；跨进程正确性依赖对象闭包与
原 HEAD 条件发布，维护协议不引入共享网络文件锁。

## 3. 本阶段验证与仍然打开的门槛

冻结的本阶段源码在独立工作树验证，后续正在编写的边界测试和真实实验没有混入结果。

| 检查 | 本阶段结果与范围 |
| --- | --- |
| stable Rust 直接受影响单位 | core 539、service 354、binary 1，共 894 项通过；包含 typed 阶段、真实 native adapter 的单位装配、原权限与错误路径。 |
| Rust 格式与 lint | 固定 Rust 1.90.0 的 workspace fmt 与全部 target/feature 严格 Clippy 通过。 |
| Rust exact coverage | 首次 fresh nightly 全量 1,093 项单位通过，但 18 个生产文件仍有未覆盖路径；**门禁未通过**。其中一个规范编码模块的 0/0 branch 也不能当作 100%，已把原有界编码校验放回对应真实职责，后续须重新收集验证。 |
| SDK 单位与精确覆盖 | 237 项通过；28 个生产 JS 模块逐模块 line/function/branch 与原始 V8 range 精确 100%，独立检查器及定向负控通过。 |
| SDK 类型 | 固定 TypeScript 5.9.3 strict/noEmit 通过。 |
| SDK 网络与进程 | HTTP loopback 7 项、controller/process loopback 14 项通过；不等同于真实 S3 维护。 |
| 设计模型 | 15 项模型单位通过；模型不调用或验证生产实现，不替代任何运行时门槛。 |
| 完整维护实际、长期成本、AWS 与生产 SLO | **NOT_RUN**，分别验收。 |

本阶段保留首次格式/lint/覆盖失败记录。修正包括严格空枚举的额外字段拒绝、原 Named
删除能力验证、group 清理余量检查、serializer-only 大枚举装箱与真实格式排序；没有
降低覆盖百分比、把生产文件列为测试、排除分支或以集成 profile 填充单位计数。

## 4. 后续退出条件

先完成全部生产文件四维精确覆盖与 SDK/服务互通回归，再冻结真实维护候选。实际合同
必须覆盖多 Scope、多 controller、反复窗口关闭/保留/复制/GC、丢响应与首次 accept
未知、暂停/撤权/取消、迟到 PUT、全部计算和缓存丢失及独立 S2 恢复。所有原 ACK、结果、
取消屏障、protected roots 与原始成本逐项核对，保留失败原件，不能缩小固定规模求通过。

payload 及保留点回收与永久实例、名称、目录历史分别计账。有限存储配额和一次 GC
通过不能推出无限新增数据库时 bucket 总成本有界。连续历史/PITR 属于下一版 HEAD11；
本片不将显式保留点或 HEAD10 自动维护改名为任意时间恢复。
