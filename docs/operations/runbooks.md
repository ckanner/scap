# 当前运行边界

当前已提供内部 Rust 单库 API、正式认证 HTTP 服务 `scapd`、仓库内 Node SDK、名称目录、
全目录发现、owner plan/controller、受信有限动态 fleet、同库强读池及显式 S1/S2 恢复。
配置与完整操作见[HTTP 运行手册](http-service.md)、[控制器入口](../../sdk/node/README.md)和
[动态 fleet 合同](../architecture/dynamic-owner-fleet.md)。控制器按有限策略处理故障与接管，
不重放原业务 SQL；动态配置由受信部署器提供，不含全局配置共识或自动扩缩容。
Node 包尚未发布 npm；旧三节点配置和 SDK 不适用于新协议。当前完整状态与剩余验收见
[11 月 30 日目标账本](../engineering/status-2026-11-30.md)。

装配S3时显式提供endpoint、region、bucket、access key、secret和可选session token。只在本地测试显式允许HTTP；正式端点要求TLS。凭据不写入仓库、日志或回执。

用固定scope显式create，得到Recovering HEAD；activate_session 恢复[当前数据与保留结果闭包](../engineering/object-runtime.md#recovery-closure)后开放写。计算丢失后，从新worker发起带原expected revision的takeover，再 activate_session，并保留返回的 Session 用于热读写。缺HEAD不能当成新库；UNKNOWN先用原epoch/id/principal/fingerprint查证。

控制操作重试保留原expected revision；已被后续转换越过但缺精确证明时不能虚报成功。不要把旧CAS换新ETag重发。结果已退休则按业务键对账，不能由SDK自动重做。

实际可复现测试与输出见[验证规范](../engineering/validation.md)。没有配置真实AWS时只运行本地兼容后端验证并保留NOT_RUN记录，不创建未知云资源。

## 执行文件与挂载

S3 通过对象 API 保存权威状态；SQLite 主文件、WAL、SHM 必须位于私有、可丢弃且满足 SQLite I/O 语义的本地目录。不得把缓存目录指向 NFS/EFS、SMB、CephFS、9p、S3 FUSE 或其他共享网络文件系统。共享目录的锁失效和陈旧页可能污染 SQL 候选，S3 CAS 不能修复候选内容。

Linux 文件系统类型检查已经实现：服务配置和直接 Engine 入口先检查，原生镜像构造再检查实际打开的目录；SQLite 全部已存在临时目录候选和 host-global override 也有准入检查。实现、候选绑定的验收、支持范围及 overlay／底层挂载的限制见[SQLite 存储边界](sqlite-storage-safety.md)。真实 NFS/EFS/FUSE 挂载和云端故障域仍须另验，不能用类型分类测试替代。管理员仍须保证所有执行路径及临时路径都位于可靠本地文件系统，且运行中不替换挂载或 VFS。

## 配额与会话

创建默认 10 GiB；通过 `with_options` 选择创建配额或 `None`，既有库通过带原 revision 的 `set_quota` 修改。配额口径为 SQLite 主文件逻辑字节，不是 bucket 总量。管理员降低配额前必须大于等于当前已提交页数；接口会拒绝截断。

生产接线应在恢复期限内显式准备 Session。每次操作仍读取新 HEAD；出现 `StaleSnapshot` 后丢弃会话并重新恢复当前根。发生 UNKNOWN 或 CommittedButUnavailable 保留原 Request，先查证原结果，不能为了重试生成新 ID。恢复需要足够的本地文件空间，page cache 目标不等于 RSS 配额。

热发布复用原 HEAD 的不可变依赖；禁止外部覆盖、删除可达对象或设置 bucket TTL。损坏调查需完整冷校验并保全根。HEAD6 提供显式管理员复制/晋升和持久 checkpoint 回收，默认没有 GC 删除权限；启用方式见[管理接口](../../crates/scap-service/docs/reclamation.md)，实际完成状态见[本批验收](../engineering/head6-runtime-validation.md)。普通请求不能提交任意 key/ETag 删除，也不能把当前 active/copy target 当候选。持续监控后端实际总量与 orphan 增长；默认单库文件配额不能代替对象存储预算，单次 sweep 结束不代表以后没有迟到 PUT。
