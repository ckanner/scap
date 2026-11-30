# R4.0：权威维护状态接口

本片实现[持续维护设计](../architecture/continuous-maintenance.md)的只读状态入口。
HEAD10 的持久意图、自动轮转与公平 GC 仍由后续实现交付；本片的实际管理格式为
HEAD6–9，返回 `maintenance:null`，不提前声明自动维护可用。

## 行为

`POST /v1` 的 `operation:maintenance_status` 与 Node
`Client.maintenanceStatus()` 返回一次 fresh exact HEAD 的完整元数据投影。
认证后的 Scope 仍先受租户约束，数据库权限再检查这一次 HEAD 的当前 ADMIN。
READ-only 不能取得此管理视图。Ready、Maintenance、Deleted、Provisioning 都可读取
元数据，但这个读取不会赋予写入、恢复、退休或变更政策的权限。

请求在原 control lane 使用原普通调用期限。核心只做一次 HEAD GET；不打开 SQLite，
不遍历 payload，不 LIST，不写对象，不自动建库。正常状态查询保留已有本地会话；
错误仍沿原 engine 的失效清理规则处理。原普通 `status` wire 保持原样。

新投影包含：

- 原普通 `status`、明确的 `head_format`。
- 当前窗口和全部一至三个保留窗口的 `epoch/count/result_bytes/full`。
- 已保留点数、受管点数、gross logical bytes 与实际持久 snapshot limits。
- 为后续严格维护格式保留的 `maintenance` 字段；当前值为 null。

`full` 直接调用生产 `Window::full`，同时考虑请求数量与承诺最大结果所需的字节空间。
它不等于 `count == max_entries`。gross 按每个点的 `page_count * 4096` 累计，即使两个
点共享同一根也分别计费；这不是实际远端唯一对象字节数。HEAD6–8 没有持久 snapshot
政策时 limits 返回 null，不能用进程 Options 默认值替代。

逻辑删除可能保留历史 owner 的 active 标志；接口准确返回原 HEAD。调用者仍须同时
遵守 lifecycle，不能把一个 active 布尔值当作有效 writer capability。

全部 u64 wire 值是规范十进制字符串。SDK 独立校验窗口的完整性、连续 epoch、旧窗已满、
最大结果预留、快照页几何、持久政策与 HEAD 格式。返回对象深度冻结。网络失败或非法
响应仍是读调用失败，不制造 mutation UNKNOWN，也不自动重试。

## 验证范围

新增核心单位验证 ADMIN-only、READ-only、四种 lifecycle、即时撤权、HEAD Missing/Unknown
和无隐式创建。服务使用正式 core/native 的单位验证真实窗口轮转、字节先于数量满额、
两个 retained points 的 gross、精确一次 HEAD GET、未创建或未替换正常会话。

Node 新增 5 组单位，完整 Node 单位为 197 项；24 个生产 JS 模块逐模块精确 100% 行、
函数和分支，独立 V8 检查器与覆盖负控通过。新模块为 5 functions / 30 ranges。
TypeScript 正负类型合同已补充，固定编译器检查由 CI 另行验证。

Rust 新增 2 个核心单位和 3 个服务单位。独立冻结工作树的 fresh nightly 全量 1061 项
单位通过；87 个生产 Rust 文件逐文件四维精确 100%，行 18867、函数 1701、region
28561、branch 3708。stable 核心、native/store/observe 与服务单位均有本片结果；最终
服务 342 + binary 1 项、格式检查及全 workspace 严格 Clippy 通过。

首轮夜间单位通过但覆盖门禁失败：新 `cfg(test)` 文件未列入显式测试源码分类，且
snapshot policy 的 Option/map 投影没有发出 branch 计数。随后只补充该真实测试文件的
分类，并将 HEAD9 snapshot family 的原协议条件写为明确版本分支；没有排除生产源码、
放宽四维门槛或接受 0/0。重新清理并收集完整 profile 后上述 87 文件门禁通过，原失败
仍保留。最终原件为 `r4-status-workspace-coverage-02.json` 与对应 checker 日志。

此接口尚未完成自己的真实 HTTP/S3 合同，状态为 **NOT_RUN**。
R4 完整自动维护、长期成本、AWS 与生产 SLO 同样保持单列，不用本片读接口宣布完成。
