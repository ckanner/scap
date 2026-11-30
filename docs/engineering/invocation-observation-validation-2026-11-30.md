# R1：有界 invocation 阶段观测的完整验收

日期：2026-11-30（America/New_York）。候选为 [PR #73](https://github.com/ckanner/scap/pull/73)
的 `57a9e4d2e052c48d75cf027d883e0c8d94366087`，tree
`18c753f74b07c73e8ccfc299a6932b60afce0d65`。本页关闭 R1 的实现、实际故障合同和
同 binary 开关开销矩阵；R2 的吞吐候选、AWS 资格及生产 SLO 未因此完成。
所有数值、逐文件覆盖、来源绑定和原报告摘要见[机器证据](../evidence/invocation-observation-local-and-ci-2026-11-30.json)。

## 实现及来源

[设计](../architecture/invocation-stage-observation.md)和[实际合同](../../experiments/invocation-stages/README.md)
定义两个 cohort、20 个固定阶段、固定直方图和有界线程本地状态。默认关闭；
认证 `/diagnostics/invocation` 共用已有导出许可，响应持有许可至真实 body 释放。
它不访问 S3、不创建 native Session，也不更改旧生命周期 JSON。ordinary error 是 returned；
未完成调用只导出 incomplete/active，不能用其部分计时归因。inclusive 会重叠，
只有 exclusive 分解可相加；四个 group 成员仍只产生一个 group root。

本地实际 binary SHA256 为 `2d259df18e6df8e96048b3dcf2e2c15c656bd09f2d69686c21ffd9bc6f2e2453`。
CI 从 synthetic merge `263fa476aae4baeaf35f90aede4885fca77246fe` 构建，binary SHA256 为
`e850fe37d28056b104f3ae5eb613f541d19fcbc08150e0338b4970f6df8a29ee`。
两者不是同一 build commit 或 binary；333 个正式构建输入逐 SHA 相同，取回的 CI 矩阵
141 个 fixture 输入也逐 SHA 匹配候选。每个矩阵的开关两臂使用其同一个实际 binary。

## 小型真实故障合同

一次原始本地实际、独立原字节审计、28 项定向负控和一项原正控全部通过。
没有通过重跑 SQL、补发身份或删去失败项形成通过结果。

| 原始分母 / 结果 | 观测 |
| --- | --- |
| 原 SQL 身份 / 业务 POST / 诊断 GET | 13 / 37 / 32 |
| 原 ACK / ENGINE / BACKPRESSURE / UNKNOWN | 9 / 1 / 1 / 2 |
| SIGKILL、全缓存丢失后的原身份终态 | 10 Committed、3 Cancelled |
| invocation root | 8 single、1 group；group 原成员 4 |
| S3 原请求 | 286 |
| hold 绑定 | 原 HEAD PUT、不可变 PUT、exact readback、排队 HEAD GET、group HEAD PUT 共 5 个 |

每个 hold 都绑定原 relay serial、key、condition 和实际时钟，闭合阶段包含真实暂停区间。
32 个 GET 的闭区间内没有业务 POST 或对象请求，fresh restart 与 settlement 后写 invocation
均为零。oracle 重建权威 SQLite，核对完整性及原随机结果。272 次资源采样的最大间隔
165742467ns，最大单次采样跨度 60718494ns；采样不是内核硬上限。

## 八 cell 开关矩阵

[CI 原矩阵 job](https://github.com/ckanner/scap/actions/runs/46466828372/job/142018040133)
完成全部八个新 cell，独立 oracle、45 项负控及一项正控通过。已取回完整
[原 artifact](https://github.com/ckanner/scap/actions/runs/46466828372/artifacts/15404020671)，
本地再次只读审计通过；业务、来源和语义结果完全相同，只有重检机器分配字节及审计用时不同。
这不是第二次实际。原 26GiB 启动资格超过本地磁盘总量，因此本地矩阵仍为 NOT_RUN，未降低预算。

每个 cell 有 256 条等速 seed；负载为固定 32 秒，12/s 与 32/s 各 off-on-on-off。
全部测量身份 5632、seed 2048、DDL 8。所有臂保持 group cap8、原准入/期限/结果/恢复合同；
新增诊断 GET 共 16 次，off 为 404、on 为 200，单独计量其字节与耗时。

| 负载 / 配对 | 原 ACK off→on | 窗口 ACK off→on | success p99 ms off→on | S3 requests/ACK off→on |
| --- | ---: | ---: | ---: | ---: |
| 12/s，1 | 384→384 | 384→384 | 61.892→62.955 | 21.1745→21.1745 |
| 12/s，2 | 384→384 | 384→384 | 64.031→61.540 | 21.1745→21.1745 |
| 32/s，1 | 715→717 | 682→683 | 1932.342→1934.747 | 18.5972→18.5955 |
| 32/s，2 | 714→717 | 675→680 | 1938.577→1942.240 | 18.5980→18.5955 |

这是有限增长、短期观测开销实验，没有统计显著性、稳态容量或生产 p99 承诺。
低档两对对象请求和双向 bytes/ACK 完全相同；高档完成量稍有变化，必须保留原分母。
不能把这些变化认作优化收益。

## R2 的实测依据

下表取每个开启 cell 的主要 cohort；数值是 exclusive 占总 invocation 时间的百分比。
高档各另有 1 个 single，原完整数据保存在机器证据，未混进 group 均值。

| cell / cohort | roots | 平均 ms/root | PUT | readback | object GET | HEAD CAS | native SQL |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 12-on-1 / single | 384 | 46.972 | 39.817% | 21.465% | 29.359% | 6.333% | 0.267% |
| 12-on-2 / single | 384 | 46.713 | 40.217% | 21.412% | 28.913% | 6.361% | 0.239% |
| 32-on-1 / group | 92 | 362.110 | 43.697% | 24.641% | 28.790% | 1.004% | 0.089% |
| 32-on-2 / group | 92 | 362.605 | 43.879% | 24.685% | 28.679% | 0.910% | 0.087% |

四类对象 I/O 约占 96.9–98.2%。该负载主要受对象路径影响，不能据此说 SQLite 锁是主瓶颈，
也不能从时间占比直接算出并发的收益：对象 hash 依赖、当前 deadline、失败关闭、native
publication、原 HEAD CAS 和回读验证仍须保留。下一项应先固定可独立并发的最小对象集合、
资源归属及跨线程观测语义，再做单机制候选和原始配对验收；默认行为不由本报告改变。

## 质量与原失败

同一生产候选的 stable/nightly 各 1056 项 Rust 单元通过；86 个生产 Rust 文件逐文件行、
函数、region、branch 均精确 100%，总计 18827 / 1696 / 28474 / 3706。该计数只针对
明确列出的第一方生产文件，不把包含测试和依赖的 LLVM 全局总计冒称 100%。
48 项 fixture 单位、80 项工具单位、严格 Clippy 和格式门禁通过。

当前候选 6 个 CI 工作流、31 个 job 全部成功，逐 job ID 位于机器证据。
早期 `8fd9cdc` 有三项 standalone `--locked` 夹具缺少新本地 crate 的 lock 记录，原失败
日志保留；`57a9e4d` 补齐三个独立 Cargo.lock，外部依赖版本未改变，相关完整 job 已重新通过。
该旧失败没有被新通过覆盖或拼接。

本地原件归档 SHA256：`f71c67b119650837bee9e0ddeea62cebe312bda47e3eeba0792d9f49236539d8`。
CI artifact ZIP SHA256：`a458f9d0c992f6047c209306a7adda4e1e93517fc6ef5c7cda6865826dcdb885`。
原运行日志、数据库和凭据不进 git；仓库保留设计、夹具、可追溯摘要及原件摘要值。
AWS Standard、跨 AZ、长运行成本和业务生产 SLO 仍为 NOT_RUN；PR 保持 Draft，未合并。
