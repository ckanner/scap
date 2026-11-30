# 当前候选的容量与资源恢复合同

实际状态：**NOT_RUN**。本目录实现新的独立合同，不借用旧实验的 PASS，
不把合成单位或前置资格检查当成数据库实际验收。先行设计见
[remaining-capacity-recovery-contract.md](../../docs/engineering/remaining-capacity-recovery-contract.md)。

本行指当前修正后的候选。原 `c2c2f1d` 的四个完整实际 job 均失败；`5d41245` 的
第二轮四个 actual 均失败，其中 1 GiB 和默认 10 GiB 均已到独立审计后因固定 sibling
reader 导入缺失而失败，不能转记为通过。前置环境资格和
正式构建成功不等于实际通过。第二轮原件由独立小诊断及有完整 hash 的分块归档保存。

当前修正两个已观察到的夹具错误：一是原 daemon 退出与 procfs 拆除竞争时，内核可
返回 ESRCH/EACCES，而非只有 ENOENT；二是容量独立 reader 没有显式加载其固定
`head5_audit` 依赖。退出现在必须由映射后原 pidfd 的实际可读终态证明，并单列原 errno、
操作位置和时间；活进程权限错误、持久化错误、未知 fd 错误仍失败，不补零样本、不放宽
原 100 ms 采样周期与 2 s 端点/gap。reader 在独立干净进程和预先注入同名假模块的
情况下都只绑定仓库内的原 reader。44 项夹具单位通过，修正后完整实际仍需重跑。

`200a417` 的 daemon 原件进一步定位了冷 image ENOSPC 夹具的边界错误：空的 64 MiB
cache 恰好接受全部 64 MiB filler，循环因达到上限停止，没有执行注释中要求的失败
探测。该次原件保留为 FAILED。当前修正只在 statvfs 已证明 available_blocks=0 且
已分配恰好达到原上限时，执行一次固定 4096-byte 的 failure-only fallocate；必须
返回 ENOSPC。意外分配成功、其他 errno 或空间变化立即失败并清理，不继续分配。
成功分配预算仍为 64 MiB，审计器独立核对 allocated bytes 和 probe 的 offset/length/
errno。新 7 项端口/reader 单位覆盖此边界及反例，全部夹具 51 项通过；实际仍须重跑。

## 固定入口

| profile | 实际工作 | 启动磁盘资格 | 实际时限 |
| --- | --- | --- | --- |
| `permits-v1` | 十个32MiB组合：permits1/2、cold竞争者2/3、COPY/S2/cold轮流先持有 | 16GiB空闲 | 1800秒 |
| `daemon-faults-v1` | 正式daemon两个group OOM、HEAD后私有卷ENOSPC、冷image写ENOSPC | 16GiB空闲、systemd/cgroup v2/sudo/strace | 1200秒 |
| `capacity-gib1-v1` | 原1GiB独立BLOB、39个原Execute、原UNKNOWN、全缓存和后端重启 | 16GiB空闲 | 3600秒 |
| `capacity-default-quota-v1` | 原默认10GiB/2,621,440页、超过9GiB独立BLOB、真实metadata tail和一次超额页拒绝 | **64GiB空闲** | 10800秒 |

[spec.py](spec.py)冻结整个工作量和预算。CLI没有缩规模、扩大deadline、重试业务SQL、
更换旧worker身份或把default-quota改成小库的选项。缺少资格记录NOT_RUN并非零退出。
GitHub独立workflow自动对PR/main生成四个job，10GiB不由manual dispatch或路径过滤关闭。
若平台普通runner无法提供64GiB，job保留NOT_RUN原件；需要合格runner后重跑。

并发排队按 profile 分开，运行中的原件不因新提交取消。默认 10 GiB 保留最初 workflow
的 concurrency group，使改排队策略之前已运行的原实验也能完整结束；三个独立较短
profile 可以先验证夹具修复，不等待默认 profile 的最长三小时实际预算。每个候选仍
包含全部四个 profile，规模、时限、门槛和 fail-fast=false 均不变。

## 执行

使用固定Rust1.90.0、Node22.16.0、SeaweedFS4.51、正式release构建，
不带LLVM coverage环境。下面的路径必须指向同一冻结候选的原build receipt和二进制：

```sh
python3 -B experiments/resource-recovery-stress/run.py \
  --profile permits-v1 --preflight-only --private-root /owned/work \
  --evidence /owned/evidence/qualification

python3 -B experiments/resource-recovery-stress/run.py \
  --profile permits-v1 --server /owned/release/scapd \
  --node /owned/node/bin/node --weed /owned/tools/weed \
  --build-record /owned/build/build.json --private-root /owned/work \
  --evidence /owned/evidence/actual

python3 -B experiments/resource-recovery-stress/run.py \
  --profile capacity-default-quota-v1 --worker /owned/release/scap-object-network \
  --weed /owned/tools/weed --build-record /owned/network-build/build.json \
  --private-root /owned/work --evidence /owned/evidence/default-quota

python3 -B experiments/resource-recovery-stress/controls.py \
  /owned/evidence/actual --output /owned/evidence/counterfactuals
```

输出目录必须全新；失败原件不会覆盖。private-root只放本次创建的后端、cache、
私有凭据和压力trigger；不得当artifact根上传。public evidence保存无凭据的配置、
原SDK请求/响应、输入/Request/完整随机结果、S3逐次原件、实际process/kernel/syscall
记录和冻结source/build/native archives。凭据与数据库业务输入分开；这些工作负载只产生
本实验随机数据。

## 实际边界与独立证据

小组合通过正式scapd、公开Node SDK和真实认证S3 TCP运行。透明代理逐字转发签名请求，
保留条件头/ETag/上游响应；before-forward gate有明确discard，不会在teardown中release
旧HEAD候选。普通错误、晚到HTTP响应和UNKNOWN均进入原调用分母。新进程使用新的
永久worker ID和空cache；原业务Execute只提交一次，恢复只lookup/cancel同一原身份。

恢复permit竞争以实际chunk GET到达证明占用。两个gate之间不靠sleep猜测状态。
超额cold/COPY不得进入对象I/O；S2允许固定32GET/1MiB以内的原descriptor/binding、同创建
身份的abort-proof/restore-completion（含404）和target HEAD前置元数据，禁止source
payload、target PUT和本地image创建。8个固定短probe必须在
释放gate前完成；之后显式管理follow-up验证permit归还。

故障daemon位于唯一owned unit的cgroup及96MiB私有tmpfs内。压力助手只触发环境，
不能提供数据库故障PASS。OOM要求正式原daemon的内核group OOM counters、systemd
oom-kill和SIGKILL状态；ENOSPC要求原daemon的write/pwrite/fallocate失败，fd由实际
open/dup/close轨迹归属到私有SQLite/WAL/image。strace保留至4096字节路径，write
正文仅记raw地址；路径截断、未归属fd、helper替代、controller主动kill均拒绝。
唯一助手由pre-exec observer在unit内启动，随后原PID直接exec正式daemon；不依赖
不同systemd Exec命令是否共用临时挂载。助手的原PID/start ticks/argv/cgroup/挂载namespace
与父进程均留存并核对，所有结束路径由整个owned unit回收。

pre-exec observer把自身/proc目录fd送出后exec原scapd；采样与原PID/start ticks/boot id
绑定，strace另要求可证明同一PID namespace映射。正式exe和strace完成验证后开始采样；
100ms目标间隔及实际gap原样报告。reader固定要求每个gap不超过2000ms，首末样本分别
覆盖ready和terminal两端2000ms容差。终态Z缺少RSS/HWM单独计数，活进程缺失内存值、
首尾缺失或间隔超标均失败。采样最大RSS不冒充硬峰值；系统cgroup值和daemon进程样本分开。

容量装配只继承原Capacity并显式注入TeeWorker，直接启动原正式二进制。
原stdin.write/stdout.readline行被逐字保存，不重新序列化返回dict，不增发任何操作。
默认10GiB的每次page_count、bulk/tail决定、同大小UPDATE及超额页前后完整authority，
因此能由独立reader重新核对。原S3历史流式处理、active request数有上限。
全进程退出后复制唯一闭合image，独立只读SQLite执行integrity_check并逐行hash每个BLOB。
这不是第二次S3恢复。旧容量代理只存对象hash/长度，因此不宣称独立重建全部原S3对象图，
也不宣称从最终image能重读被覆盖的历史BLOB版本。

## 审计与负控

`oracle.py`不导入runner、SDK或产品数据库代码。它读取完整原件，固定预算、来源和原
build/native archive先校验，再核对真实调用、S3、进程、kernel、全量结果与数据。
`controls.py`在原件之外的counterfactual副本修改指定字段并更新相应hash bookkeeping，
每个适用负控必须命中确定的语义guard；篡改controller summary的正控仍须通过。
default-quota的完整native audit只做一次，负控上下文绑定该source/image/PID原件；
不能由skip_native选项创建PASS。所有负控结束重新hash原image和全部原件，再跑未改正控。
counterfactual报告明确不是actual数据库运行。

CI 在原件和负控检查之后打包整个公开证据目录，使用 tar 保留 hard links，再用 gzip
压缩并按原字节顺序分成至多 64 个、每个不超过 256 MiB 的可独立下载片段。manifest 同时记录完整压缩流和每片的 SHA-256、长度、顺序及 complete 标志；下载后必须逐片校验、按 manifest 顺序连接，再校验整体 SHA-256，最后解压。中途失败或超出 16 GiB 传输上限的 manifest 明确 complete=false，不能当完整原件。

失败 stderr、run/build 记录和 manifest 另存小型 diagnostics artifact；小型副本不替代原归档。每片单独上传，避免超过下载接口的 512 MiB 限制。原始 actual/evidence 预算不因此改变。负控视图指向同一已审计 10 GiB image；不能直接将目录交给会展开
hard links 的 ZIP 上传，把一份图像复制几十次。打包在实际结束后单列，不改变任何
业务、采样、审计预算或原始失败记录。

此合同不给AWS Standard、跨AZ、设备冷缓存、主机断电、无限持续负载或生产SLO背书。
10GiB薄worker容量与256MiB cgroup正式daemon故障是独立profile，不做交叉能力外推。


## 首次冻结 CI 与观测器修正

原 `c2c2f1d` 运行保留于
[46483077585](https://github.com/ckanner/scap/actions/runs/46483077585)。
permits、1 GiB capacity 和 daemon-fault 三个 job 在正式构建通过后失败。
准备本修正时，默认 10 GiB job 仍在执行；本次推送不会取消它，也不从其他 job 推断其结果。

取回的 daemon 原失败发生在故障注入前：systemd 私有 mount namespace 使用不同 procfs
挂载，跨两个挂载比较目录 device/inode 错误地拒绝了同一个原 daemon。修正将原 Unix
socket 的内核 SO_PEERCRED、传递的 proc FD 与两个原始 PID/starttime、PID/mount namespace、
cgroup、argv 和 executable 视图相互绑定；仍明确拒绝跨 PID namespace 的目标。
原 device/inode 仍入账，并要求原传递目录 FD 的身份连续。新增三十个独立绑定篡改子例均拒绝。

另外两个较大原归档仍保留在上述运行中。本版将小型诊断与可无损重组的完整分块归档分开，
使后续失败无需下载数 GiB 单 artifact 才能定位；actual 预算和验收条件保持原值。
新源码的 actual 在完整冻结 profile 执行前仍为 NOT_RUN，合成检查与实际验收分别记录。
