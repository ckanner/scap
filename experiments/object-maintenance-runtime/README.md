# 持续维护：设计模型与真实合同草案

状态：**HEAD10 生产实现草稿正在单位验证；真实运行 NOT_RUN。**
完整协议见[持续维护设计](../../docs/architecture/continuous-maintenance.md)。当前产品
已验收基线仍为 initial HEAD6、支持 HEAD6–9；PR 中新增 HEAD10 是待验收能力。
本目录的有限模型不证明生产实现，不能默认开启后台工作。

## 本次包含什么

- `spec.py`：有限模型界限、拟议资源上限、真实多轮合同的草案边界及完整成本分母。
- `model.py`：独立的 authority/GC 符号状态机；没有 SQLite、S3、HTTP 或生产 controller。
- `check_model.py`：两个原 accept 的 15120 个有限交错、9 个恢复/闭包场景、15 个具体错误
  策略反例。报告附本目录及设计文档的源码 SHA-256。
- `test_model.py`：模型检查器与声明分母的 15 个单位测试。
- [PLAN.md](PLAN.md)：生产实现后的独立真实合同验收要求。

模型将单调 serial 当作不复用的抽象 exact-CAS 条件，不能据此省略生产 HEAD body/ETag
来自同一次 GET 的要求。模型 retained roots 是三个不透明符号，不复制生产 Merkle
walker，也不证明实际 SQLite 镜像。`MODEL_PASSED` 只适用于这里列明的有限状态。

## 执行只读验证

在仓库根目录运行：

```sh
python3 -m unittest discover -s experiments/object-maintenance-runtime -p 'test_*.py' -v
python3 experiments/object-maintenance-runtime/check_model.py
python3 scripts/check_repo.py
```

检查器只读源码并向 stdout 输出报告，不访问服务、不发网络请求、不创建 cloud 资源。
输出的 `production_implementation: NOT_EVALUATED_BY_MODEL`、`actual_runtime: NOT_RUN`、
`aws_standard: NOT_RUN` 和 `production_slo: NOT_RUN` 保持分开。

## 模型能回答的问题

首派发、已 invoke CAS、策略变更、取消、原响应丢失及本地状态丢失可按不同顺序发生。
同一 accepted intent 只产生一次 effect，旧 candidate 不换 ETag，旧 management
UNKNOWN 不被状态观察改成历史 ACK。取消尚未观察到的 admission 也必须实际推进 HEAD。

GC 的空页、全 Missing 页及普通页用同一原子 cursor 规则；原 DELETE 不能换成新 ETag。
从起点重复访问能发现上轮 frontier 之前的迟到 PUT。已中止 target 可以大于 active，
current 和两个 retained roots 不能漏复制或被删。空代持续重复 LIST 的成本不会归零。

## 模型没有关闭的验收项

模型不覆盖 strict HEAD10 wire 的最大合法编码、所有 production publication constructor、
snapshot/owner descriptor 的完整 hash 身份、原 native gate、权限并发、真实 LIST/DELETE
语义、服务实际资源归还、部署级公平性、长时间成本或 PITR。这些必须在正式生产实现后
分别做精确单位覆盖、原件网络/原生故障合同与独立负控。

`ACTUAL_DRAFT.transcript=NOT_FROZEN` 表示还没有可执行的真实调用账本。不能运行一个
临时循环后给它套用这个 profile，也不能把当前模型结果写成真实维护已通过。
