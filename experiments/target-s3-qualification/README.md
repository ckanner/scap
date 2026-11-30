# 目标环境输入绑定

[R6 设计](../../docs/engineering/target-s3-qualification.md)定义实际目标、权限、固定负载、
预算、数字 SLO、故障与成本证据。此目录当前实现**离线输入检查**；没有 AWS 实际 runner，
没有云权限发现、网络请求、自动建资源、删除或生产配置修改。

从 [target-profile.example.json](target-profile.example.json) 复制一份到本次独立目录，
填写确定的非秘密输入。artifact 路径相对 profile 目录，绑定原配置/授权/工作负载文件
的 SHA-256；最多 4 MiB/文件、64 KiB/profile，禁止路径逃逸及符号链接。凭据只写
环境变量名称，检查器不读取对应值。首版范围是商业 AWS 分区、无点号的 general-purpose
bucket、区域 HTTPS endpoint、STANDARD、显式 worker IDs；其他 profile 另行设计。

```sh
python3 -B experiments/target-s3-qualification/check_inputs.py /owned/target/profile.json \
  --output /owned/target/new-input-report.json
python3 -B -m unittest discover -s experiments/target-s3-qualification -p 'test_*.py' -v
```

| exit | status | 含义 |
| --- | --- | --- |
| 0 | INPUTS_COMPLETE_NOT_RUN | 输入结构和引用 bytes 齐全；权限是否生效、部署资格与实际均未验证。 |
| 2 | INPUTS_INCOMPLETE_NOT_RUN | 保留明确缺失字段，不编造账号、region、阈值或预算。 |
| 1 | INVALID_INPUTS_NOT_RUN | 字段、约束、hash、路径、数字或源文件无效；不回显任意输入/可能的秘密。 |

所有输出的 `actual_network_requests=0`、`credentials_read=false`，AWS、合格时间源与
生产 SLO 都是 NOT_RUN。即使时间模式声明 qualified，也只绑定提供者 profile 原件，
不把客户端填写的字符串视为可信时钟。完整输入不授予外部写入，也不替代维护者已有
授权或原候选的正式 unit/native/HTTP/S3/fault 门槛。

后续目标 runner 必须装配冻结的正式实现，并遵守 R6 Q0–Q10、命名空间与停止/清理合同。
输入检查、模型或本地兼容 S3 不会产出该 runner 的实际 PASS。
