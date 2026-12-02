# 隔离演练

演练工具会创建测试对象或发起写入，请使用独立 TiDB 集群、专用库和账号。先准备已有的正向 TiCDC，过滤范围须覆盖实验表。操练切换和回退时使用[切换与回退指南](cutover.md)。

## 构造数据、验证权限和 CDC

从[完整配置模板](../configs/config.example.ini)复制出 `config.lab.ini`，填写 `[source]`、`[target]`、`[syncpoint]`、`[cdc]`、`[cutover]` 及 `[lab]`。实验命令沿用完整配置解析，需填写 `sync_diff_binary` 路径和正向 changefeed ID。选择 1 至 2 个专用实验库或使用前缀生成默认库名，确保它们均在既有 CDC 的过滤范围内。

```ini
[lab]
prefix = lab_demo
databases = lab_demo_a
user_password = <lab-password>
rows_per_schema = 10000
payload_bytes = 128
output_dir = ./lab_runs
```

`setup` 仅在源端创建实验表并造数，由现有 CDC 同步到目标端。它在两端分别准备实验账号及角色。将提示的实验保护账号与两端控制账号、CDC 写入账号一并加入 `protected_users`。

```bash
python3 -m tidb_cutover.lab_mode feeds --config config.lab.ini
python3 -m tidb_cutover.lab_mode setup --config config.lab.ini --execute
python3 -m tidb_cutover.lab_mode wait --config config.lab.ini --direction forward
python3 -m tidb_cutover.lab_mode compare --config config.lab.ini
```

`wait` 同时核对 CDC 位点和边界之后的 Syncpoint，`compare` 对实验表计算行数和摘要。开始切换演练前，可分别启动增量负载和长事务。

```bash
python3 -m tidb_cutover.lab_mode load --config config.lab.ini \
  --side source --workers 4 --rate 2 --duration 600 --execute
python3 -m tidb_cutover.lab_mode hold --config config.lab.ini \
  --side source --profile hold --seconds 300 --execute
```

演练切换后可在原目标端写入测试事务，随后使用 `wait --direction reverse` 和 `compare` 检查原源端是否收到增量。使用 `probe --expect target --execute` 检查业务账号的预期写入侧，回切源端后改为 `--expect source`。

## 持续读写流量和端点切换

`traffic_workload` 使用 `mysql` 客户端循环写入并读回请求 ID。每个 worker 复用一条独立长连接，各 worker 并发读写。每个请求有幂等标识，单次操作失败时按配置退避重试。复制一份单独的 `config.traffic.ini`，为 `[source]` 和 `[target]` 填写测试流量账号，加入以下配置。确保专用测试表包含在演练所用的 CDC 范围内。

```ini
[traffic]
first_side = source
second_side = target
initial = first
state_file = ./runtime/traffic_endpoint.json
database = lab_demo_a
table = traffic_probe
workers = 4
interval = 500ms
max_retries = 5
```

首次启动时用 `--init` 建表，之后可以省略。脚本持续运行时用另一个终端查看或切换测试客户端端点。

```bash
python3 -m tidb_cutover.traffic_workload --config config.traffic.ini --init
```

```bash
python3 -m tidb_cutover.traffic_workload status --config config.traffic.ini
python3 -m tidb_cutover.traffic_workload switch --config config.traffic.ini --active second
```

`switch` 更新测试工具的本地端点状态文件。各 worker 随后的操作会关闭旧连接并连到新端点。模式 3 演练可按[测试手册](mode2-mode3-test.md)配置自动联动。手工演练时，可用 `switch --config config.traffic.ini --active paused` 暂停 SQL 和重连，保留现有连接供迁移脚本清理。暂停期间请求持续重试，放流后切到新端点恢复读写。按 `Ctrl+C` 停止探针。
