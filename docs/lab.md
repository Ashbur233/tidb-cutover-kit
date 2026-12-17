# 隔离环境造数、事务和权限验证

演练工具会创建测试对象或发起写入，请使用独立 TiDB 集群、专用库和账号。先准备已有的正向 TiCDC，过滤范围须覆盖实验表。操练切换和回退时使用[切换与回退指南](cutover.md)。

## 构造数据、验证权限和 CDC

从[完整配置模板](../configs/config.example.ini)复制出 `config.lab.ini`，填写 `[source]`、`[target]`、`[syncpoint]`、`[cdc]`、`[cutover]` 及 `[lab]`。实验命令沿用完整配置解析，需填写 `sync_diff_binary` 路径和正向 changefeed ID。选择 1 至 2 个专用实验库或使用前缀生成默认库名，确保它们均在既有 CDC 的过滤范围内。

```ini
[lab]
prefix = lab_demo
databases = lab_demo_a
user_password =
rows_per_schema = 10000
payload_bytes = 128
output_dir = ./lab_runs
```

在受控的本地配置中填写 `user_password`，限制文件权限为 `600`。`prefix` 以 `lab_` 开头，总长 5 至 20，仅用小写字母、数字和下划线。每库至少 128 行，`payload_bytes` 范围 0 至 4096。先用 `feeds` 确认 `accounts`、`events`、`churn` 各由一个正常的正向任务覆盖，且已开启 Syncpoint。

`setup` 仅在源端创建实验库表并造数，由现有 CDC 同步到目标端。它在两端分别准备实验账号及角色。将提示的实验保护账号与两端控制账号、CDC 写入账号一并加入实际切换配置的 `protected_users`。已有同名前缀清单、表或账号时停止。若中途失败，保留现场，核实已创建对象，选用不冲突的前缀和专用库重新准备。

```bash
python3 -m tidb_cutover.lab_mode feeds --config config.lab.ini
python3 -m tidb_cutover.lab_mode setup --config config.lab.ini --execute
python3 -m tidb_cutover.lab_mode wait --config config.lab.ini --direction forward
python3 -m tidb_cutover.lab_mode compare --config config.lab.ini
```

`wait` 同时核对 CDC 位点和边界之后的 Syncpoint，默认等待 300 秒，可用 `--timeout` 指定秒数。`compare` 对实验表计算行数、摘要和事务账本。先停止对实验表的持续写入并等同步追平，再比较两端。开始切换演练前，可在独立终端分别启动增量负载和长事务。

```bash
python3 -m tidb_cutover.lab_mode load --config config.lab.ini \
  --side source --workers 4 --rate 2 --duration 600 --execute
python3 -m tidb_cutover.lab_mode hold --config config.lab.ini \
  --side source --profile hold --seconds 300 --execute
```

`load` 按 worker 限速并提交真实事务，`hold` 的长事务正常结束时回滚。两者独立于探针，**不会跟随 TGW 模拟摘流**。进入演练摘流步骤前须停止源端持续写入，长事务仅在专门验证会话清理时保留。

## 切换后验证

确认目标端已放流、源端权限回收完成、反向任务正常，再在隔离环境运行。先核对预期写入侧，然后向目标端写入一批实验事务。`probe` 对测试账号发起更新并回滚，仅用于验证权限。

```bash
python3 -m tidb_cutover.lab_mode probe --config config.lab.ini --expect target --execute
python3 -m tidb_cutover.lab_mode load --config config.lab.ini --side target --workers 2 --rate 1 --duration 30 --execute
python3 -m tidb_cutover.lab_mode wait --config config.lab.ini --direction reverse
python3 -m tidb_cutover.lab_mode compare --config config.lab.ini
```

确认两端行数和摘要一致、余额增量等于事件数、无孤立变更记录且目标写入事件已同步。结果保存在 `[lab] output_dir` 下的 `*_manifest.json`、`*_load_*.json`、`*_compare_*.json`。回退后用 `probe --expect source` 核实权限。R2 会移除反向任务并保持正向暂停，不能直接重复以上等待命令。实验对象不会自动清除。

## 持续读写流量和端点切换

`traffic_workload` 使用 `mysql` 客户端循环写入并读回请求 ID。每个 worker 复用一条独立长连接，各 worker 并发读写。每个请求有幂等标识，单次操作失败时按配置退避重试。将[探针模板](../configs/config.traffic.example.ini)复制为 `config.traffic.ini`，为 `[source]` 和 `[target]` 填写测试流量账号。以下使用 4 条连接，模板使用 20 条。确保专用测试表包含在演练所用的 CDC 范围内。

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

首次启动前确认测试库已存在、状态文件未初始化或指向已获准写入的源端。用 `--init` 建表，之后可以省略。已有状态时先参考[演练手册](mode2-mode3-test.md)检查上次批次。

```bash
env -u MYSQL_PWD python3 -m tidb_cutover.traffic_workload --config config.traffic.ini --init
```

```bash
python3 -m tidb_cutover.traffic_workload status --config config.traffic.ini
```

`switch` 更新测试工具的本地端点状态文件。各 worker 随后的操作会关闭旧连接并连到新端点。模式 3 演练可按[测试手册](mode2-mode3-test.md)配置自动联动。手工演练时，可用 `switch --config config.traffic.ini --active paused` 暂停 SQL 和重连，保留现有连接供迁移脚本清理。暂停期间请求持续重试，放流后切到新端点恢复读写。按 `Ctrl+C` 停止探针。
