# 模式 2 和模式 3 三终端演练手册

适用 v0.2.1。Linux ZIP 解压后进入 `tidb-cutover-test/`，用 `python3 -m tidb_cutover --version` 确认版本。本文使用本地探针模拟读写和流量切换。无探针的环境请按[交付检查和切换步骤](cutover.md)操作。

在同一台 Linux 中控机打开三个终端，全部进入仓库根目录。终端 A 跑业务探针，终端 B 跑迁移脚本，终端 C 查看状态并验收。

本文假设正向 CDC 已运行，反向 TiCDC 服务已就绪。模式 3 会自行创建本批次的反向任务。如果已手工建立覆盖相同表的反向任务，先核对现场，再执行切换。

**`cutover --execute` 会实际终止会话、调整账号权限并操作 TiCDC。会话清理涉及当前端所有已有 SQL 连接，包括空闲连接、控制账号和 CDC 账号的连接。请在隔离演练环境执行。** 模拟 TGW 通过本地状态文件控制业务探针摘流和放流。

## 1. 准备配置

已有 `config.cutover.ini` 时继续使用。首次配置从模板复制。

```bash
umask 077
[ -f config.cutover.ini ] || cp configs/config.precheck-cutover.example.ini config.cutover.ini
chmod 600 config.cutover.ini
vi config.cutover.ini
```

| 配置项 | 核对内容 |
| --- | --- |
| `[source]`、`[target]` | 两端 TiDB SQL 地址、端口和迁移控制账号。`[target]` 的 host 和端口须与正向 CDC 的下游地址一致。`[source]` 的账号也用作反向 CDC 的写入账号。 |
| `[cdc] api_url` | 源端正向 TiCDC API 地址。 |
| `[cutover] reverse_api_url` | 以原目标 TiDB 为上游的 TiCDC API 地址。 |
| `[cutover] changefeeds` | 本次演练使用的现有正向任务 ID，多个用逗号分隔。 |
| `[cutover] protected_users` | 填入两端控制账号、CDC 写入账号及其他需保留权限的账号，使用 `'user'@'host'`。如需验证回收写权限，给探针使用保护名单之外的业务账号。 |
| `[cutover] execution_mode` | 填 `interactive`，逐步输入 `yes` 确认。 |
| `[cutover] traffic_state_file` | 填 `./runtime/traffic_endpoint.json`，与 `config.traffic.ini` 中 `[traffic] state_file` 指向同一个文件。这样模式 3 会自动摘流和切换业务探针。 |

首次配置业务探针时复制模板。把占位值及后续命令中的 host、端口、账号和库名改成演练环境的值。示例中的 `lab_demo_a` 须已存在，且 `lab_demo_a.traffic_probe` 在入选正向任务的过滤范围内。探针账号在两端需要 `SELECT`、`INSERT`、`UPDATE` 权限，首次用 `--init` 建表还需要源端 `CREATE` 权限。

```bash
[ -f config.traffic.ini ] || cp configs/config.traffic.example.ini config.traffic.ini
chmod 600 config.traffic.ini
vi config.traffic.ini
```

## 2. 终端 A 先核对状态，再启动源端业务

```bash
python3 -m tidb_cutover.traffic_workload status --config config.traffic.ini
```

下表按模板 `first_side = source`、`second_side = target` 说明。对照输出中的端点地址和 `state_file` 实际路径。状态文件仅指定测试请求发往何处，不能证明探针进程在运行或真实 TGW 已调权。

| 输出 | 如何处理 |
| --- | --- |
| `<not initialized>` | 首次使用时预期返回 1。确认两端地址、正向任务和源端可写后初始化。 |
| `first` | 探针指向源端。已有测试表时按下方日常启动命令运行。 |
| `paused` | 已摘流，暂不发送新 SQL。查原批次，确认能否续跑或回退。 |
| `second` | 指向目标端。新切换会报「当前为 second，期望 first」。先核对原批次，不能直接把探针切回源端。 |

### 首次初始化

仅在端点未初始化、已确认源端是当前业务写入端时执行。`--init` 会在当前端建表并继续读写。

```bash
python3 -m tidb_cutover.traffic_workload switch --config config.traffic.ini --active first
env -u MYSQL_PWD python3 -m tidb_cutover.traffic_workload --config config.traffic.ini --init
```

### 已有表时启动

确认状态为 `first` 后启动一个探针进程。首次初始化后已在运行时跳过。`env -u MYSQL_PWD` 避免继承环境中的密码。

```bash
env -u MYSQL_PWD python3 -m tidb_cutover.traffic_workload --config config.traffic.ini
```

`workers = 20` 启动 20 个并发 worker，每个 worker 复用一条 MySQL 长连接，完成一次写入和读回后等待 200 毫秒。已有配置可以在启动命令末尾加 `--workers 20 --interval 200ms` 覆盖。每次写入自动提交，连接在两轮之间保持打开。

交互终端中，绿色表示本周期读写成功，黄色表示摘流或重试，青色表示放流或端点切换，红色表示请求失败。设置 `NO_COLOR=1` 或将输出重定向到文件时使用纯文本。

终端 A 应显示 `active=first`，写入和查询计数持续增长。保持探针运行，然后在终端 C 先从源端取一条近期写入的 `request_id`，再到目标端查询同一条记录。将下面的 `REQUEST_ID` 换成实际值，等正向 CDC 同步到位后再继续。

```bash
mysql -h SOURCE_HOST -P 4000 -u TRAFFIC_USER -p \
  -e "SELECT request_id, created_at FROM lab_demo_a.traffic_probe ORDER BY created_at DESC LIMIT 5;"

mysql -h TARGET_HOST -P 4000 -u TRAFFIC_USER -p \
  -e "SELECT request_id, created_at FROM lab_demo_a.traffic_probe WHERE request_id = 'REQUEST_ID';"
```

## 3. 终端 B 执行模式 2 和模式 3 的只读检查

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
```

模式 2 通过时终端会显示「预检查结果：通过」。如有未通过项，先查看 `precheck_report.txt`。报告路径以终端输出为准，详细 JSON 中的状态为 `PRECHECK_PASS` 或 `PRECHECK_FAIL`。

```bash
python3 -m tidb_cutover cutover-check --config config.cutover.ini
```

看到「业务探针联动已就绪」和「只读检查通过」后，确认打印的正向任务和反向任务 ID 对应正确。源端和目标端都会输出总连接、活跃连接、空闲连接及事务样本数。模式 2 和模式 3 都可以独立于模式 1 执行。

前置检查会列出源端 KILL 预估用时、节点并发数和估算吞吐量。源端预估超过 20 秒时，先安排 TiDB Server 重启清会话方案，再重新做只读检查。正式摘流前，脚本会按最新连接数复核一次。

## 4. 终端 B 执行切换

```bash
python3 -m tidb_cutover cutover --config config.cutover.ini --execute
```

根据终端提示逐步输入 `yes`，保持终端 A 运行。启用联动后，「源端摘流」自动让探针进入 `paused`。新的 SQL 暂停发送，业务请求持续重试，已有长连接保留给迁移脚本 KILL。

终端 B 按编号显示居中步骤标题，确认提示和结果在对应标题下方。续跑时先显示已完成步数和最近一步。会话清理在终端预览前 5 条连接。超过 5 条时，复制日志里的 `less -S` 命令，在另一个终端查看本批次、本轮的完整 TSV 清单。

终端 A 应打印 `[模拟 TGW 摘流] first -> paused`。在途 SQL 结束后，完整暂停周期应显示 `active=paused`、本周期写入和查询均为 `0`，同时本周期重试大于 `0`。确认「源端立即清理会话」后，在终端 B 核对每个 TiDB 节点的终止数和用时。若切换快于探针统计周期，用端点切换日志核对经过的状态。

| 终端 B 的位置 | 需要记录和对照的值 |
| --- | --- |
| 01 之前、08 创建反向链路 | 「启动时目标端时间」与「反向 CDC 起点时间」后面的原始 TSO 应完全相同。 |
| 05 源端停写、06 正向追平 | 每条正向 CDC 的「要求覆盖时间」对应 `source_stop_ts`，已同步和推进位点都应达到它。 |
| 09 目标端放流、11 放流后检查 | 每条反向任务的「要求覆盖时间」对应 `reverse_ready_ts`。此值在放流前另行取得。 |

位点按 UTC+08:00 显示，括号内是原始整数。需要复核时使用[原批次 TSO 核对命令](cutover.md)，不要根据日期反推精确起点。

**反向任务确认 `normal` 后可以放流，探针会自动切到 `second`。** 放流后才回收原源端写权限并核对反向追平。摘流至回收完成之间，演练环境须阻断其他业务直连原源端写入，并在反向回放期间保持表结构稳定。如果切换在放流前中断，保持探针当前状态，按本手册末尾的中断处理步骤操作。

原源端回收会在批次目录写入 `permissions_restrict_*.sql` 和 `permissions_original_grants_*.sql`，并在终端和报告列出各自路径。回收文件中的 `VERIFIED` 标记表示对应账号已经复核。原授权 SQL 用于核对，恢复时使用原批次的续跑或回退流程。

## 5. 终端 C 验收目标端流量

```bash
python3 -m tidb_cutover.traffic_workload status --config config.traffic.ini
```

探针会关闭旧客户端，并让各 worker 连到目标端继续读写。回终端 B 确认「源端回收写权限并复核会话」及「放流后检查」。切换完成后，将 `RUN_DIR` 换成此次 `cutover --execute` 输出的实际批次目录。

放流观察会在开始、约每 15 秒、延迟状态变化及结束时输出摘要。每次采样依然保存在批次状态文件中。最后的「批次结果」区列出状态码、状态文件和步骤报告。

在「目标端放流」后检查 `[停写窗口]`。目标为 50 秒，计入逐步确认和续跑前的等待。KILL 后连接和事务都为零时，会立即通过复查。

```bash
RUN_DIR='runs_cutover/cutover_BATCH_ID'
python3 -m tidb_cutover cutover-report --run-dir "$RUN_DIR"
```

- 在终端 A 确认 `[模拟 TGW 放流] paused -> second`。随后 `active=second` 的本周期写入和查询应大于 `0`，稳定后本周期重试和失败轮次应为 `0`。日志右侧的累计重试包含摘流期间的重试。
- 在报告里确认 `MOCK_TGW_COMPLETED_BUSINESS_UNCONFIRMED`，并在 TiCDC 核对正向任务已暂停、反向任务为 `normal`。
- 用下面的命令从目标端选一条放流后新增的 `request_id`，再到原源端查询同一条记录，确认反向增量已到达。

```bash
mysql -h TARGET_HOST -P 4000 -u TRAFFIC_USER -p \
  -e "SELECT request_id, created_at FROM lab_demo_a.traffic_probe ORDER BY created_at DESC LIMIT 5;"

mysql -h SOURCE_HOST -P 4000 -u TRAFFIC_USER -p \
  -e "SELECT request_id, created_at FROM lab_demo_a.traffic_probe WHERE request_id = 'REQUEST_ID';"
```

验收完毕后，在终端 A 按 `Ctrl+C` 停止探针，保留报告和原执行批次目录。

## 中断处理与回退

沿用原配置和原执行批次目录。将 `RUN_DIR` 设为失败时终端显示的状态文件所在目录。

```bash
RUN_DIR='runs_cutover/cutover_BATCH_ID'
python3 -m tidb_cutover cutover-status --config config.cutover.ini --run-dir "$RUN_DIR"
python3 -m tidb_cutover cutover-report --run-dir "$RUN_DIR"
```

### 目标端尚未放流

如果报告允许续跑，修复问题后用原批次续跑。若停在自增 ID 检查，先按该批次的 `auto_increment_plan.json` 核对目标端分配位点。如果在源端模拟摘流后结束演练，且报告确认没有数据库或 CDC 修改意图，可手工用 `switch --config config.traffic.ini --active first` 恢复源端探针。

```bash
python3 -m tidb_cutover cutover-resume --config config.cutover.ini --run-dir "$RUN_DIR" --execute
```

如果决定回退，且报告显示可进入 R1，执行以下命令。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini --run-dir "$RUN_DIR" --rollback R1 --execute
```

### 目标端可能已有写入

如果 `target_may_have_writes` 为 `true`，回退须核实 R2 条件。启用联动时，R2 的「目标端摘流」会暂停探针发送目标端 SQL。**R2 会移除本批次反向任务并删除原源端 `tidb_cdc` 库，旧正向任务保持暂停。** 确认允许清理后才执行。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini --run-dir "$RUN_DIR" --rollback R2 --execute
```

启用联动时，R1 或 R2 会在恢复源端权限后自动把探针切回 `first`。用以下命令确认当前端点。

```bash
python3 -m tidb_cutover.traffic_workload status --config config.traffic.ini
```

如果终端 A 的探针已停止，重新启动时省略 `--init`。

```bash
env -u MYSQL_PWD python3 -m tidb_cutover.traffic_workload --config config.traffic.ini
```

## 再次演练前

1. 对照原执行批次及探针状态，确认上一次切换如何结束。停止探针不会清除状态，`initial = first` 也不会覆盖已有端点。
2. 已完成切换且继续由目标端承载业务时，保持 `second`。不要为了通过检查而启动另一轮切换。若要恢复原方向，按原批次评估 R2 及清理范围。
3. R1 后核实保留的反向任务和目标端授权。R2 后核实目标端授权、正向任务的新同步起点和数据基线。两种回退完成后都需独立验证源端业务。
4. 确认源端为唯一业务写入端、目标允许正向同步、正向任务正常、反向 ID 无冲突、探针为 `first` 后，再从第 3 节重新检查。若环境尚未恢复，不要改输出目录绕过旧批次。
