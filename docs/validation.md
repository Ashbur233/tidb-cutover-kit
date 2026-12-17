# 模式 1 数据一致性校验

工具从目标端 `tidb_cdc.syncpoint_v1` 获取配置中 changefeed 的最新 `primary_ts` 和 `secondary_ts`，校验 TSO 及可选的新鲜度限制，再让 `sync_diff_inspector` 比对源端和目标端各自的快照。两端都需要保留对应的历史版本，直到校验结束。

## 配置并运行

从仓库根目录复制[完整配置模板](../configs/config.example.ini)，填写两端连接、`[run] sync_diff_binary`、`[syncpoint] changefeed` 和校验范围。多个 TiCDC 集群共用同一个下游时，配置 `[syncpoint] cluster_id` 以精确匹配。

```bash
umask 077
[ -f config.ini ] || cp configs/config.example.ini config.ini
chmod 600 config.ini
vi config.ini
```

| 项目 | 执行前确认 |
| --- | --- |
| 工具 | 中控机可执行 `mysql` 和 `[run] sync_diff_binary` 指向的文件。`init` 通过后仍需跑一次实际比对。 |
| 复制范围 | 每份配置选择一个正向任务。`target_check_tables` 只选它覆盖的业务表。多任务分别配置校验范围、轮次文件和结果目录。 |
| 快照 | `primary_ts` 用于源端，`secondary_ts` 用于目标端。`max_age` 模板为 `2h`，`0s` 关闭新鲜度检查。核对两端 GC 保留时间能覆盖等待和比对耗时。 |
| 历史记录 | `[history] cluster` 可选 `source` 或 `target`，默认为目标端。事先准备历史库。模板使用 `test.sync_diff_check_history`。 |
| 资源 | 模板 `check_thread_count = 4`、`run_timeout = 12h`。根据两端负载和中控机磁盘空间安排并发与执行窗口。 |

**以下命令会创建或写入历史表。** 确认历史库、表名和操作授权后再执行。

```bash
python3 -m tidb_cutover init --config config.ini
python3 -m tidb_cutover check-once --config config.ini
```

`init` 校验 Syncpoint 并在 `[history]` 指定的库创建历史表。账户需要能查询业务表与元数据、读取目标端 Syncpoint，并在配置的历史库创建历史表和写入记录。若校验范围包含历史表所在库，使用 `!库名.表名` 排除历史表。

## 校验范围

| 配置 | 方式 |
| --- | --- |
| `mode = small` | 每次检查 `[scope] target_check_tables` 指定的固定范围。 |
| `mode = large`、`large_strategy = explicit` | 每次检查操作方指定的表。 |
| `mode = large`、`large_strategy = round_robin` | 先估算目标端表大小，再按累计大小把表分到 `total_rounds` 个轮次。估算优先使用 `TIKV_REGION_STATUS`，其次使用 `information_schema.TABLES`。 |

轮询模式每次执行一轮。分组与进度保存在 `[run] round_state_path`。遇到 `ERROR` 保留当前轮次，其他校验结果推进轮次。完成一轮周期或表清单变化后会重新分组。

```bash
python3 -m tidb_cutover monitor --config config.ini
```

`monitor` 默认立即运行，`run_immediately = false` 时首次先等待。每批结束后等待 `[run] interval` 再检查，模板为 `24h`。每批使用 `[run] lock_file`。使用同一锁文件的切换流程与数据校验互斥。切换前等当前批结束，在等待期间按 `Ctrl+C` 停止监控。

轮询需核对一个完整周期内每批的 `round_id`、`total_rounds` 和实际命中表。不同轮次可能使用不同的 Syncpoint，单轮通过只证明本轮范围。差异批次也会推进轮次，复查具体表可另用固定范围配置。

## 查看结果

每批在 `[run] output_dir` 下生成独立目录。`run_result.json` 记录结果、快照 TSO 和历史写入错误，`table_results.json` 记录表级结果，`sync_diff_output/summary.txt` 是比对工具的原始摘要。归档的 `sync_diff_config.toml` 对密码脱敏。

| 结果 | 含义 |
| --- | --- |
| `EQUAL` | 本批校验范围内的结构和数据一致。 |
| `MISMATCH` | 摘要中存在结构或数据差异。 |
| `ERROR` | 校验失败，例如 Syncpoint 过期、零表命中、超时或摘要无法解析。 |

`check-once` 一致时返回 `0`，差异或批次错误返回 `2`。另查 `history_error`，本地校验通过时仍可能写历史失败。报告未完整生成时先看 `run_result.json` 的 `error` 和工具日志。

## 异常处理

- 无可用 Syncpoint 时核对目标集群、changefeed、集群 ID、开关及生成周期。位点过旧时先排查同步延迟和历史版本可用性。
- 工具失败时检查可执行权限、超时、`sync_diff_stdout.log`、`sync_diff_stderr.log` 和摘要。命中零表时先核对过滤规则、账号可见性和实际表名。
- 发现差异时保留本次快照位点、表级结果和摘要。核实差异范围与业务影响，经批准处理后再校验。`export_fix_sql` 只控制是否生成修复建议，脚本不会执行修复。
- 保护输出目录，尤其是可能含业务数据的修复建议、日志及运行期间的临时配置。对外交接前单独审查内容。
