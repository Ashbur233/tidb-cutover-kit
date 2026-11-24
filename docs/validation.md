# 数据一致性校验

工具从目标端 `tidb_cdc.syncpoint_v1` 获取配置中 changefeed 的最新 `primary_ts` 和 `secondary_ts`，校验 TSO 及可选的新鲜度限制，再让 `sync_diff_inspector` 比对源端和目标端各自的快照。两端都需要保留对应的历史版本，直到校验结束。

## 配置并运行

从仓库根目录复制[完整配置模板](../configs/config.example.ini)，填写两端连接、`[run] sync_diff_binary`、`[syncpoint] changefeed` 和校验范围。多个 TiCDC 集群共用同一个下游时，配置 `[syncpoint] cluster_id` 以精确匹配。

```bash
cp configs/config.example.ini config.ini
chmod 600 config.ini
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

`monitor` 按 `[run] interval` 定期检查，每批检查使用 `[run] lock_file`。使用同一锁文件的切换流程与数据校验互斥。

## 查看结果

每批在 `[run] output_dir` 下生成独立目录。`run_result.json` 记录结果、快照 TSO 和历史写入错误，`table_results.json` 记录表级结果，`sync_diff_output/summary.txt` 是比对工具的原始摘要。归档的 `sync_diff_config.toml` 对密码脱敏。

| 结果 | 含义 |
| --- | --- |
| `EQUAL` | 本批校验范围内的结构和数据一致。 |
| `MISMATCH` | 摘要中存在结构或数据差异。 |
| `ERROR` | 校验失败，例如 Syncpoint 过期、零表命中、超时或摘要无法解析。 |

`export_fix_sql` 可以让比对工具生成修复建议，是否执行由操作方审核决定。
