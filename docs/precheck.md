# 切换前预检查

预检查只查询两端 TiDB 和正向 TiCDC，并写入本地报告。使用[预检查与切换模板](../configs/config.precheck-cutover.example.ini)填写源端、目标端连接和 `[cdc] api_url`。

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
```

默认发现配置命名空间里的任务。也可在 `[cutover] changefeeds` 填写逗号分隔的任务 ID。兼容仅配置 `[syncpoint] changefeed` 的旧配置。

| 检查项 | 判定依据 |
| --- | --- |
| 正向 CDC | 任务为 `normal` 且没有错误。checkpoint 和 resolved 延迟满足 `[cdc] max_lag`。下游 host、端口与 `[target]` 匹配，且能确认开启 Syncpoint 和配置表过滤规则。 |
| 视图、序列、全局 SQL 绑定 | 比对两端控制账号可查询到的对象及定义。序列核对元数据，实际分配位置需另外核实。绑定比较忽略创建和更新时间。 |
| 账号、授权及认证 | 按 `User@Host` 对比授权、默认角色、锁定状态和插件。`mysql_native_password` 的凭据指纹只在内存中比较。认证配置无法核实时，报告标记为未核实。 |
| DM 元数据 | 两端分别查询 `dm_meta`。发现该库时检查 `dmsyncnew` 账号是否存在。此项仅记录。 |

参与判定的检查全部通过时返回 `PRECHECK_PASS`。存在差异、查询失败或认证未核实时返回 `PRECHECK_FAIL`，退出码为 `2`。活跃事务采样见 [`cutover-check`](cutover.md)。

结果保存到 `[run] output_dir` 下独立的 `precheck_<批次>` 目录，含 `precheck_report.txt`、`precheck_result.json` 和对象明细 TSV。报告可能包含对象定义，应该限制访问。

```bash
python3 -m tidb_cutover precheck-report --run-dir runs_cutover/precheck_BATCH_ID
```
