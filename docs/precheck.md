# 模式 2 切换前预检查

在切换前、修正配置或处理差异后各运行一次，保留每次报告。此命令不依赖模式 1 的历史表、`sync_diff_inspector`、反向 API 或本地业务探针。模式 3 的 `cutover-check` 还会检查切换所需的拓扑、授权保护和会话预算，两项结果应分别核对。

预检查只查询两端 TiDB 和正向 TiCDC，并写入本地报告。使用[预检查与切换模板](../configs/config.precheck-cutover.example.ini)填写源端、目标端连接和 `[cdc] api_url`。

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
```

任务选择依次使用 `[cutover] changefeeds`、`[syncpoint] changefeed`，两者都未填时发现命名空间内的全部任务。显式 `*` 也会选全部。若只迁移部分任务，建议在模式 2 和模式 3 共用配置中明确列出正向 ID，避免旧配置仅检查一条而切换选中全部。`[cutover] namespace` 默认 `default`。

模式 2 使用 `[cdc] api_url` 访问正向 TiCDC。`[cdc] max_lag` 在预检查模板中为 `1m`。`0s` 关闭延迟阈值，仍检查任务状态和位点有效性。

| 检查项 | 判定依据 |
| --- | --- |
| 正向 CDC | 任务为 `normal` 且没有错误。checkpoint 和 resolved 延迟满足 `[cdc] max_lag`。下游 host、端口与 `[target]` 匹配，且能确认开启 Syncpoint 和配置表过滤规则。 |
| 视图、序列、全局 SQL 绑定 | 比对两端控制账号可查询到的对象及定义。序列核对元数据，实际分配位置需另外核实。绑定比较忽略创建和更新时间。 |
| 账号、授权及认证 | 按 `User@Host` 对比授权、默认角色、锁定状态和插件。`mysql_native_password` 的凭据指纹只在内存中比较。认证配置无法核实时，报告标记为未核实。 |
| DM 元数据 | 两端分别查询 `dm_meta`。发现该库时检查 `dmsyncnew` 账号是否存在。此项仅记录。 |

参与判定的检查全部通过时返回 `PRECHECK_PASS`，退出码为 `0`。参与判定的项目存在差异、查询失败或认证未核实时返回 `PRECHECK_FAIL`，退出码为 `2`。配置或文件访问等启动错误通常返回 `1`。DM 项的 `INFO` 需单独阅读。活跃事务采样见 [`cutover-check`](cutover.md)。

结果保存到 `[run] output_dir` 下独立的 `precheck_<批次>` 目录，含 `precheck_report.txt`、`precheck_result.json` 和对象明细 TSV。报告可能包含对象定义，应该限制访问。

```bash
python3 -m tidb_cutover precheck-report --run-dir runs_cutover/precheck_BATCH_ID
```

把 `precheck_BATCH_ID` 换成上次实际目录。此命令仅重新展示已有 JSON。修正问题后需重跑 `precheck` 才会查询当前现场。

## 未通过时按报告定位

| 报告内容 | 处理方式 |
| --- | --- |
| 清单不完整、任务不存在 | 查 API 根地址、命名空间、可见任务总数和 ID，排查重复配置。 |
| CDC 延迟或位点异常 | 分别核实 checkpoint、resolved 和源端当前 TSO。检查任务错误、同步积压、Syncpoint 开关及过滤范围。 |
| 下游不匹配 | 检查 sink 的主机和端口是否与目标配置一致。不同 DNS、VIP 或节点别名也可能触发，先核实集群身份。 |
| 视图、序列、绑定差异 | 对读 `source_*.tsv` 与 `target_*.tsv`，先确认账号可见范围，再核对对象定义及业务影响。 |
| 账号、认证异常 | 按完整账号与 host 核对两端授权、锁定状态、角色和认证插件。仅在受控环境内核实，不导出凭据。 |

检查结果不包含业务数据逐行比对。需要确认历史快照时使用[模式 1](validation.md)。
