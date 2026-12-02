# 切换与回退

TGW 摘流、放流和权重查询为模拟。带 `--execute` 的切换、续跑、回退会实际操作 TiDB 和 TiCDC。会话清理会终止处理端各 TiDB 节点上已有的 SQL 连接，也包括控制账号、CDC 账号和 `Sleep` 连接。以下执行步骤用于隔离环境联调。摘流后到原源端写权限回收完成前，演练环境须阻断原源端直连业务写入。反向回放期间保持两端业务表结构稳定。

## 配置与只读检查

从仓库根目录使用[预检查与切换模板](../configs/config.precheck-cutover.example.ini)。源端和目标端必须是独立 TiDB 集群，已有正向任务，且两端均能查询集群拓扑、会话和事务。实际清理依赖 Global Kill。反向 TiCDC 的上游是原目标端。

- `[cutover] protected_users` 用 `'user'@'host'` 精确列出所有控制账号和 CDC 写入账号。同名用户的各 host 版本须统一处理。反向任务用 `[source]` 连接作为写入端。
- 默认发现 `[cutover] namespace` 下的正向任务。共用 TiCDC 时用 `changefeeds` 指定本次任务。目标地址、表范围、反向任务 ID 均需通过核对。
- `execution_mode = interactive` 要求每步输入 `yes`。`automatic` 自动执行，遇到异常时根据是否有交互终端及现场状态给出恢复入口。
- `traffic_state_file` 可选。将它与同机探针的 `[traffic] state_file` 指向同一文件，启用模拟 TGW 联动。摘流时暂停探针 SQL 和重连，探针持续重试，放流时自动切到目标端。见[测试手册](mode2-mode3-test.md)。

前置检查和摘流前都会按实时节点连接数评估源端 KILL。每条连接按 50 毫秒估算，同节点逐条执行，各节点并发执行，因此以连接最多的节点为准。源端预估超过 20 秒时，在摘流前中止并报告节点分布。请安排 TiDB Server 重启清会话方案，再重新核查。

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
python3 -m tidb_cutover cutover-check --config config.cutover.ini
```

`cutover-check` 查询两端账号权限、集群拓扑、会话、活跃事务和 CDC，保存一份检查批次。后续 `cutover --execute` 会新建执行批次并重新检查。

## 切换步骤

```bash
python3 -m tidb_cutover cutover --config config.cutover.ini --execute
```

1. 开跑时记录两端各自的 TSO，再保存账号、授权、默认角色及任务快照。检查正向任务覆盖表的 `AUTO_INCREMENT` 全局分配位置。目标落后时，在摘流前生成 `auto_increment_plan.json` 并停止，由操作方核对和更新后续跑。
2. 模拟源端摘流，清理源端全部活跃和 `Sleep` 连接。核实源端停写后记录 `source_stop_ts`。各 TiDB 节点并发清理，日志和报告按节点地址记录终止数及用时。KILL 后立即复查，仍有连接或事务时再等待下一轮。每次会话清理最多执行四轮，本轮并发 KILL 预计超过 20 秒时停止并报告实例分布。
3. 等全部正向任务的 checkpoint 和 resolved 覆盖源端停写 TSO，逐条暂停并确认状态。
4. 使用开跑时记录的原目标端 TSO 一对一创建反向任务。启用 `safe-mode=true` 处理重复 DML，确认反向任务身份正确且状态为 `normal`。
5. 复核正向暂停状态、源端停写边界和反向任务身份。记录目标端放流边界，然后放流。目标端业务账号沿用原授权。
6. 放流后回收原源端非保护账号写权限，等待反向 CDC 覆盖放流边界，再执行连接、事务和延迟观察。

终端用 `TIDB_PARSE_TSO()` 将 CDC 已同步时间、CDC 推进时间和要求覆盖时间显示为 UTC+08:00。SQL 查询超时或离线生成报告时，按 TSO 的物理时间字段换算。原始 TSO 保存在状态文件里，CDC 判断按原始位点执行。

切换完成状态为 `MOCK_TGW_COMPLETED_BUSINESS_UNCONFIRMED`。业务成功率和实际流量需独立验证，窗口内的链路位点检查与[快照一致性校验](validation.md)是两个独立流程。

停写窗口目标为 50 秒，从源端摘流开始计到目标端放流完成，含人工确认、断点暂停和 CDC 追平等待。放流完成时在终端和报告中标注达标或超时，放流后的观察时间另计。

## 查看状态和续跑

```bash
RUN_DIR=runs_cutover/cutover_BATCH_ID
python3 -m tidb_cutover cutover-status --config config.cutover.ini --run-dir "$RUN_DIR"
python3 -m tidb_cutover cutover-report --run-dir "$RUN_DIR"
```

`cutover_state.json` 记录权限及任务快照、TSO、操作意图和完成步骤，`cutover_report.txt` 汇总失败环节和恢复入口。两者都保存在原批次目录。应限制目录访问，恢复时保留原配置和原目录。

会话清理超过 5 条时会写出每轮完整清单 `sessions_*.tsv`，终端会打印可在另一个窗口运行的 `less -S` 命令。权限步骤同时生成 `permissions_restrict_*.sql` 和 `permissions_original_grants_*.sql`，其路径、复核账号数、净移除授权项、`REVOKE` 条数和耗时也写入报告。原授权文件可用来核对，实际权限恢复使用原批次的恢复流程。

异常或中断时脚本保存现场。具备续跑条件时可修复问题后执行下列命令，脚本复核集群、账号和链路，再继续未完成步骤。目标放流阶段中断且已标记可能写入时，按报告核实 R2 条件。

```bash
python3 -m tidb_cutover cutover-resume --config config.cutover.ini \
  --run-dir "$RUN_DIR" --execute
```

## R1 和 R2

| 路径 | 条件 | 操作 |
| --- | --- | --- |
| R1 | 目标端尚未放流 | 保持目标隔离。已开始早期回放的反向任务先覆盖目标端回放边界，再暂停。随后恢复本批次暂停的正向任务和源端原权限。 |
| R2 | 已标记目标端可能写入 | 限制目标写入并清理会话，记录 `target_stop_ts`，等待全部反向任务覆盖该位点。暂停并移除本批次反向任务，删除并确认原源端 `tidb_cdc` 库不存在后，再恢复源端原权限。 |

R2 的删除是真实操作。存在非本批次反向任务、元数据归属无法核验、正向未保持暂停或反向追平失败时停止。共享环境要另行确认其他 API 或命名空间对该库的使用情况。R2 完成后旧正向任务保持暂停，重新启用前需核对新的同步起点。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini \
  --run-dir "$RUN_DIR" --rollback R1 --execute
```

核实应走 R2 时，使用原批次和原配置，将命令中的 `--rollback R1` 改为 `--rollback R2`。
