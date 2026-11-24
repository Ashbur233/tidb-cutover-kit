# 切换与回退

TGW 摘流、放流和权重查询为模拟。带 `--execute` 的切换、续跑、回退会实际操作 TiDB 和 TiCDC。以下执行步骤用于隔离环境联调。

## 配置与只读检查

从仓库根目录使用[预检查与切换模板](../configs/config.precheck-cutover.example.ini)。源端和目标端必须是独立 TiDB 集群，已有正向任务，且两端均能查询集群拓扑、会话和事务。实际清理依赖 Global Kill。反向 TiCDC 的上游是原目标端。

- `[cutover] protected_users` 用 `'user'@'host'` 精确列出所有控制账号和 CDC 写入账号。同名用户的各 host 版本须统一处理。反向任务用 `[source]` 连接作为写入端。
- 默认发现 `[cutover] namespace` 下的正向任务。共用 TiCDC 时用 `changefeeds` 指定本次任务。目标地址、表范围、反向任务 ID 均需通过核对。
- `execution_mode = interactive` 要求每步输入 `yes`。`automatic` 自动执行，遇到异常时根据是否有交互终端及现场状态给出恢复入口。

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
python3 -m tidb_cutover cutover-check --config config.cutover.ini
```

`cutover-check` 查询两端账号权限、集群拓扑、会话、活跃事务和 CDC，保存一份检查批次。后续 `cutover --execute` 会新建执行批次并重新检查。

## 切换步骤

```bash
python3 -m tidb_cutover cutover --config config.cutover.ini --execute
```

1. 保存两端账号、授权、默认角色及任务快照。检查正向任务覆盖表的 `AUTO_INCREMENT` 全局分配位置。目标落后时，在摘流前生成 `auto_increment_plan.json` 并停止，由操作方核对和更新后续跑。
2. 输出源端摘流的模拟提示，清理业务会话并限制非保护账号的权限，核实源端停写后记录 `source_stop_ts`。每次会话清理最多执行四轮，并发 KILL 预计超过 20 秒时停止并报告实例分布。
3. 等全部正向任务的 checkpoint 和 resolved 覆盖源端停写 TSO，逐条暂停并确认状态。
4. 从原目标端获取 `reverse_start_ts`，一对一创建反向任务。任务可见后，等待所有反向任务覆盖从原目标端采集的 `reverse_ready_ts`。放流门槛使用 TiCDC API 位点，反向 Syncpoint 表留作人工核验。
5. 限制目标端业务写权限并清理会话。放流前再次核对两端权限以及正反向链路。在恢复目标原权限之前记录 `target_may_have_writes`，随后输出目标放流模拟提示并观察连接、事务和反向延迟。

切换完成状态为 `MOCK_TGW_COMPLETED_BUSINESS_UNCONFIRMED`。业务成功率和实际流量需独立验证，窗口内的链路位点检查与[快照一致性校验](validation.md)是两个独立流程。

## 查看状态和续跑

```bash
RUN_DIR=runs_cutover/cutover_BATCH_ID
python3 -m tidb_cutover cutover-status --config config.cutover.ini --run-dir "$RUN_DIR"
python3 -m tidb_cutover cutover-report --run-dir "$RUN_DIR"
```

`cutover_state.json` 记录权限及任务快照、TSO、操作意图和完成步骤，`cutover_report.txt` 汇总失败环节和恢复入口。两者都保存在原批次目录。应限制目录访问，恢复时保留原配置和原目录。

异常或中断时脚本保存现场。具备续跑条件时可修复问题后执行下列命令，脚本复核集群、账号和链路，再继续未完成步骤。目标放流阶段中断且已标记可能写入时，按报告核实 R2 条件。

```bash
python3 -m tidb_cutover cutover-resume --config config.cutover.ini \
  --run-dir "$RUN_DIR" --execute
```

## R1 和 R2

| 路径 | 条件 | 操作 |
| --- | --- | --- |
| R1 | 目标端尚未恢复写权限 | 保持目标隔离，暂停本批次已创建的反向任务，恢复本批次暂停的正向任务，再恢复源端原权限。 |
| R2 | 已标记目标端可能写入 | 限制目标写入并清理会话，记录 `target_stop_ts`，等待全部反向任务覆盖该位点。暂停并移除本批次反向任务，删除并确认原源端 `tidb_cdc` 库不存在后，再恢复源端原权限。 |

R2 的删除是真实操作。存在非本批次反向任务、元数据归属无法核验、正向未保持暂停或反向追平失败时停止。共享环境要另行确认其他 API 或命名空间对该库的使用情况。R2 完成后旧正向任务保持暂停，重新启用前需核对新的同步起点。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini \
  --run-dir "$RUN_DIR" --rollback R1 --execute
```

核实应走 R2 时，使用原批次和原配置，将命令中的 `--rollback R1` 改为 `--rollback R2`。
