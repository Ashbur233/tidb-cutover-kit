# 模式 3 交付检查、切换与回退

适用 v0.2.1 新建执行批次。本文的源端和目标端始终指配置中的 `[source]` 和 `[target]`，回退时也不交换。正向 CDC 从源端写到目标端，反向 CDC 从目标端写回源端。准备模拟流量时，配合[三终端演练手册](mode2-mode3-test.md)使用。

## 1. 交付前确认操作边界

**TGW 仅模拟，数据库操作真实生效。** 本版已完成隔离环境切换演练。`[TGW 模拟]`、探针状态、脚本退出码都不能证明客户流量已切换。没有接入现场流控和复核流程时，只运行只读检查。下面所有带 `--execute` 的示例均供隔离演练使用。

| 现场负责人 | 必须确认的事项 | 何时停止 |
| --- | --- | --- |
| 流量与应用 | 列出 TGW、直连、连接池、定时任务、批处理等写入路径。约定摘流、放流和回退的操作人及独立查询方式。 | 无法确认唯一业务写入端、无法阻断重连或绕过 TGW 的写入。 |
| DBA | 核对集群身份、会话清理影响、账号保护范围、备份和恢复方案。冻结两端业务 DDL、账号授权及拓扑变更。 | 共用集群存在不能中断的会话或不能变更的账号，或无法核实授权恢复范围。 |
| CDC 运维 | 核对正反向 API、命名空间、任务及表范围、GC 可用历史、初始数据一致性和回退清理范围。 | 存在未纳管的写入链路、表漏选、重叠或无法确认回退元数据归属。 |
| 业务验收 | 约定成功率、延迟、增量样本、观察时长和回退决策人。 | 无法验证放流后的真实读写，或数据核对异常。 |

客户环境不需要启动 `traffic_workload`。保持 `traffic_state_file` 未配置即可跳过本地探针检查和切换。**关闭探针不会启用真实 TGW。** `interactive` 在每步开始前询问，步骤内不会等外部流控结果。尤其第 09 步在确认后才执行链路复核，不能把输入 `yes` 当作放流授权。生产接入需把实际调权、结果回读和失败阻断纳入现场流程，先验证中断和回退路径。

## 2. 中控机与配置

按[快速开始](../README.md)准备 Linux 中控机和[配置模板](../configs/config.precheck-cutover.example.ini)。确认两端 TiDB SQL 入口和 `CLUSTER_INFO` 返回的**每个 TiDB Server SQL 地址**均可从中控机直接连接，能访问正反向 TiCDC OpenAPI v2。两端 PD 节点集合必须独立，所有 TiDB 节点启用 Global Kill。不要在命令行、报告或版本库中放入连接密码。

| 配置 | 用途和核对方式 |
| --- | --- |
| `[run] output_dir`、`lock_file`、`mysql_binary` | 示例为 `./runs_cutover`、`./runtime/sync_diff.lock`、`mysql`。同一中控机共用锁，切换前停止周期校验，避免抢锁。锁无法阻止其他主机操作。 |
| `[source]`、`[target]` | 分别填写 SQL 连接。目标 host 和端口须匹配正向 SQL sink。反向写回使用源端连接，确认反向 TiCDC 可访问该地址。 |
| `[cdc] api_url`、`[cutover] reverse_api_url` | 各自填写 API 根地址，不附加 `/api/v2`，不在 URL 嵌入认证信息。若另设 `forward_api_url`，模式 3 优先使用它，模式 2 仍使用 `[cdc] api_url`。 |
| `namespace`、`changefeeds` | 下列字段均在 `[cutover]`。命名空间默认 `default`，两个方向共用。任务默认 `*`，共用集群建议显式填写逗号分隔的正向 ID。限定任务不会缩小账号或连接清理范围。 |
| `reverse_prefix`、`reverse_cluster_id` | 默认 `reverse-` 和 `default`。反向 ID 为前缀加正向 ID，不能预先存在。核对反向 TiCDC 的实际集群 ID，R2 用它校验 Syncpoint 归属。 |
| `protected_users` | 逗号分隔的精确 `'user'@'host'`。包括两端 `CURRENT_USER()`、CDC 写入账号、应保留授权的账号。同名账号各 host 的保护策略须一致。 |
| `execution_mode` | 默认 `interactive`，需真实终端逐步输入小写 `yes`。`automatic` 跳过逐步确认，回退命令也受它控制。 |
| `traffic_state_file` | 可选，仅用于同机演练。两个配置须解析到相同状态文件，初始端点为 `first`。 |
| `poll_interval`、`syncpoint_poll_interval`、`api_timeout` | 模板为 `5s`、`1s`、`10s`。分别用于常规轮询、反向可见性等快速复查和 API 请求。 |
| `catchup_timeout`、`forward_recheck_timeout` | 追平等待默认 `30m`。放流前正向复核默认取 30 秒与追平超时的较小值，支持单独配置。反向创建后等待可见和就绪最多取 30 秒与追平超时的较小值。 |
| `observe_timeout`、`max_lag` | 模板均为 `1m`。前者为观察时长，后者为观察阶段的延迟上限。模式 2 使用独立的 `[cdc] max_lag`。 |

检查账号须能查询集群配置、拓扑、会话、事务、库表和自增元数据、用户、角色与授权。执行账号还需具备终止会话、调整和恢复授权、反向同步写入等能力，TiCDC 侧需允许相应任务管理。R2 涉及原源端删库，需单独核准。只读检查通过不能证明所有写操作都已获授权。

**权限与会话范围**　非保护账号会被撤销角色成员关系及原有直接授权，按快照重新授予可保留的 `SELECT`、`SHOW VIEW` 等读取权限。影响可能超出所选表。保护名单只保留权限，清理仍覆盖处理端已有 SQL 连接，包括 `Sleep`、控制账号和 CDC 连接。脚本按节点查询本地连接，排除查询自身。

## 3. 切换前检查

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
python3 -m tidb_cutover cutover-check --config config.cutover.ini
```

1. 核对[模式 2 报告](precheck.md)的 `PRECHECK_PASS`，按需另做[模式 1 快照校验](validation.md)。模式 3 不会自动读取这两项结果。
2. `cutover-check` 生成独立检查批次，成功状态为 `CHECKED`。核对两端账号数、保护数、任务映射、覆盖表、活跃和空闲连接。事务按写缓冲大小等排序，最多展示 20 条样本。抽样为空不能保证持续停写。
3. 正向任务须为 `normal`、无错误、有明确过滤规则、覆盖非空且互不重叠。当前流程拒绝 BDR 和事件过滤。另行对照完整业务表清单，确认无遗漏。
4. 源端 KILL 预算按最繁忙节点连接数乘 50 毫秒估算，节点间并发、节点内串行。预估超过 20 秒会中止。先处理连接分布、重连来源或另行审批清理方案，再复查。脚本不会重启节点。

## 4. 执行与逐步验收

```bash
python3 -m tidb_cutover cutover --config config.cutover.ini --execute
```

保存本次**执行批次**目录。脚本在第 01 步前记录两端各自的启动 TSO，重新检查并生成快照。下表对应新批次的终端编号。

| 步骤 | 脚本操作 | 操作员核对 |
| --- | --- | --- |
| 01 切换前置检查 | 检查探针（若启用）、权限、拓扑、任务、会话和预算。 | 执行对象与只读检查一致，目标端没有独立业务写入。 |
| 02 自增 ID 刷新清单 | 对覆盖表查询 `SHOW TABLE … NEXT_ROW_ID`，检查自增列定义和全局分配位置。 | `auto_increment_plan.json` 仅提供建议。目标落后时停在摘流前，经审核处理后用原批次续跑。`AUTO_RANDOM` 另行核实。 |
| 03 源端摘流 | 再查预算，模拟两端权重为零，探针 `first → paused`。 | 确保所有原源端业务写入和重连已阻断，保持到写权限回收完成。 |
| 04 源端立即清理会话 | 分节点 KILL 并复查连接、事务。 | 核对终止数、已退出数和剩余事务。最多四轮，未清空时轮间等 5 秒。`session_timeout` 不改变轮数和 20 秒预算。 |
| 05 记录源端停写位点 | 采集 `source_stop_ts`。 | 确认源端持续停写。 |
| 06 全部正向链路追平 | 每条任务的 checkpoint 和 resolved 均须覆盖源端停写 TSO。 | 每条均显示「位点已覆盖」。 |
| 07 暂停全部正向链路 | 逐条暂停并等待 `stopped`。 | 确认全部暂停，避免同步环路。 |
| 08 按启动位点创建反向链路 | 复用启动时目标端 TSO，一对一创建反向任务，开启 `safe-mode=true` 和 Syncpoint，核验身份与 `normal` 状态。 | 核对启动和起点 TSO 完全相同。任务运行与追平分开验收。 |
| 09 目标端放流 | 复核拓扑、权限和链路，记录 `reverse_ready_ts`，先保存 `target_may_have_writes=true`，再模拟放流，探针转到 `second`。 | 目标业务账号沿用原授权。核对目标端实际读写和停写窗口。 |
| 10 源端回收写权限并复核会话 | 放流后回收原源端非保护账号权限，复核授权与业务事务。 | 检查回收清单、原授权快照与复核数。此步没有再次全量 KILL。 |
| 11 放流后检查 | 先等反向 CDC 覆盖放流边界，再观察目标端连接、事务和反向延迟。 | 核实持续读写、反向新增记录、业务成功率和异常情况。 |

停写窗口从步骤 03 预算复核后的摘流动作开始，到步骤 09 完成。包含此间的人工确认、等待和断点暂停。目标 ≤ 50 秒，超时会标记，未自动回退。步骤 10 和 11 单独计时。放流前复核已暂停的正向任务时，若 resolved 为 0，允许用 checkpoint 覆盖停写边界判断。步骤 06 对运行中任务仍要求两项同时达标。

## 5. 核对反向起点和追平边界

示例取自测试数据。比较完整十进制 TSO，同一毫秒内的两个位点可能不同。

```text
[位点] 启动时目标端时间  2026-12-01 17:19:08.590 UTC+08:00（TSO=470841228942377040）
[位点] 反向 CDC 起点时间  2026-12-01 17:19:08.590 UTC+08:00（TSO=470841228942377040）
```

| 字段 | 用于核对 |
| --- | --- |
| `initial_source_ts` | 本批次启动时的源端参考位点。 |
| `initial_target_ts`、`reverse_start_ts` | 目标端启动位点等于步骤 08 反向任务的 `start_ts`。续跑沿用已保存起点。 |
| `source_stop_ts` | 步骤 06 正向任务的要求覆盖位点。 |
| `reverse_ready_ts` | 步骤 09 放流前采集，步骤 11 检查反向追平使用。 |
| `r1_replay_boundary`、`target_stop_ts` | R1 需要回放时的目标端边界，以及 R2 目标停写后的反向追平边界，分别按路径记录。 |

「CDC 已同步时间」对应 `checkpoint_ts`，「CDC 推进时间」对应 `resolved_ts`。位点时间以 UTC+08:00 显示，优先用 `TIDB_PARSE_TSO()`，查询超时或离线时按物理时间换算。步骤开始、结束是中控机本地时间。显示「未取得」时先查 API，不能据此判定已追平。

在步骤 08 完成后，把 `RUN_DIR` 换成实际执行批次。下列命令只读取记录，避免把 18 位整数转为浮点数。现场还应对照每条反向任务详情中的 `start_ts`。

```bash
RUN_DIR='runs_cutover/cutover_BATCH_ID'
python3 - "$RUN_DIR/cutover_state.json" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as handle:
    state = json.load(handle)
for key in ("initial_source_ts", "initial_target_ts", "source_stop_ts",
            "reverse_start_ts", "reverse_ready_ts", "target_stop_ts"):
    print(key, state.get(key, "-"))
start = state.get("initial_target_ts")
if not start or str(start) != str(state.get("reverse_start_ts")):
    sys.exit("启动位点或反向起点缺失，或两者不同，请核对批次与步骤")
print("目标端启动 TSO 与反向起点一致")
PY
```

## 6. 报告与状态判断

```bash
python3 -m tidb_cutover cutover-report --run-dir "$RUN_DIR"
python3 -m tidb_cutover cutover-status --config config.cutover.ini --run-dir "$RUN_DIR"
```

两条命令都读取本地记录。前者可离线打印中文报告，后者打印脱敏状态 JSON。实时任务和实际流量须另行查询。限制批次目录访问，保留原配置、原目录和日志。

| 文件 | 查看内容 |
| --- | --- |
| `cutover_report.txt` | 最近中止原因、步骤记录、同步位点、停写窗口和恢复入口。 |
| `cutover_state.json` | `status`、`steps`、`events`、账号快照、任务配置、原始位点及操作意图。禁止手改。 |
| `sessions_*.tsv` | 本轮待清理超过 5 条时生成，按终端打印的 `less -S` 命令查看完整清单。 |
| `permissions_restrict_*.sql` | 执行前记录语句，`VERIFIED` 表示账号已经复核。不能只凭文件存在认定成功。 |
| `permissions_original_grants_*.sql` | 原授权和默认角色，供审计核对。恢复走原批次流程，避免整份直接重放。 |

`MOCK_TGW_COMPLETED_BUSINESS_UNCONFIRMED` 表示切换编排完成。交付时另存真实路由结果、业务读写指标、正向已暂停和反向运行的证据，以及放流后新增数据在原源端可查询的结果。快照一致性须独立验证。

## 7. 中断后先选恢复路径

出现 `MANUAL_RECOVERY_REQUIRED` 或进程中断时，先保持隔离。核实执行目录、最后完成步骤、目标端写入可能性、实际流量、授权和双向任务。交互异常提示中直接回车保留现场，输入 R1 或 R2 可能立即进入真实回退流程。先取得对应操作授权。

| 现场状态 | 下一步 |
| --- | --- |
| 只读检查失败 `CHECK_FAILED` | 修复后重做只读检查，无需回退。 |
| 执行批次尚无修改意图 | 修复后按原批次续跑。若已模拟摘流，单独确认探针和实际流量，脚本不会自动恢复。 |
| 已有修改，`target_may_have_writes=false` | 确认目标端确无业务写入后，可按报告续跑或核实 R1。 |
| 已标记可能写入，但「目标端放流」未记为完成 | 禁止 R1 和直接续跑。保持隔离，核实 R2，条件不满足时人工处理。 |
| 已完成放流，后续权限回收或观察中断 | 新流程可在复核通过后续跑未完成步骤。决定回退则核实 R2。 |
| 已进入 `recovery_path` | 禁止改走另一条路径或继续正向切换。先查原路径已执行动作、剩余对象和实际状态。 |
| 已完成切换 | 不再续跑。业务确认后保持当前方向，确需回退时评估 R2。 |

### 续跑

```bash
python3 -m tidb_cutover cutover-resume --config config.cutover.ini --run-dir "$RUN_DIR" --execute
```

保留原连接、配置选项和批次目录。程序复核集群、账号、任务与探针状态后跳过已完成步骤。遇到「已提交创建但未查到」先查对应 API、命名空间和任务身份，禁止盲目重复创建。旧流程批次按原记录处理，不能套用新流程的起点等式。

### R1 目标端尚未放流

仅当确认目标未写入、快照完整且允许 R1 时执行。R1 会限制目标端写入并清理目标连接。已创建的反向任务先覆盖回放边界再暂停，随后恢复本批次暂停的正向任务、源端权限和模拟流量。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini --run-dir "$RUN_DIR" --rollback R1 --execute
```

核对 `R1_MOCK_TGW_BUSINESS_UNCONFIRMED`、源端读写和正向增量。目标端仍受限，已暂停的反向任务可能保留。再次演练前核对权限及同名任务。

### R2 目标端可能已写入

**涉及真实删库。** 单独确认允许移除反向任务、删除原源端整个 `tidb_cdc` 库，且有可用恢复方案。核实其他 TiCDC 集群、API 和命名空间均不依赖该库。当前 API 的核验不能覆盖全部外部依赖。非本批次任务、额外表、其他 Syncpoint 归属、正向未暂停或反向未覆盖要求位点时，不得强制清理。

```bash
python3 -m tidb_cutover cutover-rollback --config config.cutover.ini --run-dir "$RUN_DIR" --rollback R2 --execute
```

1. 复核拓扑、权限和清理范围。原源端权限回收未完成时先补做。
2. 模拟目标摘流，回收目标写权限、清理连接，记录或复用 `target_stop_ts`。
3. 确认所有反向任务覆盖该位点，暂停、移除并确认消失。删除原源端 `tidb_cdc` 库并确认不存在。
4. 恢复原源端授权和模拟流量。核对 `R2_MOCK_TGW_BUSINESS_UNCONFIRMED`、源端实际读写和关键数据。目标端仍受限，旧正向任务保持暂停。重新同步前先核对数据基线及新起点，禁止直接恢复旧正向任务。

## 8. 常见阻断

| 现象 | 排查顺序 |
| --- | --- |
| 探针当前为 `second` 或 `paused`，期望 `first` | 先查上一批次及真实写入端。按[探针与重复演练](mode2-mode3-test.md)处理，不能直接改 JSON。 |
| 提示存在已修改权限的批次 | 同一输出目录内的 KILL、暂停、反向创建或目标可能写入等记录都可能触发。已完成切换但尚未回退也会阻止新切换。先查提示中的原批次。 |
| 节点连接失败、清理后仍有连接 | 核对中控机到各节点地址、Global Kill、账号可见范围和自动重连来源。先处理流量入口。 |
| CDC 不追平、状态异常或起点不可用 | 按方向核对任务 ID、状态、错误、checkpoint、resolved、要求覆盖位点、GC 和网络。保留原 TSO，避免跳过未同步数据。 |
| 恢复配置或快照不一致 | 找回原配置，核对拓扑、权限、任务过滤规则和端点路径。不要编辑状态或删除锁来绕过检查。 |
| 无法确认业务写入端或回退条件 | 保持隔离，交由业务、DBA 和 CDC 负责人共同核实。 |
