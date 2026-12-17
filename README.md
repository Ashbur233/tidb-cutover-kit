# TiDB Cutover Kit

面向已有 TiCDC 链路的 TiDB 迁移工具，支持数据一致性校验、切换前检查、正反向 CDC 编排和回退演练。

**[v0.2.1 正式版](https://github.com/Ashbur233/tidb-cutover-kit/releases/tag/v0.2.1)** 已完成隔离环境切换演练。终端和报告同时展示可读时间与原始 TSO，方便核对反向 CDC 起点。命令、配置格式、批次格式和切换顺序与 v0.2.0 一致。

**生产使用边界**　TGW 调权和查询为模拟，脚本无法确认实际流量。切换、续跑和回退带 `--execute` 时会真实终止 SQL 会话、修改账号权限和操作 TiCDC。R2 还会移除本批次反向任务并删除原源端的 `tidb_cdc` 库。客户现场先看[交付检查与操作边界](docs/cutover.md)，勿直接用自动模式切生产流量。

## 快速开始

在 Linux 中控机上准备 Python 3.6 或更新版本和 `mysql` 客户端。Python 部分仅依赖标准库。模式 1 另需 `sync_diff_inspector`。从 Release 下载 Linux ZIP，在全新目录解压。使用 Git 源码时直接进入仓库根目录，从版本检查开始。

```bash
umask 077
unzip tidb-cutover-kit-v0.2.1-linux.zip
cd tidb-cutover-test
python3 -m tidb_cutover --version
mysql --version
```

确认显示 `TiDB Cutover Kit 0.2.1`。后续命令在同一工作目录执行。`[run]` 的相对路径基于工作目录，探针状态文件相对路径基于各自配置文件所在目录。使用 UTF-8 终端。

已有正向 CDC 时，先复制预检查与切换的配置模板：

```bash
umask 077
[ -f config.cutover.ini ] || cp configs/config.precheck-cutover.example.ini config.cutover.ini
chmod 600 config.cutover.ini
vi config.cutover.ini
```

填写两端的 TiDB 连接和 `[cdc] api_url`。运行 `cutover-check` 前，还需填写反向 TiCDC API 地址和控制账号、CDC 写入账号的保护名单。

```bash
python3 -m tidb_cutover precheck --config config.cutover.ini
python3 -m tidb_cutover cutover-check --config config.cutover.ini
```

两条命令仅查询集群并写本地报告。先核对 `PRECHECK_PASS` 和 `CHECKED`。两项检查可以独立执行，切换也不会自动执行模式 1 或模式 2。首次联动探针请按[三终端演练手册](docs/mode2-mode3-test.md)先初始化端点。

### 升级与交接

- 从 v0.2.0 升级无需迁移批次或改库。保留旧目录、私有配置、锁、探针状态和所有执行批次。正在处理的批次建议在原目录用原版本完成恢复。
- 新目录使用前核对配置解析后的实际路径。不要通过更换输出目录、清空状态或重置探针绕过上一批次检查。Linux 包仅含程序、模板和操作文档，测试用例随 Git 源码提供。
- 交接记录应包含版本、执行批次、两端角色、任务对应关系、关键 TSO、停写时长、验收结论及回退负责人。含授权、会话和业务信息的文件留在受控目录，不随发布包分发。

## 操作指南

| 功能 | 常用命令 | 文档 |
| --- | --- | --- |
| 数据一致性校验 | `init`、`check-once`、`monitor` | [数据校验](docs/validation.md) |
| 检查 CDC、对象及账号 | `precheck`、`precheck-report` | [切换前预检查](docs/precheck.md) |
| 只读检查、切换、续跑及回退 | `cutover-check`、`cutover`、`cutover-resume`、`cutover-rollback` | [切换与回退](docs/cutover.md) |
| 构造数据、模拟业务流量 | `python3 -m tidb_cutover.lab_mode`、`python3 -m tidb_cutover.traffic_workload` | [隔离演练](docs/lab.md) |
| 联动验证模式 2 和模式 3 | `precheck`、`cutover-check`、`cutover` | [完整演练步骤](docs/mode2-mode3-test.md) |

## 版本与发版

从 `0.1.0` 开始编号，`0.x` 为开发阶段。查看当前代码中的版本号：

```bash
python3 -m tidb_cutover --version
```

- 兼容修复递增补丁号，例如 `0.1.1`。
- 新功能或开发阶段的兼容性调整递增次版本号，例如 `0.2.0`。命令、配置或批次格式的变化写入发版说明。
- 命令和配置接口稳定后进入 `1.0.0`，之后不兼容的变更递增主版本号。

发版时更新 `tidb_cutover/__init__.py` 中的 `__version__`，跑完测试后为发版提交添加同号 Git 标签，例如 `v0.1.0`，再基于该标签创建 GitHub Release。后续更改使用新版本和新标签。

## 本地测试

```bash
python3 -m unittest discover -s tests -p 'test_*.py'
```

测试使用模拟后端覆盖校验、预检查、切换和回退。真实 TiDB、TiCDC 版本的兼容性需要在测试集群联调确认。
