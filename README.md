# glusterfs-heal-splitbrain-validator

GlusterFS 复制卷脑裂自愈安全的**确定性离线验证器**（Python 3.10+，仅标准库）。

它把题目描述的事故序列建模为可执行状态机：两个 brick 在分区后各自接受同路径
写入，旧 self-heal 按到达顺序拼出“数据来自一侧、扩展属性/ACL 来自另一侧、
目录项保留两个版本”的混合文件，客户端看到内容翻转，重启 brick 的旧元数据又覆盖
刚完成的 heal。项目同时实现一套安全协调协议与独立预言机，证明每条要求都可执行、
可回归、可产出机器可读验收报告。

> 这不是 GlusterFS 内核补丁，也不连接真实集群/网络/磁盘；所有事件由逻辑时间
> 驱动。性能门槛用确定性 SLO 模型评估，并用真实 Python 探针给出相对开销证据。

## 任务要求与实现对应

| 要求 | 实现位置 | 验收检查 |
| --- | --- | --- |
| 每个文件只收敛到一个明确权威版本 | `coordinator.py` 的 `arbitrate`/`apply_winner`，整包 `FileBundle` 内容寻址 `bundle_id` | `primary-safe`、`causal-auto-heal`、`chaos` |
| 不得拼接数据/元数据/ACL 混合文件 | `models.FileBundle.is_whole`、`oracle.audit_convergence`；旧版 `legacy.assemble_mixed` 作阴性对照 | `legacy:MIXED_BUNDLE_ASSEMBLY`、`safe:convergence.whole-bundle` |
| 修复开始后旧 brick 不能继续提交同路径 | 每卷单调 `repair_epoch` + 路径 `HealFence`，`receive_brick_commit`/`submit_client_write` 闸门 | `safe:old-brick-commit-fenced`、`fence-enforcement` |
| 已完成结果不能被迟到状态覆盖 | `HealRecord` + `path_barrier` 单调屏障、幂等 heal、`reconcile_brick` 对账 | `late-rejoin-barrier`、`safe:barrier-persistent-and-idempotent` |
| 无法自动选择时保留冲突并阻止错误交付 | `ConflictRecord` + 标记目录项；读/写失败关闭 `CONFLICT_BLOCKED`；仅人工选整包后解析 | `safe:conflict-record-and-marker`、`safe:conflict-read-blocked` |
| 恢复 ≤ 10 秒 | `performance.recovery_timeline`（64MiB/32 文件模型 ≈ 2.97s） | `slo:recovery-deadline-10s` |
| 受影响卷读吞吐 ≥ 基线 70% | `performance.read_profile` 最坏档 ≈ 0.89 | `slo:throughput-ratio-ge-0.70` |
| P99 增加 ≤ 20% | 确定性抖动样本，最坏比 ≈ 1.11 | `slo:p99-ratio-le-1.20` |
| heal 项/冲突文件/brick 状态/待同步目录真实内存上限 | `bounded.py` 的 `BoundedMap`/`BoundedQueue`/`ByteBudget` | `memory-caps` 8 项检查 + `tests/test_capacity.py` |
| 未受影响卷正常读写 | `run_unaffected_volumes_scenario`（两卷各 64 读 + 写） | `unaffected-volumes` 5 项检查 |

全量验收：**105/105 checks 通过，14/14 requirements 满足；54 个 unittest 全部通过**
（本机 Python 3.14.4，`./run_checks.sh` 约 2.4 秒）。

## 快速开始

```bash
# 一键：编译 + 全部单测 + 严格验收报告
./run_checks.sh

# 仅回归测试
python3 -m unittest discover -s tests -v

# 生成严格 JSON 报告（失败时退出码 1）
python3 -m gluster_heal_splitbrain_validator acceptance --strict \
  --output artifacts/glusterfs-heal-splitbrain-report.json

# 看事故 vs 安全恢复的中文演示
python3 -m gluster_heal_splitbrain_validator demo
python3 examples/run_primary_demo.py

# 32 个确定性混沌种子 / SLO 模型 / 真实探针
python3 -m gluster_heal_splitbrain_validator chaos --cases 32
python3 -m gluster_heal_splitbrain_validator benchmark
python3 -m gluster_heal_splitbrain_validator probe
```

也可以用根目录入口：`python3 validate.py acceptance --quick` 或
`python3 run_validator.py`（默认 strict acceptance）。

## 项目结构

```text
gluster_heal_splitbrain_validator/
  models.py       # FileBundle 整包指纹、ACL、Metadata/XAttr/DirectoryEntry、记录类型
  bounded.py      # MemoryLimits 与 BoundedMap/BoundedQueue/RingBuffer/ByteBudget 硬上限
  cluster.py      # Cluster/Volume/Brick 拓扑、逻辑时钟、分区/重启/直接写入、内存快照
  errors.py       # 错误类型与稳定违例/拒绝码
  legacy.py       # 旧 arrival-order heal 阴性对照：混合、翻转、双目录项、迟到覆盖
  coordinator.py  # 安全协调器：栅栏代次、整包仲裁、原子发布、冲突冻结、屏障与对账
  oracle.py       # 独立效果预言机：收敛/读序/拒绝码/容量/卷隔离审计
  fixtures.py     # 标准化主事故世界与因果/冲突世界构造器
  scenarios.py    # 7 个确定性场景，产出逐项 checks
  chaos.py        # 种子混沌：安全侧不变量 + 旧版对照
  performance.py  # 确定性 SLO 模型 + 真实读路径/修复探针
  acceptance.py   # argparse CLI 与 JSON 报告
tests/            # 11 个测试模块、54 个 unittest（全部 tempfile/内存世界）
docs/design.md    # 协议、指纹、仲裁、屏障、容量与 SLO 的完整设计说明
examples/         # 独立演示脚本
artifacts/        # 验收报告输出目录
```

## 编程用法

```python
from gluster_heal_splitbrain_validator.errors import ConflictBlocked
from gluster_heal_splitbrain_validator.fixtures import (
    build_base_world,
    inject_primary_split,
)

world = build_base_world()              # 2 brick 主卷 + 2 个未受影响卷
inject_primary_split(world)             # 注入 VA(A 新数据) / VB(B 新 ACL)

result = world.coord.run_repair(world.vid, world.path, at_s=20.0)
assert result["outcome"] == "conflict"  # 并发互补版本 -> 不按到达顺序自动选

try:
    world.coord.read(world.vid, world.path)
except ConflictBlocked:
    pass                                # 冲突未决，错误数据交付被阻止

# 人工明确选择一个完整版本后才收敛
conflict = result["conflict"]
_, heal = world.coord.resolve_conflict(
    conflict.conflict_id, brick_id=world.brick_a, at_s=30.0
)
assert heal.authoritative_bundle_id == world.va.bundle_id
```

## 报告格式

`artifacts/glusterfs-heal-splitbrain-report.json` 顶层包含：

- `ok`、`passed_checks/total_checks`、`requirements`（14 个布尔闸门）；
- `checks[]`：`{id, title, passed, detail, evidence}`，证据含候选束摘要、
  读观测序列、拒绝记录、内存 `used/limit`、SLO 阶段时间线、混沌逐种子结果；
- `slo`（门限与三档读模型）、`read_probe`、`repair_probe`、`chaos_summary`、
  `scenarios` 汇总。

`--quick` 使用 4 个混沌种子与更小探针，约 0.2 秒；全量 profile 约 0.5 秒
（不含 unittest）。

## 关键设计取舍

- **整包是唯一收敛单位**：权威选择只在完整 `FileBundle` 之间进行，从结构上
  消除数据与元数据/ACL 跨侧拼接；旧版拼接路径仅存在于显式阴性对照中。
- **无法证明安全就失败关闭**：双 brick 副本没有多数派，并发分歧且无因果关系时
  保留冲突并阻断交付，把选择权交给操作员；绝不按到达顺序/时钟自动选边。
- **栅栏与屏障分离**：`active fence` 阻止修复窗口内的新提交；提交后的单调
  `heal_epoch` 屏障与幂等记录阻止迟到旧状态覆盖，同时放行从权威后继的合法新写。
- **容量是硬约束而非装饰**：四类命名状态均为带 `max_size` 的容器，超限抛
  `CapacityExceeded`；只有诊断环允许丢最旧样本。
- **SLO 以确定性模型为闸门、真实探针为证据**：避免共享机器上的计时抖动造成
  误报，同时用真实 Python 路径证明额外检查的开销是微秒级。

## 验证环境

- Python 3.14.4（代码兼容 `>=3.10`，仅标准库）；无第三方依赖、无网络访问。
- 运行 `./run_checks.sh` 实测：`compileall` 通过；`Ran 54 tests ... OK`；
  严格验收 `105/105 passed`，退出码 0。
