# GlusterFS 复制卷脑裂自愈安全验证器 — 设计说明

## 1. 问题模型

本项目是一个**离线、确定性的协议验收模型**，不是 GlusterFS 内核补丁，也不连接真实
brick、网络或磁盘。所有事件由逻辑时间 `at_s` 驱动，不读取系统时钟（仅性能探针使用
`perf_counter` 做本机开销证据）。

复现的事故序列（与任务描述一一对应）：

1. 双 brick 复制卷 `vol-replicated` 的 `/report.txt` 存在一致基线 `V0`
   （相同数据、元数据、ACL 与目录项版本）。
2. 网络分区后两个 brick 各自接受同路径写入：
   - `brick-a` 提交 `VA`：新数据块（`DATA-BLOCKS-FROM-BRICK-A`），但保留旧 ACL；
   - `brick-b` 提交 `VB`：保留旧数据，更新扩展属性与 ACL（授予 `bob` 权限）和
     stat 元数据。
   两者都只因果后继于 `V0`，因此是**并发分歧版本**。
3. 旧 `LegacyHealer` 按**每个子操作的响应到达顺序**独立选源：数据 heal 选到 A，
   元数据 / xattr / ACL heal 选到 B，目录命名空间合并保留两个目录项版本。
4. 组装出 `kind="mixed"` 的 Frankenstein 文件：数据摘要属于 `VA`，元数据与 ACL
   摘要属于 `VB`，`provenance_ids` 包含两个不同 bundle。
5. 修复过程中客户端在不同检查点读到 `DA -> DB -> DA` 的内容摘要交替
   （`CLIENT_CONTENT_FLIP`），并在中间阶段读到 `whole=False` 的视图。
6. `brick-b` 重启后以其保留的旧整包 `VB` 再次参与修复；旧 heal 没有代次栅栏，
   把刚完成的混合 heal 标记 `M` 覆盖为 `VB`（`LATE_METADATA_OVERWRITE`），
   A 的新数据丢失。

`gluster_heal_splitbrain_validator/legacy.py` 完整保留这条危险路径作为**阴性对照**；
`scenarios.run_primary_legacy_scenario()` 对其输出做预言机审计。

## 2. 核心抽象：整包权威（Whole Bundle）

`FileBundle` 是一个路径在某一时刻的**完整版本**，包含不可拆分的四个组件：

```text
FileBundle = (path, gfid,
              FileContent(payload/chunks/sha256),   # 数据块
              Metadata(mode/uid/gid/size/mtime/inode_version/gfid),  # stat
              XAttrSet(XAttr(name, value, origin)),  # 含 system.posix_acl_access
              DirectoryEntry(name, gfid, entry_version))             # 目录项
```

- `bundle_id = sha256(canonical_json(fingerprint_core()))`，对全部组件内容做
  内容寻址；任何一个组件变化都会产生新 id。
- 由 `FileBundle.make(...)` 构造的一致版本，其每个组件的 `origin_bundle` 都等于
  自身 `bundle_id`；`is_whole()` 据此判定。
- 旧版 `FileBundle.assemble_mixed(...)` 复用来自不同候选的组件对象，得到
  `kind="mixed"`、`is_whole()=False`、`provenance_ids()` 大小 ≥ 2 的束，
  供预言机与测试精确识别“数据/元数据/ACL 拼装”。

**收敛单位永远是整个 bundle**：安全协调器选中一个候选后，把同一个不可变对象
`apply_winner` 到所有 brick，并原子切换发布指针；不存在“从 A 拷数据、从 B 拷 ACL”
的路径。

## 3. 安全修复协议

### 3.1 修复代次与路径栅栏

- 每个 volume 维护单调递增的 `repair_epoch`；`begin_repair` 使 `epoch += 1`，
  生成 `session_id = heal-<vol>-<path>-e<epoch>` 与 `HealFence(state="active")`。
- 栅栏键为 `(volume_id, path)`，因此作用域精确到卷内路径；其他卷的读写完全不受
  影响（`test_unaffected_volumes` 与 `run_fence_scenario` 验证）。
- 栅栏 active 期间：
  - `Coordinator.receive_brick_commit`（brick 主动提交通道，含重启 brick）返回
    `CommitResult(accepted=False, rejection=PATH_FENCED, action="reject")`，
    且不修改 brick store；
  - `Coordinator.submit_client_write` 记录拒绝后抛出 `PathFenced`。
- `ack_fence` 只记录确认并更新 brick 的 `fence_epoch_seen`，**不**削弱强制力。
- 提交完成后 fence 转为 `committed`，但 `path_barrier[(vol,path)] = epoch`
  与 `HealRecord` 作为持久单调屏障保留。

### 3.2 权威选择（不按到达顺序）

`arbitrate` 对收集到的整包候选按以下确定性顺序决策：

1. `identical`：所有 brick 的 `bundle_id` 相同；
2. `quorum`：brick 数 ≥ 3 且某整包获得严格多数（2 brick 副本没有自然多数，
   绝不伪造多数）；
3. `causal-descendant`：某个候选沿 `lineage`（经 `Cluster.bundle_registry`
   递归可达）是所有其他候选的完整后继；
4. `conflict`：并发分歧、无因果/多数/同一依据。此时**不**使用到达顺序或墙上时钟
   选边——时钟只作为冲突证据保留。

主事故的 `VA` 与 `VB` 都只后继 `V0` 且互不为祖先，组件哈希在 `data` 与
`xattrs`（含 ACL）上同时分歧，因此正确结果是 `conflict`。

### 3.3 冲突保留与失败关闭

`open_conflict` 创建 `ConflictRecord`（存入有界 `conflict_files`）与标记路径
`<path>.conflict-<cf-xxxx>`，并在每个 brick 的父目录写入 `dtype="conflict-marker"`
的标记目录项（冲突在命名空间中可见、可审计），同时把 `(vol,path)` 加入
`conflict_by_path`。

- `Coordinator.read` 遇到未决冲突：追加 `served_by="blocked"` 的
  `ReadObservation`，记录 `CONFLICT_BLOCKED` 拒绝，并抛出 `ConflictBlocked`；
  客户端拿不到任何一侧或混合的数据。
- 冲突期间写同一路径同样被阻断。
- 只有 `resolve_conflict(conflict_id, brick_id=...)` 或 `bundle_id=...`
  （必须是候选之一）才能完成收敛：以 `decision="operator-choice"` 应用**选中的
  整包**，冲突记录置 `resolved`，移除路径阻断索引。
- 被人工放弃的另一侧变更不会被自动拼接；它可以在收敛后作为一个**新的合法写入**
  （`lineage` 指向权威）重新表达，主安全场景演示了把 B 的 ACL 意图重写为新束
  `rewritten` 并正常复制发布。

### 3.4 原子发布与读一致性

- `Coordinator.published[(vol,path)]` 是唯一的客户端读指针（`PublishedVersion`）。
- 修复窗口内读请求返回上一个已发布的一致束（主事故中始终是 `V0`）；
  `apply_winner` 先把整包写到全部 brick，再 `_publish` 切换指针。
- `InvariantOracle.audit_read_sequence(chain)` 校验实际服务的 bundle 序列是
  权威链 `[V0, VA, rewritten]` 的非递减子序列：允许一次与 heal 对齐的原子切换，
  拒绝 `DA→DB→DA` 式回摆；并检查所有 `published` 观测 `whole=True`。

### 3.5 迟到状态免疫与幂等

- 每次成功修复写不可变 `HealRecord`（`heal_id`、`idempotency_key=session_id`、
  `heal_epoch`、`authoritative_bundle_id`、`applied_bricks`）。
- `apply_winner` 对同一 `session_id` 去重：重复调用返回同一记录且不增加
  `publish_seq`、不重复效果。
- 重启 brick（`Cluster.restart_brick` 递增 `incarnation`、状态 `rejoining`，
  本地 store 保留）推送旧束时，`receive_brick_commit` 发现：
  无活动栅栏/未决冲突后，若推送束既不等于当前发布、也不沿 lineage 后继发布，
  则判 `STALE_HEAL_EPOCH`（`action="resync"`），入队一个 `DirSyncTask`，
  并追加 `Rejection`。
- `reconcile_brick` 遍历该 volume 的 `HealRecord`，把权威整包重新推给旧 brick、
  更新 `applied_heal_keys` 与 `fence_epoch_seen`，状态恢复 `online`。
  对账后同样的旧推送仍被屏障拒绝——已完成结果不会被迟到状态再次覆盖。

## 4. 内存硬上限

`bounded.py` 提供四类被任务点名的真实上限存储，外加拓扑/环/字节预算：

| 状态族 | 容器 | 默认上限 | 超限行为 |
| --- | --- | --- | --- |
| heal 项 | `Coordinator.heal_items: BoundedMap` | 4096 | `CapacityExceeded` |
| 冲突文件 | `Coordinator.conflicts: BoundedMap` | 1024 | `CapacityExceeded` |
| brick 状态 | `Cluster.bricks: BoundedMap` | 256 | `CapacityExceeded` |
| 待同步目录 | `Coordinator.pending_dirs: BoundedQueue` | 4096 | `CapacityExceeded` |
| volume | `Cluster.volumes` | 64 | `CapacityExceeded` |
| heal 缓冲字节 | `Cluster.buffer_budget: ByteBudget` | 64 MiB | `CapacityExceeded` |
| 诊断事件环 | `Cluster.events: RingBuffer` | 10000 | 仅丢弃最旧并计数 |

原则：**活状态 fail-closed，诊断环可丢样**。`run_capacity_scenario` 用极小 limits
逐个触发四类上限并校验；`Coordinator.memory_usage()` / `Cluster.memory_usage()`
输出 `used/limit` 快照，进入验收报告证据。混沌种子使用默认有限上限。

## 5. SLO 模型与探针

`performance.py` 用确定性成本模型评估任务量化门槛（避免宿主机抖动导致 CI 波动）：

- `recovery_timeline(heal_bytes=64MiB, file_count=32, brick_count=2, late_rejoin=True)`
  分 8 个阶段（检测 0.35s、栅栏、收集、按 125 MB/s 传输、指纹仲裁、按 256 MB/s
  原子落盘、发布切换、迟到对账），合计约 **2.97 s ≤ 10 s**；256 MiB/512 文件
  重压仍远低于 10 s。
- `read_profile` 用 Little 定律与确定性高斯抖动（含 0.5% 尾部尖峰）建模
  4 KiB / 64 KiB / 1 MiB 读：保守加入 4 µs 栅栏/版本检查与 8 µs heal 争用，
  最坏吞吐比约 **0.89 ≥ 0.70**，最坏 P99 比约 **1.11 ≤ 1.20**。
- `measure_read_path_probe` 在真实 Python 中跑 50k 次 `Coordinator.read`
  （含观测记录与整包校验），报告 p50/p99 纳秒与 ops/s（本机 p99 ≈ 十几 µs，
  阈值 5 ms 仅作实现健全性证据）；`measure_repair_probe` 跑 64 次端到端因果修复。

## 6. 未受影响卷隔离

`build_base_world` 额外创建 `vol-other-1`（`ops-assets`）与 `vol-other-2`
（`metrics`），各带两个 brick 与基线文件。`run_unaffected_volumes_scenario`
在主卷完整修复（含冲突/人工解析）期间对每个其他卷做 64 次读 + 1 次介导写并读回，
再用 `InvariantOracle.audit_volume_isolation` 校验两 brick 与发布指针同束，
并断言拒绝日志中没有任何属于其他卷的记录（栅栏不泄漏）。

## 7. 确定性混沌

`chaos.build_chaos_script(seed)` 用独立 `random.Random(seed)` 生成 2–4 brick、
2–5 次随机并发/因果写入、随机 ACL/xattr 与随机迟到 brick。每个种子构建两个
完全相同的世界：安全侧跑 `run_repair`（冲突则阻断读并随机选候选解析）+ 迟到推送
+ 对账 + 预言机审计；旧版侧跑随机到达顺序的 `LegacyHealer` + 可选迟到覆盖。
32 个种子安全侧全部满足收敛/读序/容量不变量；旧版侧持续产生混合与翻转违例。

## 8. 映射到验收检查

`acceptance.build_report()` 产出
`artifacts/glusterfs-heal-splitbrain-report.json`：14 项 `requirements` 布尔闸门、
105 项 `checks`（全量 profile），每项含 `id/title/passed/detail/evidence`；
`--strict` 下任一失败退出码为 1。`run_checks.sh` 依次执行编译、54 个 unittest、
严格验收。

## 9. 边界与非目标

- 不实现真实 Gluster 协议、xlator、RPC、持久化 WAL、配额或地理复制；
- 性能数字是确定性 SLO 模型 + 本机相对开销探针，不能替代真实集群基准；
- ACL 用确定性二进制编码 `GSB-ACL1` 建模其内容与来源，不调用系统 `setfacl`；
- 所有文件操作只发生在内存对象与本仓库 `artifacts/` 报告路径，测试使用
  `tempfile` 或纯内存世界，不扫描宿主目录。
