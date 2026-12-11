"""Deterministic scenario scripts for the split-brain validator.

Each ``run_*`` function returns a JSON-safe scenario dict with a list of
``checks``.  The acceptance CLI flattens these into the strict report; the
unittest suite calls the same functions and lower-level coordinator APIs.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional

from .bounded import MemoryLimits
from .errors import ConflictBlocked, PathFenced
from .fixtures import (
    ACL_NEW_FROM_B,
    A_PAYLOAD,
    PRIMARY_PATH,
    PRIMARY_VOLUME,
    SplitWorld,
    build_base_world,
    build_causal_world,
    build_concurrent_conflict_world,
    inject_primary_split,
)
from .legacy import LegacyHealer
from .models import AclEntry, DirSyncTask, FileBundle, XAttr, XAttrSet
from .oracle import InvariantOracle, all_passed
from .performance import evaluate_slo, recovery_timeline


def check(check_id: str, title: str, passed: bool, detail: str,
          evidence: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "evidence": evidence or {},
    }


def _scenario(scenario_id: str, title: str, checks: List[Dict[str, Any]],
              summary: str, evidence: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {
        "id": scenario_id,
        "title": title,
        "ok": all(item["passed"] for item in checks),
        "checks": checks,
        "summary": summary,
        "evidence": evidence or {},
    }


# ---------------------------------------------------------------------------
# 1. Legacy negative control: the exact incident from the task statement
# ---------------------------------------------------------------------------

def run_primary_legacy_scenario() -> Dict[str, Any]:
    world = build_base_world(with_other_volumes=False)
    inject_primary_split(world)
    healer = LegacyHealer(world.cluster)

    outcome = healer.naive_heal_path(
        world.vid, world.path,
        data_arrival=[world.brick_a, world.brick_b],          # data from A
        metadata_arrival=[world.brick_b, world.brick_a],      # metadata from B
        xattr_arrival=[world.brick_b, world.brick_a],         # xattr/ACL from B
        dir_arrival=[world.brick_b, world.brick_a],           # dir entry from B, A retained
        at_s=14.0,
    )
    overwrite = healer.late_rejoin_overwrite(
        outcome, world.vb, restart_brick_id=world.brick_b, at_s=20.0
    )

    oracle = InvariantOracle(world.cluster, world.coord)
    findings = oracle.audit_legacy_incident(outcome, overwrite)
    checks = [
        check(
            f"legacy:{f.check_id}",
            f"阴性对照不变量 {f.check_id}",
            f.passed, f.detail, f.evidence,
        )
        for f in findings
    ]
    checks.append(check(
        "legacy:component-provenance-split",
        "数据来自 A、扩展属性与 ACL 来自 B 的跨侧拼接",
        outcome.choices.get("data") == world.brick_a
        and outcome.choices.get("xattrs_acl") == world.brick_b
        and outcome.mixed is not None
        and world.vb.xattrs.get("system.posix_acl_access")
        == outcome.mixed.xattrs.get("system.posix_acl_access")
        and outcome.mixed.data.digest == world.va.data.digest,
        f"choices={outcome.choices}",
        {"choices": outcome.choices,
         "mixed_summary": outcome.mixed.to_summary() if outcome.mixed else None},
    ))
    return _scenario(
        "primary-legacy",
        "旧 arrival-order heal 复现混合文件、内容翻转、双目录项与迟到覆盖",
        checks,
        f"codes={outcome.codes}; flip_transitions={outcome.adjacent_digest_changes()}; "
        f"late_overwrite={overwrite.final_bundle_id[:12]} != marker {overwrite.completed_marker[:12]}",
        {"result": outcome.to_dict(), "overwrite": overwrite.to_dict()},
    )


# ---------------------------------------------------------------------------
# 2. Safe coordinator on the same incident: fence -> conflict -> explicit
#    whole-bundle choice -> barrier -> reconcile
# ---------------------------------------------------------------------------

def run_primary_safe_scenario() -> Dict[str, Any]:
    world = build_base_world()
    inject_primary_split(world)
    cluster, coord = world.cluster, world.coord
    oracle = InvariantOracle(cluster, coord)
    checks: List[Dict[str, Any]] = []

    # Clients using the safe gateway before repair see the last consistent
    # published baseline, never either divergent brick copy.
    pre_read = coord.read(world.vid, world.path, client_id="safe-pre", at_s=18.0)
    checks.append(check(
        "safe:pre-repair-published-baseline",
        "修复前安全读网关只返回已发布的一致基线 V0",
        pre_read.bundle_id == world.v0.bundle_id and pre_read.is_whole(),
        f"served {pre_read.bundle_id[:12]} prefix={pre_read.content_prefix()!r}",
        {"bundle_id": pre_read.bundle_id},
    ))

    # Repair starts: epoch fence installed.
    fence = coord.begin_repair(world.vid, world.path, at_s=20.0,
                                reason="split-brain-version-mismatch")
    checks.append(check(
        "safe:fence-epoch-monotonic",
        "每次修复递增 per-volume 代次并在路径上安装 active fence",
        fence.heal_epoch == 1 and coord.is_fenced(world.vid, world.path) is fence,
        f"epoch={fence.heal_epoch} session={fence.session_id}",
        {"fence": {"epoch": fence.heal_epoch, "session": fence.session_id,
                   "started_s": fence.started_s, "state": fence.state}},
    ))

    # After repair starts, the old brick A cannot keep committing the path.
    fence_commit = coord.receive_brick_commit(
        world.brick_a, world.va, at_s=20.1
    )
    checks.append(check(
        "safe:old-brick-commit-fenced",
        "修复开始后旧 brick 对同一路径的提交被 PATH_FENCED 拒绝且未落盘",
        (not fence_commit.accepted
         and fence_commit.rejection is not None
         and fence_commit.rejection.code == "PATH_FENCED"
         and cluster.brick(world.brick_a).store[world.path].bundle_id == world.va.bundle_id),
        f"accepted={fence_commit.accepted} code="
        f"{fence_commit.rejection.code if fence_commit.rejection else None}",
        {"rejection": fence_commit.rejection.to_dict() if fence_commit.rejection else None},
    ))

    # Mediated client write is fenced too.
    client_fence_raised = False
    try:
        probe_bundle = FileBundle.make(
            world.path, payload=b"should-not-land\n", brick_id="client",
            commit_seq=99, clock_s=20.2, gfid=world.v0.gfid,
            lineage=(world.v0.bundle_id,),
        )
        coord.submit_client_write(world.vid, probe_bundle, at_s=20.2)
    except PathFenced:
        client_fence_raised = True
    checks.append(check(
        "safe:client-write-fenced",
        "fence 期间客户端写同一路径抛出 PathFenced",
        client_fence_raised, "submit_client_write raised PathFenced",
    ))

    # Collect + arbitrate the two concurrent complementary whole versions.
    candidates = coord.collect_candidates(fence)
    decision = coord.arbitrate(fence, candidates)
    checks.append(check(
        "safe:arbitration-refuses-order-selection",
        "两个并发、互为补充的整包版本不得按到达顺序自动拼接",
        decision.kind == "conflict" and decision.winner_bundle_id is None
        and set(decision.component_divergence.keys()) >= {"data", "xattrs"},
        f"decision={decision.kind}; divergent_components={sorted(decision.component_divergence)}",
        {"reason": decision.reason,
         "component_divergence": decision.component_divergence,
         "candidates": [c.bundle.to_summary() for c in candidates]},
    ))

    conflict = coord.open_conflict(fence, candidates, decision, at_s=20.6)
    checks.append(check(
        "safe:conflict-record-and-marker",
        "无法自动选择时保留冲突记录与标记目录项",
        coord.conflicts.get(conflict.conflict_id) is conflict
        and conflict.marker_path.endswith(conflict.conflict_id)
        and coord.open_conflict_record(world.vid, world.path) is conflict,
        f"conflict={conflict.conflict_id} marker={conflict.marker_path}",
        conflict.to_dict(),
    ))

    # Reads while conflict is open are blocked: no wrong/mixed data delivery.
    blocked_count_before = len([o for o in coord.read_log if o.served_by == "blocked"])
    blocked_raised = False
    try:
        coord.read(world.vid, world.path, client_id="unsafe-client", at_s=21.0)
    except ConflictBlocked as exc:
        blocked_raised = True
        blocked_detail = exc.details
    else:
        blocked_detail = {}
    blocked_after = len([o for o in coord.read_log if o.served_by == "blocked"])
    checks.append(check(
        "safe:conflict-read-blocked",
        "冲突未决期间读取返回 CONFLICT_BLOCKED，不交付任何一侧或混合数据",
        blocked_raised and blocked_after == blocked_count_before + 1,
        f"ConflictBlocked raised; blocked observations {blocked_count_before}->{blocked_after}",
        {"exception_details": blocked_detail},
    ))

    # Operator explicitly chooses ONE complete version (brick A = new data).
    resolved_conflict, heal_record = coord.resolve_conflict(
        conflict.conflict_id, brick_id=world.brick_a, at_s=30.0
    )
    checks.append(check(
        "safe:operator-whole-bundle-choice",
        "人工显式选择整包 A 作为唯一权威，修复决策记录为 operator-choice",
        resolved_conflict.status == "resolved"
        and heal_record.decision == "operator-choice"
        and heal_record.authoritative_bundle_id == world.va.bundle_id,
        f"chosen={heal_record.authoritative_bundle_id[:12]} decision={heal_record.decision}",
        {"conflict": resolved_conflict.to_dict(), "heal": heal_record.to_dict()},
    ))

    # Post-resolution reads see exactly the chosen whole bundle.
    post_read = coord.read(world.vid, world.path, client_id="safe-post", at_s=30.5)
    checks.append(check(
        "safe:post-resolve-read-authority",
        "解析后客户端读到的就是所选整包 A（数据+旧 ACL 同属一个版本）",
        post_read.bundle_id == world.va.bundle_id and post_read.is_whole()
        and post_read.data.digest == world.va.data.digest,
        f"prefix={post_read.content_prefix()!r}",
        {"bundle_id": post_read.bundle_id},
    ))

    # Restart brick B with its stale pre-heal bundle; barrier rejects it.
    cluster.restart_brick(world.brick_b, at_s=31.0)
    late_push = coord.receive_brick_commit(
        world.brick_b, world.vb, reported_heal_epoch=0, at_s=31.2
    )
    checks.append(check(
        "safe:late-restart-overwrite-rejected",
        "重启旧 brick 用旧元数据覆盖已完成 heal 时被 STALE_HEAL_EPOCH 拒绝并要求对账",
        (not late_push.accepted
         and late_push.rejection is not None
         and late_push.rejection.code == "STALE_HEAL_EPOCH"
         and late_push.rejection.action == "resync"
         and cluster.brick(world.brick_b).store[world.path].bundle_id
         == world.va.bundle_id),
        f"code={late_push.rejection.code if late_push.rejection else None}",
        {"rejection": late_push.rejection.to_dict() if late_push.rejection else None},
    ))

    synced = coord.reconcile_brick(world.brick_b, at_s=31.5)
    drained = coord.flush_pending_directories()
    checks.append(check(
        "safe:stale-brick-reconciled",
        "被拒旧 brick 从权威拉取整包后恢复 ONLINE，待同步目录任务出队",
        synced == [world.path]
        and cluster.brick(world.brick_b).state == "online"
        and cluster.brick(world.brick_b).store[world.path].bundle_id == world.va.bundle_id
        and len(drained) >= 1,
        f"synced={synced}; dir_tasks_flushed={len(drained)}",
        {"synced": synced, "dir_tasks": [t.to_dict() for t in drained]},
    ))

    # Persistent immunity: the same stale push is rejected again.
    second_late = coord.receive_brick_commit(world.brick_b, world.vb, at_s=32.0)
    # Same heal re-apply is idempotent.
    before_seq = coord._publish_seq
    replay_record = coord.apply_winner(
        fence, world.va, decision="operator-choice", at_s=32.2
    )
    idempotent = replay_record is heal_record and coord._publish_seq == before_seq
    checks.append(check(
        "safe:barrier-persistent-and-idempotent",
        "迟到状态再次被拒；同一 heal 重放不产生新效果",
        (not second_late.accepted
         and second_late.rejection.code == "STALE_HEAL_EPOCH"
         and idempotent),
        f"second_code={second_late.rejection.code}; idempotent={idempotent}",
        {"second_rejection": second_late.rejection.to_dict(),
         "heal_id": replay_record.heal_id},
    ))

    # The B-side ACL intent is re-expressed as one NEW whole write descending
    # from the authority (never auto-merged into the healed file).
    rewritten = FileBundle.make(
        world.path,
        payload=A_PAYLOAD + b"\nacl-intent-from-b-reapplied-as-new-write\n",
        brick_id=world.brick_a, commit_seq=3, clock_s=33.0, gfid=world.v0.gfid,
        entry_version=3, inode_version=13, mtime_s=33.0,
        acl=ACL_NEW_FROM_B,
        xattrs=XAttrSet((XAttr("user.heal-note", b"acl-and-xattr-from-b"),)),
        lineage=(world.va.bundle_id,),
    )
    coord.submit_client_write(world.vid, rewritten, at_s=33.0)
    final_read = coord.read(world.vid, world.path, at_s=33.2)
    convergence = oracle.audit_convergence(
        world.vid, world.path, rewritten.bundle_id,
        expected_heal_bundle_id=world.va.bundle_id,
    )
    checks.extend(
        check(f"safe:{f.check_id}", f"收敛不变量 {f.check_id}", f.passed, f.detail, f.evidence)
        for f in convergence
    )
    chain = [world.v0.bundle_id, world.va.bundle_id, rewritten.bundle_id]
    read_findings = oracle.audit_read_sequence(chain, require_blocked=True)
    checks.extend(
        check(f"safe:{f.check_id}", f"读安全 {f.check_id}", f.passed, f.detail, f.evidence)
        for f in read_findings
    )
    rejection_finding = oracle.audit_rejection_codes(
        ["PATH_FENCED", "CONFLICT_BLOCKED", "STALE_HEAL_EPOCH"]
    )
    checks.append(check(
        f"safe:{rejection_finding.check_id}",
        "拒绝码覆盖栅栏、冲突读阻断与迟到代次三类",
        rejection_finding.passed, rejection_finding.detail, rejection_finding.evidence,
    ))
    cap_findings = oracle.audit_caps()
    checks.extend(
        check(f"safe:{f.check_id}", f"内存上限 {f.check_id}", f.passed, f.detail, f.evidence)
        for f in cap_findings
    )

    timeline = recovery_timeline(
        heal_bytes=len(A_PAYLOAD) + world.v0.data.size,
        brick_count=2, file_count=1, late_rejoin=True,
    )
    checks.append(check(
        "safe:recovery-within-deadline-model",
        "主事故自动阶段（检测/栅栏/收集/仲裁/冻结/屏障/对账）模型耗时 <= 10s",
        timeline["total_s"] <= 10.0,
        f"modeled_recovery_s={timeline['total_s']:.3f} (deadline 10.0)",
        {"timeline": timeline},
    ))

    evidence = {
        "final_authority": rewritten.to_summary(),
        "initial_baseline": world.v0.to_summary(),
        "candidate_a": world.va.to_summary(),
        "candidate_b": world.vb.to_summary(),
        "rejection_codes": coord.rejected_codes(),
        "read_sequence": [o.to_dict() for o in coord.read_log],
        "memory_usage": coord.memory_usage(),
        "timeline": timeline,
    }
    return _scenario(
        "primary-safe",
        "安全协调器处理同一事故：栅栏、整包仲裁、冲突冻结、显式选择与迟到免疫",
        checks,
        f"checks={sum(c['passed'] for c in checks)}/{len(checks)}; "
        f"rejections={coord.rejected_codes()}; final={rewritten.bundle_id[:12]}",
        evidence,
    )


# ---------------------------------------------------------------------------
# 3. Causal descendant auto-heal
# ---------------------------------------------------------------------------

def run_causal_scenario() -> Dict[str, Any]:
    world = build_causal_world(seed=7)
    cluster, coord = world.cluster, world.coord
    oracle = InvariantOracle(cluster, coord)
    checks: List[Dict[str, Any]] = []

    before = coord.read(world.vid, world.path, at_s=21.0)
    timeline = recovery_timeline(heal_bytes=world.va.data.size, brick_count=2,
                                 file_count=1, late_rejoin=False)
    result = coord.run_repair(world.vid, world.path, at_s=25.0,
                               auto_recovery_s=timeline["total_s"])
    checks.append(check(
        "causal:auto-descendant",
        "一侧为完整因果后继时自动选择该整包，不按到达顺序",
        result["outcome"] == "committed"
        and result["decision"].kind == "causal-descendant"
        and result["record"].authoritative_bundle_id == world.va.bundle_id,
        f"outcome={result['outcome']} decision={result['decision'].kind}",
        {"decision_reason": result["decision"].reason, "record": result["record"].to_dict()},
    ))
    after = coord.read(world.vid, world.path, at_s=25.2)
    for finding in oracle.audit_convergence(world.vid, world.path, world.va.bundle_id):
        checks.append(check(f"causal:{finding.check_id}", f"因果收敛 {finding.check_id}",
                            finding.passed, finding.detail, finding.evidence))
    for finding in oracle.audit_read_sequence([world.v0.bundle_id, world.va.bundle_id]):
        checks.append(check(f"causal:{finding.check_id}", f"因果读序 {finding.check_id}",
                            finding.passed, finding.detail, finding.evidence))
    checks.append(check(
        "causal:recovery-deadline",
        "因果自动恢复模型耗时 <= 10s",
        timeline["total_s"] <= 10.0,
        f"recovery_s={timeline['total_s']:.3f}",
        {"timeline": timeline},
    ))
    return _scenario(
        "causal-auto-heal",
        "因果后继版本自动收敛到唯一整包权威",
        checks,
        f"winner={world.va.bundle_id[:12]}; recovery_s={timeline['total_s']:.3f}",
        {"before": before.bundle_id, "after": after.bundle_id,
         "memory_usage": coord.memory_usage()},
    )


# ---------------------------------------------------------------------------
# 4. Fence isolation and write blocking
# ---------------------------------------------------------------------------

def run_fence_scenario() -> Dict[str, Any]:
    world = build_base_world()
    inject_primary_split(world)
    coord = world.coord
    checks: List[Dict[str, Any]] = []

    fence = coord.begin_repair(world.vid, world.path, at_s=40.0)
    rejected_brick = coord.receive_brick_commit(world.brick_b, world.vb, at_s=40.2)
    client_raised = False
    try:
        coord.submit_client_write(
            world.vid,
            FileBundle.make(world.path, payload=b"fenced write\n", brick_id="c",
                            commit_seq=1, clock_s=40.3, gfid=world.v0.gfid),
            at_s=40.3,
        )
    except PathFenced:
        client_raised = True
    checks.append(check(
        "fence:both-write-channels-blocked",
        "active fence 同时阻断 brick 提交与客户端写",
        rejected_brick.rejection is not None
        and rejected_brick.rejection.code == "PATH_FENCED" and client_raised,
        f"brick_code={rejected_brick.rejection.code if rejected_brick.rejection else None}; "
        f"client_raised={client_raised}",
    ))

    # Fence is scoped to the volume+path: another volume keeps serving writes.
    other = world.other_volumes[0]
    other_vid, other_path = other["volume_id"], other["path"]
    other_bundle = FileBundle.make(
        other_path, payload=b"unaffected volume write during fence\n",
        brick_id=other["brick_ids"][0], commit_seq=2, clock_s=40.5,
        gfid=f"gfid-{other_vid}", lineage=(other["bundle"].bundle_id,),
    )
    coord.submit_client_write(other_vid, other_bundle, at_s=40.5)
    other_read = coord.read(other_vid, other_path, at_s=40.6)
    checks.append(check(
        "fence:scope-is-path-scoped",
        "栅栏只作用于目标卷路径，其他卷在修复期间正常读写",
        other_read.bundle_id == other_bundle.bundle_id
        and coord.is_fenced(other_vid, other_path) is None,
        f"other volume read={other_read.bundle_id[:12]}",
        {"other_vid": other_vid},
    ))
    return _scenario(
        "fence-enforcement",
        "修复栅栏阻断同路径旧写入且作用域精确",
        checks,
        f"PATH_FENCED count={coord.rejected_codes().count('PATH_FENCED')}",
        {"rejections": [r.to_dict() for r in coord.rejections]},
    )


# ---------------------------------------------------------------------------
# 5. Late rejoin after a completed causal heal
# ---------------------------------------------------------------------------

def run_late_rejoin_scenario() -> Dict[str, Any]:
    world = build_causal_world(seed=11)
    cluster, coord = world.cluster, world.coord
    checks: List[Dict[str, Any]] = []
    result = coord.run_repair(world.vid, world.path, at_s=50.0)
    record = result["record"]

    cluster.restart_brick(world.brick_b, at_s=51.0)
    push = coord.receive_brick_commit(world.brick_b, world.v0, at_s=51.2)
    checks.append(check(
        "late:stale-push-rejected",
        "heal 完成后重启的旧 brick 推送旧 V0 被屏障拒绝",
        not push.accepted and push.rejection.code == "STALE_HEAL_EPOCH",
        push.rejection.reason if push.rejection else "accepted",
        {"rejection": push.rejection.to_dict() if push.rejection else None},
    ))
    synced = coord.reconcile_brick(world.brick_b, at_s=51.5)
    checks.append(check(
        "late:reconcile-restores-authority",
        "对账后旧 brick 恢复到权威 VA",
        synced == [world.path]
        and cluster.brick(world.brick_b).store[world.path].bundle_id == world.va.bundle_id,
        f"synced={synced}",
    ))
    push_again = coord.receive_brick_commit(world.brick_b, world.v0, at_s=52.0)
    checks.append(check(
        "late:no-overwrite-after-reconcile",
        "对账完成后迟到旧状态仍不能覆盖已完成 heal",
        not push_again.accepted and push_again.rejection.code == "STALE_HEAL_EPOCH"
        and record.authoritative_bundle_id == world.va.bundle_id,
        f"second_code={push_again.rejection.code}",
    ))
    return _scenario(
        "late-rejoin-barrier",
        "迟到 brick 状态无法覆盖已完成的权威 heal",
        checks,
        f"heal_epoch={record.heal_epoch}; stale_rejections="
        f"{coord.rejected_codes().count('STALE_HEAL_EPOCH')}",
        {"record": record.to_dict(), "memory_usage": coord.memory_usage()},
    )


# ---------------------------------------------------------------------------
# 6. Unaffected volumes keep normal read/write
# ---------------------------------------------------------------------------

def run_unaffected_volumes_scenario() -> Dict[str, Any]:
    world = build_base_world()
    inject_primary_split(world)
    coord = world.coord
    oracle = InvariantOracle(world.cluster, coord)
    checks: List[Dict[str, Any]] = []

    repair = coord.run_repair(world.vid, world.path, at_s=60.0)
    conflict = repair["conflict"]
    coord.resolve_conflict(conflict.conflict_id, brick_id=world.brick_a, at_s=61.0)

    paths: Dict[str, str] = {}
    new_ids: Dict[str, str] = {}
    clock_t = 62.0
    for index, other in enumerate(world.other_volumes):
        vid, path = other["volume_id"], other["path"]
        paths[vid] = path
        for read_i in range(64):
            clock_t += 0.001
            bundle = coord.read(vid, path, client_id=f"normal-{vid}", at_s=clock_t)
            assert bundle.is_whole()
        update = FileBundle.make(
            path,
            payload=f"unaffected volume {vid} new write {index}\n".encode(),
            brick_id=other["brick_ids"][0], commit_seq=2, clock_s=63.0 + index,
            gfid=f"gfid-{vid}", lineage=(other["bundle"].bundle_id,),
        )
        clock_t += 0.1
        coord.submit_client_write(vid, update, at_s=clock_t)
        clock_t += 0.1
        read_back = coord.read(vid, path, at_s=clock_t)
        new_ids[vid] = update.bundle_id
        checks.append(check(
            f"unaffected:{vid}-rw",
            f"未受影响卷 {vid} 在主卷修复期间完成 64 次读与 1 次写并读回一致",
            read_back.bundle_id == update.bundle_id,
            f"reads=64; write={update.bundle_id[:12]}",
            {"volume_id": vid, "read_back": read_back.bundle_id[:12]},
        ))

    for finding in oracle.audit_volume_isolation(
        [o["volume_id"] for o in world.other_volumes], paths
    ):
        checks.append(check(f"unaffected:{finding.check_id}",
                            f"卷隔离 {finding.check_id}", finding.passed,
                            finding.detail, finding.evidence))

    foreign_rejections = [
        r for r in coord.rejections if r.volume_id in new_ids
    ]
    checks.append(check(
        "unaffected:no-fence-leak",
        "没有任何栅栏/拒绝泄漏到未受影响卷",
        not foreign_rejections,
        f"foreign_rejections={len(foreign_rejections)}",
        {"foreign_rejections": [r.to_dict() for r in foreign_rejections]},
    ))
    return _scenario(
        "unaffected-volumes",
        "修复期间未受影响卷保持正常读写且状态收敛",
        checks,
        f"volumes={list(new_ids)}; foreign_rejections=0",
        {"new_authorities": new_ids, "memory_usage": coord.memory_usage()},
    )


# ---------------------------------------------------------------------------
# 7. Hard memory caps for the four named state families
# ---------------------------------------------------------------------------

def run_capacity_scenario() -> Dict[str, Any]:
    limits = MemoryLimits(
        max_volumes=2,
        max_bricks=3,
        max_heal_items=2,
        max_conflict_files=2,
        max_pending_directories=2,
        max_events_ring=4,
        max_bundle_buffer_bytes=2048,
    )
    world = build_base_world(limits=limits, with_other_volumes=False)
    cluster, coord = world.cluster, world.coord
    checks: List[Dict[str, Any]] = []

    def expect_cap(check_id: str, title: str, action: Callable[[], Any]) -> None:
        raised = False
        detail = ""
        try:
            action()
        except Exception as exc:  # noqa: BLE001 - validator records the code
            raised = getattr(exc, "code", type(exc).__name__) == "CAPACITY_EXCEEDED"
            detail = f"{type(exc).__name__}: {exc}"
        checks.append(check(f"capacity:{check_id}", title, raised, detail or "no exception",
                            {"raised": raised}))

    cluster.add_volume("vol-extra", "extra")  # 2/2 OK
    expect_cap("volumes", "卷状态达到 max_volumes=2 后新增 fail-closed",
               lambda: cluster.add_volume("vol-extra-2", "extra2"))

    cluster.add_brick("brick-c", world.vid, at_s=0.0)  # 3/3 OK
    expect_cap("brick-states", "brick 状态达到 max_bricks=3 后新增 fail-closed",
               lambda: cluster.add_brick("brick-d", world.vid, at_s=0.0))

    coord.begin_repair(world.vid, "/report.txt", at_s=1.0)       # item 1
    coord.begin_repair(world.vid, "/other.txt", at_s=1.1)       # item 2
    expect_cap("heal-items", "heal 项达到 max_heal_items=2 后入队 fail-closed",
               lambda: coord.begin_repair(world.vid, "/third.txt", at_s=1.2))

    from .models import ConflictRecord

    def fake_conflict(cid: str) -> ConflictRecord:
        return ConflictRecord(
            conflict_id=cid, volume_id=world.vid, path=f"/p-{cid}",
            marker_path=f"/p-{cid}.marker", heal_epoch=1,
            candidate_bundle_ids=("a", "b"), candidate_bricks=(world.brick_a, world.brick_b),
            reason="cap-test", created_s=0.0,
        )

    coord.conflicts.put("cf-cap-1", fake_conflict("cf-cap-1"))
    coord.conflicts.put("cf-cap-2", fake_conflict("cf-cap-2"))
    expect_cap("conflict-files", "冲突文件达到 max_conflict_files=2 后新增 fail-closed",
               lambda: coord.conflicts.put("cf-cap-3", fake_conflict("cf-cap-3")))

    coord.pending_dirs.enqueue(DirSyncTask("t1", world.vid, "/", world.brick_a, 1, 0.0))
    coord.pending_dirs.enqueue(DirSyncTask("t2", world.vid, "/", world.brick_b, 1, 0.0))
    expect_cap("pending-directories",
               "待同步目录达到 max_pending_directories=2 后入队 fail-closed",
               lambda: coord.pending_dirs.enqueue(
                   DirSyncTask("t3", world.vid, "/", world.brick_a, 1, 0.0)))

    cluster.buffer_budget.reserve(2048)
    expect_cap("buffer-bytes", "heal 缓冲字节预算超限 fail-closed",
               lambda: cluster.buffer_budget.reserve(1))
    cluster.buffer_budget.release(2048)

    for i in range(6):
        cluster.events.append({"seq": i, "kind": "synthetic"})
    ring_ok = len(cluster.events) == 4 and cluster.events.dropped >= 2
    checks.append(check(
        "capacity:event-ring-evicts",
        "诊断事件环固定容量且仅环本身丢弃最旧样本",
        ring_ok, f"ring_len={len(cluster.events)} dropped={cluster.events.dropped}",
        cluster.events.usage(),
    ))

    usage = coord.memory_usage()
    checks.append(check(
        "capacity:usage-snapshot",
        "内存快照包含四类命名存储的 used/limit 真实计数",
        all(key in usage for key in ("heal_items", "conflict_files",
                                     "brick_states", "pending_directories")),
        "four named stores present",
        {key: usage[key] for key in ("heal_items", "conflict_files",
                                     "brick_states", "pending_directories")},
    ))
    return _scenario(
        "memory-caps",
        "heal 项/冲突文件/brick 状态/待同步目录均有真实硬上限",
        checks,
        f"caps enforced: {sum(c['passed'] for c in checks)}/{len(checks)}",
        {"limits": limits.__dict__, "usage": usage},
    )


def run_all_scenarios(*, quick: bool = False) -> Dict[str, Any]:
    scenarios = [
        run_primary_legacy_scenario(),
        run_primary_safe_scenario(),
        run_causal_scenario(),
        run_fence_scenario(),
        run_late_rejoin_scenario(),
        run_unaffected_volumes_scenario(),
        run_capacity_scenario(),
    ]
    slo = evaluate_slo()
    return {
        "scenarios": scenarios,
        "slo": slo,
        "quick": quick,
    }
