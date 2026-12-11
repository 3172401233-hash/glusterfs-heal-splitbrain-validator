# AGENTS.md

Zero-dependency Python (`>=3.10`, developed on 3.14) deterministic validator
for Gluster-style replicate-volume split-brain self-heal.  It models whole-file
authority, repair fences, heal generations/barriers, conflict preservation,
hard memory caps and the stated SLO gates; it does not drive a real Gluster
cluster.

## Verification

- `./run_checks.sh` runs `compileall`, the full `unittest` suite, and the strict
  acceptance report at `artifacts/glusterfs-heal-splitbrain-report.json`
  (105 checks on the full profile).
- `python3 -m unittest discover -s tests -v` runs the 54-test regression suite.
- `python3 -m gluster_heal_splitbrain_validator acceptance --strict` runs all
  scenarios, 32 chaos seeds, the SLO model and wall-clock probes.
- `python3 -m gluster_heal_splitbrain_validator demo` prints the incident
  versus the safe recovery.
- `python3 -m gluster_heal_splitbrain_validator chaos --cases 32` runs seeded
  chaos; `benchmark` prints the SLO model and probes; `probe` runs the read
  path wall-clock probe.
- `python3 examples/run_primary_demo.py` runs the canonical demo.

## Invariants to preserve

- A file version is one `FileBundle`: data blocks, `Metadata`, `XAttrSet`
  (including `system.posix_acl_access`) and `DirectoryEntry` share one
  content-addressed `bundle_id`.  Never assemble a published/authoritative
  file from components with different provenance.
- Auto-selection is limited to identical bundles, causal descendants and a
  real majority quorum.  Concurrent divergent whole versions with no such basis
  become an open `ConflictRecord` + marker; reads/writes fail closed with
  `CONFLICT_BLOCKED` until an explicit operator choice converges one whole
  bundle.  Arrival order and wall clock are never authority.
- `begin_repair` increments the per-volume monotonic `repair_epoch` and installs
  an active path fence; brick commits and mediated client writes to the path
  are refused with `PATH_FENCED` until the heal commits.  Fencing is scoped to
  `(volume_id, path)`; other volumes must keep normal read/write.
- A committed `HealRecord` + `path_barrier` epoch is monotonic.  A restarted
  stale brick pushing a non-descendant old bundle is rejected with
  `STALE_HEAL_EPOCH` and forced through `reconcile_brick`; the same heal is
  idempotent by session id.  A later legitimate write may descend from the
  published authority.
- Client reads go through the published pointer and only ever see a consistent
  whole bundle: the old authority during repair, then the new authority after
  the atomic switch.  The legacy `LegacyHealer` deliberately reproduces the
  mixed assembly, flip, dual directory entries and late overwrite as the
  negative control.
- `heal_items`, `conflict_files`, `brick_states` and `pending_directories` use
  hard caps (`MemoryLimits`); live stores raise `CAPACITY_EXCEEDED` instead of
  silently evicting.  Only diagnostic rings drop oldest samples.
- SLO gates are deterministic model values with margin: recovery `<= 10 s`,
  read throughput ratio `>= 0.70`, P99 ratio `<= 1.20`.  Real wall-clock probes
  are evidence only.  New protocol behavior needs a `unittest` case and, where
  relevant, an acceptance check or chaos seed.  Keep the package stdlib-only.
