"""GlusterFS replicate split-brain self-heal validator.

A zero-dependency, deterministic offline validator for the safety properties
required after a two-brick split brain: one explicit authoritative whole
version per file, no mixed data/metadata/ACL assembly, repair fencing,
monotonic heal barriers against late brick state, fail-closed conflict
preservation, bounded memory and the stated SLO gates.

Public entry points:

* :class:`~gluster_heal_splitbrain_validator.cluster.Cluster`
* :class:`~gluster_heal_splitbrain_validator.coordinator.Coordinator`
* :class:`~gluster_heal_splitbrain_validator.legacy.LegacyHealer`
* :func:`~gluster_heal_splitbrain_validator.acceptance.main`
"""

from __future__ import annotations

__version__ = "1.0.0"

from .bounded import BoundedMap, BoundedQueue, ByteBudget, MemoryLimits, RingBuffer
from .cluster import Cluster
from .coordinator import Candidate, Coordinator, Decision
from .errors import (
    CapacityExceeded,
    ConflictBlocked,
    GlusterHealError,
    PathFenced,
    StaleHealEpoch,
    ViolationCode,
)
from .legacy import LegacyHealer, LegacyHealOutcome
from .models import (
    ACL_XATTR_NAME,
    AclEntry,
    ConflictRecord,
    FileBundle,
    HealRecord,
)

__all__ = [
    "__version__",
    "ACL_XATTR_NAME",
    "AclEntry",
    "BoundedMap",
    "BoundedQueue",
    "ByteBudget",
    "Candidate",
    "CapacityExceeded",
    "Cluster",
    "ConflictBlocked",
    "ConflictRecord",
    "Coordinator",
    "Decision",
    "FileBundle",
    "GlusterHealError",
    "HealRecord",
    "LegacyHealer",
    "LegacyHealOutcome",
    "MemoryLimits",
    "PathFenced",
    "RingBuffer",
    "StaleHealEpoch",
    "ViolationCode",
    "main",
]


def main(argv=None):  # pragma: no cover - convenience re-export
    from .acceptance import main as _main

    return _main(argv)
