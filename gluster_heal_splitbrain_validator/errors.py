"""Error types and stable violation/rejection codes.

All codes are part of the machine-readable acceptance contract: reports and
tests assert on these strings so that the failure modes of the naive heal and
the rejections of the safe coordinator are observable.
"""

from __future__ import annotations

from typing import Any


class GlusterHealError(Exception):
    """Base class for every validator-domain error."""

    code = "GLUSTER_HEAL_ERROR"

    def __init__(self, message: str = "", *, code: str | None = None,
                 details: dict[str, Any] | None = None) -> None:
        super().__init__(message or self.code)
        if code:
            self.code = code
        self.details: dict[str, Any] = dict(details or {})

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": str(self), "details": self.details}


class CapacityExceeded(GlusterHealError):
    """A live bounded store or byte budget reached its hard limit."""

    code = "CAPACITY_EXCEEDED"


class PathFenced(GlusterHealError):
    """A write/commit targeted a path whose repair fence is active."""

    code = "PATH_FENCED"


class StaleHealEpoch(GlusterHealError):
    """A late brick state carries an epoch older than the committed heal."""

    code = "STALE_HEAL_EPOCH"


class ConflictBlocked(GlusterHealError):
    """An unresolved split-brain conflict blocks delivery of the path."""

    code = "CONFLICT_BLOCKED"


class InvalidState(GlusterHealError):
    """The simulated protocol state violates a precondition."""

    code = "INVALID_STATE"


class UnknownConflict(GlusterHealError):
    """The referenced conflict record does not exist or is resolved."""

    code = "UNKNOWN_CONFLICT"


class ViolationCode:
    """Codes emitted by the legacy negative control and the oracle."""

    ARRIVAL_ORDER_SELECTION = "ARRIVAL_ORDER_SELECTION"
    MIXED_BUNDLE_ASSEMBLY = "MIXED_BUNDLE_ASSEMBLY"
    CLIENT_CONTENT_FLIP = "CLIENT_CONTENT_FLIP"
    DIRECTORY_DUAL_ENTRY = "DIRECTORY_DUAL_ENTRY"
    LATE_METADATA_OVERWRITE = "LATE_METADATA_OVERWRITE"
    WRONG_DATA_DELIVERED = "WRONG_DATA_DELIVERED"
    UNRESOLVED_CONFLICT_SERVED = "UNRESOLVED_CONFLICT_SERVED"
    FENCE_BYPASS_WRITE = "FENCE_BYPASS_WRITE"
    CAPACITY_LIMIT_BREACH = "CAPACITY_LIMIT_BREACH"
    NON_AUTHORITATIVE_CONVERGENCE = "NON_AUTHORITATIVE_CONVERGENCE"
    UNAFFECTED_VOLUME_IMPAIRED = "UNAFFECTED_VOLUME_IMPAIRED"


# Rejection codes returned (not raised) by the coordinator gate so that
# scenarios can count and audit every refused late/fenced operation.
REJECT_PATH_FENCED = "PATH_FENCED"
REJECT_STALE_EPOCH = "STALE_HEAL_EPOCH"
REJECT_CONFLICT_OPEN = "CONFLICT_BLOCKED"
REJECT_CAPACITY = "CAPACITY_EXCEEDED"
