"""Deterministic domain model for a two-brick Gluster-style replicate volume.

The central invariant is that a file version is a *whole bundle*: data blocks,
stat metadata, extended attributes (including the POSIX ACL xattr) and the
parent directory entry all belong to one ``bundle_id``.  The naive legacy healer
can assemble a bundle whose components carry different provenance; the safe
coordinator only ever publishes or converges whole bundles.

Everything here is offline and deterministic: logical time is passed
explicitly (``at_s``), no wall clock or network is used.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, FrozenSet, List, Optional, Sequence, Tuple

ACL_XATTR_NAME = "system.posix_acl_access"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_bytes(value: Any) -> bytes:
    """Stable canonical JSON encoding for fingerprinting."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def short_id(digest: str, length: int = 12) -> str:
    return digest[:length]


class LogicalClock:
    """Deterministic logical clock driven by scenario event timestamps."""

    def __init__(self, start_s: float = 0.0) -> None:
        self.now_s = float(start_s)

    def set(self, at_s: float) -> float:
        if at_s < self.now_s - 1e-9:
            raise ValueError(f"logical clock moved backwards: {self.now_s} -> {at_s}")
        self.now_s = float(at_s)
        return self.now_s

    def advance(self, delta_s: float) -> float:
        if delta_s < 0:
            raise ValueError("clock advance must be non-negative")
        self.now_s += float(delta_s)
        return self.now_s


# ---------------------------------------------------------------------------
# ACL / xattrs
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class AclEntry:
    """One POSIX ACL entry.  ``principal`` is a uid/gid number or a name."""

    tag: str            # "user" | "group" | "mask" | "other"
    principal: str      # "" for mask/other
    perms: int          # 0..7 (r=4,w=2,x=1)

    def token(self) -> str:
        return f"{self.tag}:{self.principal}:{self.perms:o}"


def encode_acl(entries: Sequence[AclEntry]) -> bytes:
    """Deterministic, order-stable ACL blob (model of system.posix_acl_access)."""
    ordered = sorted(entries, key=lambda e: (e.tag, e.principal, e.perms))
    body = "\n".join(e.token() for e in ordered)
    return b"GSB-ACL1\n" + body.encode("utf-8") + b"\n"


def decode_acl(blob: bytes) -> List[AclEntry]:
    text = blob.decode("utf-8")
    lines = text.splitlines()
    if not lines or lines[0] != "GSB-ACL1":
        raise ValueError("not a GSB ACL blob")
    entries: List[AclEntry] = []
    for line in lines[1:]:
        if not line:
            continue
        tag, principal, perms_oct = line.split(":")
        entries.append(AclEntry(tag=tag, principal=principal, perms=int(perms_oct, 8)))
    return entries


@dataclass(frozen=True)
class XAttr:
    name: str
    value: bytes
    origin_bundle: str = ""

    def core(self) -> Tuple[str, str]:
        return (self.name, sha256_hex(self.value))


@dataclass(frozen=True)
class XAttrSet:
    attrs: Tuple[XAttr, ...] = ()

    def get(self, name: str) -> Optional[bytes]:
        for attr in self.attrs:
            if attr.name == name:
                return attr.value
        return None

    def names(self) -> List[str]:
        return [attr.name for attr in self.attrs]

    def as_dict(self) -> Dict[str, bytes]:
        return {attr.name: attr.value for attr in self.attrs}

    def core(self) -> List[Tuple[str, str]]:
        return sorted(attr.core() for attr in self.attrs)

    def hash(self) -> str:
        return sha256_hex(canonical_bytes(self.core()))

    def with_origins(self, bundle_id: str) -> "XAttrSet":
        return XAttrSet(tuple(
            XAttr(name=a.name, value=a.value, origin_bundle=bundle_id) for a in self.attrs
        ))


# ---------------------------------------------------------------------------
# Metadata / data / directory entries
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Metadata:
    mode: int = 0o100644
    uid: int = 1000
    gid: int = 1000
    size: int = 0
    mtime_s: float = 0.0
    ctime_s: float = 0.0
    inode_version: int = 1
    gfid: str = ""
    origin_bundle: str = ""

    def core(self) -> Dict[str, Any]:
        return {
            "mode": self.mode,
            "uid": self.uid,
            "gid": self.gid,
            "size": self.size,
            "mtime_s": self.mtime_s,
            "ctime_s": self.ctime_s,
            "inode_version": self.inode_version,
            "gfid": self.gfid,
        }

    def hash(self) -> str:
        return sha256_hex(canonical_bytes(self.core()))


@dataclass(frozen=True)
class DataChunk:
    offset: int
    length: int
    digest: str


@dataclass(frozen=True)
class FileContent:
    payload: bytes
    chunk_size: int = 4096
    origin_bundle: str = ""

    @property
    def size(self) -> int:
        return len(self.payload)

    @property
    def digest(self) -> str:
        return sha256_hex(self.payload)

    def chunks(self) -> Tuple[DataChunk, ...]:
        if not self.payload:
            return ()
        chunks: List[DataChunk] = []
        for offset in range(0, len(self.payload), self.chunk_size):
            piece = self.payload[offset:offset + self.chunk_size]
            chunks.append(DataChunk(offset, len(piece), sha256_hex(piece)))
        return tuple(chunks)

    def hash(self) -> str:
        return self.digest


@dataclass(frozen=True)
class DirectoryEntry:
    name: str
    gfid: str
    entry_version: int
    dtype: str = "file"
    origin_bundle: str = ""

    def core(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "gfid": self.gfid,
            "entry_version": self.entry_version,
            "dtype": self.dtype,
        }

    def hash(self) -> str:
        return sha256_hex(canonical_bytes(self.core()))


@dataclass
class DirState:
    """A brick's view of one directory, including retained alternate entries."""

    path: str
    dir_version: int = 1
    entries: Dict[str, DirectoryEntry] = field(default_factory=dict)
    # Legacy namespace merges retain both versions instead of converging.
    alternate_versions: List[DirectoryEntry] = field(default_factory=list)

    def put_entry(self, entry: DirectoryEntry) -> None:
        self.entries[entry.name] = entry

    def get(self, name: str) -> Optional[DirectoryEntry]:
        return self.entries.get(name)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "path": self.path,
            "dir_version": self.dir_version,
            "entries": {name: e.core() for name, e in sorted(self.entries.items())},
            "alternate_versions": [e.core() for e in self.alternate_versions],
        }


# ---------------------------------------------------------------------------
# The authoritative whole-file bundle
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ComponentHashes:
    data: str
    metadata: str
    xattrs: str
    dir_entry: str

    def as_dict(self) -> Dict[str, str]:
        return {
            "data": self.data,
            "metadata": self.metadata,
            "xattrs": self.xattrs,
            "dir_entry": self.dir_entry,
        }


@dataclass(frozen=True)
class FileBundle:
    """One complete version of a path.

    For a consistent version every component's ``origin_bundle`` equals
    ``bundle_id``.  The legacy negative control builds ``kind="mixed"`` bundles
    whose components keep different origin ids; the oracle flags those.
    """

    path: str
    gfid: str
    data: FileContent
    metadata: Metadata
    xattrs: XAttrSet
    dir_entry: DirectoryEntry
    brick_id: str = ""
    commit_seq: int = 0
    clock_s: float = 0.0
    lineage: Tuple[str, ...] = ()
    bundle_id: str = ""
    kind: str = "consistent"
    note: str = ""

    def fingerprint_core(self) -> Dict[str, Any]:
        return {
            "path": self.path,
            "gfid": self.gfid,
            "data": self.data.digest,
            "metadata": self.metadata.core(),
            "xattrs": self.xattrs.core(),
            "dir_entry": self.dir_entry.core(),
        }

    def compute_id(self) -> str:
        return sha256_hex(canonical_bytes(self.fingerprint_core()))

    def component_hashes(self) -> ComponentHashes:
        return ComponentHashes(
            data=self.data.hash(),
            metadata=self.metadata.hash(),
            xattrs=self.xattrs.hash(),
            dir_entry=self.dir_entry.hash(),
        )

    def provenance_ids(self) -> FrozenSet[str]:
        ids = {
            self.data.origin_bundle,
            self.metadata.origin_bundle,
            self.dir_entry.origin_bundle,
        }
        ids.update(attr.origin_bundle for attr in self.xattrs.attrs)
        return frozenset(i for i in ids if i)

    def is_whole(self) -> bool:
        """True iff every component came from this single bundle."""
        origins = self.provenance_ids()
        return self.kind == "consistent" and origins == frozenset({self.bundle_id})

    def content_prefix(self, length: int = 48) -> str:
        raw = self.data.payload[:length]
        return raw.decode("utf-8", errors="replace").replace("\n", "\\n")

    @classmethod
    def make(
        cls,
        path: str,
        *,
        payload: bytes,
        brick_id: str,
        commit_seq: int,
        clock_s: float,
        gfid: str,
        dir_name: Optional[str] = None,
        entry_version: int = 1,
        dir_version: int = 1,
        mode: int = 0o100644,
        uid: int = 1000,
        gid: int = 1000,
        mtime_s: Optional[float] = None,
        ctime_s: Optional[float] = None,
        inode_version: int = 1,
        xattrs: Optional[XAttrSet] = None,
        acl: Optional[Sequence[AclEntry]] = None,
        chunk_size: int = 4096,
        lineage: Sequence[str] = (),
    ) -> "FileBundle":
        """Build a self-consistent bundle whose components share its id."""
        if xattrs is None:
            xattrs = XAttrSet()
        if acl is not None:
            xattrs = XAttrSet(
                tuple(xattrs.attrs)
                + (XAttr(ACL_XATTR_NAME, encode_acl(acl)),)
            )
        mtime = float(clock_s if mtime_s is None else mtime_s)
        ctime = float(mtime if ctime_s is None else ctime_s)
        data = FileContent(payload=payload, chunk_size=chunk_size)
        metadata = Metadata(
            mode=mode, uid=uid, gid=gid, size=len(payload),
            mtime_s=mtime, ctime_s=ctime, inode_version=inode_version, gfid=gfid,
        )
        entry = DirectoryEntry(
            name=dir_name if dir_name is not None else path.rsplit("/", 1)[-1],
            gfid=gfid, entry_version=entry_version, dtype="file",
        )
        provisional = cls(
            path=path, gfid=gfid, data=data, metadata=metadata,
            xattrs=xattrs, dir_entry=entry, brick_id=brick_id,
            commit_seq=commit_seq, clock_s=clock_s, lineage=tuple(lineage),
        )
        bundle_id = provisional.compute_id()
        return cls(
            path=path,
            gfid=gfid,
            data=FileContent(payload=payload, chunk_size=chunk_size, origin_bundle=bundle_id),
            metadata=Metadata(
                mode=mode, uid=uid, gid=gid, size=len(payload),
                mtime_s=mtime, ctime_s=ctime, inode_version=inode_version,
                gfid=gfid, origin_bundle=bundle_id,
            ),
            xattrs=xattrs.with_origins(bundle_id),
            dir_entry=DirectoryEntry(
                name=entry.name, gfid=gfid, entry_version=entry_version,
                dtype="file", origin_bundle=bundle_id,
            ),
            brick_id=brick_id, commit_seq=commit_seq, clock_s=clock_s,
            lineage=tuple(lineage), bundle_id=bundle_id, kind="consistent",
        )

    @classmethod
    def assemble_mixed(
        cls,
        path: str,
        *,
        data_source: "FileBundle",
        metadata_source: "FileBundle",
        xattr_source: "FileBundle",
        dir_entry_source: "FileBundle",
        brick_id: str,
        commit_seq: int,
        clock_s: float,
        assembly_note: str = "",
    ) -> "FileBundle":
        """Legacy-only assembly: stitch components from different bundles."""
        provisional = cls(
            path=path,
            gfid=metadata_source.gfid,
            data=data_source.data,
            metadata=metadata_source.metadata,
            xattrs=xattr_source.xattrs,
            dir_entry=dir_entry_source.dir_entry,
            brick_id=brick_id,
            commit_seq=commit_seq,
            clock_s=clock_s,
            kind="mixed",
        )
        mixed_id = provisional.compute_id()
        return cls(
            path=path,
            gfid=metadata_source.gfid,
            data=data_source.data,
            metadata=metadata_source.metadata,
            xattrs=xattr_source.xattrs,
            dir_entry=dir_entry_source.dir_entry,
            brick_id=brick_id,
            commit_seq=commit_seq,
            clock_s=clock_s,
            bundle_id=mixed_id,
            kind="mixed",
            note=assembly_note,
        )

    def to_summary(self) -> Dict[str, Any]:
        return {
            "bundle_id": self.bundle_id,
            "path": self.path,
            "kind": self.kind,
            "brick_id": self.brick_id,
            "clock_s": self.clock_s,
            "commit_seq": self.commit_seq,
            "data_digest": self.data.digest[:16],
            "data_size": self.data.size,
            "metadata_hash": self.metadata.hash()[:16],
            "xattr_hash": self.xattrs.hash()[:16],
            "dir_entry_hash": self.dir_entry.hash()[:16],
            "provenance": sorted(self.provenance_ids()),
            "whole": self.is_whole(),
            "content_prefix": self.content_prefix(),
            "xattr_names": self.xattrs.names(),
            "acl": self.xattrs.get(ACL_XATTR_NAME).decode("utf-8", "replace")
            if self.xattrs.get(ACL_XATTR_NAME) else None,
        }


# ---------------------------------------------------------------------------
# Coordinator state records
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class PublishedVersion:
    key: Tuple[str, str]           # (volume_id, path)
    bundle_id: str
    heal_epoch: int
    publish_seq: int
    at_s: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "volume_id": self.key[0],
            "path": self.key[1],
            "bundle_id": self.bundle_id,
            "heal_epoch": self.heal_epoch,
            "publish_seq": self.publish_seq,
            "at_s": self.at_s,
        }


@dataclass
class HealFence:
    volume_id: str
    path: str
    heal_epoch: int
    session_id: str
    started_s: float
    state: str = "active"         # active | committed
    fence_acks: Dict[str, float] = field(default_factory=dict)

    @property
    def key(self) -> Tuple[str, str]:
        return (self.volume_id, self.path)


@dataclass
class HealItem:
    item_id: str
    volume_id: str
    path: str
    heal_epoch: int
    at_s: float
    status: str = "queued"         # queued | collecting | decided | committed | conflict
    decision: Optional[str] = None
    winner_bundle_id: Optional[str] = None
    candidate_bundle_ids: List[str] = field(default_factory=list)
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "item_id": self.item_id,
            "volume_id": self.volume_id,
            "path": self.path,
            "heal_epoch": self.heal_epoch,
            "at_s": self.at_s,
            "status": self.status,
            "decision": self.decision,
            "winner_bundle_id": self.winner_bundle_id,
            "candidate_bundle_ids": list(self.candidate_bundle_ids),
            "detail": self.detail,
        }


@dataclass(frozen=True)
class HealRecord:
    heal_id: str
    idempotency_key: str
    volume_id: str
    path: str
    heal_epoch: int
    authoritative_bundle_id: str
    decision: str                  # identical | causal-descendant | quorum | operator-choice
    winner_brick: str
    at_s: float
    applied_bricks: Tuple[str, ...]
    auto_recovery_s: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "heal_id": self.heal_id,
            "idempotency_key": self.idempotency_key,
            "volume_id": self.volume_id,
            "path": self.path,
            "heal_epoch": self.heal_epoch,
            "authoritative_bundle_id": self.authoritative_bundle_id,
            "decision": self.decision,
            "winner_brick": self.winner_brick,
            "at_s": self.at_s,
            "applied_bricks": list(self.applied_bricks),
            "auto_recovery_s": self.auto_recovery_s,
        }


@dataclass
class ConflictRecord:
    conflict_id: str
    volume_id: str
    path: str
    marker_path: str
    heal_epoch: int
    candidate_bundle_ids: Tuple[str, ...]
    candidate_bricks: Tuple[str, ...]
    reason: str
    created_s: float
    status: str = "open"           # open | resolved
    resolution: Optional[str] = None
    chosen_bundle_id: Optional[str] = None
    resolved_s: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "conflict_id": self.conflict_id,
            "volume_id": self.volume_id,
            "path": self.path,
            "marker_path": self.marker_path,
            "heal_epoch": self.heal_epoch,
            "candidate_bundle_ids": list(self.candidate_bundle_ids),
            "candidate_bricks": list(self.candidate_bricks),
            "reason": self.reason,
            "created_s": self.created_s,
            "status": self.status,
            "resolution": self.resolution,
            "chosen_bundle_id": self.chosen_bundle_id,
            "resolved_s": self.resolved_s,
        }


@dataclass(frozen=True)
class DirSyncTask:
    task_id: str
    volume_id: str
    dir_path: str
    brick_id: str
    target_dir_version: int
    at_s: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "volume_id": self.volume_id,
            "dir_path": self.dir_path,
            "brick_id": self.brick_id,
            "target_dir_version": self.target_dir_version,
            "at_s": self.at_s,
        }


@dataclass(frozen=True)
class ReadObservation:
    at_s: float
    volume_id: str
    path: str
    bundle_id: Optional[str]
    served_by: str                 # "published" | "brick:<id>" | "blocked"
    content_digest: Optional[str]
    content_prefix: Optional[str]
    blocked_code: Optional[str] = None
    whole: bool = True
    client_id: str = "client"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "at_s": self.at_s,
            "volume_id": self.volume_id,
            "path": self.path,
            "bundle_id": self.bundle_id,
            "served_by": self.served_by,
            "content_digest": self.content_digest,
            "content_prefix": self.content_prefix,
            "blocked_code": self.blocked_code,
            "whole": self.whole,
            "client_id": self.client_id,
        }


@dataclass(frozen=True)
class Rejection:
    at_s: float
    volume_id: str
    path: str
    brick_id: Optional[str]
    code: str
    reason: str
    action: str                     # "reject" | "resync"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "at_s": self.at_s,
            "volume_id": self.volume_id,
            "path": self.path,
            "brick_id": self.brick_id,
            "code": self.code,
            "reason": self.reason,
            "action": self.action,
            "details": self.details,
        }


# ---------------------------------------------------------------------------
# Cluster topology
# ---------------------------------------------------------------------------

@dataclass
class Volume:
    volume_id: str
    name: str
    brick_ids: List[str] = field(default_factory=list)
    repair_epoch: int = 0
    state: str = "healthy"         # healthy | healing | degraded

    def to_dict(self) -> Dict[str, Any]:
        return {
            "volume_id": self.volume_id,
            "name": self.name,
            "brick_ids": list(self.brick_ids),
            "repair_epoch": self.repair_epoch,
            "state": self.state,
        }


@dataclass
class Brick:
    brick_id: str
    volume_id: str
    incarnation: int = 1
    state: str = "online"           # online | partitioned | fenced | healing | rejoining | quarantined | offline
    last_seen_s: float = 0.0
    store: Dict[str, FileBundle] = field(default_factory=dict)
    dirs: Dict[str, DirState] = field(default_factory=dict)
    fence_epoch_seen: int = 0
    applied_heal_keys: List[str] = field(default_factory=list)
    bytes_stored: int = 0

    def ensure_dir(self, dir_path: str) -> DirState:
        if dir_path not in self.dirs:
            self.dirs[dir_path] = DirState(path=dir_path)
        return self.dirs[dir_path]

    def put_bundle(self, bundle: FileBundle) -> None:
        self.store[bundle.path] = bundle
        self.bytes_stored = sum(b.data.size for b in self.store.values())
        parent = parent_dir(bundle.path)
        dir_state = self.ensure_dir(parent)
        dir_state.put_entry(bundle.dir_entry)
        if bundle.dir_entry.entry_version > dir_state.dir_version:
            dir_state.dir_version = bundle.dir_entry.entry_version

    def to_dict(self) -> Dict[str, Any]:
        return {
            "brick_id": self.brick_id,
            "volume_id": self.volume_id,
            "incarnation": self.incarnation,
            "state": self.state,
            "last_seen_s": self.last_seen_s,
            "paths": sorted(self.store.keys()),
            "bytes_stored": self.bytes_stored,
            "fence_epoch_seen": self.fence_epoch_seen,
            "applied_heal_keys": list(self.applied_heal_keys),
            "dir_versions": {p: d.dir_version for p, d in self.dirs.items()},
        }


def parent_dir(path: str) -> str:
    """Parent directory of a POSIX-style path; root is ``/``."""
    if not path.startswith("/"):
        path = "/" + path
    if "/" not in path[1:]:
        return "/"
    return path.rsplit("/", 1)[0] or "/"


def basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]
