"""Hard-capped in-memory containers.

The task requires real memory bounds for four state families:

* heal items (``BoundedMap`` in the coordinator),
* conflict files (``BoundedMap``),
* brick states (``BoundedMap`` in the cluster registry),
* directories waiting for sync (``BoundedQueue``).

Live state maps/queues fail closed with :class:`CapacityExceeded` instead of
growing without bound.  Only diagnostic rings may drop oldest samples.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, Generic, Iterable, Iterator, List, Optional, Tuple, TypeVar

from .errors import CapacityExceeded

K = TypeVar("K")
V = TypeVar("V")


@dataclass(frozen=True)
class MemoryLimits:
    """Absolute caps for every bounded state family.

    Defaults are generous enough for the deterministic scenarios but are real
    finite limits: inserting one record beyond a cap raises.  Tests build tiny
    limits to exercise the fail-closed path.
    """

    max_volumes: int = 64
    max_bricks: int = 256
    max_heal_items: int = 4096
    max_conflict_files: int = 1024
    max_pending_directories: int = 4096
    max_events_ring: int = 10_000
    max_audit_ring: int = 10_000
    max_bundle_buffer_bytes: int = 64 * 1024 * 1024

    def validate(self) -> None:
        for name, value in (
            ("max_volumes", self.max_volumes),
            ("max_bricks", self.max_bricks),
            ("max_heal_items", self.max_heal_items),
            ("max_conflict_files", self.max_conflict_files),
            ("max_pending_directories", self.max_pending_directories),
            ("max_events_ring", self.max_events_ring),
            ("max_audit_ring", self.max_audit_ring),
            ("max_bundle_buffer_bytes", self.max_bundle_buffer_bytes),
        ):
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer, got {value!r}")


class BoundedMap(Generic[K, V]):
    """Insertion-ordered map with a hard entry cap.

    Updating an existing key never consumes a new slot.  A new key when full
    raises :class:`CapacityExceeded` (fail closed); it never silently evicts
    live protocol state.
    """

    def __init__(self, max_size: int, name: str = "bounded-map") -> None:
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        self.max_size = int(max_size)
        self.name = name
        self._data: Dict[K, V] = {}

    def put(self, key: K, value: V) -> V:
        if key not in self._data and len(self._data) >= self.max_size:
            raise CapacityExceeded(
                f"{self.name} cap reached: {len(self._data)}/{self.max_size}",
                details={"store": self.name, "used": len(self._data), "limit": self.max_size},
            )
        self._data[key] = value
        return value

    def get(self, key: K, default: Optional[V] = None) -> Optional[V]:
        return self._data.get(key, default)

    def require(self, key: K) -> V:
        try:
            return self._data[key]
        except KeyError:
            raise KeyError(f"{self.name}: unknown key {key!r}") from None

    def pop(self, key: K) -> V:
        return self._data.pop(key)

    def __getitem__(self, key: K) -> V:
        return self._data[key]

    def __setitem__(self, key: K, value: V) -> None:
        self.put(key, value)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator[K]:
        return iter(self._data)

    def keys(self) -> Iterable[K]:
        return self._data.keys()

    def values(self) -> Iterable[V]:
        return self._data.values()

    def items(self) -> Iterable[Tuple[K, V]]:
        return self._data.items()

    def clear(self) -> None:
        self._data.clear()

    def usage(self) -> Dict[str, Any]:
        return {"used": len(self._data), "limit": self.max_size}


class BoundedQueue(Generic[V]):
    """FIFO queue with a hard item cap; enqueue past the cap raises."""

    def __init__(self, max_size: int, name: str = "bounded-queue") -> None:
        if max_size <= 0:
            raise ValueError("max_size must be positive")
        self.max_size = int(max_size)
        self.name = name
        self._items: Deque[V] = deque()
        self.total_enqueued = 0
        self.total_dequeued = 0

    def enqueue(self, item: V) -> V:
        if len(self._items) >= self.max_size:
            raise CapacityExceeded(
                f"{self.name} cap reached: {len(self._items)}/{self.max_size}",
                details={"store": self.name, "used": len(self._items), "limit": self.max_size},
            )
        self._items.append(item)
        self.total_enqueued += 1
        return item

    def dequeue(self) -> V:
        if not self._items:
            raise IndexError(f"{self.name} is empty")
        item = self._items.popleft()
        self.total_dequeued += 1
        return item

    def peek(self) -> V:
        if not self._items:
            raise IndexError(f"{self.name} is empty")
        return self._items[0]

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[V]:
        return iter(self._items)

    def clear(self) -> None:
        self._items.clear()

    def usage(self) -> Dict[str, Any]:
        return {
            "used": len(self._items),
            "limit": self.max_size,
            "total_enqueued": self.total_enqueued,
            "total_dequeued": self.total_dequeued,
        }


class RingBuffer(Generic[V]):
    """Fixed-capacity diagnostic ring; oldest samples are dropped."""

    def __init__(self, capacity: int, name: str = "ring") -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = int(capacity)
        self.name = name
        self._items: Deque[V] = deque(maxlen=self.capacity)
        self.dropped = 0
        self.appended = 0

    def append(self, item: V) -> None:
        if len(self._items) == self.capacity:
            self.dropped += 1
        self._items.append(item)
        self.appended += 1

    def list(self) -> List[V]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def usage(self) -> Dict[str, Any]:
        return {
            "used": len(self._items),
            "limit": self.capacity,
            "appended": self.appended,
            "dropped": self.dropped,
        }


class ByteBudget:
    """Hard byte reservation budget for in-flight heal buffers."""

    def __init__(self, max_bytes: int, name: str = "byte-budget") -> None:
        if max_bytes <= 0:
            raise ValueError("max_bytes must be positive")
        self.max_bytes = int(max_bytes)
        self.name = name
        self.used = 0
        self.peak = 0

    def reserve(self, num_bytes: int) -> None:
        if num_bytes < 0:
            raise ValueError("reservation must be non-negative")
        if self.used + num_bytes > self.max_bytes:
            raise CapacityExceeded(
                f"{self.name} byte cap reached: {self.used + num_bytes}/{self.max_bytes}",
                details={
                    "store": self.name,
                    "used_bytes": self.used,
                    "requested_bytes": num_bytes,
                    "limit_bytes": self.max_bytes,
                },
            )
        self.used += num_bytes
        self.peak = max(self.peak, self.used)

    def release(self, num_bytes: int) -> None:
        self.used = max(0, self.used - num_bytes)

    def usage(self) -> Dict[str, Any]:
        return {"used_bytes": self.used, "limit_bytes": self.max_bytes, "peak_bytes": self.peak}


def aggregate_usage(*stores: Tuple[str, Any]) -> Dict[str, Any]:
    """Collect ``usage()`` snapshots from bounded stores."""
    result: Dict[str, Any] = {}
    for name, store in stores:
        if hasattr(store, "usage"):
            result[name] = store.usage()
        else:
            result[name] = {"used": len(store), "limit": None}
    return result
