#!/usr/bin/env python3
"""Run the canonical split-brain incident and the safe recovery side by side.

Usage (from the repository root)::

    python3 examples/run_primary_demo.py

The script is deterministic, stdlib-only and touches no real cluster or disk
outside the repository.
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gluster_heal_splitbrain_validator.scenarios import (  # noqa: E402
    run_primary_legacy_scenario,
    run_primary_safe_scenario,
)


def main() -> int:
    legacy = run_primary_legacy_scenario()
    safe = run_primary_safe_scenario()

    legacy_result = legacy["evidence"]["result"]
    overwrite = legacy["evidence"]["overwrite"]
    print("== Legacy arrival-order heal (negative control) ==")
    print("source choices:", legacy_result["choices"])
    print("violation codes:", legacy_result["codes"])
    print("content flip transitions:", legacy_result["adjacent_digest_changes"])
    print("mixed provenance:", legacy_result["mixed"]["provenance"])
    print("dual directory entries:", len(legacy_result["dual_entries"]))
    print(
        f"late overwrite: marker={overwrite['completed_marker'][:12]} "
        f"final={overwrite['final_bundle_id'][:12]}"
    )
    print()
    print("== Safe coordinator ==")
    print(safe["summary"])
    print(
        "final authority:",
        safe["evidence"]["final_authority"]["bundle_id"][:12],
        "whole=",
        safe["evidence"]["final_authority"]["whole"],
    )
    print("rejection codes:", safe["evidence"]["rejection_codes"])
    print()
    print(f"legacy scenario ok={legacy['ok']}; safe scenario ok={safe['ok']}")
    return 0 if legacy["ok"] and safe["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
