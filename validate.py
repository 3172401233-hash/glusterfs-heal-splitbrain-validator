#!/usr/bin/env python3
"""Root convenience entry point for the Gluster split-brain heal validator."""

from __future__ import annotations

from gluster_heal_splitbrain_validator.acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())
