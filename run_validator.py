#!/usr/bin/env python3
"""Conventional root entry point; defaults to a strict acceptance run."""

from __future__ import annotations

import sys

from gluster_heal_splitbrain_validator.acceptance import main


if __name__ == "__main__":
    argv = sys.argv[1:] or ["acceptance", "--strict"]
    raise SystemExit(main(argv))
