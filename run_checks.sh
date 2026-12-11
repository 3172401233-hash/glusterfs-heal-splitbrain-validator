#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

mkdir -p artifacts

echo "== compileall =="
python3 -m compileall -q gluster_heal_splitbrain_validator tests validate.py run_validator.py

echo "== unittest =="
python3 -m unittest discover -s tests -v

echo "== strict acceptance report =="
python3 -m gluster_heal_splitbrain_validator acceptance --strict \
  --output artifacts/glusterfs-heal-splitbrain-report.json

echo "== all checks passed =="
