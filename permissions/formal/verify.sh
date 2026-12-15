#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
rustc --version
python3 extract.py "$@"
./matrix.sh
for f in Authority Services Dynamic Protocol Effects Observed Desktop Witness NativeObserved Native Migration; do
  echo "Checking $f.lean"
  lean -DwarningAsError=true -o "$f.olean" "$f.lean"
done
