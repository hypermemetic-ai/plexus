#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export LEAN_PATH=.
lean --version
rustc --version
python3 extract.py "$@"
./matrix.sh
if sed 's/--.*//' *.lean | grep -nE '(^|[^[:alnum:]_])(sorry|admit|axiom|unsafe|native_decide)([^[:alnum:]_]|$)'; then
  echo 'Unexpected proof escape or extra axiom' >&2
  exit 1
fi
for f in Authority Services Dynamic Protocol Effects Observed Desktop Witness NativeObserved Native Migration RoutePolicy LiveAccess Stamps Onboarding Methods; do
  echo "Checking $f.lean"
  lean -DwarningAsError=true -o "$f.olean" "$f.lean"
done
