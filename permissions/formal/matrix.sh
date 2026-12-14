#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bits=$(env -u PLEXUS_DATA cargo run --manifest-path ../Cargo.toml --locked --quiet --example authority_matrix)
[[ $bits =~ ^[01]{512}$ ]]
printf 'def decisions : String := "%s"\n' "$bits" >NativeObserved.lean
