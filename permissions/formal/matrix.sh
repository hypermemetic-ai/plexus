#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bits=$(env -u PLEXUS_DATA cargo run --manifest-path ../Cargo.toml --locked --quiet --example authority_matrix)
[[ $bits =~ ^[01]{512}$ ]]
printf 'def decisions : String := "%s"\n' "$bits" >NativeObserved.lean
computers=$(env -u PLEXUS_DATA cargo run --manifest-path ../Cargo.toml --locked --quiet --example computer_matrix)
[[ $computers =~ ^[01]{384}$ ]]
printf 'def computerDecisions : String := "%s"\n' "$computers" >>NativeObserved.lean
routes=$(env -u PLEXUS_DATA cargo run --manifest-path ../Cargo.toml --locked --quiet --example route_matrix)
[[ $routes =~ ^[01]{1584}$ ]]
# Compare a separate block for each entry policy. Keep the complete matrix
# without requiring a larger evaluator stack.
for i in 0 1 2; do
  printf 'def routeDecisions%s : String := "%s"\n' "$i" "${routes:i*528:528}" >>NativeObserved.lean
done
printf 'Rust decision matrices: %s authority, %s computer, %s routes\n' "${#bits}" "${#computers}" "${#routes}"
methods=$(env -u PLEXUS_DATA cargo run --manifest-path ../Cargo.toml --locked --quiet --example method_matrix)
# 3 workloads × 128 grant masks × 82 method cases, grouped by eight masks.
[[ $methods =~ ^[01]{31488}$ ]]
for i in {0..47}; do
  printf 'def methodDecisions%s : String := "%s"\n' "$i" "${methods:i*656:656}" >>NativeObserved.lean
done
printf 'Rust service dispatch matrix: %s comparisons\n' "${#methods}"
