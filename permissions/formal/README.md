# App2 group authorization · executable proof suite

Run `./verify.sh` with Lean 4.8.0, Python 3 and a Rust compiler supporting edition 2024. This rebuilds the decision table from the included Rust fixture and checks all Lean files with warnings as errors. No Lean dependencies. The recorded run used rustc 1.97.1. To extract the Rust blocks again, pass the path to simple-relay/plexus-desktop/src/lib.rs as the sole argument. The extractor prints the source digest and compares both extracted authorization blocks byte for byte with the checked fixture.

## Main claim

For any finite interleaving of bounded policy changes, group events, ticket consumption and clock advances, a coalition with no root authority or incoming signed grant for an exact group, host and operation in the maximum policy cannot execute that operation through a request containing a coalition identity. See `App2.endToEnd` in Dynamic.lean. Every participating identity must independently qualify. The theorem does not prohibit deliberate grants or restrict a compromised principal from exercising authority it already has.

## What ran

| File | Evidence | Assumptions and remaining work |
|---|---|---|
| Onboarding.lean | The five-host plan reaches a reply on every machine and a saved choice. Removing Axon, browser approval or project setup leaves gaps. Manual pairing has no Axon prerequisite. | Finite plan with working accounts, browser and pre-existing network access. Assumes each modeled operation succeeds and its inputs are accurate. |
| RoutePolicy.lean | Private entry survives local calls. Plain network and shared group paths are denied. Every forwarded service needs permission. Native checks cover 1,584 ingress and egress cases. | Host and adapters provide verified route, caller, session and exact resource. |
| LiveAccess.lean | Revoke ends the selected authority. Unrelated edits leave it live. Regrant cannot revive the old session. Default delivery requires the exact destination and an explicit send. | Assumes a complete dependency list and a fresh view of the store. Distributed propagation takes time. |
| Stamps.lean | For any finite dependency list the largest edit detects any intervening withdrawal even after restoration. Unrelated edits do not change that maximum. | Assumes monotone revision history for the same admission. Restoring old snapshots requires invalidating prior admissions. |
| Methods.lean | Terminal input, answers and the chat catalog require read and write. Private history requires signed computer ownership and terminal read plus explicit history or the owner-writer grant. Continuation, assignment, submission and replication also require write. The matrix compares 82 method and input cases × 128 masks (six permissions plus ownership) × three workloads with the native gate. | Finite checks of `Permit::admits`. A newly added RPC needs review and new coverage. |
| Migration.lean | Import preserves prior limits, requires exact bindings and rejects revoked or stale requests. Rust and Lean compare 384 combinations of operation and six permission bits. | Binding, signer verification, the host ceiling and fresh state are assumptions. The comparison exercises Policy::permits, excluding storage, transport and process isolation. |
| Authority.lean | Induction on grants and traces, authority boundaries, use-only grants, revocation, examples | Trusted initial identity bindings, signatures and registration proofs. Shared secrets can defeat workload isolation. |
| Services.lean | Induction on local calls preserves the origin and every earlier service ceiling at each later hop. | Services are app principals. Trusted dispatch supplies distinct identities and complete scopes. A new authenticated remote endpoint begins a new chain. |
| Dynamic.lean | Policy updates simulate a fixed upper policy. The monitor rejects consumed sequence numbers, expired requests and tickets from a prior epoch. | A separately protected maximum policy, authenticated complete ticket, monotone time, atomic persistent sequence and epoch updates. A single ordered verifier is modeled. Grant expiry, distributed clocks, policy administration and offline replicas remain open. Widening can reactivate dormant signed grants. |
| Protocol.lean | Symbolic adversary can observe boxes, combine messages, decrypt with known channel keys and retain every prior epoch's workload secrets. A current key stays secret under exclusion and an honest source. Sender identity must match the browser. | Independent fresh keys, ideal encrypted delivery and authenticated envelopes are assumptions. This is not a cryptographic proof of OpenMLS, the passkey ceremony or deployed session key separation. No post-compromise recovery claim. |
| Effects.lean | Arbitrary nested agent jobs preserve original caller authority if all effects pass through the monitor. Transitive closure proves containment under a closed sandbox profile. A counterexample violates closure with ambient local control. | Every sensitive effect must be captured. Actual OS and provider permissions have not been verified to do this. |
| Desktop.lean | The Lean version of the local desktop gate satisfies its specification for every modeled time and input. Lean compares the generated Rust output table to its own evaluation. | Finite differential check of two Rust slices. No verified Rust semantics or whole-service refinement. |
| Witness.lean | A valid chat operation succeeds, a subsequent cap change denies even a refreshed request, and removing the browser leaves epoch 7 readable while protecting epoch 8. A positive local desktop check by itself does not imply global authorization. | The last case is a logical gap in composition. It does not establish a reachable production bypass. |

The Rust extraction includes Grant::permits and the initial authorization part of desktop.open up to slot acquisition. The harness supplies a deterministic clock, permission callback and grant channel. The 576 combinations cover context present or absent, three modes, three callback outcomes, grant presence, principal equality, control permission and four expiry classes (none, before, equal and after). Ten allowed and 566 refused. Networking, later resource checks and stream lifetime are outside this comparison.

## Native decision matrix

Run from this checkout with the matching Plexus sibling crates. The script
runs the native book in memory and regenerates NativeObserved.lean. Native.lean
compares all 512 combinations of group ceiling, user, browser, app, agent,
root, right to delegate, current revision and signature validity. See
`../tests/authority.rs` for independent multi-hop, replay, contention and
revocation cases. These are finite checks. The Lean sequence model assumes
one ordered verifier. The native code uses expiring nonces instead and
requires a trusted clock. Neither test establishes full Rust refinement.

Across the five matrices the suite compares 34,544 decisions. The desktop
fixture began at simple-relay commit 7330201a841821128fed6dbe23e442fdde6ec3a4.
The verification command below compares the two relevant source slices
with the checked fixture, so a change elsewhere cannot mask or invalidate
a matching check. Review a changed slice and its Lean model before replacing
the fixture. Keep `NativeObserved.lean` in source control and inspect changes.

```sh
cd permissions
formal/verify.sh "$PWD/../../plexus-relay/plexus-desktop/src/lib.rs"
```

Lean checks all 16 modules, including dependent models, with warnings as
errors. `#print axioms` reports dependencies of the main theorems. These
checks do not verify the Rust compiler, OpenMLS, the host OS, browser storage,
provider behavior, distributed timing or all UI paths. An authorized prompt
may exercise an agent's existing tools. Model that authority separately or
run the provider inside a suitable isolation boundary.
