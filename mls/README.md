# plexus-mls

Check out the `LSHIP-2/relay-source` branch of both public repositories in the
same parent directory. Cargo resolves the relay dependency through the sibling
directory named `plexus-relay`.

```sh
git clone --single-branch --branch LSHIP-2/relay-source https://github.com/hypermemetic-ai/plexus.git
git clone --single-branch --branch LSHIP-2/relay-source https://github.com/hypermemetic-ai/plexus-relay.git
cargo test --locked --manifest-path plexus/mls/Cargo.toml
```

The relay integration tests build a local relay process. You can set
`SIMPLE_RELAY_BIN` to the absolute path of an existing `simple-relay` binary.
Cargo publication is disabled for this branch's `plexus-mls` package.

## Private workload frames

The shared directory MLS group authenticates announcements. Its other
members can read its messages. For private traffic use the independent
two-endpoint groups in `workload`. Each direction has its own opening.

1. On the client, create a fresh `Pending::new` for the intended scope,
   pinned host key and direction. Sign a permissions `Opening` over
   `intent(direction, pending.package())` with a fresh nonce. Send the
   package and signed proof to the authenticated host.
2. The host chooses the scope and direction from the protected operation,
   builds the authority context from authenticated actors and resolves the
   client key. Call `Resource::accept`. Return the Welcome to that client.
   The admission charge precedes MLS invitation, so a rejected malformed
   package can consume one signed opening. Retry with a new package and nonce.
3. The client calls `pending.join(&welcome)`. Transfer sealed frames over the
   relay. Use the host channel's lease to stop producers, pending reads and
   any downstream effects. On a write the authorization must still cover the
   exact operation at dispatch. Do not multiplex methods into a write grant.
4. Drop the channels on disconnect and open new groups on reconnect.
   A removed reader can retain prior material. New groups use independent
   secrets even when the same two signing keys reconnect.

The group ID binds the scope, direction and fresh package. The test
`cargo test --locked --test workload` checks a shared directory, a second
member, regrant, stale frames and independent input. This API is opt-in.
It does not change the confidentiality of existing shared group traffic.

## Paired computers

A paired roster can have several readers. `paired::accept` requires a
sender-authenticated group route, checks the browser and host pins, and
issues two independent two-member welcomes. The browser verifies both and
destroys the ephemeral endpoints at close. Run the returned pump alongside
the server under the same revocable lifetime. The returned channel is
bound to the authenticated browser, group, host, paired workload and
session. The outer group carries the encrypted records. Even the Plexus
hello runs inside the private layer. There is no shared-group fallback.

`cargo test --locked --test paired --test workload` exercises both forms
of private delivery. A trusted host and a trusted client remain necessary.
Group routing, the timing of requests and directory metadata are visible
where the corresponding outer layer terminates.
