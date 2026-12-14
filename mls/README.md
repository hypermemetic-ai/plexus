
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
