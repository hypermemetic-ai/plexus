# Native permission requests

Mount `permissions::serve(Permissions::new(book.clone()), server, "permissions")`
beside an activation that consults the same `Book`. The host supplies the
Plexus admin principal IDs, optional startup grants from
`plexus::Grant::load_file_from_env`, and a validator for supported methods
and exact target fields. A short-lived method can call `book.allows`. For a
stream, acquire `book.lease` before opening the resource and stop input and
output when `lease.revoked()` resolves.

A lease can also stand on something the book does not know. `Lease::until(f)`
ends when the future `f` resolves, and `lease.and_until(f)` ends a grant's
lease then too, whichever comes first. An application whose callers sign in
passes the end of the caller's session, read from `caller.session()` and its
own sessions store; the lease names no sessions package. `lease.hold(stream)`
is the stream for as long as the lease lasts: when the lease ends the stream
ends and its source is dropped.

A signed-in caller can use `request(method, target)`. The server takes the
requester's identity from the connection. Repeating a pending request for
the same grant returns its existing ID. `requests(pending?)` shows the
caller's own requests. A directly authenticated Plexus admin sees everyone's
requests and can call `approve(id)`, `deny(id)`, `grant(principal, method,
target)` and `revoke(principal, method, target)`. Deciding is the platform's
role, `plexus::operator` (LGRANT-11): name the same principals as the
server's operators (`server.operators(plexus::Operators::named(..))`), or
nobody decides. A Plexus admin who is not an operator is refused before the
book is asked, and an operator who is not one of the book's admins is
refused by the book. Applications that assign an ordinary admin role still
provision Plexus admins separately: no application role reaches these
methods. A permission request cannot add a Plexus admin.

Share one book per running service. The Plexus Store keeps request history
and grant overrides in `permissions.db` under `--data DIR` or `PLEXUS_DATA`.
Without a data directory the store is in memory. A durable revoke overrides
a startup file grant across restarts. Regranting permits a new connection.
Previously revoked leases stay closed.

## Delegated group resources

A service opts into grouped authorization with `Book::with_ceiling` before
sharing the book. The host's pure predicate validates each proposed and
persisted boundary against its maximum policy. Existing `allows`, `lease` and
permission request RPCs keep their single-principal semantics. Their grants
do not grant group access. Never fall back to a direct check after a group
denial.

Install a `Boundary` with `replace_boundary(scope, expected_revision, rules)`.
The initial revision is zero. Trusted host code owns this write. A group
reviewer must be checked separately and cannot edit the host maximum. A
scope binds one group, stable host identity, method and application-validated
JSON target. The binding must come from the resource actually being opened.
Keep one live book per store. Use a dedicated durable data directory. In-memory
operation loses counters on exit.

At the activation, construct an `AuthorityContext` from the verified caller
and the live session lease. Include every other authenticated actor, including
the app and any agent, before checking. Authenticate their association
outside the book. For a browser without a distinct app identity, withhold
rights that depend on that distinction. The transport peer also counts on a
forwarded call. No client-supplied list is authoritative.

```rust
let mut context = AuthorityContext::new(caller, session_lease);
context.include(verified_browser);
context.include(verified_app);
let lease = book.authorize_signed(&context, &scope, &chains, &opening, &payload)?;
let incoming = lease.hold(input);
let outgoing = lease.hold(output);
```

Use `authorize` only on a trusted local call path with its own request
authentication and replay protection. For relayed calls use `authorize_signed`.
Have the initiating key sign an `Opening` with a fresh nonce, current scope
revision, Unix-second issuance and exclusive expiry at most 300 seconds later.
The opening authenticates the specific payload, actor set and ordered paths.
Receipts and all ancestor charges commit together before an operation starts.
A failed resource start after admission still consumes that opening. Receipt
expiry limits admission. The session and the earliest delegation expiry
limit ongoing use. Use a Tokio runtime with time enabled and a trusted clock.

Supply a root-to-leaf chain of Ed25519 certificates for each indirect actor.
A child's parent is the preceding certificate ID. Its uses and expiry cannot
increase. Every intermediate issuer needs delegation authority. Paths are
limited to 16 links, with no repeated principal. The first issuer needs a
direct grant, and every participant needs independent host approval.
Certificate IDs hash the canonical signed terms. Reissuing identical terms
does not refresh the budget. Use `revoke_certificate` for one subtree or
replace the scope boundary to rotate its revision. Lease subscriptions are
taken under the same lock as the decision. Changes close both directions
when held by the lease. Unrelated scopes remain live.

See [the native decision matrix](examples/authority_matrix.rs),
[authority tests](tests/authority.rs) and [Lean suite](formal/README.md).

### Group registration

Mount registration::registration::Registration with a Registry whose two
checks verify the direct administrator and the continuing authority of the
grant issuer in that group. Configure PLEXUS_DATA for durable storage.
Use with_agent_check for session transports only after verifying an
unrestricted key session. The default expects a direct authenticated key.
Limit access to hosts(group) to authorized directory readers.

Axon documents the pinned TLS workflow. Allow is limited to 1–100 uses
and one day. Cancel stops further registrations. Detach removes a host
and cancels its originating grant. Workload enforcement must separately
invalidate access upon removal. Neither operation issues workload grants.
