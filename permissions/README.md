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
authentication and replay protection. `authorize_signed` is the legacy
signed opening for a boundary without an explicit transport requirement.
A signature on its own cannot satisfy a route policy. For private workload
openings the authenticated adapter supplies `authorize_workload` with its
verified binding. An explicit local rule admits only local execution.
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
The `registration.detach` RPC requires `group`, `host` and the current
`generation` from the inventory. Native callers holding a snapshot use
`Registry::detach_generation`. A stale removal leaves a replacement alone.

## Service permissions in Plexus main

Use one policy per registered source and destination interface. In
[the three-service test](tests/service.rs), Desk calls Report and Report
calls Archive. The application supplies a session lookup that returns
`None` for unknown or expired identities and a live `Lease` otherwise.

```rust
plexus::main(activations![Desk, Report, archive])
    .grant_peer::<Report>("desk", book.peer_policy("team", session))
    .grant_peer::<Archive>("report", book.peer_policy("team", session))
    .run()?;
```

The book checks each opening against its trusted ceiling and exact scope.
For a read of file 1, configure the following direct permissions in group
`team`. Both targets are `{"params":{"file":1},"input":false}`.

| Host | Method | Required principals |
| --- | --- | --- |
| activation:report | report.read | user:ada, activation:desk |
| activation:archive | archive.read | user:ada, activation:desk, activation:report |

The destination still checks its own method guards against the immediate
caller. Upstream revocation ends downstream work. The target covers the
opening arguments and the presence of streamed input. A receiver that
needs content restrictions must validate the input items separately.

On an outgoing remote call the host is the authenticated remote principal.
Register an incoming policy with `.accept_peer::<Remote>("local_root", ...)`.
Its host is `activation:local_root` and its caller is the authenticated peer.
Use the transport identity to look up its lease. The receiver trusts the
sending process to enforce its local actor chain. Use a separately verified
delegation if the receiver needs independent proof of the original user.

## One decision for the activation and the connection

The application registers the possible edges at startup. Grant or withdraw use
of those edges at runtime. Mount `permissions` for the administrative RPCs
and pass the same `Book` to the services. A permission cannot add a missing
peer dependency or install an activation.

| Entry | Where it is checked | What can change |
| --- | --- | --- |
| `Book::with_ceiling` | Every boundary install and open | Trusted host sets the maximum before sharing the book |
| `Book::with_route_limit` | Every route install and open | Trusted host may set a minimum per scope before sharing the book. A missing scope is denied |
| `Book::replace_policy` | Atomic revision check | Trusted code installs a boundary and route together. Later policy can only preserve or narrow the explicit route |
| `permissions.peer-rules` and `permissions.set-peer-rules` | Direct book administrator with Plexus operator authority | Read the current scope, then submit the revision, boundary and route. Stale edits fail |
| `Book::peer_policy` | Initial admission and each injected peer call | Exact arguments and stream shape, caller, upstream activations, session and transport |
| `Server::authorize_calls` | Before dispatch | Every installed check must pass. Combine their leases with inherited grants |

A runtime editor can create the first explicit policy only when the host
has set a route limit for that scope. Otherwise the host must install the
route first. Replacing a boundary preserves its existing route. A pre-upgrade
boundary defaults to local-only peer calls. A flat grant cannot add grouped
authority. A flat denial vetoes the same principal, method and target even
across different groups. It applies to signed ancestors too.

Use a `RoutePolicy` with one ingress and an optional egress. A local hop
keeps the original ingress. The egress is present exactly when this operation
is leaving the process. Bind it to the authenticated destination.

| Protection | Evidence required |
| --- | --- |
| `LocalOnly` | In-process origin. No additional encryption is required |
| `SecurePeer` | The pinned peer on mutual TLS or a private MLS route bound to the peer and group |
| `PrivateWorkload` | Two-party MLS, exact host, group, workload and authenticated peer with a session binding |

An unverified network link and a shared MLS directory satisfy none of these.
A private invocation can run inside one process without a second cipher.
Keep its private ingress requirement on every hop. A later network operation
needs its own approved outgoing channel. TLS terminating at the directory
provides no evidence of an end-to-end workload. The host must be trusted
to bind a route to verified transport state. The receiving activation must
still validate the session and the actual resource.

## Live permissions on a computer

`computer::Policy` uses the same direct boundary check for the group cap,
host, app, service, user and browser. `operations_for` intersects the checks
and enforces read before input and view before control. The host applies
its own maximum again. `Permit::admits` checks the private session, browser,
workload family, method and input shape. An explicit allowlist keeps an
unrelated or newly added method closed. Only the standalone test issuer
opts in to diagnostic echo. The App2 policy cannot issue that operation.

`Lease` is the runtime's `PeerLease`. Use `Leases<K>` to retire an exact
dependency with all its subscribers. Direct grants track the actors they
used. A signed chain also depends on its scope revision. Stream responses
and input callbacks must stop when their lease ends. `Policy::stamp` stores
the greatest relevant edit number across the admitted operation and actor
pairs. A quick revoke and restore changes this stamp. The original lease
cannot revive. A fresh check may open a new one. Keep the generation and
the monotonic edit history together when persisting a policy.

See [the service tests](tests/service.rs), [computer checks](tests/computer.rs)
and [proof boundaries](formal/README.md).
