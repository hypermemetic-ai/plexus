# plexus

The one crate a Plexus activation depends on: the attribute, the types a method's signature names, and the runtime that serves and calls over any channel.

For a runnable Rust example, follow the [v2 activation skill](skills/plexus-v2-activations/SKILL.md). For method roles, exact resource grants and runtime permission review, see its [policy subskill](skills/plexus-v2-policies/SKILL.md).

- `Server`: methods registered by name, untyped (a JSON body in; one value, a stream of values, or a failure out); `hello` says the interface hash, `describe(at, ir)` answers `<at>._ir` and `<at>._hash`, and `_tree` lists every place with its hash (`[{"place": "studio.kiln", "hash": "…"}]`; a child that cannot be reached is listed with none). A stream writes only as far as its caller's credit; a cancel drops it. Many calls run at once on one connection.
- A child across a channel: `mount(at, Box<dyn Activation>)` passes every call under `<at>.` on to it, its `_ir` and `_hash` too, and asks it for its places at each `_tree`. A `Remote` is one: an activation at a place on the far end of a `Connection` (`Remote::new`), a child process over its stdio (`Remote::child`) or a WebSocket (`Remote::ws`); the last two run their connection on a thread of their own, so they need no runtime. A call passed on (`Connection::pass`) opens with credit for one item and is granted more only as its caller grants it, so nothing is held between beyond what the caller allowed; a cancel is passed on; when the connection closes, every call under it fails `unavailable`, and the rest of the server is untouched. `Connection::end(failure)` ends a connection on purpose: every call open on it ends with that failure (`replaced`, say) once its reader has what was already handed to it, every call after fails the same, and the future that runs it completes, so a `Remote::child`'s process is killed and reaped; `open_calls()` says how many calls are open on it (opened, and neither ended nor dropped). A `Remote::child` that nothing holds any more, with no call open on it, ends too, and its process with it.
- `Connection`: `call` (one answer; on a stream, every item read with credit granted as `stream` does, the last answered), `stream` (items, credit granted as they are read: a window of 256, topped up by 128; `cancel` when dropped), `ready` (the hello, checked against the hash expected). A failure is `Error::Failed` with its code, message and data.
- An activation served natively: `#[activation]` writes `serve(activation, server, at)` and `impl Serve`, its `#[child]`ren served under `<at>.<child>`: one held by reference on its parent's thread, one that is anything (`Box<dyn Activation>`) or fits an interface (`Box<dyn Glazes>`, `trait Glazes: Activation`) mounted; `plexus::main(activation)` (feature `tokio`) is a process serving it over stdio, or with `--ws ADDR` on a WebSocket. The activation is moved to a thread of its own and held in an `Rc` (`served.rs`): its methods take `&self` with `RefCell` state, as in a component, so it need be `Send` but not `Sync`, while the `Server` stays `Send` on any executor.
- `Store` (feature `store`): an activation's own SQLite database, through an API of plexus's own (`plexus::store`): `execute`, `query` and `query_one` with a row mapper, `transaction`; a parameter is a `Value` (null, integer, real, text, blob), a column a `ValueRef` borrowed from where it lies, read with `Row::get::<T>(column)`; an error is a value, `store::Error`. `Store::open("kiln", SCHEMA)` in the activation's `Default`; it is opened at its first use, its schema run then. The same source is rusqlite in a process (`src/store/native.rs`) and, in a component, the import `plexus:store/sql` (`wit/store.wit`, `src/store/wasm.rs`), a statement's parameters and a query's rows crossing as one block of bytes each (`src/store/packed.rs`, which the engine includes too): SQLite is not in the component at all (the kiln: 26 KB → 33 KB gzipped, against 434 KB with SQLite inside), and the component builds with plain cargo, no clang. The runtime decides where a name's bytes go, by the activation it serves, so an activation that names another's database gets one of its own: natively a store that is a field of an activation is claimed by the place it is served at when it is served (`#[activation]` offers each field), and its file is `<DIR>/<place>/<name>.db` (`<DIR>/kiln/kiln.db`; the kiln held by the studio: `<DIR>/studio.kiln/kiln.db`), DIR being `plexus::main`'s `--data DIR` or `PLEXUS_DATA`; with neither it is in memory, said once on stderr. A store held anywhere else than a field of the activation itself is claimed by none and is `<DIR>/<name>.db`. A name is letters, digits, `_`, `-` and `.`, not first. In a page the host scopes it the same way (`../plexus-rt`'s `store`: `<activation>/<name>.db` in the browser's file store).
- Migrations (feature `store`): `Store::migrated("kiln", MIGRATIONS)` instead of a schema, `MIGRATIONS` an ordered `&[Migration]`, each `Migration::new(SQL)` or `Migration::additive(SQL)`. At its first use each migration the database has not had is applied, in order, each in one transaction with its count, never twice; the count is kept in the database, in a table of the store's own, `plexus_migration (n integer primary key, additive integer not null)`, a row a migration applied. The write lock is taken (`begin immediate`) before the count is read and every native connection waits 5 s for another's lock, so a parent and the child process it holds may open one file at once and each migration is still applied once. `ready()` opens it and answers the count it is at, or why it does not open, `store::Refused`: `Failed { store, migration, error }` (that migration rolled back, the database at the one before: "the store \"kiln\" does not open: migration 3 fails: …; the database stays at 2"), `Ahead { store, at, knows }` (the database further on than the store knows: "… the database is at 2 and it knows 1, and not every migration beyond 1 is additive"), `Open { store, error }`. A store that did not open answers the same ever after and every other use of it panics with those words, as `open`'s always have. A database further on is opened when every migration beyond what the store knows was additive: an additive migration only adds, so an older version may keep using the database beside the newer. `Store::open` neither reads nor writes the table; a database with no table is at 0, so a store that was opened with a schema and is now migrated runs its migration 1 on the tables it has: write that one `create table if not exists`. In a component the same code runs through the host's engine: a migration of several statements is `plexus:store/sql`'s `batch` (SQLite's own loop over them, so a failure says the same words), and `begin immediate`, `commit` and `rollback` are said on the database's one connection there, so a failed migration is rolled back as in a process (`tests/migrated` is such a kiln, one source for each list of migrations; `../plexus-rt`'s `test/migrations.test.ts` and `test/page.mjs` run it, the second across a reload over the browser's file store). A component built against this `plexus` imports `batch` and needs a `store.js` that has it; an engine that has it still answers a component built before it. From outside a store (natively): `store::position(dir, place, name)` reads the count and each migration's additive flag of `<dir>/<place>/<name>.db`, read-only, creating nothing (`None`: no such file; 0: no table), and `Position::admits(knows)` says whether a store that knows `knows` may open it; `store::data()` is the data directory this process uses. `<at>._stores`, beside `_ir` and `_hash` (registered by `describe`, public as they are), answers every store claimed at `at` or below it, `[{"place": "kiln", "name": "kiln", "count": 2, "additive": [false, true]}]` (`store::Declared`; a store opened with a schema says 0), from what serving claimed, before any method has run and with no database opened; a keyed child's stores are not in it, since a keyed child is made at each opening. A child held across a channel is asked through, and answers for itself.
- `engine/` (its own crate, `plexus-store-engine`): the one SQLite a page holds, exporting `plexus:store/sql` — rusqlite with SQLite compiled to wasm (clang, so built in a container: `../plexus-rt/scripts/engine.sh`), statements kept prepared by their text, over a VFS that imports `plexus:store/host`: a clock, randomness, and the host's files by name — a page's worker hands it the browser's file store (OPFS), so a database outlives a reload; a name the host does not keep is kept in memory. 350 KB brotli, fetched once by a page for every activation in it.
- `Channel`: whole frames as bytes. `pair()` in memory; with the `tokio` feature, `stdio` (a frame a line: this process, or a child) and `ws` (one message per frame: `connect`, `accept`, `listen`, `spawn`). Without it the crate builds for a component (`wasm32-unknown-unknown`).
- [WebRTC](webrtc/README.md) carries ordered frames over a live peer connection. The optional transport uses an authenticated signaling link and also supports raw protocols such as RFB.
- With the opt-in `tls` feature, `tls::Dial` pins the server’s Ed25519 principal and `tls::Listen` accepts the listed client principals. Each returns a `(Channel, String)` containing the peer’s verified `key:<hex>` before Plexus exchanges its hello. Feed the channel to the existing `Connection` or `Server`. Both ends need TLS 1.3 and a key.
- Frames are plexus-proto's; the behaviour matches `../plexus-rt`, the page's runtime, which calls this server in `tests/page.rs`.

```sh
cargo test --features tokio                     # in memory, a child over stdio, a WebSocket, a child held across a channel, and plexus-rt in Node (ignored, with why, without Node 22+)
cargo bench --features tokio --bench pace       # call.one_item and stream.10k.64B, in memory and over a loopback WebSocket
cargo test --locked --features tls --test tls   # mutual pins, key files and the shared kiln over WSS
cargo bench --locked --features tls --bench pace       # compare WS and WSS calls, streams and new connections
cargo bench --locked --features tls,trace --bench trace # trace a warm call through the record layer
cargo build --target wasm32-unknown-unknown     # the core alone; with `store` too (the import; no clang)
cargo test --features store --test store        # Store natively: statements, rows, errors as values, a transaction, a name refused
cargo test --features store --test store_names  # a parent and the child it holds open the same name: each its own database
cargo test --features tokio --test ended           # a connection ended: open calls and later ones fail `replaced`, the child process is gone; and gone when nothing holds it
cargo test --features store --test store_migrations  # migrations: applied once, a failure named, a database further on refused unless additive, position, `_stores`
cargo run --features tokio --bin test-kiln -- --ws 127.0.0.1:0   # the hand-registered kiln the tests call (it counts what `heat` made, which pacing is checked by)
```

To connect a caller that already has a Synapse file key, use the server’s public principal as the pin. The same `Connection::stream` call works on the returned channel:

```rust
let me = plexus::tls::Identity::from_key_file(key_path)?;
let dial = plexus::tls::Dial::new(&me, &server_principal)?;
let (channel, peer) = dial.connect("wss://studio.example:4455/").await?;
let (connection, driving) = plexus::Connection::new(channel, None);
tokio::spawn(driving);
let readings = connection.stream("studio.kiln.heat", params)?;
```

On the server, `Listen::new(&server_identity, allowed_callers)?.accept(tcp).await?` returns the channel and the verified caller principal. To retain that identity for the application, pass the channel and its authenticated caller to `Server::serve_as`. `Listen::spawn` does this automatically.

## Holding a child over pinned TLS

A native activation built with the `tls` feature can listen through its ordinary `plexus::main` entry point:

```sh
kiln --wss 127.0.0.1:0 --key-file kiln.key --allow-key "$STUDIO_PRINCIPAL"
```

The process prints the bound `wss://` URL. Each `--allow-key` names a public principal. On Studio's side, open the connection once at startup and mount the kiln:

```rust
let studio_key = plexus::tls::Identity::from_key_file(studio_key_path)?;
let dial = plexus::tls::Dial::new(&studio_key, kiln_principal)?;
let kiln = plexus::Remote::wss(kiln_url, "kiln", dial)?;
server.mount("studio.kiln", Box::new(kiln));
```

`Remote::wss` waits for authentication before returning and drives the shared connection on its own thread. A contextual Studio checks `studio[tenant=acme].kiln.heat` before it invokes a local child or forwards the request. A local child can read the direct caller; the remote reads Studio's service principal. The existing stream credit and cancellation travel across the mount.

The wire reserves `_hash` and `_ir` for interface discovery at each activation. The canonical `studio.kiln._hash` describes the public interface. A client binding at `studio[tenant=acme].kiln` can use `studio[tenant=acme].kiln._hash`, which runs Studio's opening check. Named keys for separate local openings belong on their individual path segments.

## Typed peer dependencies

A method declares its dependency once, as `kiln: Peer<Kiln>`. The caller
sends only the wire arguments. The application owns the connection.
See [grouped-peers](examples/grouped-peers.rs) for the complete local example.

```rust
plexus::main(plexus::activations![Studio, Kiln])
    .grant_peer::<Kiln>("studio", book.peer_policy("team", session))
    .run()?;
```

Each declared dependency now needs an explicit outgoing grant. Startup rejects
missing, duplicate and unused grants. Here `book` is a configured
[permission book](permissions/README.md) and `session` looks up a live
lease for the authenticated caller. Every open checks the caller and each
service in the local call chain. Ending a request invalidates its injected
clients. A custom policy receives a `PeerCall` and must return a `PeerLease`
or a denial. The policy decides how to handle unauthenticated callers.
The standalone `PeerHost` API is outside this application policy.

Before opening listeners, Plexus reads each root's `Serve::PEER_INJECTIONS`.
Inspect this plan with `app.activations().peer_requirements()`. Local providers
must match the canonical name and interface hash. Missing or incompatible
providers stop startup. Local calls run as `activation:studio` under the
application's configured grants, guards and monitor. Replacing the kiln with
a compatible implementation affects the next request. Withdrawing it or
changing its interface makes calls fail until a compatible kiln returns.
Changing the set of peer declarations requires rebuilding the application.

A local service can process private traffic without encrypting it again.
`PeerCall::ingress` retains the verified entry route through local services.
`PeerCall::egress` identifies a new network leg. Install an exact boundary
and route for each operation and use the same `Book` to edit grants at
runtime. `Server::authorize_calls` composes an additional admission with
existing checks. A denied call never reaches its handler. A revoked lease
ends work that still depends on it.

The following example illustrates how to attach a transport. A plain MLS
group supplies sender identity only. The permission book rejects shared
group transport for protected service calls. For actual protected calls
choose a pinned TLS adapter or an authenticated private workload adapter
and configure the corresponding [route policy](permissions/README.md).
The kiln can serve a studio without declaring a reverse dependency.

```rust
// On the machine, use the enrolled member's principal.
plexus::main([Kiln])
    .offer::<Studio>("kiln", machine.peer(&studio_principal))
    .accept_peer::<Studio>("kiln", book.peer_policy("team", peer_session))
    .run()?;

// On the member, use the joined group.
plexus::main([Studio])
    .peer::<Kiln>("studio", member)
    .grant_peer::<Kiln>("studio", book.peer_policy("team", session))
    .run()?;
```

The receiver checks the authenticated endpoint as its own principal.
The sending application enforces the user and service chain locally.
No user assertion crosses this link. A consuming link denies callbacks
unless the application adds an explicit `.accept_peer` policy.
If both services declare peers for callbacks, configure both directions as in
[the MLS relay test](mls/tests/relay.rs). An explicit transport takes precedence over local matching. Each endpoint
exposes only its paired root. The transport establishes identity, then
Plexus checks both interfaces and supervises reconnection. While offline,
calls needing the peer fail without replay. Use
`server.peer_connected::<Kiln>("studio")` to inspect the link. No connection
is selected by the caller's JSON.

### Standalone hosts with explicit TLS listeners

Run the two-process demo from the Plexus checkout:

```sh
cargo run --locked --features tls --example activation-peers
```

The demo starts two processes, each with a fresh Ed25519 identity. Studio
opens its WSS listener before its required north kiln is available. The kiln
dials Studio, the two verify pins and interface hashes, and Studio accepts
`studio.fire`. Kiln reports the Studio principal that called it.

```rust
#[plexus::activation]
mod studio {
    use super::kiln::Kiln;
    use plexus::Peer;

    pub struct Studio;
    impl Studio {
        pub async fn fire(&self, kiln: Peer<Kiln>, degrees: u32) -> Result<String, String> {
            kiln.fire(degrees).await.map_err(|error| error.to_string())
        }
    }
}
```

Studio declares the interface it consumes. A bare `Peer<Kiln>` parameter also
registers that dependency automatically. The native activation exposes its
interface dependencies through `Serve::PEER_INJECTIONS`. The RPC caller
supplies only `degrees`. An authenticated `user: plexus::User` can be
injected alongside the peer on the same method.

```rust
// Each host has its own key directory. Only public pins are exchanged.
let keys = PeerKeys::new(key_directory);
let mut studio = PeerHost::new(Studio, keys.identity("keystore://studio")?);
studio.inject_peer::<Kiln>().required()
    .accept("wss://0.0.0.0:7443", keys.pin("keystore://north")?)?;
let studio = studio.start().await?;
studio.ready().await;

// On the other host
let mut kiln = PeerHost::new(Kiln, keys.identity("keystore://north")?);
kiln.inject_peer::<Studio>().dial("wss://studio.example:7443", keys.pin("keystore://studio")?)?;
let kiln = kiln.start().await?;
```

`PeerHost::new` also accepts an existing `tls::Identity`. Pass a literal
`key:<hex>` pin to `dial` or `accept`, or use the directory-backed keystore.
`identity("keystore://north")` loads the Synapse seed file `north.key`;
`pin("keystore://north")` reads the public principal in `north.pub`.
An identity can also be loaded from a file path. Listeners sharing the same
bind address select their configured slot by the verified remote principal.

`dial` and `accept` are pinned TLS, the transport built in under the `tls`
feature. Any other transport binds a peer with `.over(transport)`: a
`plexus::Transport` whose `link()` resolves, once the far end is present,
with a `Link` — a `Channel`, the principal the transport proved for the far
end (`key:<hex>`), and the `Side` that allocates odd call IDs. A link has
ended when its channel's `receive` ends; the host then calls `link()` again,
and after an `Err` it waits its backoff (150 ms, doubling to 5 s). A host
whose peers are all `.over` needs no TLS identity and no `tls` feature:

```rust
let mut studio = PeerHost::without_identity(Studio);
studio.inject_peer::<Kiln>().required().over(my_transport)?;
let studio = studio.start().await?;
```

The activations are the same whichever transport carries them, and a
method's `Caller` is the principal the transport named.

When several kilns are configured, `inject_peer::<Kiln>()` selects which
URL and pin supply every `Peer<Kiln>` in Studio. Extra peers can be registered
with `peer::<Kiln>("spare")`. If only one matching peer is configured, it
can supply the interface automatically. Ambiguous wiring fails at startup.
An offline provider yields `unavailable` before the method runs, even if
another kiln is connected. Generated peer clients support unary calls,
streams, typed input and binary chunks.

`start()` starts network maintenance and returns a handle. Keep it alive.
Serve ordinary RPC clients through `handle.server()`. By default only methods
requesting an offline peer are unavailable. With `.required()`,
application calls under the activation are admitted while all required slots
are connected: from `link()` resolving and the peer offers agreeing until
that link's channel ends. Readiness drops on disconnect and recovers after a
verified redial. In-flight calls retain their original session and are never replayed.

A peer binding is private to the activation. To publish it as a child,
call `studio.mount_peer("kiln", "kiln")?` before start. This publishes
`studio.kiln.*`. Mounted calls forward the original authenticated caller;
the kiln must explicitly trust Studio for each forwarded method and authorize
that caller. Calls to `kiln.fire(...)` through an injected peer use Studio's
own service identity. Configure the usual grant policy via `server_mut()`.

To use two machines, build the example on both and run these commands with
your own keystore directory, public pins and reachable controller URL:

```sh
# Studio host
target/debug/examples/activation-peers studio wss://0.0.0.0:7443 "$KEYSTORE" keystore://studio keystore://north
# Kiln host
target/debug/examples/activation-peers kiln "$STUDIO_WSS_URL" "$KEYSTORE" keystore://north keystore://studio
```

## Distributed peers

Run the two-process demo from this checkout. It generates disposable identities,
starts a controller on a free loopback TCP port and starts a worker that dials it.

```sh
cargo run --locked --features tls --example distributed-peers
```

The controller opens `worker.watch`. While the watch is live, the worker handles
`worker.check_in` by calling `controller.identify` on the same authenticated
WebSocket. The controller checks the callback result, cancels its watch and
checks that `worker.status` still answers. Both processes then exit.

For separate machines, build the example on both. Use an existing Synapse
Ed25519 key file on each host and exchange the public pins printed by
`distributed-peers principal KEY_FILE`. Supply a reachable controller address.

```sh
# Controller
target/debug/examples/distributed-peers controller "$CONTROLLER_KEY_FILE" "$WORKER_PIN" "$LISTEN_ADDR"

# Worker
target/debug/examples/distributed-peers worker "$WORKER_KEY_FILE" "$CONTROLLER_PIN" "$CONTROLLER_WSS_URL"
```

Both ends call `peer::connect` with the principal verified by TLS, their local
server and the interface they require. The worker uses `Side::Dial`, the
controller `Side::Accept`. A peer offer exchanges the protocol version, side,
served interface and required interface before dispatch. On this opt-in channel
odd call IDs belong to the dialer and even IDs to the acceptor. The returned
`Connection` uses the usual call and stream APIs, including binary input,
credit and cancellation. Drive its companion future for the session lifetime.
After a disconnect, establish a new authenticated session for new work. An
interrupted call can have taken effect at its destination.

## Callers and context in native activations

`Listen::spawn` supplies the verified peer to each call on the connection. An application accepting its own connections can use `server.serve_as(channel, verified_caller)` after authentication. `server.serve(channel)` serves anonymous calls. A method can take `caller: &Caller` to require a caller, or `Option<&Caller>` to accept either. The client sends only the ordinary method arguments.

A caller may name the session it signed in as. Whoever admits the connection serves it as `Caller::new(principal).with_session(id)`, and a method or the grant policy reads `caller.session()`. The id is opaque to the runtime: the application chose it, and looks it up in its own records to find the session's ceiling or its end. A trusted forwarder carries it across the hop with the principal. `tests/caller_session.rs` has each case.

An activation declares its opening contract with `#[plexus::activation(context = StudioCx)]`. Define the context inside the module:

```rust
#[derive(plexus::Context)]
pub struct StudioCx {
    #[from(caller)]
    user: User,
    tenant: String,
}
```

Implement `FromCaller<Studio>` on the application's `User` to look up the verified principal in the studio's own account records. A call to `studio[tenant=acme].status` supplies the tenant. Before invoking the method, Plexus fills the context and runs the activation's optional `#[open] fn open(&self, cx: &StudioCx) -> Result<(), Denied>`. This check also covers methods that omit the context parameter. Each new call rechecks membership. A running stream keeps its opening context through completion or cancellation.

The two-client example in `tests/caller_context.rs` exercises a streaming guestbook, app-owned user lookup, typed path keys and membership changes on a live connection. Run `cargo test --locked --features tls --test caller_context`. Caller propagation across remote hops and browser sign-in require their own authentication contracts.

## Streaming input

A native activation can accept `Input<T>` while its call runs. It implements
`Stream<Item = Result<T, Failure>>`. Read with `input.next().await` or
`input.try_next().await`. Finish reading before committing a stored upload.
Admission and parameter checks run before input credit is issued.

`Connection::call_with_input(method, params, source)` returns a single
receipt. `stream_with_input` streams results and input independently.
At the raw connection boundary, a source yields `Result<Raw, Failure>`.
Encode each item using its ordinary IR value representation. The source
can produce at most `WINDOW` items ahead of the callee, including through
held remotes. Dropping an unfinished call cancels both ends. The input EOF
leaves the result direction open. Run `cargo test --test input` for the
native call, cancellation, disconnection, and forwarding cases.

For a byte source, `call_with_byte_input` and `stream_with_byte_input`
accept `Result<bytes::Bytes, Failure>` chunks. A WebSocket or in-memory
channel can carry raw chunks once the peer and the method agree. A held
remote negotiates each hop. Stdio carries base64 JSON. Use
`cargo test --features tokio --test byte_input` to exercise the wire formats.

Part of Plexus, built from scratch (tracker: LAYERS-9). Its sibling crates are expected beside it: `../<crate>`.

MIT.

### Native method grants and a trusted service hop

An activation declares its roles in a `roles!` block inside its module, with
no strings, and each method says its groups:

```rust
roles! {
    groups read, firing;

    viewer   = read;
    operator = viewer + firing;
}

impl Kiln {
    #[group(firing)]
    pub fn heat(&self, cone: u8) -> impl Stream<Item = Reading> { … }

    #[group(read)]
    pub fn audit(&self) -> Observation { … }
}
```

A role is an expression over groups, other roles and methods: `+` either,
`-` the first without the second, `&` both. One operator a level, and
parentheses for the rest: `(read + write) - list`. `all`, alone, is every
granted method (`admin = all;`); no other role is built from it, so a method
added later joins a role only through a group that role names. Every name is
lower snake_case, and a group, a role and a method never share one. A method
with no grant is marked `#[public]`; one with neither mark does not compile.
A child activation says its own roles: a parent's do not reach it. The macro works each role out when the
activation compiles and registers a grant for each method. A native server's `authorize_grants`
callback receives the effective caller, the activation's canonical IR grant
(such as `kiln.heat`, independent of its mount point), and the roles that
include it. This is where the application consults current role assignments.
A missing policy denies protected calls. Changes apply to subsequent opens.
Methods on an activation without grants keep their existing behavior.

A pinned `Remote::wss_for_caller` sends an invocation as an open to `_as`
with `{method,principal,params?}` as its body. Input, credit and cancellation
use the same call ID. The receiver accepts an assertion only from an
authenticated peer registered through `trust_forwarder(peer, address)`, for
that exact local grant-protected method. The ordinary method grant is then
checked for the asserted principal. `caller.peer()` identifies the direct
peer. This gives the peer authority to assert users on the configured
methods. A direct `Remote::wss` continues to use the service identity.

The body also carries `session`, the id of the session the caller signed in
as, when it has one (`Caller::session()`). By default it is optional and is
the forwarder's word. A receiver whose policy limits a caller by its session,
or ends what a caller holds when its session ends, calls
`require_forwarded_session(|principal, session| …)`: every forwarded call
must then name a session, the function says whether it is a standing session
of that principal, and anything else is refused `forbidden` before the grant
is checked. The function is the application's (a lookup in its own session
store); the runtime names no sessions package. `caller.forwarded()` tells a
policy that a forwarder vouched for the caller.

The session is checked when the call opens, and only once the peer is known
to be allowed to forward that call. A forwarder may also ask a place's `_ir`
and `_hash` for a caller where one of its methods is at or under that place;
anywhere else a forwarded call is refused exactly as a peer trusted for
nothing is, whatever session it names. To end a forwarded call when its
session ends, the receiver calls
`forwarded_session_ends(|principal, session| …)`, which answers a future that
resolves when that session is over (or `None`): the method's future or stream
is then dropped and the caller answered `forbidden`. It is asked after the
session was accepted, so a future that is already resolved ends the call
before the method runs.

A process served over its stdin and stdout has no authenticated peer, so no
forwarder can be trusted there. Whoever holds those pipes started the process
and owns it, and `trust_holder()` trusts that holder:

```rust
plexus::main_with(Kiln::default(), |server| server.trust_holder())
```

The stdio listener then serves stdin and stdout with `serve_held` (an
embedder or a test hands it any channel the same way); `--ws` and `--wss`
are never the holder. The holder's own calls run with no caller, as on
`serve`. A call it forwards through `_as` is admitted on every address, with
or without a grant, its reflection included, and runs as the forwarded
caller: `caller.held()` is true and `caller.peer()` reads `holder`.
`require_forwarded_session` and `forwarded_session_ends` apply as to any
forwarder. It hands the grant decision to the holder: with no
`authorize_grants` policy, a method that declares a grant is allowed to a
caller the holder forwarded; with one, the policy is asked and decides. No
other peer gains anything by it, and no caller but the holder's is `held()`.

All of this is set on the server that is served. A root registered into
`Activations`, or a child selected at an opening, that sets a policy, the
operators, a forwarder, the holder, the requirement or the ending on the server it is
handed is refused, naming what it set: only routes are taken from that server.

### The platform's operators

A platform service (`ui`, `versions`, `releases`, `permissions`) keeps the
underlying system: the interface, the record, the releases, the grants given
while it runs. Its writes are no application role's. They belong to the
platform's role, written `plexus::operator` in the `roles!` block:

```rust
roles! {
    groups read, write;

    viewer = read;            // the application says who reads
    plexus::operator = all;   // the operators write, and read
}
```

On the wire the role is `plexus:operator` (`plexus::OPERATOR`), a name no
role of a block can be, and no role of a block is built from it. Who holds
it is said once, by whoever starts the service, before it serves:

```rust
server.operators(plexus::Operators::named(operators_from_a_flag_or_a_file));
```

A second call panics, and no method adds or removes one. The server decides
a method's grant in two tiers (`plexus::decide_grant`):

1. A method whose roles include `plexus:operator` is served to an operator:
   a named principal, on a connection admitted as them (or that the
   process's holder vouched for). A caller a trusted forwarder vouched for is
   never one.
2. The `authorize_grants` policy is then shown the method's other roles
   only. A method the platform's role alone holds is refused, `forbidden`,
   without the policy being asked: a policy that admits everything, a second
   `authorize_grants`, or an application role spelled `operator` or
   `editor`, admits nobody there.

Being an operator gives nothing of the application's: every other method is
the policy's to decide, for an operator as for anybody. An application may
narrow who counts (`Operators::narrowed(|caller| …)`, a session's ceiling,
say); it cannot widen. `_operator` answers a signed-in caller
`{"operator": true}` or `false`, of themselves alone, for a page to draw by.
A child selected under a path is decided by the server's operators; a
version a launcher holds, by the launcher's (`plexus-releases`). A root
registered into `Activations` that names operators on the server it is
handed is refused, as one that sets a policy is.

### Loading resource grants at startup

Enable the `grant-file` feature on your `plexus` dependency to use the loader.

```rust
let grants: Vec<plexus::Grant<Principal, Method, Target>> =
    plexus::Grant::load_file_from_env("MENGER_GRANTS", None)?;
```

The three type parameters belong to the application. Each implements
`serde::Deserialize`: a validated principal ID, a method (typically an enum
with wire names), and a target struct. Give target structs
`#[serde(deny_unknown_fields)]` to catch misspelled fields.

```text
principal(builder = "key:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
principal(owner = "key:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
grant(principal = builder, method = agent.connect,
      target = { org: "hypermemetic:", owner: owner, agent: "notes" })
```

Quote literals, declare principal aliases before use, and write method paths
as dotted identifiers. An unset variable selects the supplied
`Option<Vec<Grant<…>>>` defaults. A file replaces the defaults as a unit.
I/O or parsing failures return an error. The activation validates its targets
and authorizes calls using the resulting grants.

### Transport adapter migration

Construct channels with `Channel::new`. It starts unverified. The channel
owns its route so direct struct literals must migrate. `pair()` is for local
in-process calls. When pumping external traffic into a local pair, call
`unverified()` on the serving end unless the adapter establishes a stronger
binding. The pinned TLS adapter records the peer automatically. The trusted
MLS adapter supplies `with_group_mls` or `with_private_mls` after verifying
the peer, membership and workload. A caller mismatch loses the binding.
Never construct route evidence from request arguments. `serve_as` and the
adapter are trusted code. Cross-process callers need their own authenticated
identity and session check on receipt.
