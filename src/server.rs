//! The serving end: reads `open`, runs the method, writes what it answers.

use std::collections::HashMap;
use std::io;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures::channel::mpsc;
use futures::future::{self, AbortHandle, Abortable, BoxFuture, Either, FutureExt};
use futures::stream::{BoxStream, FuturesUnordered, StreamExt};
use plexus_proto::{Body, CallId, Failure, Frame, Kind, Numbering, Open, Raw};

use crate::channel::{Channel, Out, pump};
use crate::credit::Credit;
use crate::failure::{failure, raw};
use crate::input::InputItem;
use crate::context::{keyed_path, valid_name};
use crate::{Activation, CallContext, Caller, ContextKeys, Place, lock};

type One = Arc<dyn Fn(Raw, CallContext) -> BoxFuture<'static, Result<Raw, Failure>> + Send + Sync>;
type Many = Arc<dyn Fn(Raw, CallContext) -> BoxStream<'static, Result<Raw, Failure>> + Send + Sync>;
type Validate = Arc<dyn Fn(CallContext) -> BoxFuture<'static, Result<(), Failure>> + Send + Sync>;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type Pacing = Arc<dyn Fn(Raw, CallContext) -> Box<dyn Paced> + Send + Sync>;

/// A stream that makes its items ahead of the server, as far as the credit
/// it is granted: a call passed on, or an activation's stream on its thread.
pub(crate) trait Paced: futures::Stream<Item = Result<Raw, Failure>> + Send + Unpin {
    /// Say it may make `n` more items.
    fn grant(&self, n: u32);
}

impl Paced for Box<dyn Paced> {
    fn grant(&self, n: u32) {
        (**self).grant(n)
    }
}

impl Paced for crate::Passed {
    fn grant(&self, n: u32) {
        crate::Passed::grant(self, n)
    }
}

#[derive(Clone)]
enum Handler {
    One(One),
    Reflect(One),
    Many(Many),
    /// Paced by the credit granted to it: an activation's stream.
    #[cfg(not(target_arch = "wasm32"))]
    Paced(Pacing),
    /// A call under a child held across a channel: the child, and the
    /// method's name below it, with the key group at its place if present.
    Pass(Arc<dyn Activation>, String, Option<String>),
}

/// Which segment of the canonical route accepts keys and what it expects.
#[derive(Clone, Copy)]
struct Gate {
    segment: usize,
    keys: &'static [&'static str],
}

#[derive(Clone)]
struct Method {
    handler: Handler,
    gate: Option<Gate>,
    input: bool,
    grant: Option<crate::grants::MethodGrant>,
}

#[derive(Clone)]
struct DescendantGate {
    keys: &'static [&'static str],
    validate: Validate,
    outer: bool,
}

/// A place in `_tree`: described here, or a child mounted here, whose
/// places are asked of it.
#[derive(Clone)]
enum Entry {
    Described(Place),
    Mounted(String, Mount),
}

type SelectChild = Arc<dyn Fn(CallContext, String) -> BoxFuture<'static, Result<(Server, String), Failure>> + Send + Sync>;

#[derive(Clone)]
enum Mount {
    Activation(Arc<dyn Activation>),
    Child(&'static [&'static str], SelectChild),
}

/// A live catalog prepares its roots on the serving runtime and supplies
/// the current routes for each new call.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) trait LiveRoutes: Send + Sync {
    fn bind_runtime(&self) -> io::Result<()>;
    fn routes(&self) -> io::Result<Arc<Server>>;
}

/// A host's per-invocation authorization lease or mandatory receipt.
/// Called immediately before each validated reply item is released, even
/// for streams and mounted methods. Failure suppresses the item and ends
/// the call. Use Drop to handle cancellation before `finish`.
pub trait CallGuard: Send {
    fn before_item(&mut self, item: &Raw) -> Result<(), Failure>;
    fn finish(&mut self, error: Option<&Failure>);
}

type Guard = Arc<dyn Fn(Option<&Caller>, &str, bool, Option<&Raw>) -> Result<Option<Box<dyn CallGuard>>, Failure> + Send + Sync>;
type AuditFilter = Arc<dyn Fn(Option<&Caller>, &str) -> bool + Send + Sync>;
type Done = Box<dyn FnOnce(&'static str) + Send>;
type Monitor = Arc<dyn Fn(Option<&Caller>, &str, Option<&Raw>) -> Result<Option<Done>, Failure> + Send + Sync>;
struct Receipt(Option<Done>);

impl Receipt {
    fn finish(&mut self, outcome: &'static str) {
        if let Some(done) = self.0.take() { done(outcome); }
    }
}

impl Drop for Receipt {
    fn drop(&mut self) { self.finish("cancelled"); }
}

/// Methods by name, served on as many channels as are handed to
/// [`serve`](Server::serve).
#[derive(Default)]
pub struct Server {
    pub(crate) inbound: Option<crate::peer_access::Inbound>,
    monitor: Option<Monitor>,
    guard: Option<Guard>,
    audit: Option<crate::audit::Sink>,
    audit_filter: Option<AuditFilter>,
    admissions: Vec<crate::peer_access::Policy>,
    pub(crate) group: HashMap<String, Arc<crate::bindings::Bindings>>,
    #[cfg(feature = "tokio")]
    policy_host: Option<Arc<Server>>,
    pub(crate) peers: Option<Arc<crate::bindings::Bindings>>,
    methods: HashMap<String, Method>,
    descendant_gates: HashMap<String, Vec<DescendantGate>>,
    grants: crate::grants::Grants,
    /// Every place described or mounted, in order, for `_tree`.
    places: Vec<Entry>,
    interface: Option<String>,
    #[cfg(not(target_arch = "wasm32"))]
    registry: Option<Box<dyn LiveRoutes>>,
}

impl Server {
    /// Intersect host policy with existing application and peer checks.
    /// Each policy sees the true ingress and the exact requested operation.
    /// Its lease also holds the stream and operations reached through it.
    pub fn authorize_calls(
        &mut self,
        policy: impl Fn(&crate::PeerCall<'_>) -> Result<crate::PeerLease, Failure>
            + Send + Sync + 'static,
    ) {
        self.admissions.push(Arc::new(policy));
    }

    /// Observe the actual admission, dispatch and terminal result including
    /// failures before route lookup. This observer cannot grant or refuse.
    pub fn audit_calls(
        &mut self,
        sink: impl Fn(&crate::audit::Call<'_>) -> crate::audit::Finish + Send + Sync + 'static,
    ) {
        self.audit = Some(Arc::new(sink));
    }

    /// Limit observation and trace references to calls selected by the
    /// host. Existing unaudited protocols keep their original responses.
    /// The selector sees the resolved identity, or the known transport
    /// peer when resolution failed. It cannot grant or refuse a call.
    pub fn audit_filter(&mut self, filter: impl Fn(Option<&Caller>, &str) -> bool + Send + Sync + 'static) {
        self.audit_filter = Some(Arc::new(filter));
    }

    fn audit_sink(&self) -> Option<&crate::audit::Sink> {
        #[cfg(feature = "tokio")]
        if let Some(host) = &self.policy_host {
            return host.audit.as_ref();
        }
        self.audit.as_ref()
    }

    /// Install a guard on the policy host after identity resolution and
    /// before dispatch. The bool distinguishes registered local methods
    /// from arbitrary incoming names, which may contain sensitive values.
    pub fn guard_calls(&mut self, guard: impl Fn(Option<&Caller>, &str, bool, Option<&Raw>) -> Result<Option<Box<dyn CallGuard>>, Failure> + Send + Sync + 'static) {
        self.guard = Some(Arc::new(guard));
    }

    /// Run at the host before route lookup. A refusal prevents dispatch.
    /// The optional callback observes completion, failure or cancellation.
    pub fn monitor_calls(&mut self, monitor: impl Fn(Option<&Caller>, &str, Option<&Raw>) -> Result<Option<Done>, Failure> + Send + Sync + 'static) {
        self.monitor = Some(Arc::new(monitor));
    }

    pub fn new() -> Server {
        Server::default()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn live(registry: impl LiveRoutes + 'static) -> Self {
        let mut server = Self::new();
        server.registry = Some(Box::new(registry));
        // The catalog identity is stable; individual roots expose their current hashes.
        server.hello("plexus-live");
        server
    }

    /// What is set on this server that is its own and is not carried when
    /// only its routes are used, as a registered root's and a selected
    /// child's are: by the name of what set it.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn set_apart(&self) -> Option<&'static str> {
        if !self.admissions.is_empty() {
            return Some("authorize_calls");
        }
        if self.audit.is_some() || self.audit_filter.is_some() {
            return Some("audit_calls");
        }
        if self.guard.is_some() {
            return Some("guard_calls");
        }
        if self.monitor.is_some() {
            return Some("monitor_calls");
        }
        if let Some(setting) = self.grants.configured() {
            return Some(setting);
        }
        if self.registry.is_some() {
            return Some("a registry's server (Activations::server)");
        }
        self.peers.is_some().then_some("peer bindings")
    }

    // A handwritten Serve must not be able to publish another root's routes,
    // or set on the server it is handed anything the combined server would
    // not carry: only routes are copied (`extend_routes`), so a policy, a
    // forwarder, a requirement on forwarded sessions or their ending set
    // here would be gone without a word, and a call it was meant to refuse
    // would be answered. Each is refused by name. What a root says at hello
    // is the one thing dropped on purpose: a registry's server says its own.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn finish_registration(&self, name: &str) -> Result<(), String> {
        let owned = |path: &str| path.split('.').next() == Some(name);
        if let Some(setting) = self.set_apart() {
            return Err(format!(
                "activation {name} set {setting} on the server it was registered into, where it would be dropped: set it on the registry's server (Activations::server)"
            ));
        }
        if self.methods.keys().any(|path| !owned(path)) ||
            self.descendant_gates.keys().any(|path| !owned(path)) ||
            self.places.iter().any(|entry| !owned(match entry {
                Entry::Described(place) => &place.place,
                Entry::Mounted(place, _) => place,
            })) {
            return Err(format!("activation registered a route outside {name}"));
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn extend_routes(&mut self, source: &Server) {
        self.methods.extend(source.methods.clone());
        self.places.extend(source.places.iter().cloned());
        for (path, guards) in &source.descendant_gates {
            self.descendant_gates.entry(path.clone()).or_default().extend(guards.iter().cloned());
        }
    }

    // A peer view keeps only its own root's routes, but must enforce the
    // same outer guards and policy as the public application listener.
    #[cfg(feature = "tokio")]
    pub(crate) fn use_host(&mut self, host: &Arc<Server>) {
        self.policy_host = Some(host.clone());
        self.descendant_gates.clone_from(&host.descendant_gates);
    }

    fn open_routes(self: &Arc<Self>) -> io::Result<Arc<Self>> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(registry) = &self.registry {
            let dynamic = registry.routes()?;
            if self.methods.is_empty() && self.places.is_empty() && self.descendant_gates.is_empty() {
                return Ok(dynamic);
            }
            // Static configuration owns its existing methods, and its admission guards
            // also run for registered routes under those paths.
            let mut routes = Self::new();
            routes.extend_routes(self);
            for guards in routes.descendant_gates.values_mut() {
                for guard in guards { guard.outer = true; }
            }
            routes.extend_routes(&dynamic);
            routes.methods.extend(self.methods.clone());
            return Ok(Arc::new(routes));
        }
        Ok(self.clone())
    }

    /// Look up current role membership when a declared method grant is checked.
    /// Receives the effective caller, the IR grant name and eligible role names.
    /// Without a policy, every method declaring a grant is denied, but to a
    /// caller the process's holder forwarded ([`trust_holder`](Server::trust_holder)).
    pub fn authorize_grants(&mut self, check: impl Fn(&Caller, &str, &[&str]) -> bool + Send + Sync + 'static) {
        self.grants.authorize(check);
    }

    /// Name the platform's operators (LGRANT-11, [`Operators`](crate::Operators)):
    /// the principals who may call a method whose grant names the platform's
    /// role, `plexus::operator` in its `roles!` block (`ui`'s writes,
    /// `versions`' and `releases`', `permissions`' decisions). Named once,
    /// before the server serves, from what whoever starts it said; a second
    /// call panics, so a list is never replaced without a word, and nothing
    /// a caller can call changes it.
    ///
    /// It is decided before [`authorize_grants`](Server::authorize_grants)
    /// and apart from it: a method only the platform's role holds is never
    /// shown to the policy, so a second policy, or one that admits
    /// everything, admits nobody there; and the policy is shown a method's
    /// other roles only, never `plexus:operator`. A child selected under a
    /// path is decided by these, as every local grant is.
    ///
    /// `_operator` answers a signed-in caller whether they are one,
    /// `{"operator": true}` or `false`, of themselves alone.
    pub fn operators(&mut self, operators: crate::Operators) {
        self.grants.name_operators(operators);
    }

    /// Permit this authenticated service to vouch for a user on one exact
    /// local, grant-protected method. The user's grant is checked on every open.
    ///
    /// It may also ask, for a user, the description (`_ir`, `_hash`) of a
    /// place that method is in or under, and of no other: anywhere else a
    /// forwarded call is refused as a peer trusted for nothing is refused.
    pub fn trust_forwarder(&mut self, peer: &str, address: &str) {
        self.grants.trust(peer, address);
    }

    /// Trust whoever holds this process: the one at the other end of its
    /// stdin and stdout, which started it and owns it. The stdio listener
    /// ([`main`](crate::main), [`main_with`](crate::main_with), an
    /// application's default) then serves stdin and stdout as the holder's
    /// ([`serve_held`](Server::serve_held)); a `--ws` or `--wss` listener,
    /// and any channel handed to [`serve`](Server::serve) or
    /// [`serve_as`](Server::serve_as), is never the holder.
    ///
    /// The holder is no signed-in caller: a call it sends as itself runs with
    /// none, as on [`serve`](Server::serve). A call it forwards for a caller
    /// (as `Remote::new(..).for_caller()` sends it) is admitted on every
    /// address, with or without a grant, and runs as that caller, whose
    /// [`held`](Caller::held) is true and whose peer reads `holder`.
    /// [`require_forwarded_session`](Server::require_forwarded_session) and
    /// [`forwarded_session_ends`](Server::forwarded_session_ends) apply to it
    /// as to any forwarded call.
    ///
    /// This hands the grant decision to the holder: a method that declares
    /// a grant is allowed to a caller the holder forwarded, unless an
    /// [`authorize_grants`](Server::authorize_grants) policy is set here, in
    /// which case the policy is asked as for any caller and decides.
    pub fn trust_holder(&mut self) {
        self.grants.trust_holder();
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn trusts_holder(&self) -> bool {
        self.grants.trusts_holder()
    }

    /// Require every forwarded call to name a session of the caller it is
    /// forwarded for. `names(principal, session)` is the application's own
    /// answer to "is this a standing session of this principal?"; the
    /// runtime keeps no sessions and reads neither string.
    ///
    /// Once set, a call a trusted forwarder sends with a principal and no
    /// session id is refused `forbidden`, and so is one whose session id
    /// `names` does not accept for that principal. Without it a forwarded
    /// caller's session is optional and is the forwarder's word alone, so a
    /// policy that limits a caller by its session cannot tell a caller who
    /// has none from one whose id was dropped on the way. It is asked at
    /// every open, before the method's grant is checked, and only once the
    /// peer is known to be allowed to forward that call: a peer that is not
    /// gets the refusal a stranger gets, whatever session it names. Calls on
    /// a connection this server admitted itself are not forwarded and are
    /// not asked about.
    ///
    /// The session is checked when the call opens.
    /// [`forwarded_session_ends`](Server::forwarded_session_ends) ends a
    /// call that outlives it.
    ///
    /// Set it on the server that is served. A root registered into
    /// [`Activations`](crate::Activations) that calls it on the server it is
    /// handed is refused registration, as one that sets a grant policy is.
    pub fn require_forwarded_session(&mut self, names: impl Fn(&str, &str) -> bool + Send + Sync + 'static) {
        self.grants.require_session(names);
    }

    /// End a forwarded call when the session it was forwarded under ends.
    /// `ends(principal, session)` is asked once for each forwarded call that
    /// names a session, after
    /// [`require_forwarded_session`](Server::require_forwarded_session) has
    /// accepted it, and answers a future that resolves when that session is
    /// over, or `None` for a call nothing ends. The runtime keeps no
    /// sessions and reads neither string.
    ///
    /// When the future resolves the call is over: the method's future or
    /// stream is dropped, and the caller is answered `forbidden`. A future
    /// that has already resolved, as for a session that ended between the
    /// check and this, ends the call before the method runs. So a stream
    /// forwarded under a session does not outlive it, whether or not the
    /// method holds a lease.
    ///
    /// A forwarded call that names no session is not asked about: require
    /// one to hold every forwarded call to a session's life. Calls on a
    /// connection this server admitted itself are ended by whoever admitted
    /// it, which closes the connection.
    pub fn forwarded_session_ends<F, E>(&mut self, ends: F)
    where
        F: Fn(&str, &str) -> Option<E> + Send + Sync + 'static,
        E: Future<Output = ()> + Send + 'static,
    {
        self.grants.end_with_session(move |principal, session| ends(principal, session).map(FutureExt::boxed));
    }

    #[doc(hidden)]
    pub fn require_grant(&mut self, address: String, grant: &'static str, roles: &'static [&'static str]) {
        self.methods.get_mut(&address).expect("register the method before its grant").grant = Some((grant, roles));
    }

    pub(crate) fn interface(&self) -> Option<&str> {
        self.interface.as_deref()
    }

    /// The interface hash said at hello, the first frame of every connection.
    pub fn hello(&mut self, interface: &str) {
        self.interface = Some(interface.to_owned());
    }

    /// Declare that a registered method requires a caller input stream.
    #[doc(hidden)]
    pub fn accepts_input(&mut self, name: &str) {
        self.methods.get_mut(name).expect("register the method before marking its input").input = true;
    }

    fn register(&mut self, name: &str, handler: Handler, gate: Option<Gate>) {
        self.methods.insert(name.to_owned(), Method { handler, gate, input: false, grant: None });
    }

    /// A method with one answer. Its parameters arrive as JSON (`{}` when
    /// the caller sent none).
    pub fn method<F, A>(&mut self, name: &str, run: F)
    where
        F: Fn(Raw) -> A + Send + Sync + 'static,
        A: Future<Output = Result<Raw, Failure>> + Send + 'static,
    {
        self.method_with_caller(name, move |params, _| run(params));
    }

    /// A local unary method with the connection's caller available.
    #[doc(hidden)]
    pub fn method_with_caller<F, A>(&mut self, name: &str, run: F)
    where
        F: Fn(Raw, CallContext) -> A + Send + Sync + 'static,
        A: Future<Output = Result<Raw, Failure>> + Send + 'static,
    {
        self.register(name, Handler::One(Arc::new(move |p, call| run(p, call).boxed())), None);
    }

    /// A local unary method that takes keys on the activation's segment.
    #[doc(hidden)]
    pub fn method_with_context<F, A>(&mut self, name: &str, at: &str, keys: &'static [&'static str], run: F)
    where
        F: Fn(Raw, CallContext) -> A + Send + Sync + 'static,
        A: Future<Output = Result<Raw, Failure>> + Send + 'static,
    {
        self.gated(name, at, keys, Handler::One(Arc::new(move |p, call| run(p, call).boxed())));
    }

    /// A method with many answers. An `Err` ends the call with that failure.
    pub fn stream<F, S>(&mut self, name: &str, run: F)
    where
        F: Fn(Raw) -> S + Send + Sync + 'static,
        S: futures::Stream<Item = Result<Raw, Failure>> + Send + 'static,
    {
        self.register(name, Handler::Many(Arc::new(move |p, _| run(p).boxed())), None);
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn paced(&mut self, name: &str, run: Pacing) {
        self.register(name, Handler::Paced(run), None);
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn paced_with_context(&mut self, name: &str, at: &str, keys: &'static [&'static str], run: Pacing) {
        self.gated(name, at, keys, Handler::Paced(run));
    }

    fn gated(&mut self, name: &str, at: &str, keys: &'static [&'static str], handler: Handler) {
        assert!(name.strip_prefix(at).is_some_and(|rest| rest.starts_with('.')));
        self.register(name, handler, Some(Gate { segment: segment(at), keys }));
    }

    /// Require the activation to admit calls under its place before dispatch.
    /// Its own contextual methods open it as part of their invocation.
    #[doc(hidden)]
    pub fn guard_descendants<F, A>(&mut self, at: &str, keys: &'static [&'static str], run: F)
    where
        F: Fn(CallContext) -> A + Send + Sync + 'static,
        A: Future<Output = Result<(), Failure>> + Send + 'static,
    {
        let previous = self.descendant_gates.insert(at.to_owned(), vec![DescendantGate {
            keys,
            validate: Arc::new(move |call| run(call).boxed()),
            outer: false,
        }]);
        assert!(previous.is_none(), "a descendant guard is already registered at {at}");
    }

    /// Say what is served at `at`: `<at>._ir` answers `ir` and `<at>._hash`
    /// its `hash`, and `_tree` lists every place, with its hash. Natively
    /// `<at>._stores` answers the stores claimed at `at` or below it, as
    /// they are when it is asked (with the `store` feature; else none),
    /// opening none (`plexus::store::Declared`).
    pub fn describe(&mut self, at: &str, ir: &str) -> Result<(), serde_json::Error> {
        #[derive(serde::Deserialize)]
        struct Hashed {
            hash: String,
        }
        let said = serde_json::from_str::<Hashed>(ir)?.hash;
        let hash = raw(&said).expect("a string is JSON");
        let ir = Raw::parse(ir).map_err(serde::de::Error::custom)?;
        self.places.push(Entry::Described(Place { place: at.to_owned(), hash: Some(said) }));
        for (suffix, value) in [("_ir", ir), ("_hash", hash)] {
            let reflect = Handler::Reflect(Arc::new(move |_, _| future::ready(Ok(value.clone())).boxed()));
            self.register(&format!("{at}.{suffix}"), reflect, None);
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let place = at.to_owned();
            let stores = Handler::Reflect(Arc::new(move |_, _| future::ready(Ok(declared_stores(&place))).boxed()));
            self.register(&format!("{at}._stores"), stores, None);
        }
        Ok(())
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn mount_peer_at(&mut self, at: &str, child: Box<dyn Activation>) -> io::Result<()> {
        let occupied = self.places.iter().any(|entry| match entry {
            Entry::Described(place) => place.place == at,
            Entry::Mounted(place, _) => place == at,
        });
        if occupied || self.methods.contains_key(at) {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{at} already exists")));
        }
        self.mount(at, child);
        Ok(())
    }

    /// Hold `child` at `at`: every call under `<at>.`, its `_ir` and `_hash`
    /// too, is passed to it, unless a method of that name is registered
    /// here; `_tree` lists its places, asked of it each time. Its credit and
    /// cancel are passed on as the caller sends them.
    pub fn mount(&mut self, at: &str, child: Box<dyn Activation>) {
        self.places.push(Entry::Mounted(at.to_owned(), Mount::Activation(Arc::from(child))));
    }

    /// Select a child on each opening under its address. The tree describes
    /// the family once, without opening it or enumerating its keys.
    #[doc(hidden)]
    pub fn child<F>(&mut self, at: &str, keys: &'static [&'static str], select: F)
    where
        F: Fn(CallContext, String) -> BoxFuture<'static, Result<(Server, String), Failure>> + Send + Sync + 'static,
    {
        self.places.push(Entry::Mounted(at.to_owned(), Mount::Child(keys, Arc::new(select))));
    }

    async fn find(
        &self,
        host: &Server,
        address: &str,
        caller: Option<Caller>,
        input: bool,
        opened: Option<&str>,
        audit: &mut Option<crate::audit::Span>,
    ) -> Result<(Handler, CallContext), Failure> {
        let public_address = opened.unwrap_or(address);
        let not_found = || failure("not-found", &format!("no method {public_address}"));
        if address == "_tree" {
            if input { return Err(failure("invalid-params", "_tree takes no input stream")); }
            let places = self.places.clone();
            return Ok((Handler::One(Arc::new(move |_, ctx| tree(places.clone(), ctx.caller().cloned()).boxed())), CallContext::new(caller, ContextKeys::default())));
        }
        // The caller's own tier, and nobody else's: it takes no principal.
        if address == OPERATOR_CALL {
            if input { return Err(failure("invalid-params", "_operator takes no input stream")); }
            let operator = host.grants.is_operator(crate::require_caller(caller.as_ref())?);
            let answer = raw(&serde_json::json!({ "operator": operator })).expect("an object is JSON");
            return Ok((Handler::One(Arc::new(move |_, _| future::ready(Ok(answer.clone())).boxed())), CallContext::new(caller, ContextKeys::default())));
        }
        let mut keyed = address.contains(['[', ']']).then(|| keyed_path(address)).transpose()?;
        let mut groups = keyed.as_mut().map(|path| std::mem::take(&mut path.groups)).unwrap_or_default();
        let name = keyed.as_ref().map_or(address, |path| path.name.as_str());
        let method = self.methods.get(name);
        let mounted = if let Some(method) = method {
            if input != method.input {
                let why = if input { "this method takes no input stream" } else { "this method requires an input stream" };
                return Err(failure("invalid-params", why));
            }
            None
        } else {
            Some(self.mounted(name).ok_or_else(not_found)?)
        };
        let leaf = method.and_then(|method| method.gate);
        // Bare reflection on static places is public. A child selection
        // always has to run, including when the requested method is _ir.
        let reflection = opened.is_none() && keyed.is_none() && (method.is_some_and(|m| matches!(m.handler, Handler::Reflect(_)))
            || matches!(mounted, Some((_, _, Mount::Activation(_)))) && name.rsplit_once('.').is_some_and(|(_, suffix)| {
                matches!(suffix, "_ir" | "_hash" | "_stores") && name.split('.').all(valid_name)
            }));
        let mut checks = Vec::new();
        if !reflection && !self.descendant_gates.is_empty() {
            for (segment, (end, _)) in name.match_indices('.').enumerate() {
                if let Some(guards) = self.descendant_gates.get(&name[..end]) {
                    let own = leaf.is_some_and(|leaf| leaf.segment == segment);
                    for guard in guards {
                        // Contextual methods open their own activation; outer guards still apply.
                        if own && (!guard.outer || host.methods.contains_key(name)) { continue; }
                        let keys = groups.get(&segment).cloned().unwrap_or_default();
                        keys.check(guard.keys)?;
                        checks.push((&guard.validate, keys));
                    }
                    if !own { groups.remove(&segment); }
                }
            }
        }
        let keys = if let Some(leaf) = leaf {
            let keys = groups.remove(&leaf.segment).unwrap_or_default();
            keys.check(leaf.keys)?;
            keys
        } else {
            ContextKeys::default()
        };
        let depth = mounted.map(|(at, ..)| segment(at));
        if groups.keys().any(|index| depth.is_none_or(|d| *index < d)) {
            return Err(failure("invalid-context", "context keys belong on the activation's segment"));
        }
        for (validate, keys) in checks {
            caught(async { validate(CallContext::new(caller.clone(), keys)).await }).await??;
        }
        let handler = if let Some((at, rest, mount)) = mounted {
            let depth = segment(at);
            let rest = keyed.as_ref().map_or_else(|| rest.to_owned(), |path| path.segments[depth + 1..].join("."));
            match mount {
                Mount::Activation(child) => {
                    let group = groups.contains_key(&depth).then(|| {
                        let part = keyed.as_ref().unwrap().segments[depth];
                        part[part.find('[').unwrap()..].to_owned()
                    });
                    Handler::Pass(child.clone(), rest, group)
                }
                Mount::Child(names, open) => {
                    let keys = groups.remove(&depth).unwrap_or_default();
                    keys.check(names)?;
                    let call = CallContext::new(caller.clone(), keys.clone());
                    let (child, place) = caught(async { open(call, at.to_owned()).await }).await??;
                    // A native child may use some of its selection keys in its
                    // own context. Pass only the fields that context declares.
                    let context = child.descendant_gates.get(&place).and_then(|g| g.first());
                    let group = match context {
                        Some(guard) => keys.group(guard.keys)?,
                        None => String::new(),
                    };
                    return Box::pin(child.find(
                        host,
                        &format!("{place}{group}.{rest}"),
                        caller,
                        input,
                        Some(public_address),
                        audit,
                    ))
                    .await;
                }
            }
        } else {
            let method = method.expect("a local method or a mount");
            if !reflection && let Some(grant) = method.grant {
                if let Some(span) = audit.as_mut() {
                    span.layer = "grant";
                }
                host.grants.check(grant, caller.as_ref())?;
                if let Some(span) = audit.as_mut() {
                    span.layer = "route";
                }
            }
            method.handler.clone()
        };
        let mut context = CallContext::new(caller, keys);
        if !reflection && let Some((root, rest)) = name.split_once('.')
            && let Some(peers) = host.group.get(root).or(host.peers.as_ref())
            && root == peers.root
        {
            peers.check()?;
            if !rest.contains('.') {
                context.peers = Some(peers.clone());
            }
        }
        Ok((handler, context))
    }

    fn mounted<'a, 'b>(&'a self, name: &'b str) -> Option<(&'a str, &'b str, &'a Mount)> {
        // The child mounted deepest that the name is under.
        self.places
            .iter()
            .filter_map(|e| match e {
                Entry::Mounted(at, child) => Some((at.as_str(), name.strip_prefix(at.as_str())?.strip_prefix('.')?, child)),
                Entry::Described(_) => None,
            })
            .max_by_key(|(at, ..)| at.len())
    }

    /// Serve one channel until it closes. Every call runs at once with the
    /// others, inside this future: spawn it on any executor.
    pub fn serve(self: &Arc<Self>, channel: Channel) -> impl Future<Output = io::Result<()>> + Send + 'static {
        self.serve_bound(channel, None, false)
    }

    /// Serve a channel as the holder's: what the stdio listener does once
    /// [`trust_holder`](Server::trust_holder) was called. For an embedder or
    /// a test with a channel that is not the process's stdio. Only a channel
    /// to whoever started this process and owns it should be served so.
    pub fn serve_held(self: &Arc<Self>, channel: Channel) -> impl Future<Output = io::Result<()>> + Send + 'static {
        self.serve_bound(channel, None, true)
    }

    /// Serve a channel whose caller has already been authenticated.
    /// The caller is trusted for the lifetime of the channel.
    pub fn serve_as(self: &Arc<Self>, channel: Channel, caller: Caller) -> impl Future<Output = io::Result<()>> + Send + 'static {
        self.serve_bound(channel, Some(caller), false)
    }

    fn serve_bound(self: &Arc<Self>, channel: Channel, caller: Option<Caller>, held: bool) -> impl Future<Output = io::Result<()>> + Send + 'static {
        let server = self.clone();
        let Channel { send, mut receive, binary_input, route } = channel;
        let entry_route = route.bound(caller.as_ref().map(Caller::peer), false);
        // Keep an output-only leaf's hello byte-for-byte stable. A mount
        // learns its child's method capability when that call grants credit.
        #[cfg(not(target_arch = "wasm32"))]
        let channel_supports_binary = binary_input;
        let binary_input = binary_input && self.interface.is_some() && (
            self.methods.values().any(|method| method.input)
            || self.places.iter().any(|entry| matches!(entry, Entry::Mounted(..)))
        );
        #[cfg(not(target_arch = "wasm32"))]
        let binary_input = binary_input || (channel_supports_binary && self.registry.is_some());
        let (out, frames) = crate::channel::out();
        if let Some(interface) = &self.interface {
            let mut hello = Frame::hello(interface, false);
            if let Body::Hello(hello) = &mut hello.body {
                hello.binary_input = binary_input;
            }
            out.send(|buf| hello.encode_into(Numbering::Counted, buf));
        }
        let (start, started) = mpsc::unbounded::<BoxFuture<'static, ()>>();
        let calls: Arc<Mutex<HashMap<u32, Running>>> = Arc::default();
        let read = async move {
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(registry) = &server.registry { registry.bind_runtime()?; }
            while let Some(bytes) = receive.next().await {
                #[cfg(feature = "trace")]
                let read = crate::trace::now();
                let bytes = bytes?;
                if bytes.first() == Some(&plexus_proto::binary_input::TAG) {
                    if !binary_input {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "binary input was not advertised"));
                    }
                    let (id, seq, payload) = plexus_proto::binary_input::read(bytes)?;
                    receive_input(&calls, &out, id, |input| input.item(InputItem::Bytes(payload), Some(seq)));
                    continue;
                }
                let frame = Frame::decode(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let id = frame.call.0;
                match frame.body {
                    Body::Open(open) => {
                        #[cfg(feature = "trace")]
                        crate::trace::stamp_at((id, 0), crate::trace::Stage::Read, read);
                        let credit = Arc::new(Credit::new(1));
                        let (ingress, input) = if open.input {
                            let (ingress, input) = crate::input::incoming(out.clone(), frame.call);
                            (Some(ingress), Some(input))
                        } else { (None, None) };
                        let (abort, registration) = AbortHandle::new_pair();
                        if lock(&calls).insert(id, Running { credit: credit.clone(), abort, input: ingress }).is_some() {
                            return Err(io::Error::new(io::ErrorKind::InvalidData, "duplicate open call id"));
                        }
                        let invocation = Invocation {
                            received: server.audit_sink().map(|_| std::time::Instant::now()),
                            id,
                            ingress: entry_route.clone(),
                            open,
                            caller: caller.clone(),
                            held,
                            input,
                        };
                        let ran = run(
                            server.clone(),
                            server.open_routes()?,
                            invocation,
                            out.clone(),
                            credit,
                            calls.clone(),
                        );
                        let _ = start
                            .unbounded_send(Abortable::new(ran, registration).map(|_| ()).boxed());
                        stamp!((id, 0), Started);
                    }
                    Body::Credit(n) => {
                        if let Some(call) = lock(&calls).get(&id) {
                            call.credit.grant(n);
                        }
                    }
                    Body::Item(raw) => receive_input(&calls, &out, frame.call, |input| input.item(InputItem::Json(raw), None)),
                    Body::End(end) => receive_input(&calls, &out, frame.call, |input| input.end(end)),
                    // Dropped at once: the method's future and stream with it.
                    Body::Cancel => {
                        if let Some(call) = lock(&calls).remove(&id) {
                            call.abort.abort();
                        }
                    }
                    _ => {}
                }
            }
            Ok(())
        };
        async move {
            let write = pump(send, frames).fuse();
            let read = read.fuse();
            let running = run_all(started).fuse();
            futures::pin_mut!(read, write, running);
            // The channel closing ends the connection and drops every call.
            futures::select! {
                r = read => r,
                w = write => w,
                () = running => Ok(()),
            }
        }
    }
}

/// What `<at>._stores` answers: every store claimed at `at` or below it.
#[cfg(not(target_arch = "wasm32"))]
fn declared_stores(at: &str) -> Raw {
    #[cfg(feature = "store")]
    let stores = crate::store::declared_under(at);
    #[cfg(not(feature = "store"))]
    let stores: [(); 0] = { let _ = at; [] };
    raw(&stores).expect("a list of stores is JSON")
}

/// The call that says whether its caller is one of the platform's operators.
pub const OPERATOR_CALL: &str = "_operator";

fn segment(at: &str) -> usize {
    at.bytes().filter(|&b| b == b'.').count()
}

/// How many items a stream writes before it steps aside.
const RUN: u32 = 256;

fn receive_input(
    calls: &Mutex<HashMap<u32, Running>>, out: &Out, id: CallId,
    receive: impl FnOnce(&mut crate::input::Ingress),
) {
    let mut calls = lock(calls);
    if let Some(running) = calls.get_mut(&id.0) {
        if let Some(input) = &mut running.input {
            receive(input);
        } else {
            running.abort.abort();
            calls.remove(&id.0);
            out.send(|buf| Frame::failed(id, "invalid-params", "call was opened without input")
                .encode_into(Numbering::Counted, buf));
        }
    }
}

struct Running {
    input: Option<crate::input::Ingress>,
    credit: Arc<Credit>,
    abort: AbortHandle,
}

/// Run every call handed in, together, until no more can be.
async fn run_all(mut started: mpsc::UnboundedReceiver<BoxFuture<'static, ()>>) {
    let mut running = FuturesUnordered::new();
    loop {
        futures::select! {
            call = started.next() => match call {
                Some(call) => running.push(call),
                None => break,
            },
            () = running.select_next_some() => {}
        }
    }
}

struct Invocation {
    received: Option<std::time::Instant>,
    ingress: crate::Route,
    id: u32,
    open: Open,
    caller: Option<Caller>,
    // On the holder's channel (`serve_held`).
    held: bool,
    input: Option<crate::RawInput>,
}

async fn run(
    server: Arc<Server>,
    routes: Arc<Server>,
    invocation: Invocation,
    out: Out,
    credit: Arc<Credit>,
    calls: Arc<Mutex<HashMap<u32, Running>>>,
) {
    use crate::audit::{Call, Id, Span};
    let Invocation {
        id,
        ingress,
        open,
        caller,
        held,
        input,
        received,
    } = invocation;
    let queue = received.map(|at| at.elapsed()).unwrap_or_default();
    let mut audit = None;
    stamp!(enter (id, 0), Running);
    let call = CallId(id);
    let input_state = input.as_ref().map(|input| input.state());
    let send = |kind: Kind, body: &[u8]| {
        if kind == Kind::Item && input_state.as_ref().is_some_and(|s| s.error().is_some()) { return; }
        out.send(|buf| plexus_proto::write(buf, call, kind, 0, body, Numbering::Counted));
    };
    // Each frame of the call stamped as the server has it and queues it.
    #[cfg(feature = "trace")]
    let sent = crate::trace::Sent::new();
    #[cfg(feature = "trace")]
    let send = |kind: Kind, body: &[u8]| sent.send(&send, kind, body);
    let mut receipt = Receipt(None);
    let mut guarded = None;
    let dispatch = async {
        // Admission belongs to this channel. Application-wide guards and
        // further peer bindings belong to its policy host.
        let channel = server;
        #[cfg(feature = "tokio")]
        let server = channel.policy_host.as_ref().unwrap_or(&channel).clone();
        #[cfg(not(feature = "tokio"))]
        let server = channel.clone();
        let original = received.map(|_| (caller.clone(), open.method.clone()));
        let resolved = server
            .grants
            .resolve(open, caller, held, |name, trusted, metadata| {
                match routes.methods.get(name) {
                    Some(method) if trusted && method.grant.is_some() => Ok(()),
                    Some(method) if metadata && matches!(method.handler, Handler::Reflect(_)) => {
                        Ok(())
                    }
                    None if metadata => Err(failure("not-found", &format!("no method {name}"))),
                    _ => Err(failure(
                        "forbidden",
                        "this peer may not forward the caller on this method",
                    )),
                }
            });
        // No caller or peer identity is reconstructed from an unverified
        // forwarding envelope. Report failures against the transport peer.
        let incoming = match &resolved {
            Ok((open, caller, _)) => channel
                .inbound
                .as_ref()
                .map(|gate| {
                    gate.take(
                        id,
                        &ingress,
                        caller.as_ref(),
                        &open.method,
                        open.params.as_ref(),
                        open.input,
                    )
                })
                .transpose(),
            Err(_) => Ok(None),
        };
        if let (Some(start), Some(sink), Some((peer, address))) =
            (received, &server.audit, original)
            && server.audit_filter.as_ref().is_none_or(|filter| match &resolved {
                Ok((open, caller, _)) => filter(caller.as_ref(), &open.method),
                Err(_) => filter(peer.as_ref(), &address),
            })
        {
            let (caller, method, params) = match &resolved {
                Ok((open, caller, _)) => {
                    (caller.as_ref(), open.method.as_str(), open.params.as_ref())
                }
                Err(_) => (peer.as_ref(), address.as_str(), None),
            };
            let path = method.contains(['[', ']']).then(|| keyed_path(method));
            let method = match &path {
                Some(Ok(path)) => path.name.as_str(),
                Some(Err(_)) => "_invalid",
                None => method,
            };
            let found = routes.methods.get(method);
            let chain = incoming.as_ref().ok().and_then(|c| c.as_ref());
            let call = Call {
                id: Id::EMPTY,
                wire_id: Some(id),
                caller,
                method,
                params,
                origin: chain.map_or(caller, |c| c.origin.as_ref()),
                services: chain.map_or(&[], |c| &c.services),
                ingress: chain.map_or(&ingress, |c| &c.ingress),
                egress: None,
                registered: found.is_some() || matches!(method, "_tree" | "_operator" | "_as"),
                grant: found.and_then(|m| m.grant),
            };
            let layer = if resolved.is_err() {
                "identity"
            } else {
                "admission"
            };
            audit = Some(Span::begin(
                sink,
                chain.and_then(|c| c.audit.as_ref()),
                call,
                start,
                queue,
                layer,
            ));
        }
        let (open, mut caller, ending) = resolved?;
        if let Some(c) = &mut caller {
            c.audit = audit.as_ref().map(|span| span.id());
        }
        let mut inherited = incoming?;
        if !server.admissions.is_empty() {
            let chain = inherited.get_or_insert_with(|| crate::peer_access::Chain {
                audit: None,
                ingress: ingress.clone(),
                origin: caller.clone(),
                services: Vec::new(),
                lease: crate::PeerLease::until(future::pending()),
            });
            let destination = format!(
                "activation:{}",
                open.method.split('.').next().unwrap_or_default()
            );
            let call = crate::PeerCall {
                ingress: &chain.ingress, egress: None, origin: chain.origin.as_ref(),
                services: &chain.services, destination: &destination,
                method: &open.method, params: open.params.as_ref(), input: open.input,
            };
            for policy in &server.admissions {
                chain.lease = chain.lease.clone().and(policy(&call)?);
                if !chain.lease.live() { return Err(crate::peer_access::denied()); }
            }
        }
        if let Some(span) = &mut audit {
            span.layer = "policy";
        }
        if let Some(guard) = &server.guard {
            guarded = guard(caller.as_ref(), &open.method, routes.methods.contains_key(&open.method), open.params.as_ref())?;
        }
        if let Some(monitor) = &server.monitor {
            receipt.0 = monitor(caller.as_ref(), &open.method, open.params.as_ref())?;
        }
        let ending = match inherited.as_ref().map(|c| c.lease.clone()) {
            None => ending,
            Some(lease) => Some(async move {
                if let Some(session) = ending {
                    future::select(session, lease.revoked().boxed()).await;
                } else { lease.revoked().await; }
            }.boxed()),
        };
        let answer = async {
            let mut deliver = |item: &Raw| -> Result<(), Failure> {
                let body = crate::failure::reply(item)?;
                if let Some(guard) = &mut guarded {
                    guard.before_item(item)?;
                }
                send(Kind::Item, body);
                Ok(())
            };
            let given = open.params;
            let params = given
                .clone()
                .unwrap_or_else(|| raw(&serde_json::Map::new()).expect("{} is JSON"));
            if let Some(span) = &mut audit {
                span.layer = "route";
            }
            let (handler, mut context) = routes
                .find(&server, &open.method, caller, open.input, None, &mut audit)
                .await?;
            let audit_link = audit.as_mut().map(|span| span.dispatched("service"));
            // Keep the lifetime on the invocation, even if a handler saves
            // its generated client or returns a stream that outlives setup.
            let _invocation = if context.peers.as_ref().is_some_and(|p| !p.edges.is_empty()) {
                let (held, closed) = futures::channel::oneshot::channel::<()>();
                let lifetime = crate::PeerLease::until(closed.map(|_| ()));
                context.chain = Some(match inherited {
                    Some(mut chain) => {
                        chain.audit = audit_link;
                        chain.lease = chain.lease.and(lifetime);
                        chain
                    }
                    None => crate::peer_access::Chain {
                        audit: audit_link,
                        ingress,
                        origin: context.caller().cloned(),
                        services: Vec::new(),
                        lease: lifetime,
                    },
                });
                Some(held)
            } else { None };
            context.input = input;
            match handler {
                Handler::One(f) | Handler::Reflect(f) => {
                    match caught(f(params, context)).await.and_then(|answer| answer) {
                        Ok(answer) => deliver(&answer),
                        Err(f) => Err(f),
                    }
                }
                Handler::Many(f) => {
                    let mut items = f(params, context);
                    let mut run = 0;
                    #[cfg(feature = "trace")]
                    let mut n = 0;
                    loop {
                        // Step aside now and then, so what is made is written as it
                        // is made, not a window's worth at a time.
                        run += 1;
                        if run == RUN {
                            run = 0;
                            crate::yield_now().await;
                        }
                        // Wait for credit before asking for the next item, so the
                        // method runs no further ahead than the caller allowed.
                        take(&credit).await;
                        stamp!(enter { n += 1; (id, n) }, Asked);
                        match caught(items.next()).await {
                            Ok(Some(Ok(item))) => deliver(&item)?,
                            Ok(Some(Err(f))) | Err(f) => break Err(f),
                            Ok(None) => break Ok(()),
                        }
                    }
                }
                Handler::Pass(child, rest, mount_keys) => {
                    // The open carried credit for one item; the open passed on
                    // carries it on.
                    take(&credit).await;
                    let input = context.input.take();
                    let passed = child.pass_call(mount_keys.as_deref(), &rest, given, context.caller(), input);
                    match passed {
                        Ok(items) => paced(&credit, items, deliver).await,
                        Err(f) => Err(f),
                    }
                }
                #[cfg(not(target_arch = "wasm32"))]
                Handler::Paced(f) => paced(&credit, f(params, context), deliver).await,
            }
        };
        // A forwarded call under a session that ends is over with it: the
        // method's future or stream is dropped here, before the end is said.
        match ending {
            None => answer.await,
            Some(ending) => {
                futures::pin_mut!(answer);
                match future::select(ending, answer).await {
                    Either::Left(((), _)) => Err(failure("forbidden", "the forwarded caller's session ended")),
                    Either::Right((result, _)) => result,
                }
            }
        }
    };
    let ended = if let Some(state) = &input_state {
        futures::pin_mut!(dispatch);
        let failed = state.failure();
        futures::pin_mut!(failed);
        match future::select(failed, dispatch).await {
            Either::Left((f, _)) => Err(f),
            Either::Right((result, _)) => state.error().map_or(result, Err),
        }
    } else {
        dispatch.await
    };
    let mut ended = ended;
    if let Some(mut guard) = guarded {
        guard.finish(ended.as_ref().err());
    }
    if let Some(mut span) = audit {
        // Preserve the typed error code and data. Browsers and command-line
        // callers can copy the public reference straight into Activity.
        if let Err(f) = &mut ended {
            use std::fmt::Write;
            let _ = write!(f.message, " [trace {:032x}]", span.id().trace);
        }
        span.end(ended.as_ref().err());
    }
    receipt.finish(if ended.is_ok() { "ok" } else { "error" });
    lock(&calls).remove(&id);
    match ended {
        Ok(()) => send(Kind::End, b""),
        Err(f) => send(Kind::End, serde_json::to_string(&f).expect("a Failure is JSON").as_bytes()),
    }
}

/// Every credit is passed on to `items` as it arrives, and its items are
/// written as they come: nothing is made beyond what the caller allowed.
async fn paced(credit: &Credit, mut items: impl Paced, mut deliver: impl FnMut(&Raw) -> Result<(), Failure>) -> Result<(), Failure> {
    let mut run = 0;
    loop {
        run += 1;
        if run == RUN {
            run = 0;
            crate::yield_now().await;
        }
        let next = match future::select(more(credit), items.next()).await {
            Either::Left((n, _)) => Err(n),
            Either::Right((item, _)) => Ok(item),
        };
        match next {
            Err(n) => items.grant(n),
            Ok(Some(Ok(item))) => deliver(&item)?,
            Ok(Some(Err(f))) => break Err(f),
            Ok(None) => break Ok(()),
        }
    }
}

/// Take one item's credit, waiting for it if there is none.
fn take(credit: &Credit) -> impl Future<Output = ()> + '_ {
    futures::future::poll_fn(move |cx| credit.poll_take(cx, 1).map(|_| ()))
}

/// All the credit there is, waiting for some if there is none.
fn more(credit: &Credit) -> impl Future<Output = u32> + Unpin + '_ {
    futures::future::poll_fn(move |cx| credit.poll_take(cx, u32::MAX))
}

/// `_tree`: every place, each child's asked of it now. A child that cannot
/// be reached is listed at its own place, its hash unknown; the rest of the
/// tree is as ever.
async fn tree(places: Vec<Entry>, caller: Option<Caller>) -> Result<Raw, Failure> {
    let mut out = Vec::new();
    for entry in places {
        match entry {
            Entry::Described(place) => out.push(place),
            Entry::Mounted(at, Mount::Child(..)) => out.push(Place { place: at, hash: None }),
            Entry::Mounted(at, Mount::Activation(child)) => match child.tree_for(&at, caller.as_ref()).await {
                Ok(places) => out.extend(places),
                Err(_) => out.push(Place { place: at, hash: None }),
            },
        }
    }
    raw(&out)
}

/// A method that panics fails its call, `internal`, and nothing else.
async fn caught<T>(answer: impl Future<Output = T>) -> Result<T, Failure> {
    AssertUnwindSafe(answer).catch_unwind().await.map_err(|panic| {
        let message = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        failure("internal", &message)
    })
}
