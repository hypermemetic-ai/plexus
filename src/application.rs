//! Configure a process serving several independently named activation roots.
use std::future::Future;
use std::io;
use std::sync::Arc;

use futures::future::{BoxFuture, FutureExt, select_all};

use crate::server::LiveRoutes;
use crate::{Activations, Registration, Serve, Server, listener::Listener, serve};

/// Start a single native activation, or build an application from a collection.
///
/// Passing one activation runs the standard native listener (stdio, `--ws`
/// or pinned `--wss`). Passing an array or vector returns an [`Application`].
/// Use [`crate::activations!`] to mix different activation types in an array.
///
/// ```no_run
/// # #[plexus::activation] mod kiln { #[derive(Default)] pub struct Kiln; impl Kiln { pub fn get(&self) -> u32 { 6 } } }
/// use kiln::Kiln;
/// fn main() -> std::io::Result<()> {
///     plexus::main([Kiln::default()]).run()
/// }
/// ```
pub fn main<I: MainInput>(input: I) -> I::Output {
    input.start()
}

/// Serve an activation with the standard listeners and application-specific
/// grant policy installed before the first connection.
pub fn main_with<A: Serve>(
    activation: A,
    configure: impl FnOnce(&mut Server),
) -> std::io::Result<()> {
    let listener = Listener::from_args(std::env::args().skip(1))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let _entered = runtime.enter();
    let mut server = Server::new();
    serve(activation, &mut server);
    configure(&mut server);
    runtime.block_on(listener.serve(std::sync::Arc::new(server)))
}

/// The input determines whether [`main`] runs a service or returns an application.
pub trait MainInput {
    type Output;
    #[doc(hidden)]
    fn start(self) -> Self::Output;
}

impl<A: Serve> MainInput for A {
    type Output = io::Result<()>;
    fn start(self) -> Self::Output {
        main_with(self, |_| {})
    }
}

/// Build an array from differently typed activations. Each expression is evaluated once.
#[macro_export]
macro_rules! activations {
    ($($activation:expr),* $(,)?) => {{
        let entries: [$crate::Registration; _] = [$( $crate::Registration::from($activation) ),*];
        entries
    }};
}

impl<T: Into<Registration>, const N: usize> MainInput for [T; N] {
    type Output = Application;
    fn start(self) -> Application {
        Application::from_list(self)
    }
}

impl<T: Into<Registration>> MainInput for Vec<T> {
    type Output = Application;
    fn start(self) -> Application {
        Application::from_list(self)
    }
}

impl MainInput for Activations {
    type Output = Application;
    fn start(self) -> Application {
        Application {
            roots: self,
            transports: Default::default(),
            peer_grants: Default::default(),
            offers: Vec::new(),
            listeners: Vec::new(),
            configure: Vec::new(),
            startup_error: None,
        }
    }
}

type Setup = Box<dyn FnOnce(&mut Server) + Send>;
type Listen = Box<dyn FnOnce(Arc<Server>) -> BoxFuture<'static, io::Result<()>> + Send>;

/// The native listeners, policy and live activation registry for one application.
#[must_use = "call .run() or .run_async() to serve the application"]
pub struct Application {
    roots: Activations,
    transports: crate::backbone::Transports,
    peer_grants: crate::backbone::Policies,
    offers: Vec<crate::backbone::Offer>,
    configure: Vec<Setup>,
    listeners: Vec<Listen>,
    startup_error: Option<io::Error>,
}

impl Application {
    fn from_list<T: Into<Registration>>(entries: impl IntoIterator<Item = T>) -> Self {
        let mut app = Activations::default().start();
        for entry in entries {
            if let Err(err) = app.roots.insert(entry) {
                app.startup_error = Some(err);
                break;
            }
        }
        app
    }

    /// Grant a named service access to a declared interface. The policy runs
    /// at every outgoing open, including local calls and reconnects.
    pub fn grant_peer<T: crate::PeerInterface>(
        self,
        source: &str,
        policy: impl Fn(&crate::PeerCall<'_>) -> Result<crate::PeerLease, crate::Failure>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.peer_rule::<T>(source, false, Arc::new(policy))
    }

    /// Require a receiving policy for an offered root. A consuming link
    /// without this permission accepts no callbacks from its remote.
    pub fn accept_peer<T: crate::PeerInterface>(
        self,
        root: &str,
        policy: impl Fn(&crate::PeerCall<'_>) -> Result<crate::PeerLease, crate::Failure>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.peer_rule::<T>(root, true, Arc::new(policy))
    }

    fn peer_rule<T: crate::PeerInterface>(
        mut self,
        root: &str,
        inbound: bool,
        policy: crate::peer_access::Policy,
    ) -> Self {
        let key = (root.to_owned(), T::NAMESPACE, T::HASH, inbound);
        if self.peer_grants.insert(key, policy).is_some() {
            return self.with_startup_error(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "duplicate peer grant",
            ));
        }
        self
    }

    /// Supply a transport for a declared `Peer<T>` on one root. Local peers
    /// are matched automatically. Transports authenticate both endpoints.
    pub fn peer<T: crate::PeerInterface>(
        mut self,
        root: &str,
        over: impl crate::Transport,
    ) -> Self {
        let key = (root.to_owned(), T::NAMESPACE);
        if self
            .transports
            .insert(key, (T::HASH, Box::new(over)))
            .is_some()
        {
            return self.with_startup_error(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("duplicate peer {root} -> {}", T::NAMESPACE),
            ));
        }
        self
    }

    /// Serve one root to a typed peer without injecting a reverse dependency.
    /// Each transport authenticates one remote endpoint.
    pub fn offer<T: crate::PeerInterface>(
        mut self,
        root: &str,
        over: impl crate::Transport,
    ) -> Self {
        self.offers
            .push((root.to_owned(), T::NAMESPACE, T::HASH, Box::new(over)));
        self
    }

    /// Keep this handle to insert, replace and remove roots while the service runs.
    pub fn activations(&self) -> Activations {
        self.roots.clone()
    }

    /// Install shared server policy, such as the grant checker used by every root.
    pub fn configure(mut self, configure: impl FnOnce(&mut Server) + Send + 'static) -> Self {
        self.configure.push(Box::new(configure));
        self
    }

    /// Attach a listener to the same live server. The application stops if any listener exits.
    pub fn with_listener<F>(
        mut self,
        listen: impl FnOnce(Arc<Server>) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = io::Result<()>> + Send + 'static,
    {
        self.listeners
            .push(Box::new(|server| listen(server).boxed()));
        self
    }

    /// Report an adapter configuration error before opening a listener.
    #[doc(hidden)]
    pub fn with_startup_error(mut self, error: io::Error) -> Self {
        self.startup_error.get_or_insert(error);
        self
    }

    /// Run a standalone process. Native `--ws`, `--wss`, and `--data` options
    /// apply as on a single activation. An added listener replaces default stdio.
    pub fn run(self) -> io::Result<()> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(io::Error::other(
                "use run_async().await within a Tokio runtime",
            ));
        }
        let listener = Listener::from_args(std::env::args().skip(1))?;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(self.serve(listener))
    }

    /// Run in the caller's Tokio runtime, using configured listeners or default stdio.
    /// This embedding entry point does not consume the host process's CLI arguments.
    pub async fn run_async(self) -> io::Result<()> {
        self.serve(Listener::Stdio).await
    }

    async fn serve(self, native: Listener) -> io::Result<()> {
        if let Some(error) = self.startup_error {
            return Err(error);
        }
        self.roots.bind_runtime()?;
        let mut server = self.roots.server();
        for configure in self.configure {
            configure(&mut server);
        }
        let (server, _links) = crate::backbone::connect(
            &self.roots,
            server,
            self.transports,
            self.offers,
            self.peer_grants,
        )?;
        let mut listeners: Vec<_> = self
            .listeners
            .into_iter()
            .map(|f| f(server.clone()))
            .collect();
        if listeners.is_empty() || !matches!(native, Listener::Stdio) {
            listeners.push(native.serve(server).boxed());
        }
        let (result, _, _) = select_all(listeners).await;
        result
    }
}
