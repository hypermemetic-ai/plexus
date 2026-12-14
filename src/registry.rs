//! Atomically replaceable native activation roots, shared by every transport.
use crate::context::valid_name;
use crate::server::LiveRoutes;
use crate::{Serve, Server, lock};
use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex, OnceLock};

type Install = Box<dyn FnOnce(&mut Server, &str) + Send>;

/// An activation and the top-level name at which it will be served.
pub struct Registration {
    name: String,
    install: Install,
    needs: &'static [crate::PeerDependency],
}

/// Mount one instance under an explicit name in an activation collection.
/// Clients address its methods directly as `name.method`. The registry checks
/// the name and rejects duplicate roots when inserting the registration.
pub fn namespace<A: Serve>(name: impl Into<String>, activation: A) -> Registration {
    Registration {
        name: name.into(),
        needs: A::PEER_INJECTIONS,
        install: Box::new(move |server, at| activation.serve(server, at)),
    }
}

/// Serve a held child, such as a [`crate::Remote`], at a top-level name.
/// The child answers for its own methods and description.
pub fn hold(name: impl Into<String>, child: impl crate::Activation) -> Registration {
    Registration {
        name: name.into(),
        needs: &[],
        install: Box::new(move |server, at| server.mount(at, Box::new(child))),
    }
}

impl<A: Serve> From<A> for Registration {
    fn from(activation: A) -> Self {
        namespace(A::NAME, activation)
    }
}

#[derive(Clone, Default)]
struct Runtime {
    #[cfg(feature = "tokio")]
    handle: Option<tokio::runtime::Handle>,
}

impl Runtime {
    fn here() -> Self {
        Self {
            #[cfg(feature = "tokio")]
            handle: tokio::runtime::Handle::try_current().ok(),
        }
    }
}

// A root is initialized once across all catalog generations that contain it.
struct Root {
    needs: &'static [crate::PeerDependency],
    registration: Mutex<Option<Registration>>,
    server: OnceLock<Result<Arc<Server>, String>>,
}

impl Root {
    fn get(&self, runtime: &Runtime) -> io::Result<&Arc<Server>> {
        let result = self.server.get_or_init(|| {
            #[cfg(feature = "tokio")]
            let _enter = runtime.handle.as_ref().map(|h| h.enter());
            #[cfg(not(feature = "tokio"))]
            let _ = runtime;
            let registration = lock(&self.registration)
                .take()
                .expect("root initialized once");
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut server = Server::new();
                (registration.install)(&mut server, &registration.name);
                server.finish_registration(&registration.name)?;
                Ok(Arc::new(server))
            }))
            .unwrap_or_else(|_| Err("activation registration panicked".to_owned()))
        });
        result
            .as_ref()
            .map_err(|message| io::Error::other(message.clone()))
    }
}

#[derive(Default)]
struct Generation {
    roots: BTreeMap<String, Arc<Root>>,
    routes: OnceLock<Arc<Server>>,
}

#[derive(Default)]
struct State {
    current: Arc<Generation>,
    running: Option<Runtime>,
}

/// A shared catalog of live native activation roots. Registration before
/// serving is staged, so activation threads inherit the listener's runtime.
/// Insert, replace and remove affect future opens on existing connections.
#[derive(Clone, Default)]
pub struct Activations {
    state: Arc<Mutex<State>>,
}

impl Activations {
    /// Register a root under its declared name or an explicit [`namespace`].
    pub fn insert<A: Into<Registration>>(&self, activation: A) -> io::Result<()> {
        self.install(activation.into(), false)
    }

    /// Change the implementation of an existing root, keeping current calls alive.
    pub fn replace<A: Into<Registration>>(&self, activation: A) -> io::Result<()> {
        self.install(activation.into(), true)
    }

    fn install(&self, registration: Registration, replace: bool) -> io::Result<()> {
        check_name(&registration.name)?;
        let name = registration.name.clone();
        let root = Arc::new(Root {
            needs: registration.needs,
            registration: Mutex::new(Some(registration)),
            server: OnceLock::new(),
        });
        // Stage atomically if the listener hasn't started. Otherwise prepare
        // the replacement outside the lock before publishing it.
        let runtime = {
            let state = lock(&self.state);
            check_exists(&state.current, &name, replace)?;
            match &state.running {
                Some(runtime) => runtime.clone(),
                None => {
                    change(state, &name, Some(root));
                    return Ok(());
                }
            }
        };
        root.get(&runtime)?;
        let state = lock(&self.state);
        check_exists(&state.current, &name, replace)?;
        change(state, &name, Some(root));
        Ok(())
    }

    /// Interfaces requested by each registered root. No activation code runs here.
    pub fn peer_requirements(&self) -> BTreeMap<String, &'static [crate::PeerDependency]> {
        lock(&self.state).current.roots.iter()
            .filter(|(_, root)| !root.needs.is_empty())
            .map(|(name, root)| (name.clone(), root.needs)).collect()
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn peer_root(&self, name: &str) -> io::Result<Arc<Server>> {
        let (root, runtime) = {
            let state = lock(&self.state);
            let root = state.current.roots.get(name).cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("missing peer {name}")))?;
            (root, state.running.clone().unwrap_or_default())
        };
        root.get(&runtime).cloned()
    }

    /// Withdraw a root and all its descendants. Existing calls retain their handlers.
    pub fn remove(&self, name: &str) -> io::Result<()> {
        check_name(name)?;
        let state = lock(&self.state);
        check_exists(&state.current, name, true)?;
        change(state, name, None);
        Ok(())
    }

    /// Build a server that follows this handle. Configure transport-wide
    /// grant authorization and exact trusted forwarders on the returned server.
    pub fn server(&self) -> Server {
        Server::live(self.clone())
    }
}

impl LiveRoutes for Activations {
    fn bind_runtime(&self) -> io::Result<()> {
        let (generation, runtime) = {
            let mut state = lock(&self.state);
            let runtime = state.running.get_or_insert_with(Runtime::here).clone();
            (state.current.clone(), runtime)
        };
        for root in generation.roots.values() {
            root.get(&runtime)?;
        }
        Ok(())
    }

    fn routes(&self) -> io::Result<Arc<Server>> {
        let (generation, runtime) = {
            let state = lock(&self.state);
            (
                state.current.clone(),
                state.running.clone().unwrap_or_default(),
            )
        };
        if let Some(routes) = generation.routes.get() {
            return Ok(routes.clone());
        }
        let mut routes = Server::new();
        for root in generation.roots.values() {
            routes.extend_routes(root.get(&runtime)?);
        }
        Ok(generation.routes.get_or_init(|| Arc::new(routes)).clone())
    }
}

fn check_name(name: &str) -> io::Result<()> {
    if valid_name(name) && !name.starts_with('_') {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "expected one public activation namespace",
    ))
}

fn check_exists(generation: &Generation, name: &str, expected: bool) -> io::Result<()> {
    if generation.roots.contains_key(name) == expected {
        return Ok(());
    }
    let kind = if expected {
        io::ErrorKind::NotFound
    } else {
        io::ErrorKind::AlreadyExists
    };
    Err(io::Error::new(kind, format!("activation {name}")))
}

fn change(mut state: std::sync::MutexGuard<'_, State>, name: &str, root: Option<Arc<Root>>) {
    let mut roots = state.current.roots.clone();
    if let Some(root) = root {
        roots.insert(name.to_owned(), root);
    } else {
        roots.remove(name);
    }
    let next = Arc::new(Generation {
        roots,
        routes: OnceLock::new(),
    });
    let old = std::mem::replace(&mut state.current, next);
    drop(state);
    // A staged activation may run arbitrary Drop code, including registry access.
    drop(old);
}
