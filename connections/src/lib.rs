//! Services connected to an application while it runs.
//!
//! [`Control`] holds the application's live activations and its own key.
//! [`Control::activation`] serves `connections` to authorized callers, and
//! [`Control::dial_in`] listens for services that only dial out. Each service
//! is served at an ordinary top-level name, and each call to it is forwarded
//! as its caller's, for the service to decide.

mod fit;

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use futures::future::BoxFuture;
use plexus::tls::{Dial, Identity, Listen};
use plexus::{Activations, Caller, Connection, Failure, Passed, Place, Raw, Remote, Server, peer};
use plexus_ir::Ir;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

pub use connections::{Connections, ConnectionsError, Service, State};

const HANDSHAKE: Duration = Duration::from_secs(10);
/// What an application answers a service that dials in: no methods at all.
const HOST: &str = "plexus-connections/1";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[plexus::activation]
pub mod connections {
    use plexus::Json;

    /// A service held here.
    pub struct Service {
        pub name: String,
        /// The key it must prove.
        pub key: String,
        /// Where it is dialed. Absent for one that dials in.
        pub url: Option<String>,
        pub state: State,
    }

    pub enum State {
        Up,
        /// It may dial in, and is not connected now.
        Waiting,
        /// It dialed in and its interface did not fit.
        Refused(String),
        /// Its connection ended. `replace` dials it again.
        Down,
    }

    pub enum ConnectionsError {
        Invalid(String),
        /// The name is already served.
        Taken(String),
        /// This name was not connected here.
        NotManaged(String),
        Unreachable(String),
        /// What is missing from its interface, or differs.
        DoesNotFit(Vec<String>),
    }

    pub struct Connections {
        pub(super) control: super::Control,
    }

    roles! {
        groups read, write;

        viewer   = read;
        operator = viewer + write;
    }

    impl Connections {
        /// Dial a service and serve it at `name`. `at` is its place there,
        /// `name` unless given. With an interface, it must fit.
        #[group(write)]
        pub async fn connect(&self, name: String, url: String, key: String, at: Option<String>, interface: Option<Json>) -> Result<(), ConnectionsError> {
            self.control.dial(name, url, key, at, interface, false).await
        }

        /// Let the service holding `key` dial in and be served at `name`,
        /// each time it fits the interface (an IR, as `_ir` answers it).
        #[group(write)]
        pub async fn accept(&self, name: String, key: String, interface: Json, at: Option<String>) -> Result<(), ConnectionsError> {
            self.control.admit(name, key, interface, at).await
        }

        /// Dial another service and serve it at a name already connected.
        /// Streams open on the old one continue.
        #[group(write)]
        pub async fn replace(&self, name: String, url: String, key: String, at: Option<String>, interface: Option<Json>) -> Result<(), ConnectionsError> {
            self.control.dial(name, url, key, at, interface, true).await
        }

        /// Stop serving a connected service. Its streams already open continue.
        #[group(write)]
        pub async fn remove(&self, name: String) -> Result<(), ConnectionsError> {
            self.control.remove(name).await
        }

        /// Every service connected or allowed to dial in.
        #[group(read)]
        pub fn list(&self) -> Vec<Service> {
            self.control.list()
        }
    }
}

enum Link {
    Waiting,
    Down,
    Refused(String),
    Up(Connection, u64),
}

/// The connection served at one name. Its interface and place are fixed.
struct Slot {
    key: String,
    at: String,
    url: Option<String>,
    interface: Option<Ir>,
    link: Mutex<Link>,
}

impl Slot {
    fn ended(&self, generation: u64) {
        let mut link = lock(&self.link);
        if matches!(&*link, Link::Up(_, current) if *current == generation) {
            *link = if self.url.is_some() { Link::Down } else { Link::Waiting };
        }
    }
}

struct Proxy(Arc<Slot>);

impl Proxy {
    fn remote(&self) -> Result<Remote, Failure> {
        match &*lock(&self.0.link) {
            Link::Up(conn, _) => Ok(Remote::new(conn.clone(), &self.0.at).for_caller()),
            _ => Err(plexus::fail("unavailable", "the service is not connected", ())),
        }
    }
}

impl plexus::Activation for Proxy {
    fn pass(&self, method: &str, params: Option<Raw>) -> Passed {
        self.pass_call(None, method, params, None, None).unwrap_or_else(Passed::failed)
    }
    fn pass_call(&self, keys: Option<&str>, method: &str, params: Option<Raw>, caller: Option<&Caller>, input: Option<plexus::RawInput>) -> Result<Passed, Failure> {
        self.remote()?.pass_call(keys, method, params, caller, input)
    }
    fn tree(&self, at: &str) -> BoxFuture<'static, Result<Vec<Place>, Failure>> {
        match self.remote() {
            Ok(remote) => {
                let tree = remote.tree(at);
                Box::pin(async move {
                    timeout(HANDSHAKE, tree)
                        .await
                        .unwrap_or_else(|_| Err(plexus::fail("unavailable", "the service did not answer", ())))
                })
            }
            Err(e) => Box::pin(async { Err(e) }),
        }
    }
}

struct Inner {
    roots: Activations,
    me: Identity,
    slots: Mutex<BTreeMap<String, Arc<Slot>>>,
    /// One change at a time.
    changing: tokio::sync::Mutex<()>,
    generation: std::sync::atomic::AtomicU64,
}

/// The host's handle. Clones share it.
#[derive(Clone)]
pub struct Control(Arc<Inner>);

impl Control {
    /// Manage `roots`, dialing and answering with `me`.
    pub fn new(roots: Activations, me: Identity) -> Control {
        Control(Arc::new(Inner {
            roots,
            me,
            slots: Mutex::default(),
            changing: tokio::sync::Mutex::new(()),
            generation: 1.into(),
        }))
    }

    /// The activation to register, served at `connections`. Every method declares
    /// a grant, so with no policy on the server nobody can call it.
    pub fn activation(&self) -> Connections {
        Connections { control: self.clone() }
    }

    pub fn list(&self) -> Vec<Service> {
        lock(&self.0.slots)
            .iter()
            .map(|(name, slot)| Service {
                name: name.clone(),
                key: slot.key.clone(),
                url: slot.url.clone(),
                state: match &*lock(&slot.link) {
                    Link::Up(..) => State::Up,
                    Link::Waiting => State::Waiting,
                    Link::Down => State::Down,
                    Link::Refused(why) => State::Refused(why.clone()),
                },
            })
            .collect()
    }

    fn next(&self) -> u64 {
        self.0.generation.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }

    fn may_change(&self, name: &str, replace: bool) -> Result<(), ConnectionsError> {
        match (replace, lock(&self.0.slots).contains_key(name)) {
            (true, false) => Err(ConnectionsError::NotManaged(name.into())),
            (false, true) => Err(ConnectionsError::Taken(name.into())),
            _ => Ok(()),
        }
    }

    fn install(&self, name: String, slot: Arc<Slot>, replace: bool) -> Result<(), ConnectionsError> {
        let entry = plexus::hold(name.clone(), Proxy(slot.clone()));
        let done = if replace { self.0.roots.replace(entry) } else { self.0.roots.insert(entry) };
        done.map_err(|e| match e.kind() {
            io::ErrorKind::AlreadyExists => ConnectionsError::Taken(name.clone()),
            io::ErrorKind::NotFound => ConnectionsError::NotManaged(name.clone()),
            _ => ConnectionsError::Invalid(e.to_string()),
        })?;
        lock(&self.0.slots).insert(name, slot);
        Ok(())
    }

    async fn dial(&self, name: String, url: String, key: String, at: Option<String>, interface: Option<plexus::Json>, replace: bool) -> Result<(), ConnectionsError> {
        let at = place(at, &name)?;
        let interface = interface.map(|i| fit::read(&i.0)).transpose().map_err(ConnectionsError::Invalid)?;
        let dial = Dial::new(&self.0.me, &key).map_err(|e| ConnectionsError::Invalid(e.to_string()))?;
        let _one = self.0.changing.lock().await;
        self.may_change(&name, replace)?;
        let unreachable = |e: io::Error| ConnectionsError::Unreachable(e.to_string());
        let (conn, driver) = timeout(HANDSHAKE, async {
            let (channel, _) = dial.connect(&url).await.map_err(unreachable)?;
            let (conn, driver) = Connection::new(channel, None);
            let mut driver = Box::pin(driver);
            tokio::select! {
                end = &mut driver => return Err(unreachable(end.err().unwrap_or_else(|| io::Error::other("the connection closed")))),
                checked = check(&conn, &at, interface.as_ref()) => checked?,
            }
            Ok((conn, driver))
        })
        .await
        .map_err(|_| ConnectionsError::Unreachable("timed out".into()))??;
        let generation = self.next();
        let slot = Arc::new(Slot { key, at, url: Some(url), interface, link: Mutex::new(Link::Up(conn, generation)) });
        self.install(name, slot.clone(), replace)?;
        // The task must not keep a replaced slot, whose connection would then never end.
        let slot = Arc::downgrade(&slot);
        tokio::spawn(async move {
            let _ = driver.await;
            if let Some(slot) = slot.upgrade() {
                slot.ended(generation);
            }
        });
        Ok(())
    }

    async fn admit(&self, name: String, key: String, interface: plexus::Json, at: Option<String>) -> Result<(), ConnectionsError> {
        let at = place(at, &name)?;
        let interface = fit::read(&interface.0).map_err(ConnectionsError::Invalid)?;
        Listen::new(&self.0.me, [key.as_str()]).map_err(|e| ConnectionsError::Invalid(e.to_string()))?;
        let _one = self.0.changing.lock().await;
        self.may_change(&name, false)?;
        if self.awaited(&key).is_some() {
            return Err(ConnectionsError::Taken(key));
        }
        let slot = Slot { key, at, url: None, interface: Some(interface), link: Mutex::new(Link::Waiting) };
        self.install(name, Arc::new(slot), false)
    }

    async fn remove(&self, name: String) -> Result<(), ConnectionsError> {
        let _one = self.0.changing.lock().await;
        self.may_change(&name, true)?;
        // The slot goes first, so a dial-in under way finds its key gone.
        lock(&self.0.slots).remove(&name);
        self.0.roots.remove(&name).map_err(|e| ConnectionsError::Invalid(e.to_string()))
    }

    fn awaited(&self, key: &str) -> Option<Arc<Slot>> {
        lock(&self.0.slots).values().find(|s| s.url.is_none() && s.key == key).cloned()
    }

    /// Take services dialing in on `tcp`. Only a key `accept` named gets past
    /// the handshake, and it can call nothing here.
    pub async fn dial_in(&self, tcp: TcpListener) -> io::Result<()> {
        let mut server = Server::new();
        server.hello(HOST);
        let server = Arc::new(server);
        let pending = Arc::new(Semaphore::new(32));
        loop {
            let stream = match tcp.accept().await {
                Ok((stream, _)) => stream,
                Err(_) => {
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };
            let Ok(permit) = pending.clone().try_acquire_owned() else { continue };
            let (control, server) = (self.clone(), server.clone());
            tokio::spawn(async move {
                let bound = timeout(HANDSHAKE, control.bind(stream, server)).await;
                drop(permit);
                if let Ok(Ok((slot, generation, driver))) = bound {
                    let _ = driver.await;
                    if let Some(slot) = slot.upgrade() {
                        slot.ended(generation);
                    }
                }
            });
        }
    }

    async fn bind(&self, stream: tokio::net::TcpStream, server: Arc<Server>) -> io::Result<(std::sync::Weak<Slot>, u64, BoxFuture<'static, io::Result<()>>)> {
        let keys: Vec<String> = lock(&self.0.slots).values().filter(|s| s.url.is_none()).map(|s| s.key.clone()).collect();
        let listen = Listen::new(&self.0.me, keys.iter().map(String::as_str))?;
        let (channel, key) = listen.accept(stream).await?;
        let gone = || io::Error::new(io::ErrorKind::PermissionDenied, "this key may no longer dial in");
        let slot = self.awaited(&key).ok_or_else(gone)?;
        let (conn, _, driver) = peer::accept(channel, Caller::new(key.clone()), server).await?;
        let mut driver: BoxFuture<'static, _> = Box::pin(driver);
        let checked = tokio::select! {
            end = &mut driver => return Err(end.err().unwrap_or_else(|| io::ErrorKind::ConnectionReset.into())),
            checked = check(&conn, &slot.at, slot.interface.as_ref()) => checked,
        };
        let slots = lock(&self.0.slots);
        if !slots.values().any(|s| Arc::ptr_eq(s, &slot)) {
            return Err(gone());
        }
        let mut link = lock(&slot.link);
        if let Err(error) = checked {
            let why = match error {
                ConnectionsError::DoesNotFit(misses) => misses.join("; "),
                ConnectionsError::Unreachable(why) => why,
                _ => "its interface could not be read".into(),
            };
            // A connection that fits stays. This one is let go.
            if !matches!(*link, Link::Up(..)) {
                *link = Link::Refused(why.clone());
            }
            return Err(io::Error::new(io::ErrorKind::InvalidData, why));
        }
        // The same key connecting again takes over, so one half-dead
        // connection can't keep a service out.
        let generation = self.next();
        *link = Link::Up(conn, generation);
        drop(link);
        drop(slots);
        Ok((Arc::downgrade(&slot), generation, driver))
    }
}

fn place(at: Option<String>, name: &str) -> Result<String, ConnectionsError> {
    let at = at.unwrap_or_else(|| name.to_owned());
    let ok = at.split('.').all(|part| {
        !part.is_empty() && !part.starts_with('_') && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    });
    if ok { Ok(at) } else { Err(ConnectionsError::Invalid(format!("{at} is not a place"))) }
}

/// It must describe itself at its place, and fit the interface if there is one.
async fn check(conn: &Connection, at: &str, interface: Option<&Ir>) -> Result<(), ConnectionsError> {
    let raw = conn
        .call(&format!("{at}._ir"), ())
        .await
        .map_err(|e| ConnectionsError::Unreachable(format!("{at}: {e}")))?;
    let offered = Ir::read_lenient(raw.get()).map_err(|e| ConnectionsError::Invalid(format!("its description: {}", e.0)))?.ir;
    let misses = interface.map(|wanted| fit::misses(wanted, &offered)).unwrap_or_default();
    if misses.is_empty() { Ok(()) } else { Err(ConnectionsError::DoesNotFit(misses)) }
}

/// Dial an application and offer `server` to it, again each time the
/// connection ends. `home` is the key the application must prove. For its
/// callers to reach a method here, trust `home` to forward it.
pub fn offer(me: &Identity, url: &str, home: &str, server: Arc<Server>) -> io::Result<impl Future<Output = ()> + Send + 'static + use<>> {
    let dial = Dial::new(me, home)?;
    let url = url.to_owned();
    Ok(async move {
        let mut retry = Duration::from_millis(150);
        loop {
            let shake = async {
                let (channel, key) = dial.connect(&url).await?;
                peer::connect(channel, peer::Side::Dial, Caller::new(key), server.clone(), HOST).await
            };
            if let Ok(Ok((conn, driver))) = timeout(HANDSHAKE, shake).await {
                let began = tokio::time::Instant::now();
                let _ = driver.await;
                drop(conn);
                // A connection refused at once is not a reason to hurry.
                if began.elapsed() > HANDSHAKE {
                    retry = Duration::from_millis(150);
                }
            }
            sleep(retry).await;
            retry = (retry * 2).min(Duration::from_secs(5));
        }
    })
}
