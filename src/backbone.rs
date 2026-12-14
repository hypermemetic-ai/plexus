//! The application owns all edges. Each remote sees only its paired root.
//! Resolve that root again at open so compatible replacements stay live.
use crate::{
    Activations, Caller, Connection, Server, Transport,
    bindings::{Bindings, Slot},
    peer_host::{Target, supervise},
    server::LiveRoutes,
};
use std::{collections::BTreeMap, io, sync::Arc};
use tokio::{sync::watch, task::JoinSet};

pub(crate) type Transports = BTreeMap<(String, &'static str), (&'static str, Box<dyn Transport>)>;

pub(crate) type Offer = (String, &'static str, Box<dyn Transport>);

struct View {
    roots: Activations,
    name: String,
    hash: String,
}

impl LiveRoutes for View {
    fn bind_runtime(&self) -> io::Result<()> {
        Ok(())
    }
    fn routes(&self) -> io::Result<Arc<Server>> {
        match self.roots.peer_root(&self.name) {
            Ok(root) if root.interface() == Some(self.hash.as_str()) => Ok(root),
            // Never dispatch to an incompatible replacement. Keep the channel
            // open so restoring a compatible provider recovers on the next call.
            _ => Ok(Arc::new(Server::new())),
        }
    }
}

impl View {
    fn new(roots: &Activations, name: &str) -> io::Result<Self> {
        let root = roots.peer_root(name)?;
        let hash = root
            .interface()
            .ok_or_else(|| invalid(format!("{name} has no interface")))?;
        Ok(Self {
            roots: roots.clone(),
            name: name.to_owned(),
            hash: hash.to_owned(),
        })
    }

    fn serve(self, host: &Arc<Server>) -> Arc<Server> {
        let hash = self.hash.clone();
        let mut view = Server::live(self);
        view.hello(&hash);
        view.use_host(host);
        Arc::new(view)
    }
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

pub(crate) fn connect(
    roots: &Activations,
    mut host: Server,
    mut transports: Transports,
    offers: Vec<Offer>,
) -> io::Result<(Arc<Server>, JoinSet<()>)> {
    let mut links = Vec::new();
    for (source, needs) in roots.peer_requirements() {
        let mut bindings = Bindings {
            root: source.clone(),
            ..Default::default()
        };
        for &interface in needs {
            let name = interface.namespace;
            if let Some(slot) = bindings.slots.get(name) {
                if slot.interface == interface {
                    continue;
                }
                return Err(invalid(format!(
                    "conflicting interfaces for {source} -> {name}"
                )));
            }
            let live = Arc::new(std::sync::Mutex::new(None));
            let remote = transports.remove(&(source.clone(), name));
            let (view, transport) = match remote {
                Some((expected, transport)) => {
                    if expected != interface.hash {
                        return Err(invalid(format!("wrong interface for {source} -> {name}")));
                    }
                    (View::new(roots, &source)?, Some(transport))
                }
                None => {
                    let view = View::new(roots, name)?;
                    if view.hash != interface.hash {
                        return Err(invalid(format!(
                            "expected {} for {source} -> {name}",
                            interface.hash
                        )));
                    }
                    (view, None)
                }
            };
            bindings.slots.insert(
                name.into(),
                Slot {
                    interface,
                    provider: true,
                    live: live.clone(),
                },
            );
            links.push((
                source.clone(),
                view,
                transport,
                Target {
                    live,
                    hash: interface.hash,
                },
            ));
        }
        host.group.insert(source, Arc::new(bindings));
    }
    if let Some(((source, name), _)) = transports.first_key_value() {
        return Err(invalid(format!("undeclared peer {source} -> {name}")));
    }
    for (name, hash, transport) in offers {
        let view = View::new(roots, &name)?;
        let target = Target {
            hash,
            live: Default::default(),
        };
        links.push((name, view, Some(transport), target));
    }
    let host = Arc::new(host);
    let mut tasks = JoinSet::new();
    for (source, view, transport, target) in links {
        let server = view.serve(&host);
        if let Some(transport) = transport {
            tasks.spawn(supervise(transport, target, server, watch::channel(()).0));
        } else {
            let (client, service) = crate::pair();
            let (connection, driver) = Connection::new(client, Some(target.hash));
            *crate::lock(&target.live) = Some(connection);
            let caller = Caller::new(format!("activation:{source}"));
            tasks.spawn(async move {
                let _ = futures::future::select(
                    Box::pin(driver),
                    Box::pin(server.serve_as(service, caller)),
                )
                .await;
                *crate::lock(&target.live) = None;
            });
        }
    }
    Ok((host, tasks))
}

impl Server {
    /// Snapshot for a host health probe. Calls still resolve their peer at dispatch.
    pub fn peer_connected<T: crate::PeerInterface>(&self, root: &str) -> bool {
        self.group
            .get(root)
            .and_then(|bindings| bindings.slots.get(T::NAMESPACE))
            .is_some_and(|slot| {
                slot.interface == crate::PeerDependency::of::<T>()
                    && crate::lock(&slot.live).is_some()
            })
    }
}
