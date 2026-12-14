//! What both suites share: a group enrolled with the endpoint directly (the
//! enrolment is not plexus-mls's), and the activations the members call.
#![allow(dead_code)]
use plexus::{Caller, Connection, Link, Server};
use plexus_mls::{Machine, State, endpoint::Endpoint};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
};

pub const DESTINATION: &[u8] = b"laptop";

/// A machine's group with one member per name, every one at the latest
/// epoch, nothing left in any outgoing queue. The machine's endpoint first.
pub fn group(names: &[&str]) -> (Endpoint, Vec<Endpoint>) {
    group_of(
        names
            .iter()
            .map(|name| Endpoint::new(name.as_bytes()).unwrap())
            .collect(),
        names,
    )
}

/// `group`, its members' endpoints given (one made from a key, say).
pub fn group_of(given: Vec<Endpoint>, names: &[&str]) -> (Endpoint, Vec<Endpoint>) {
    let mut machine = Endpoint::new(b"relay").unwrap();
    machine.create_group(DESTINATION).unwrap();
    let mut members: Vec<Endpoint> = Vec::new();
    for (name, mut member) in names.iter().zip(given) {
        let (welcome, commit) = machine
            .add(
                name.as_bytes(),
                &member.signature_key(),
                &member.key_package().unwrap(),
            )
            .unwrap();
        for earlier in &mut members {
            earlier.apply_commit(&commit).unwrap();
        }
        member
            .join_destination(DESTINATION, b"relay", &machine.signature_key(), &welcome)
            .unwrap();
        members.push(member);
    }
    while let Some(out) = machine.next_outgoing().cloned() {
        machine.acknowledge(&out.bytes).unwrap();
    }
    (machine, members)
}

pub fn keep(dir: &Path, name: &str, endpoint: &Endpoint) -> State {
    State::create(&dir.join(name), endpoint).unwrap()
}

/// Counts what reached the machine: a call that dispatched is counted.
#[derive(Clone, Default)]
pub struct Counts {
    pub who: Arc<AtomicU32>,
    pub hang: Arc<AtomicU32>,
    pub writes: Arc<AtomicU32>,
    pub dropped: Arc<AtomicU32>,
}

pub struct Dropped(pub Arc<AtomicU32>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[plexus::activation]
pub mod echo {
    use super::{Counts, Dropped};
    use futures::{Stream, StreamExt};
    use plexus::Caller;
    use std::sync::atomic::Ordering;

    roles! { groups change; writer = change; }
    pub struct Echo {
        counts: Counts,
    }

    impl Echo {
        pub fn new(counts: Counts) -> Self {
            Self { counts }
        }

        /// The caller as the server reads it: principal, peer, forwarded.
        #[public]
        pub fn who(&self, caller: &Caller) -> (String, String, bool) {
            self.counts.who.fetch_add(1, Ordering::SeqCst);
            (
                caller.principal().to_owned(),
                caller.peer().to_owned(),
                caller.forwarded(),
            )
        }

        #[public]
        pub fn say(&self, text: String) -> String {
            text
        }

        /// Counted, then never answers.
        #[public]
        pub async fn hang(&self) -> u32 {
            self.counts.hang.fetch_add(1, Ordering::SeqCst);
            futures::future::pending().await
        }

        #[public]
        pub fn hangs(&self) -> u32 {
            self.counts.hang.load(Ordering::SeqCst)
        }

        /// Behind the grant `writer`.
        #[group(change)]
        pub fn write(&self, caller: &Caller) -> String {
            self.counts.writes.fetch_add(1, Ordering::SeqCst);
            caller.principal().to_owned()
        }

        /// 0 to `to`, not counting `to`.
        #[public]
        pub fn count(&self, to: u64) -> impl Stream<Item = u64> {
            futures::stream::iter(0..to)
        }

        /// Readings for as long as they are read; its end is counted.
        #[public]
        pub fn tick(&self) -> impl Stream<Item = u64> {
            let watched = Dropped(self.counts.dropped.clone());
            futures::stream::iter(0..).map(move |n| {
                let _ = &watched;
                n
            })
        }
    }
}

/// The machine's server: `echo`, `write` granted to `writer` alone.
pub fn echo_server(counts: &Counts, writer: Option<String>) -> Arc<Server> {
    let mut server = Server::new();
    echo::serve(echo::Echo::new(counts.clone()), &mut server, "echo");
    server.authorize_grants(move |caller, _, roles| {
        !roles.contains(&"writer") || Some(caller.principal()) == writer.as_deref()
    });
    Arc::new(server)
}

/// Serve every session the machine accepts; each principal handed, in order.
pub fn serve_all(
    machine: &Machine,
    server: Arc<Server>,
) -> (tokio::task::JoinHandle<()>, tokio::sync::mpsc::UnboundedReceiver<String>) {
    let (tell, handed) = tokio::sync::mpsc::unbounded_channel();
    let machine = machine.clone();
    let task = tokio::spawn(async move {
        while let Ok(link) = machine.accept().await {
            let _ = tell.send(link.principal.clone());
            tokio::spawn(server.serve_as(link.channel, Caller::new(link.principal)));
        }
    });
    (task, handed)
}

/// A client over a link.
pub fn client(link: Link) -> Connection {
    let (conn, driver) = Connection::new(link.channel, None);
    tokio::spawn(driver);
    conn
}

pub async fn who(conn: &Connection) -> (String, String, bool) {
    serde_json::from_str(conn.call("echo.who", ()).await.unwrap().get()).unwrap()
}

#[plexus::activation]
pub mod kiln {
    use super::studio::Studio;
    use plexus::{Caller, Peer};
    pub struct Kiln;
    impl Kiln {
        pub fn fire(&self, degrees: u32, caller: &Caller) -> String {
            format!("{degrees} degrees for {}", caller.principal())
        }
        /// Calls back: who the studio says called it.
        pub async fn ask(&self, studio: Peer<Studio>) -> Result<String, String> {
            studio.who().await.map_err(|e| e.to_string())
        }
    }
}

#[plexus::activation]
pub mod studio {
    use super::kiln::Kiln;
    use plexus::{Caller, Peer};
    pub struct Studio;
    impl Studio {
        pub async fn fire(&self, kiln: Peer<Kiln>, degrees: u32) -> Result<String, String> {
            kiln.fire(degrees).await.map_err(|e| e.to_string())
        }
        pub fn who(&self, caller: &Caller) -> String {
            caller.principal().to_owned()
        }
    }
}

/// A host's own caller, for a call into it.
pub fn rpc(host: &plexus::RunningPeers) -> Connection {
    let (a, b) = plexus::pair();
    tokio::spawn(host.server().serve_as(b, Caller::new("user:ada")));
    let (conn, driver) = Connection::new(a, None);
    tokio::spawn(driver);
    conn
}

pub async fn text(conn: &Connection, method: &str, params: serde_json::Value) -> String {
    serde_json::from_str(conn.call(method, params).await.unwrap().get()).unwrap()
}
