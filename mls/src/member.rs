//! The opening end, written in Rust to the records the page sends
//! (`simple-relay/browser/channel.ts`): a key that is a member of a
//! destination's group sends to the inbox and watches the outbox.
//!
//! Only a record the group's committer (the machine) sealed is read; any
//! other member's, the relay's additions and replays are passed over. Like
//! the page, a call open when the session ends fails as outcome unknown and
//! is never sent again.
use crate::{
    flow::Flow,
    principal,
    state::{Received, State},
    wire::{self, Id, Packet},
};
use futures::{
    StreamExt,
    future::BoxFuture,
    stream::BoxStream,
};
use plexus::{
    Connection, Link, PeerInterface, Side, Transport,
    tls::{Dial, Identity},
};
use simple_relay::{
    clients,
    outbox::Outbox,
    simple_relay::SimpleRelay,
};
use std::{future::Future, io, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedMutexGuard, oneshot},
    time::{Instant, sleep_until},
};

/// What the member reaches the relay through: `simple_relay`'s typed
/// clients (`Member::open`), or a relay of the caller's own (a test's).
pub trait Relay: Send + Sync + 'static {
    /// Append `sealed` to the destination's inbox; the offset it was kept at.
    fn send(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>>;
    /// The destination's outbox strictly after `after`, then each entry as
    /// it is kept; or where it now begins, when retention passed `after`.
    fn watch(&self, after: u64) -> BoxFuture<'_, io::Result<Watched>>;
    /// Whether the machine is connected to the relay now.
    fn connected(&self) -> BoxFuture<'_, io::Result<bool>>;
}

/// What `Relay::watch` answers.
pub enum Watched {
    /// Each entry: its offset and its bytes.
    Entries(BoxStream<'static, io::Result<(u64, Vec<u8>)>>),
    /// Everything before `first` is gone.
    Gap { first: u64 },
}

/// How long the member waits, as the page does.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// For the machine's acceptance (operation 2). 15 s.
    pub handshake: Duration,
    /// For the receipt of the oldest entry posted. 15 s.
    pub receipt: Duration,
    /// Between asking the relay whether the machine is connected. 2 s.
    pub probe: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            handshake: Duration::from_secs(15),
            receipt: Duration::from_secs(15),
            probe: Duration::from_secs(2),
        }
    }
}

/// The opening end: a key that is a member of a destination's group.
#[derive(Clone)]
pub struct Member {
    state: Arc<State>,
    relay: Arc<dyn Relay>,
    timing: Timing,
    me: plexus_mls_endpoint::Member,
    machine: [u8; 32],
    /// One reader of the outbox cursor at a time: held by a live session.
    reader: Arc<tokio::sync::Mutex<()>>,
    /// One poster at a time: what the owner queued goes before the record.
    posting: Arc<tokio::sync::Mutex<()>>,
}

impl Member {
    /// The member over `state` (its joined group: `State::open`), reaching the relay at `relay_url` (pinned `relay_pin`, its public
    /// `wss://` listener) signed in as `person`, whose destination
    /// `destination` is. Each session dials the relay afresh.
    pub fn open(
        state: State,
        relay_url: &str,
        relay_pin: &str,
        person: &Identity,
        destination: &str,
    ) -> io::Result<Member> {
        if !plexus::ContextKeys::valid_value(destination) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an addressable destination name",
            ));
        }
        let relay = SimpleRelayClient {
            dial: Dial::new(person, relay_pin)?,
            url: relay_url.to_owned(),
            user: person.principal().to_owned(),
            destination: destination.to_owned(),
            live: tokio::sync::Mutex::new(None),
        };
        Member::new(state, relay)
    }

    /// The member over `state`, reaching the relay through `relay`.
    pub fn new(state: State, relay: impl Relay) -> io::Result<Member> {
        let key = state.signature_key();
        let members = state.members()?;
        let machine = members
            .first()
            .map(|m| m.signature_key)
            .filter(|k| *k != key)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "this end is its group's committer")
            })?;
        let me = members
            .into_iter()
            .find(|m| m.signature_key == key)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "not a member of its group"))?;
        Ok(Member {
            state: Arc::new(state),
            relay: Arc::new(relay),
            timing: Timing::default(),
            me,
            machine,
            reader: Arc::default(),
            posting: Arc::default(),
        })
    }

    pub fn with_timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    /// This member's principal, as the machine names its caller.
    pub fn principal(&self) -> String {
        principal(&self.me.signature_key)
    }

    /// The machine's principal, as a link names it.
    pub fn machine(&self) -> String {
        principal(&self.machine)
    }

    /// The group and the outbox cursor.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// A session to the machine, as a link whose principal is the machine's
    /// key. It is up once the machine has accepted it (operation 2), and
    /// ends on operation 4, a gap, a receipt overdue, the machine
    /// disconnected from the relay, or this member removed.
    pub async fn connect(&self) -> io::Result<Link> {
        let reader = self.reader.clone().lock_owned().await;
        let entries = loop {
            match self.relay.watch(self.state.position()?).await? {
                Watched::Entries(entries) => break entries,
                Watched::Gap { first } => {
                    if self.state.gap(first)?.is_none() {
                        return Err(io::Error::other("the relay answered a gap behind the cursor"));
                    }
                }
            }
        };
        let nonce = wire::random_id()?;
        let open = wire::open(&nonce, &self.me.signature_key, &self.me.identity);
        self.relay.send(self.state.seal(&open)?).await?;
        let (up, link) = oneshot::channel();
        let session = Session {
            member: self.clone(),
            nonce,
            flow: None,
            up: Some(up),
            _reader: reader,
        };
        tokio::spawn(session.run(entries));
        link.await
            .map_err(|_| io::Error::other("the session ended before it was up"))?
    }
}

impl Member {
    async fn post(&self, record: &[u8]) -> io::Result<u64> {
        let _posting = self.posting.lock().await;
        loop {
            self.send_queued().await?;
            match self.state.seal(record) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                sealed => return self.relay.send(sealed?).await,
            }
        }
    }

    /// Post, in order, what this member's owner queued (`State::with`: a
    /// text message, say). A session's records do it first; this does it
    /// with no session.
    pub async fn post_queued(&self) -> io::Result<()> {
        let _posting = self.posting.lock().await;
        self.send_queued().await
    }

    async fn send_queued(&self) -> io::Result<()> {
        while let Some((seq, bytes)) = self.state.next_queued()? {
            self.relay.send(bytes).await?;
            self.state.posted(seq)?;
        }
        Ok(())
    }
}

impl Transport for Member {
    fn link(&self) -> Pin<Box<dyn Future<Output = io::Result<Link>> + Send + '_>> {
        Box::pin(self.connect())
    }
}

struct Session {
    member: Member,
    nonce: Id,
    flow: Option<Flow>,
    up: Option<oneshot::Sender<io::Result<Link>>>,
    _reader: OwnedMutexGuard<()>,
}

/// Why a session ended.
fn ended(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, format!("local call outcome unknown ({reason})"))
}

impl Session {
    async fn run(mut self, mut entries: BoxStream<'static, io::Result<(u64, Vec<u8>)>>) {
        let reason = self.serve(&mut entries).await;
        // The link ends with the flow: every call open on it fails.
        self.flow = None;
        if let Some(up) = self.up.take() {
            let _ = up.send(Err(ended(&reason)));
        }
    }

    /// Serve the session until it ends; why it did.
    async fn serve(&mut self, entries: &mut BoxStream<'static, io::Result<(u64, Vec<u8>)>>) -> String {
        let timing = self.member.timing;
        let handshake = Instant::now() + timing.handshake;
        let mut probe = Instant::now() + timing.probe;
        loop {
            let receipt = self
                .flow
                .as_ref()
                .and_then(Flow::oldest)
                .map(|at| Instant::from_std(at) + timing.receipt);
            tokio::select! {
                entry = entries.next() => match entry {
                    None => return "outbox watch ended".into(),
                    Some(Err(e)) => return e.to_string(),
                    Some(Ok((offset, sealed))) => match self.entry(offset, &sealed).await {
                        Ok(None) => {}
                        Ok(Some(reason)) => return reason,
                        Err(e) => return e.to_string(),
                    },
                },
                chunk = async {
                    match &mut self.flow {
                        Some(flow) => flow.next_chunk().await,
                        None => futures::future::pending().await,
                    }
                } => match chunk {
                    Ok(record) => match self.member.post(&record).await {
                        Ok(offset) => {
                            if let Some(flow) = &mut self.flow {
                                flow.posted(offset, record.len());
                            }
                        }
                        Err(e) => return e.to_string(),
                    },
                    // The runtime let go of the link: ask the machine to end it.
                    Err(_) => {
                        let id = self.flow.as_ref().expect("live").id;
                        let _ = self.member.post(&wire::envelope(wire::CLOSE, &id, &[])).await;
                        return "the member closed the channel".into();
                    }
                },
                () = sleep_until(handshake), if self.flow.is_none() => {
                    return "channel handshake timed out".into();
                }
                () = sleep_until(receipt.unwrap_or(handshake)), if receipt.is_some() => {
                    return "inbox receipt timed out".into();
                }
                () = sleep_until(probe) => {
                    match self.member.relay.connected().await {
                        Ok(true) => probe = Instant::now() + timing.probe,
                        Ok(false) => return "the machine is not connected to the relay".into(),
                        Err(e) => return e.to_string(),
                    }
                }
            }
        }
    }

    /// One outbox entry. `Some(reason)` when it ends the session.
    async fn entry(&mut self, offset: u64, sealed: &[u8]) -> io::Result<Option<String>> {
        let state = &self.member.state;
        let position = state.position()?;
        if offset > position + 1 {
            // Retention passed entries this member never read.
            state.gap(offset)?;
            if self.flow.is_some() {
                return Ok(Some(format!("outbox entries {} through {} expired", position + 1, offset - 1)));
            }
        }
        let opened = match state.receive(offset, sealed, true)? {
            Received::Opened(opened) => opened,
            Received::Committed => {
                let me = self.member.me.signature_key;
                let still = state
                    .members()
                    .is_ok_and(|members| members.iter().any(|m| m.signature_key == me));
                return Ok((!still).then(|| "this member was removed by the machine".into()));
            }
            Received::Kept | Received::Unexpected | Received::Other => return Ok(None),
        };
        // Only the machine speaks to a member: another member's record, or
        // one the relay moved here from the inbox, is passed over.
        if opened.sender.signature_key != self.member.machine {
            return Ok(None);
        }
        let Some(packet) = wire::decode(&opened.plaintext) else {
            return Ok(None);
        };
        let Some(flow) = &mut self.flow else {
            if let Packet::Ready { nonce, id } = packet
                && nonce == self.nonce
            {
                let (near, far) = plexus::pair();
                self.flow = Some(Flow::new(id, near));
                // Older machines ignore the offer and keep sending single fragments.
                self.member.post(&wire::envelope(wire::WINDOW, &id, &[])).await?;
                if let Some(up) = self.up.take() {
                    let _ = up.send(Ok(Link {
                        channel: far.with_group_mls(&self.member.machine()),
                        principal: self.member.machine(),
                        side: Side::Dial,
                    }));
                }
            }
            return Ok(None);
        };
        let id = flow.id;
        match packet {
            Packet::Window(of) if of == id => flow.window = true,
            Packet::Ended(of) if of == id => return Ok(Some("the machine ended the session".into())),
            Packet::Ack(of, receipt) if of == id => {
                if !flow.acknowledge(receipt) {
                    return Ok(Some("incorrect inbox receipt".into()));
                }
            }
            Packet::Data(of, frames) if of == id => {
                if let Err(e) = flow.input(frames).await {
                    return Ok(Some(e.to_string()));
                }
                // The entry and the cursor are kept: its receipt can go.
                self.member.post(&wire::ack(&id, offset)).await?;
            }
            _ => {}
        }
        Ok(None)
    }
}

/// `simple_relay` reached with its typed clients, over a pinned `wss://`
/// connection dialed for each session.
struct SimpleRelayClient {
    dial: Dial,
    url: String,
    user: String,
    destination: String,
    live: tokio::sync::Mutex<Option<Clients>>,
}

struct Clients {
    _conn: Connection,
    relay: <SimpleRelay as PeerInterface>::Client,
    outbox: <Outbox as PeerInterface>::Client,
}

impl SimpleRelayClient {
    async fn clients<T>(&self, call: impl AsyncFnOnce(&Clients) -> T) -> io::Result<T> {
        let live = self.live.lock().await;
        let clients = live
            .as_ref()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?;
        Ok(call(clients).await)
    }
}

fn failed(error: plexus::Error) -> io::Error {
    io::Error::other(error.to_string())
}

impl Relay for SimpleRelayClient {
    fn send(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async move {
            self.clients(async |c| c.relay.send(self.destination.clone(), sealed).await)
                .await?
                .map_err(failed)
        })
    }

    fn watch(&self, after: u64) -> BoxFuture<'_, io::Result<Watched>> {
        Box::pin(async move {
            let (channel, _) = self.dial.connect(&self.url).await?;
            let (conn, driver) = Connection::new(channel, None);
            tokio::spawn(driver);
            let clients = Clients {
                relay: clients::relay(&conn),
                outbox: clients::outbox(&conn, &self.user, &self.destination)
                    .map_err(|f| io::Error::other(format!("{f:?}")))?,
                _conn: conn,
            };
            let entries = match clients.outbox.watch(after) {
                Ok(entries) => entries,
                Err(e) => {
                    if let Some(first) = gap_of(&e) {
                        return Ok(Watched::Gap { first });
                    }
                    return Err(failed(e));
                }
            };
            *self.live.lock().await = Some(clients);
            Ok(Watched::Entries(
                entries
                    .map(|entry| {
                        entry
                            .map(|e| (e.offset, e.sealed.to_vec()))
                            .map_err(failed)
                    })
                    .boxed(),
            ))
        })
    }

    fn connected(&self) -> BoxFuture<'_, io::Result<bool>> {
        Box::pin(async move {
            let page = self
                .clients(async |c| {
                    c.relay
                        .find(Some(self.user.clone()), Some(self.destination.clone()), None, 1)
                        .await
                })
                .await?
                .map_err(failed)?;
            Ok(page.items.first().is_some_and(|d| d.connected))
        })
    }
}

fn gap_of(error: &plexus::Error) -> Option<u64> {
    if error.code() != Some("gap") {
        return None;
    }
    let data: serde_json::Value = serde_json::from_str(error.data()?).ok()?;
    data["first"].as_u64().or_else(|| data["val"]["first"].as_u64())
}
