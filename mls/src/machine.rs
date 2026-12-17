//! The serving end, moved out of `local-relay/src/channel.rs`: a machine that
//! is its group's committer, reading its inbox through the relay's door and
//! posting to its outbox, with any number of members' sessions live at once.
//!
//! Every record is opened (and the group and cursor kept) before anything in
//! it goes on. A record's sender, as MLS authenticated it, must be a current
//! member and, for a session's record, that session's member; else it is
//! dropped. A sender no longer in the roster has its sessions ended.
use crate::{
    flow::Flow,
    principal,
    state::{Received, State},
    wire::{self, Id, Packet},
};
use futures::future::{BoxFuture, LocalBoxFuture};
use plexus::{
    Caller, Link, PeerInterface, Server, Side, Transport,
    peer,
    tls::{Dial, Identity},
};
use plexus_mls_endpoint::{Member as Sealer, Opened};
use simple_relay::{
    door::{RPC_TIMEOUT, door_interface, relay_door::RelayDoor},
    simple_inbox::{self, InboxError, LocalInbox, SimpleInbox},
};
use std::{
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};

/// What the machine posts to its outbox through: the relay's door, or a
/// relay of the caller's own (a test's).
pub trait Door: Send + Sync + 'static {
    /// Append `sealed` to the outbox; the offset it was kept at.
    fn post(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>>;
}

enum Delivery {
    /// A new connection, or a gap: every session ends.
    Reset,
    Kept(u64, Opened),
}

struct Shared {
    state: Arc<State>,
    me: [u8; 32],
    accepted: tokio::sync::Mutex<mpsc::UnboundedReceiver<Link>>,
    hand: mpsc::UnboundedSender<Link>,
    /// A member's sessions go to its `peer` transport when one was made.
    routes: Mutex<HashMap<String, mpsc::UnboundedSender<Link>>>,
}

/// `Machine::open`'s door loop, stopped with the last clone of the machine.
#[derive(Default)]
struct Runner(Mutex<Option<JoinHandle<()>>>);

impl Drop for Runner {
    fn drop(&mut self) {
        if let Some(runner) = self.0.get_mut().ok().and_then(Option::take) {
            runner.abort();
        }
    }
}

/// The serving end: a machine that is its group's committer.
#[derive(Clone)]
pub struct Machine {
    shared: Arc<Shared>,
    runner: Arc<Runner>,
}

impl Machine {
    /// The machine over `state` (`State::open`), reaching the relay's door at `door_url` (pinned `relay_pin`) as `me`,
    /// the destination `destination` that `user` accepted. Its door loop
    /// runs at once, in the current tokio runtime, dialing again after a loss
    /// (150 ms, doubling to 5 s), until the last clone is dropped.
    pub fn open(
        state: State,
        door_url: &str,
        relay_pin: &str,
        me: &Identity,
        user: &str,
        destination: &str,
    ) -> io::Result<Machine> {
        let dial = Dial::new(me, relay_pin)?;
        if user.is_empty() || !plexus::ContextKeys::valid_value(destination) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a person and an addressable destination name",
            ));
        }
        let machine = Machine::new(state)?;
        let door = DoorLoop {
            shared: machine.shared.clone(),
            dial,
            url: door_url.to_owned(),
            relay: relay_pin.to_owned(),
            expects: door_interface(user, destination),
        };
        *machine.runner.0.lock().unwrap() = Some(tokio::spawn(door.run()));
        Ok(machine)
    }

    /// The machine over `state`, attached to nothing yet: `attach` gives it
    /// one connection to a relay. `Machine::open` is this with the door.
    pub fn new(state: State) -> io::Result<Machine> {
        let me = state.signature_key();
        // No group yet is a machine not paired: its owner's `Entries` pairs it.
        let committer = state.members().ok().map(|m| m.first().cloned());
        if committer.is_some_and(|c| c.is_none_or(|c| c.signature_key != me)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "this group's committer is another key: a machine creates its group",
            ));
        }
        let (hand, accepted) = mpsc::unbounded_channel();
        Ok(Machine {
            shared: Arc::new(Shared {
                state: Arc::new(state),
                me,
                accepted: tokio::sync::Mutex::new(accepted),
                hand,
                routes: Mutex::default(),
            }),
            runner: Arc::default(),
        })
    }

    /// This machine's principal, as a member's link names it.
    pub fn principal(&self) -> String {
        principal(&self.shared.me)
    }

    /// The group and its cursor.
    pub fn state(&self) -> &State {
        &self.shared.state
    }

    /// The next member's session, as a link whose principal is that member's
    /// key. Any number are live at once; each is served with
    /// `Server::serve_as(link.channel, Caller::new(link.principal))`.
    pub async fn accept(&self) -> io::Result<Link> {
        self.shared
            .accepted
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| io::Error::other("the machine stopped"))
    }

    /// One named member (`key:<hex>`) as a peer: a `Transport` for
    /// `PeerBuilder::over`. From now on that member's sessions are this
    /// transport's links, not `accept`'s.
    pub fn peer(&self, member_key: &str) -> impl Transport + use<> {
        let (tell, links) = mpsc::unbounded_channel();
        self.shared
            .routes
            .lock()
            .unwrap()
            .insert(member_key.to_owned(), tell);
        MachinePeer {
            links: tokio::sync::Mutex::new(links),
        }
    }

    /// Remove a member from the group: the commit is kept, then posted to
    /// the outbox before anything sealed after it, and the member's sessions
    /// end. A record it sealed before the removal is dropped when it comes.
    /// (`State::with` / `update` doing the same is followed the same way.)
    pub fn remove(&self, identity: &[u8], key: &[u8; 32]) -> io::Result<()> {
        self.shared.state.update(|ep| ep.remove(identity, key)).map(drop)
    }

    /// One connection to a relay: its inbox's deliveries go in through the
    /// returned `Attachment`'s inbox, and every record the machine posts goes
    /// out through `door`. One is attached at a time; the attachment's end
    /// (it is dropped, or the door fails) ends every session it carried.
    pub fn attach(&self, door: impl Door) -> Attachment {
        let (deliver, incoming) = mpsc::unbounded_channel();
        let serving = Serving {
            out: Out {
                shared: self.shared.clone(),
                door: Box::new(door),
            },
            sessions: HashMap::new(),
        };
        Attachment {
            inbox: Inbox {
                state: self.shared.state.clone(),
                active: Arc::default(),
                deliver,
            },
            task: tokio::spawn(serving.run(incoming)),
        }
    }
}

/// One connection's serving loop, and its inbox.
pub struct Attachment {
    inbox: Inbox,
    task: JoinHandle<io::Result<()>>,
}

impl Attachment {
    /// What the relay delivers to: `SimpleInbox::new(relay, attachment.inbox())`.
    pub fn inbox(&self) -> Inbox {
        self.inbox.clone()
    }

    /// Resolves when the serving loop ends: a post failed, or the inbox was
    /// dropped.
    pub async fn closed(&mut self) -> io::Result<()> {
        match (&mut self.task).await {
            Ok(result) => result,
            Err(e) => Err(io::Error::other(e)),
        }
    }
}

impl Drop for Attachment {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The machine's inbox on one connection: the relay calls `position` first,
/// then `deliver`s (`keep`) each entry in order.
#[derive(Clone)]
pub struct Inbox {
    state: Arc<State>,
    active: Arc<Mutex<Option<u64>>>,
    deliver: mpsc::UnboundedSender<Delivery>,
}

fn could_not_keep(error: io::Error) -> InboxError {
    eprintln!("plexus-mls: {error}");
    InboxError::CouldNotKeep
}

impl LocalInbox for Inbox {
    fn position(&self, admission: u64) -> Result<u64, InboxError> {
        let mut active = self.active.lock().unwrap();
        if active.is_some_and(|id| id != admission)
            || !self.state.admission(admission).map_err(could_not_keep)?
        {
            return Err(InboxError::Forbidden);
        }
        let offset = self.state.position().map_err(could_not_keep)?;
        if active.is_none() {
            self.deliver
                .send(Delivery::Reset)
                .map_err(|_| InboxError::CouldNotKeep)?;
            *active = Some(admission);
        }
        Ok(offset)
    }

    fn gap(&self, first: u64) -> Result<u64, InboxError> {
        if self.active.lock().unwrap().is_none() {
            return Err(InboxError::Forbidden);
        }
        let offset = self
            .state
            .gap(first)
            .map_err(could_not_keep)?
            .ok_or(InboxError::UnexpectedOffset)?;
        self.deliver
            .send(Delivery::Reset)
            .map_err(|_| InboxError::CouldNotKeep)?;
        Ok(offset)
    }

    fn keep(&self, offset: u64, sealed: plexus::Bytes) -> LocalBoxFuture<'_, Result<u64, InboxError>> {
        Box::pin(async move {
            if self.active.lock().unwrap().is_none() {
                return Err(InboxError::Forbidden);
            }
            match self.state.receive(offset, &sealed, false).map_err(could_not_keep)? {
                Received::Unexpected => Err(InboxError::UnexpectedOffset),
                Received::Opened(opened) => {
                    self.deliver
                        .send(Delivery::Kept(offset, opened))
                        .map_err(|_| InboxError::CouldNotKeep)?;
                    Ok(offset)
                }
                Received::Kept | Received::Other | Received::Committed => Ok(offset),
            }
        })
    }
}

struct Live {
    flow: Flow,
    member: Sealer,
}

struct Serving {
    out: Out,
    sessions: HashMap<Id, Live>,
}

/// What a serving loop posts with: apart from its sessions, so it is shared
/// across their awaits.
struct Out {
    shared: Arc<Shared>,
    door: Box<dyn Door>,
}

impl Serving {
    async fn run(
        mut self,
        mut incoming: mpsc::UnboundedReceiver<Delivery>,
    ) -> io::Result<()> {
        loop {
            tokio::select! {
                delivery = incoming.recv() => match delivery {
                    None => return Ok(()),
                    Some(Delivery::Reset) => {
                        self.sessions.clear();
                        self.out.flush_commits().await?;
                        for id in self.out.shared.state.live_sessions()? {
                            self.out.retire(&id).await?;
                        }
                    }
                    Some(Delivery::Kept(offset, opened)) => self.kept(offset, opened).await?,
                },
                // Something was queued (a commit, a Welcome, a reply): it is
                // posted, and a member the roster no longer lists loses its sessions.
                () = self.out.shared.state.queued() => {
                    self.out.flush_commits().await?;
                    self.end_departed().await?;
                }
                (id, chunk) = next_chunk(&mut self.sessions) => match chunk {
                    Ok(record) => {
                        let offset = self.out.send(&record).await?;
                        if let Some(live) = self.sessions.get_mut(&id) {
                            live.flow.posted(offset, record.len());
                        }
                    }
                    // The runtime let go of the link.
                    Err(_) => self.end(&id).await?,
                },
            }
        }
    }

    async fn end(&mut self, id: &Id) -> io::Result<()> {
        self.sessions.remove(id);
        self.out.retire(id).await
    }

    async fn end_departed(&mut self) -> io::Result<()> {
        let members = self.out.shared.state.members().unwrap_or_default();
        let gone: Vec<Id> = self
            .sessions
            .iter()
            .filter(|(_, live)| !members.contains(&live.member))
            .map(|(id, _)| *id)
            .collect();
        for id in gone {
            self.end(&id).await?;
        }
        Ok(())
    }

    async fn end_member(&mut self, key: &[u8; 32]) -> io::Result<()> {
        let theirs: Vec<Id> = self
            .sessions
            .iter()
            .filter(|(_, live)| &live.member.signature_key == key)
            .map(|(id, _)| *id)
            .collect();
        for id in theirs {
            self.end(&id).await?;
        }
        Ok(())
    }

    async fn kept(&mut self, offset: u64, opened: Opened) -> io::Result<()> {
        let Some(packet) = wire::decode(&opened.plaintext) else {
            return Ok(());
        };
        let sender = opened.sender;
        // A sender this machine no longer lists (removed, its record sealed
        // in the epoch before) is no caller; nor is the machine itself.
        if sender.signature_key == self.out.shared.me
            || !self.out.shared.state.members()?.contains(&sender)
        {
            return self.end_member(&sender.signature_key).await;
        }
        let owned = |sessions: &HashMap<Id, Live>, id: &Id| {
            sessions.get(id).is_some_and(|live| live.member == sender)
        };
        match packet {
            Packet::Open { nonce, key, identity } => {
                // The request names the key and identity that sealed it.
                if key != sender.signature_key || identity != sender.identity {
                    return Ok(());
                }
                // A member's new session replaces its last.
                self.end_member(&key).await?;
                let id = wire::random_id()?;
                self.out.shared.state.begin_session(&id)?;
                self.out.send(&wire::envelope(wire::READY, &nonce, &id)).await?;
                let (near, far) = plexus::pair();
                self.sessions.insert(
                    id,
                    Live {
                        flow: Flow::new(id, near),
                        member: sender,
                    },
                );
                self.hand(Link {
                    channel: far.with_group_mls(&principal(&key)),
                    principal: principal(&key),
                    side: Side::Accept,
                });
            }
            Packet::Data(id, frames) if owned(&self.sessions, &id) => {
                let live = self.sessions.get_mut(&id).expect("owned");
                if live.flow.input(frames).await.is_err() {
                    return self.end(&id).await;
                }
                self.out.send(&wire::ack(&id, offset)).await?;
            }
            Packet::Close(id) if owned(&self.sessions, &id) => self.end(&id).await?,
            Packet::Window(id) if owned(&self.sessions, &id) => {
                if !self.sessions[&id].flow.window {
                    self.out.send(&wire::envelope(wire::WINDOW, &id, &[])).await?;
                    if let Some(live) = self.sessions.get_mut(&id) {
                        live.flow.window = true;
                    }
                }
            }
            Packet::Ack(id, receipt) if owned(&self.sessions, &id) => {
                if let Some(live) = self.sessions.get_mut(&id) {
                    live.flow.acknowledge(receipt);
                }
            }
            // Another member's session, an unknown one, or the machine's own
            // operations: dropped, and the session named is as it was.
            _ => {}
        }
        Ok(())
    }

    fn hand(&self, link: Link) {
        let mut routes = self.out.shared.routes.lock().unwrap();
        let link = match routes.get(&link.principal) {
            Some(route) => match route.send(link) {
                Ok(()) => return,
                Err(mpsc::error::SendError(link)) => {
                    routes.remove(&link.principal);
                    link
                }
            },
            None => link,
        };
        let _ = self.out.shared.hand.send(link);
    }
}

impl Out {
    /// Seal and post one record, after any commit waiting before it.
    async fn send(&self, record: &[u8]) -> io::Result<u64> {
        let sealed = loop {
            self.flush_commits().await?;
            match self.shared.state.seal(record) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                sealed => break sealed?,
            }
        };
        self.door.post(sealed).await
    }

    /// Post everything queued, in order, each removed once its post answered.
    async fn flush_commits(&self) -> io::Result<()> {
        while let Some((seq, bytes)) = self.shared.state.next_queued()? {
            self.door.post(bytes).await?;
            self.shared.state.posted(seq)?;
        }
        Ok(())
    }

    /// Post the session's end (once made, the same bytes every time) and
    /// forget it.
    async fn retire(&self, id: &Id) -> io::Result<()> {
        let ended = loop {
            self.flush_commits().await?;
            match self.shared.state.end_record(id) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                ended => break ended?,
            }
        };
        if let Some(ended) = ended {
            self.door.post(ended).await?;
            self.shared.state.session_ended(id)?;
        }
        Ok(())
    }

}

/// The next record any live session has to post.
async fn next_chunk(sessions: &mut HashMap<Id, Live>) -> (Id, io::Result<Vec<u8>>) {
    if sessions.is_empty() {
        return futures::future::pending().await;
    }
    let waiting = sessions.iter_mut().map(|(id, live)| {
        let id = *id;
        Box::pin(async move { (id, live.flow.next_chunk().await) })
    });
    futures::future::select_all(waiting).await.0
}

/// A member's sessions, as a transport.
struct MachinePeer {
    links: tokio::sync::Mutex<mpsc::UnboundedReceiver<Link>>,
}

impl Transport for MachinePeer {
    fn link(&self) -> Pin<Box<dyn Future<Output = io::Result<Link>> + Send + '_>> {
        Box::pin(async move {
            self.links
                .lock()
                .await
                .recv()
                .await
                .ok_or_else(|| io::Error::other("the machine stopped"))
        })
    }
}

/// The relay's door: the machine dials it, serves `SimpleInbox` there and
/// posts with the door's client, as `local-relay` does.
struct DoorLoop {
    shared: Arc<Shared>,
    dial: Dial,
    url: String,
    relay: String,
    expects: String,
}

const HANDSHAKE: Duration = Duration::from_secs(10);

struct DoorPost(Arc<OnceLock<<RelayDoor as PeerInterface>::Client>>);

impl Door for DoorPost {
    fn post(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async move {
            let door = self
                .0
                .get()
                .ok_or_else(|| io::Error::other("the door is not open"))?;
            timeout(RPC_TIMEOUT, door.post(sealed))
                .await?
                .map_err(io::Error::other)
        })
    }
}

impl DoorLoop {
    async fn run(self) {
        let initial = Duration::from_millis(150);
        let mut backoff = initial;
        loop {
            let began = Instant::now();
            if let Err(e) = self.session().await {
                eprintln!("plexus-mls: door: {e}");
            }
            if began.elapsed() > HANDSHAKE {
                backoff = initial;
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
    }

    async fn session(&self) -> io::Result<()> {
        let machine = Machine {
            shared: self.shared.clone(),
            runner: Arc::default(),
        };
        let door = Arc::new(OnceLock::new());
        let mut attachment = machine.attach(DoorPost(door.clone()));
        let shake = async {
            let (channel, key) = self.dial.connect(&self.url).await?;
            let mut inbox = Server::new();
            simple_inbox::serve(
                SimpleInbox::new(self.relay.clone(), attachment.inbox()),
                &mut inbox,
                SimpleInbox::NAMESPACE,
            );
            peer::connect(
                channel,
                Side::Dial,
                Caller::new(key),
                Arc::new(inbox),
                &self.expects,
            )
            .await
        };
        let (conn, driver) = timeout(HANDSHAKE, shake).await??;
        let _ = door.set(RelayDoor::client(conn));
        tokio::select! {
            result = driver => result,
            result = attachment.closed() => result,
        }
    }
}
