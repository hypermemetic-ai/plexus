//! The sealed transport in memory: a relay that is a test double holding the
//! two logs, which the hostile cases alter, add to and replay at will. The
//! machine and the members are the crate's own `Machine` and `Member`; a
//! "page" is a member driven by hand with its endpoint, sealing whatever a
//! case needs.
mod support;

use futures::{StreamExt, future::BoxFuture, stream};
use plexus::{Bytes, Connection, PeerHost};
use plexus_mls::{
    Door, Machine, Member, Relay, State, Timing, Watched,
    endpoint::Endpoint,
    principal,
    wire::{self, Packet},
};
use simple_relay::simple_inbox::LocalInbox;
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::*;
use tokio::{sync::watch, task::JoinHandle, time::timeout};

/// The two logs, and whether the machine is attached.
#[derive(Clone)]
struct Logs {
    inbox: Arc<Mutex<Vec<Vec<u8>>>>,
    outbox: Arc<Mutex<Vec<Vec<u8>>>>,
    changed: Arc<watch::Sender<u64>>,
    connected: Arc<AtomicBool>,
}

impl Logs {
    fn new() -> Self {
        Self {
            inbox: Arc::default(),
            outbox: Arc::default(),
            changed: Arc::new(watch::channel(0).0),
            connected: Arc::default(),
        }
    }

    fn bump(&self) {
        self.changed.send_modify(|n| *n += 1);
    }

    /// What the relay can do to the inbox: append anything.
    fn add_to_inbox(&self, bytes: Vec<u8>) -> u64 {
        let mut inbox = self.inbox.lock().unwrap();
        inbox.push(bytes);
        let offset = inbox.len() as u64;
        drop(inbox);
        self.bump();
        offset
    }

    fn inbox(&self) -> Vec<Vec<u8>> {
        self.inbox.lock().unwrap().clone()
    }

    fn outbox(&self) -> Vec<Vec<u8>> {
        self.outbox.lock().unwrap().clone()
    }

    /// The machine on this relay: its inbox delivered in order, as the door
    /// does. Aborting the task takes the machine away.
    fn attach(&self, machine: &Machine) -> JoinHandle<()> {
        let logs = self.clone();
        let machine = machine.clone();
        tokio::task::spawn_local(async move {
            let mut attachment = machine.attach(logs.clone());
            let inbox = attachment.inbox();
            let mut next = inbox.position(1).unwrap() + 1;
            logs.connected.store(true, Ordering::SeqCst);
            let mut changed = logs.changed.subscribe();
            let deliver = async {
                loop {
                    let entry = logs.inbox.lock().unwrap().get(next as usize - 1).cloned();
                    match entry {
                        Some(sealed) => {
                            assert_eq!(inbox.keep(next, Bytes::from(sealed)).await, Ok(next));
                            next += 1;
                        }
                        None => {
                            let _ = changed.changed().await;
                        }
                    }
                }
            };
            tokio::select! {
                () = deliver => {}
                ended = attachment.closed() => panic!("the machine's loop ended: {ended:?}"),
            }
        })
    }

    fn detach(&self, attached: JoinHandle<()>) {
        attached.abort();
        self.connected.store(false, Ordering::SeqCst);
    }
}

impl Door for Logs {
    fn post(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async move {
            let mut outbox = self.outbox.lock().unwrap();
            outbox.push(sealed);
            let offset = outbox.len() as u64;
            drop(outbox);
            self.bump();
            Ok(offset)
        })
    }
}

impl Relay for Logs {
    fn send(&self, sealed: Vec<u8>) -> BoxFuture<'_, io::Result<u64>> {
        Box::pin(async move { Ok(self.add_to_inbox(sealed)) })
    }

    fn watch(&self, after: u64) -> BoxFuture<'_, io::Result<Watched>> {
        let logs = self.clone();
        Box::pin(async move {
            let changed = logs.changed.subscribe();
            Ok(Watched::Entries(
                stream::unfold((after, changed, logs), |(after, mut changed, logs)| async move {
                    loop {
                        let entry = logs.outbox.lock().unwrap().get(after as usize).cloned();
                        if let Some(sealed) = entry {
                            return Some((Ok((after + 1, sealed)), (after + 1, changed, logs)));
                        }
                        changed.changed().await.ok()?;
                    }
                })
                .boxed(),
            ))
        })
    }

    fn connected(&self) -> BoxFuture<'_, io::Result<bool>> {
        Box::pin(async move { Ok(self.connected.load(Ordering::SeqCst)) })
    }
}

const QUICK: Timing = Timing {
    handshake: Duration::from_secs(5),
    receipt: Duration::from_secs(5),
    probe: Duration::from_millis(100),
};

fn member(state: State, logs: &Logs) -> Member {
    Member::new(state, logs.clone()).unwrap().with_timing(QUICK)
}

/// Run `body` on one thread (the inbox's delivery is not `Send`), bounded.
fn run(body: impl std::future::Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    runtime.block_on(local.run_until(async {
        timeout(Duration::from_secs(60), body).await.expect("the case finished in time")
    }));
}

/// A member driven by hand: what a page, or a member gone wrong, can seal.
struct Page {
    endpoint: Endpoint,
    identity: Vec<u8>,
    /// Outbox entries read so far.
    read: usize,
}

impl Page {
    fn new(endpoint: Endpoint, identity: &str) -> Self {
        Self {
            endpoint,
            identity: identity.as_bytes().to_vec(),
            read: 0,
        }
    }

    fn key(&self) -> [u8; 32] {
        self.endpoint.signature_key()
    }

    fn seal(&mut self, record: &[u8]) -> Vec<u8> {
        self.endpoint.seal(record).unwrap()
    }

    /// Every machine record in the outbox not read yet, opened.
    fn read(&mut self, logs: &Logs) -> Vec<Packet> {
        let outbox = logs.outbox();
        let mut out = Vec::new();
        for sealed in &outbox[self.read..] {
            if let Ok(opened) = self.endpoint.open_from(sealed)
                && let Some(packet) = wire::decode(&opened.plaintext)
            {
                out.push(packet);
            } else {
                let _ = self.endpoint.apply_commit(sealed);
            }
        }
        self.read = outbox.len();
        out
    }

    /// Ask for a session as a page does; its ID once the machine accepts.
    async fn open(&mut self, logs: &Logs) -> wire::Id {
        let nonce = wire::random_id().unwrap();
        let record = wire::open(&nonce, &self.key(), &self.identity.clone());
        logs.add_to_inbox(self.seal(&record));
        loop {
            for packet in self.read(logs) {
                if let Packet::Ready { nonce: n, id } = packet
                    && n == nonce
                {
                    return id;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Every session the machine has accepted, as the outbox says.
    fn sessions(&mut self, logs: &Logs) -> Vec<wire::Id> {
        self.read(logs)
            .into_iter()
            .filter_map(|p| match p {
                Packet::Ready { id, .. } => Some(id),
                _ => None,
            })
            .collect()
    }
}

/// A whole Plexus frame opening `method`, with a call ID no session here
/// reaches on its own (the 40th of a connection's calls).
async fn open_frame(method: &'static str) -> plexus::bytes::Bytes {
    let (near, mut far) = plexus::pair();
    let (conn, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    for _ in 0..40 {
        let conn = conn.clone();
        tokio::spawn(async move {
            let _ = conn.call(method, ()).await;
        });
    }
    let mut last = None;
    for _ in 0..40 {
        last = far.receive.next().await;
    }
    last.unwrap().unwrap()
}

fn frame_record(id: &wire::Id, frame: &[u8]) -> Vec<u8> {
    let mut record = wire::envelope(wire::FRAME, id, &[1]);
    record.extend_from_slice(frame);
    record
}

/// Wait until `check` holds, or fail naming `what`.
async fn until(what: &str, mut check: impl FnMut() -> bool) {
    for _ in 0..500 {
        if check() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what}");
}

/// Let the machine take everything in the inbox.
async fn settle(logs: &Logs) {
    let _ = logs;
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[test]
fn two_members_are_each_answered_their_own_key_and_a_grant_admits_only_its_key() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada", "bea"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let bea_ep = members.pop().unwrap();
        let ada_ep = members.pop().unwrap();
        let (ada_key, bea_key) = (principal(&ada_ep.signature_key()), principal(&bea_ep.signature_key()));
        let counts = Counts::default();
        let (_served, mut handed) = serve_all(&machine, echo_server(&counts, Some(ada_key.clone())));
        let _attached = logs.attach(&machine);
        let ada = member(keep(dir.path(), "ada", &ada_ep), &logs);
        let bea = member(keep(dir.path(), "bea", &bea_ep), &logs);
        assert_eq!((ada.principal(), bea.principal()), (ada_key.clone(), bea_key.clone()));

        let (ada_link, bea_link) = futures::join!(ada.connect(), bea.connect());
        let (ada_link, bea_link) = (ada_link.unwrap(), bea_link.unwrap());
        // Each member's link names the machine's key, and dials.
        for link in [&ada_link, &bea_link] {
            assert_eq!(link.principal, machine.principal());
            assert_eq!(link.side, plexus::Side::Dial);
        }
        let (ada_conn, bea_conn) = (client(ada_link), client(bea_link));
        let (a, b) = futures::join!(who(&ada_conn), who(&bea_conn));
        // Each answered its own key: never the other's, never the machine's.
        assert_eq!(a, (ada_key.clone(), ada_key.clone(), false));
        assert_eq!(b, (bea_key.clone(), bea_key.clone(), false));
        let mut seen = vec![handed.recv().await.unwrap(), handed.recv().await.unwrap()];
        seen.sort();
        let mut want = vec![ada_key.clone(), bea_key.clone()];
        want.sort();
        assert_eq!(seen, want);

        // A grant written for ada's key admits ada, and bea meets the same refusal a TLS caller would.
        let wrote: String =
            serde_json::from_str(ada_conn.call("echo.write", ()).await.unwrap().get()).unwrap();
        assert_eq!(wrote, ada_key);
        let refused = bea_conn.call("echo.write", ()).await.unwrap_err();
        assert_eq!(refused.code(), Some("forbidden"));
        assert_eq!(counts.writes.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn a_frame_carrying_another_members_session_is_dropped_and_that_session_is_as_it_was() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada", "bea"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let mut bea = Page::new(members.pop().unwrap(), "bea");
        let ada = member(keep(dir.path(), "ada", &members.pop().unwrap()), &logs);
        let counts = Counts::default();
        let (_served, _) = serve_all(&machine, echo_server(&counts, None));
        let _attached = logs.attach(&machine);

        let ada_conn = client(ada.connect().await.unwrap());
        // bea, a member too, reads ada's session ID from the outbox...
        let [ada_session] = bea.sessions(&logs)[..] else {
            panic!("one session")
        };
        // ...and seals a call carrying it: dropped, nothing dispatches.
        let forged = frame_record(&ada_session, &open_frame("echo.who").await);
        logs.add_to_inbox(bea.seal(&forged));
        // So is one naming ada's key and identity in a request for a session.
        logs.add_to_inbox(bea.seal(&wire::open(&[9; 16], &ada.state().signature_key(), b"ada")));
        settle(&logs).await;
        assert_eq!(counts.who.load(Ordering::SeqCst), 0);
        assert!(bea.sessions(&logs).is_empty(), "a session was accepted for a request naming another key");

        // ada's session is as it was.
        assert_eq!(who(&ada_conn).await.0, ada.principal());
        assert_eq!(counts.who.load(Ordering::SeqCst), 1);

        // The forged frame was a call: sealed by its session's member, it dispatches.
        ada.state()
            .update(|ep| ep.seal(&forged))
            .map(|sealed| logs.add_to_inbox(sealed))
            .unwrap();
        until("the same frame, sealed by its member, dispatched", || {
            counts.who.load(Ordering::SeqCst) == 2
        })
        .await;
    });
}

#[test]
fn the_relay_cannot_make_a_call_dispatch_under_a_caller_that_did_not_seal_it() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada", "bea"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let _bea = members.pop();
        let ada = member(keep(dir.path(), "ada", &members.pop().unwrap()), &logs);
        let counts = Counts::default();
        let (_served, mut handed) = serve_all(&machine, echo_server(&counts, None));
        let _attached = logs.attach(&machine);
        let ada_conn = client(ada.connect().await.unwrap());
        assert_eq!(who(&ada_conn).await.0, ada.principal());
        assert_eq!(handed.recv().await.unwrap(), ada.principal());
        let inbox = logs.inbox();
        let outbox = logs.outbox();

        // Every inbox entry again (the request, the window offer, the call,
        // the receipts): replays, refused.
        for entry in &inbox {
            logs.add_to_inbox(entry.clone());
        }
        // Each altered by a bit, then cut short, then made longer.
        for entry in &inbox {
            for altered in [
                { let mut e = entry.clone(); let at = e.len() - 7; e[at] ^= 1; e },
                entry[..entry.len() / 2].to_vec(),
                [&entry[..], &[0u8; 16][..]].concat(),
            ] {
                logs.add_to_inbox(altered);
            }
        }
        // The machine's own records, put in the inbox.
        for entry in &outbox {
            logs.add_to_inbox(entry.clone());
        }
        // Bytes of no MLS at all, and a record in the clear.
        logs.add_to_inbox(vec![0, 1, 0, 2]);
        logs.add_to_inbox(frame_record(&[0; 16], &open_frame("echo.who").await));
        settle(&logs).await;
        assert_eq!(counts.who.load(Ordering::SeqCst), 1, "a call dispatched that ada did not seal");
        assert!(handed.try_recv().is_err(), "a session was handed out");

        // And the outbox: ada passes over what the relay adds there.
        for entry in &inbox {
            Door::post(&logs, entry.clone()).await.unwrap();
        }
        for entry in &outbox {
            Door::post(&logs, entry.clone()).await.unwrap();
        }
        // ada's session is as it was, and still names the machine.
        assert_eq!(who(&ada_conn).await.0, ada.principal());
        assert_eq!(counts.who.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn a_member_removed_mid_session_cannot_dispatch_what_it_sealed_in_the_epoch_before() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada", "bea"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let mut bea = Page::new(members.pop().unwrap(), "bea");
        let ada = member(keep(dir.path(), "ada", &members.pop().unwrap()), &logs);
        let counts = Counts::default();
        let (_served, mut handed) = serve_all(&machine, echo_server(&counts, None));
        let _attached = logs.attach(&machine);

        let session = bea.open(&logs).await;
        assert_eq!(handed.recv().await.unwrap(), principal(&bea.key()));
        let call = frame_record(&session, &open_frame("echo.who").await);
        // Sealed while bea is a member: one now, as a control, one held.
        logs.add_to_inbox(bea.seal(&call));
        until("bea's call, sealed in its epoch, dispatched", || {
            counts.who.load(Ordering::SeqCst) == 1
        })
        .await;
        let held = bea.seal(&call);

        machine.remove(b"bea", &bea.key()).unwrap();
        assert!(!machine.state().members().unwrap().iter().any(|m| m.signature_key == bea.key()));
        // The record opens (one past epoch) and names bea, whom the roster no
        // longer lists: dropped.
        logs.add_to_inbox(held);
        settle(&logs).await;
        assert_eq!(counts.who.load(Ordering::SeqCst), 1, "a removed member's call dispatched");

        // The commit reached the outbox; ada applies it and carries on.
        let ada_conn = client(ada.connect().await.unwrap());
        assert_eq!(who(&ada_conn).await.0, ada.principal());
        assert_eq!(ada.state().members().unwrap().len(), 2);
    });
}

#[test]
fn the_machine_going_away_mid_call_fails_the_call_and_nothing_is_sent_again() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let ada = member(keep(dir.path(), "ada", &members.pop().unwrap()), &logs);
        let counts = Counts::default();
        let (_served, _) = serve_all(&machine, echo_server(&counts, None));
        let attached = logs.attach(&machine);

        let conn = client(ada.connect().await.unwrap());
        let call = tokio::spawn({
            let conn = conn.clone();
            async move { conn.call("echo.hang", ()).await }
        });
        until("the call was open on the machine", || {
            counts.hang.load(Ordering::SeqCst) == 1
        })
        .await;
        // The machine goes before the call's end frame.
        logs.detach(attached);
        let failed = timeout(Duration::from_secs(5), call)
            .await
            .expect("the call ended")
            .unwrap();
        assert!(
            matches!(failed, Err(plexus::Error::Closed)),
            "outcome unknown: {failed:?}"
        );
        let sent = logs.inbox().len();

        // The machine comes back: a new session, and the call was not sent again.
        let _attached = logs.attach(&machine);
        let conn = client(ada.connect().await.unwrap());
        let hangs: u32 = serde_json::from_str(conn.call("echo.hangs", ()).await.unwrap().get()).unwrap();
        assert_eq!(hangs, 1);
        assert!(logs.inbox().len() > sent);
    });
}

#[test]
fn the_same_studio_over_a_member_and_the_machine_calls_back_as_its_own_key() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["studio"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let member = member(keep(dir.path(), "studio", &members.pop().unwrap()), &logs);
        let _attached = logs.attach(&machine);

        // The machine is the kiln; the member is the studio. Neither's source
        // names the transport.
        let mut kiln = PeerHost::without_identity(kiln::Kiln);
        kiln.inject_peer::<studio::Studio>()
            .required()
            .over(machine.peer(&member.principal()))
            .unwrap();
        let kiln = kiln.start().await.unwrap();
        let mut studio = PeerHost::without_identity(studio::Studio);
        studio
            .inject_peer::<kiln::Kiln>()
            .required()
            .over(member.clone())
            .unwrap();
        let studio = studio.start().await.unwrap();
        studio.ready().await;
        kiln.ready().await;

        let fired = text(&rpc(&studio), "studio.fire", serde_json::json!({"degrees": 900})).await;
        assert_eq!(fired, format!("900 degrees for {}", member.principal()));
        // The machine calls a method the member serves: its caller is the machine's key.
        let asked = text(&rpc(&kiln), "kiln.ask", serde_json::json!({})).await;
        assert_eq!(asked, machine.principal());
    });
}

#[test]
fn a_door_reconnect_ends_every_session_and_the_machine_says_so() {
    run(async {
        let dir = tempfile::tempdir().unwrap();
        let (machine_ep, mut members) = group(&["ada"]);
        let logs = Logs::new();
        let machine = Machine::new(keep(dir.path(), "machine", &machine_ep)).unwrap();
        let mut page = Page::new(members.pop().unwrap(), "ada");
        let counts = Counts::default();
        let (_served, mut handed) = serve_all(&machine, echo_server(&counts, None));
        let attached = logs.attach(&machine);
        let session = page.open(&logs).await;
        handed.recv().await.unwrap();
        logs.detach(attached);
        // The machine is back: the session it kept is ended on the outbox.
        let _attached = logs.attach(&machine);
        until("the old session's end was posted", || {
            page.read(&logs)
                .iter()
                .any(|p| matches!(p, Packet::Ended(id) if *id == session))
        })
        .await;
        // A frame for the ended session no longer dispatches.
        let call = frame_record(&session, &open_frame("echo.who").await);
        logs.add_to_inbox(page.seal(&call));
        settle(&logs).await;
        assert_eq!(counts.who.load(Ordering::SeqCst), 0);
    });
}

#[test]
fn a_directory_without_a_group_answers_why() {
    let dir = tempfile::tempdir().unwrap();
    let error = State::open(dir.path()).err().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(error.to_string().contains("enrol"), "{error}");
    // A member's state is not a machine's.
    let (_, mut members) = group(&["ada"]);
    let error = Machine::new(keep(dir.path(), "ada", &members.pop().unwrap())).err().unwrap();
    assert!(error.to_string().contains("committer"), "{error}");
}
