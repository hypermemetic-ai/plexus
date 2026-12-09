//! A test application with sign-in sessions: its grant policy reads the
//! ceiling of the caller's session, and what a caller follows ends with the
//! session it signed in as.
//!
//! The application is the only thing here that names a sessions store. The
//! runtime carries an opaque id on the caller; the lease takes a future.
use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use plexus::{Caller, Connection, Server, pair};
use plexus_permissions::{Book, Entry, Lease, Permissions, permissions};
use plexus_sessions::Sessions;
use serde_json::json;

const HOUR: Duration = Duration::from_secs(3600);
const SECOND: Duration = Duration::from_secs(1);

/// The source a `heat` stream reads: counted while it exists.
struct Thermocouple(Arc<AtomicUsize>);
impl Drop for Thermocouple {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[plexus::activation(roles(potter = ["cone", "fire", "heat"]))]
mod kiln {
    use super::*;
    use futures::{Stream, stream};

    pub struct Kiln {
        pub sessions: Arc<Sessions>,
        /// How many thermocouples are being read now.
        pub reading: Arc<AtomicUsize>,
    }

    impl Kiln {
        pub fn cone(&self) -> u32 {
            6
        }

        pub fn fire(&self) -> String {
            "firing".into()
        }

        /// The kiln's heat, for as long as anyone listens: it never ends.
        pub fn heat(&self, caller: &Caller) -> impl Stream<Item = u32> + use<> {
            // What this stream stands on: the session its caller signed in as.
            let lease = match caller.session() {
                Some(id) => Lease::until(self.sessions.ended(id)),
                None => Lease::until(pending()),
            };
            self.reading.fetch_add(1, Ordering::SeqCst);
            let source = stream::unfold((Thermocouple(self.reading.clone()), 900), |(probe, degrees)| async move {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Some((degrees, (probe, degrees + 1)))
            });
            lease.hold(source)
        }
    }
}

struct Studio {
    server: Arc<Server>,
    sessions: Arc<Sessions>,
    reading: Arc<AtomicUsize>,
}

/// The application: ada is a potter, and a session under a ceiling holds
/// only the grants its ceiling names.
fn studio() -> Studio {
    let sessions = Arc::new(Sessions::memory());
    let reading = Arc::new(AtomicUsize::new(0));
    let mut server = Server::new();
    kiln::serve(kiln::Kiln { sessions: sessions.clone(), reading: reading.clone() }, &mut server, "kiln");
    let table = sessions.clone();
    server.authorize_grants(move |caller, grant, roles| {
        let held = caller.principal() == "user:ada" && roles.contains(&"potter");
        let under_the_ceiling = match caller.session() {
            // A caller with no session (an agent's key) has no ceiling.
            None => true,
            // A session that has ended holds nothing.
            Some(id) => table.get(id).is_some_and(|session| match session.ceiling {
                None => true,
                Some(only) => only.iter().any(|g| g == grant),
            }),
        };
        held && under_the_ceiling
    });
    Studio { server: Arc::new(server), sessions, reading }
}

impl Studio {
    /// What a door does with a presented token: the session's principal,
    /// named as that session.
    fn sign_in(&self, token: &str) -> Connection {
        let session = self.sessions.resolve(token).expect("the token stands");
        self.connect(Caller::new(session.principal).with_session(session.id))
    }

    fn connect(&self, caller: Caller) -> Connection {
        let (near, far) = pair();
        tokio::spawn(self.server.serve_as(far, caller));
        let (conn, driver) = Connection::new(near, None);
        tokio::spawn(driver);
        conn
    }

    async fn settles_at(&self, reading: usize) {
        let started = Instant::now();
        while self.reading.load(Ordering::SeqCst) != reading {
            assert!(started.elapsed() < SECOND, "{} sources still read after a second", self.reading.load(Ordering::SeqCst));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

fn ceiling(of: &[&str]) -> Option<Vec<String>> {
    Some(of.iter().map(|s| s.to_string()).collect())
}

#[tokio::test]
async fn a_pass_limited_to_one_method_runs_it_and_is_refused_another() {
    let studio = studio();
    let pass = studio.sessions.mint("user:ada", HOUR, ceiling(&["kiln.cone"])).unwrap();
    let whole = studio.sessions.mint("user:ada", HOUR, None).unwrap();

    let limited = studio.sign_in(&pass.token);
    assert_eq!(limited.call("kiln.cone", ()).await.unwrap().get(), "6");
    let refused = limited.call("kiln.fire", ()).await.unwrap_err();
    assert_eq!(refused.code(), Some("forbidden"));
    assert!(limited.stream("kiln.heat", ()).unwrap().next().await.unwrap().is_err());

    // The same principal, signed in with no ceiling, runs both.
    let full = studio.sign_in(&whole.token);
    assert_eq!(full.call("kiln.cone", ()).await.unwrap().get(), "6");
    assert_eq!(full.call("kiln.fire", ()).await.unwrap().get(), "\"firing\"");

    // And so does the principal with no session at all.
    let agent = studio.connect(Caller::new("user:ada"));
    assert_eq!(agent.call("kiln.fire", ()).await.unwrap().get(), "\"firing\"");

    // The ceiling narrows what the principal holds and adds nothing to it.
    let stranger = studio.sessions.mint("user:mallory", HOUR, ceiling(&["kiln.cone"])).unwrap();
    assert_eq!(studio.sign_in(&stranger.token).call("kiln.cone", ()).await.unwrap_err().code(), Some("forbidden"));
}

#[tokio::test]
async fn signed_out_while_following_the_stream_ends_and_its_source_is_dropped() {
    let studio = studio();
    let minted = studio.sessions.mint("user:ada", HOUR, None).unwrap();
    let other = studio.sessions.mint("user:ada", HOUR, None).unwrap();
    let tab = studio.sign_in(&minted.token);
    let elsewhere = studio.sign_in(&other.token);

    let mut heat = tab.stream("kiln.heat", ()).unwrap();
    let mut theirs = elsewhere.stream("kiln.heat", ()).unwrap();
    for _ in 0..3 {
        heat.next().await.unwrap().unwrap();
        theirs.next().await.unwrap().unwrap();
    }
    assert_eq!(studio.reading.load(Ordering::SeqCst), 2);

    // Signed out, as from another tab.
    let signed_out = Instant::now();
    assert!(studio.sessions.end(&minted.id).unwrap());
    let ended = tokio::time::timeout(SECOND, async {
        while let Some(item) = heat.next().await {
            item.expect("the stream ends, it does not fail");
        }
    })
    .await;
    assert!(ended.is_ok(), "the consumer still reads a second after the sign-out");
    assert!(signed_out.elapsed() < SECOND);
    // The method's source is dropped: one thermocouple is read, the other session's.
    studio.settles_at(1).await;

    // The session's connection answers nothing more that needs a grant.
    assert_eq!(tab.call("kiln.cone", ()).await.unwrap_err().code(), Some("forbidden"));
    assert!(tab.stream("kiln.heat", ()).unwrap().next().await.unwrap().is_err());

    // Another session of the same person goes on.
    theirs.next().await.unwrap().unwrap();
    assert_eq!(elsewhere.call("kiln.cone", ()).await.unwrap().get(), "6");
    drop(theirs);
    studio.settles_at(0).await;
}

#[tokio::test]
async fn a_stream_ends_when_its_sessions_lifetime_passes() {
    let studio = studio();
    let brief = studio.sessions.mint("user:ada", Duration::from_millis(150), None).unwrap();
    let mut heat = studio.sign_in(&brief.token).stream("kiln.heat", ()).unwrap();
    heat.next().await.unwrap().unwrap();
    let started = Instant::now();
    tokio::time::timeout(SECOND, async { while heat.next().await.is_some() {} }).await.expect("ended within a second");
    assert!(started.elapsed() < SECOND);
    studio.settles_at(0).await;
}

#[tokio::test]
async fn a_caller_with_no_session_follows_until_it_stops_listening() {
    let studio = studio();
    let agent = studio.connect(Caller::new("user:ada"));
    let mut heat = agent.stream("kiln.heat", ()).unwrap();
    let signed_in = studio.sessions.mint("user:ada", HOUR, None).unwrap();
    studio.sessions.end(&signed_in.id).unwrap();
    for _ in 0..5 {
        heat.next().await.unwrap().unwrap();
    }
    drop(heat);
    studio.settles_at(0).await;
}

fn book() -> Book {
    let grant = Entry { principal: "user:ada".into(), method: "kiln.heat".into(), target: json!({"kiln": "one"}) };
    Book::new(vec!["root".into()], vec![grant], |_, _| Ok(())).unwrap()
}

fn is_over(lease: &Lease) -> bool {
    futures::FutureExt::now_or_never(lease.clone().revoked()).is_some()
}

#[tokio::test]
async fn a_lease_ends_when_the_future_it_was_given_resolves_and_stays_ended() {
    let (end, ending) = tokio::sync::oneshot::channel::<()>();
    let lease = Lease::until(async move {
        let _ = ending.await;
    });
    let copy = lease.clone();
    assert!(!is_over(&lease));
    end.send(()).unwrap();
    tokio::time::timeout(SECOND, lease.clone().revoked()).await.unwrap();
    assert!(is_over(&lease) && is_over(&copy));
    assert!(lease.hold(futures::stream::iter([1, 2, 3])).next().await.is_none());
}

#[tokio::test]
async fn a_grants_lease_ends_with_the_session_too_whichever_is_first() {
    let sessions = Sessions::memory();
    let book = book();
    let lease_for = |id: &str| book.lease("user:ada", "kiln.heat", json!({"kiln": "one"})).unwrap().and_until(sessions.ended(id));

    // The session ends first.
    let minted = sessions.mint("user:ada", HOUR, None).unwrap();
    let by_session = lease_for(&minted.id);
    let grant_alone = book.lease("user:ada", "kiln.heat", json!({"kiln": "one"})).unwrap();
    assert!(!is_over(&by_session));
    sessions.end(&minted.id).unwrap();
    tokio::time::timeout(SECOND, by_session.revoked()).await.unwrap();
    assert!(!is_over(&grant_alone), "the grant stands: only the session's lease ended");

    // The grant goes first.
    let minted = sessions.mint("user:ada", HOUR, None).unwrap();
    let by_grant = lease_for(&minted.id);
    assert!(!is_over(&by_grant));
    let mut server = Server::new();
    permissions::serve(Permissions::new(book.clone()), &mut server, "permissions");
    let (near, far) = pair();
    tokio::spawn(Arc::new(server).serve_as(far, Caller::new("root")));
    let (root, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    root.call("permissions.revoke", json!({"principal": "user:ada", "method": "kiln.heat", "target": {"kiln": "one"}}))
        .await
        .unwrap();
    tokio::time::timeout(SECOND, by_grant.revoked()).await.unwrap();
    assert!(is_over(&grant_alone));
    assert!(sessions.get(&minted.id).is_some(), "the session stands: only the grant went");
}

#[test]
fn a_lease_is_shared_between_threads_as_a_grants_lease_always_was() {
    fn shared<T: Clone + Send + Sync + 'static>() {}
    shared::<Lease>();
}
