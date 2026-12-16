//! A caller names the session it signed in as: to the method, to the grant
//! policy, and to the far side of a trusted forwarding hop.
use std::collections::HashMap;
use std::sync::Arc;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use plexus::{Activations, Caller, Connection, Remote, Serve, Server, pair};
use serde_json::json;

#[plexus::activation]
mod desk {
    use plexus::Caller;

    #[derive(Default)]
    pub struct Desk;

    roles! {
        groups read, write;

        reader = read;
        writer = reader + write;
    }

    impl Desk {
        /// The principal and the session the method was called as.
        #[group(read)]
        pub fn who(&self, caller: &Caller) -> String {
            format!("{} {}", caller.principal(), caller.session().unwrap_or("-"))
        }

        #[group(read)]
        pub fn session(&self, caller: &Caller) -> Option<String> {
            caller.session().map(str::to_owned)
        }

        #[group(write)]
        pub fn stamp(&self, caller: &Caller) -> String {
            format!("stamped by {}", caller.principal())
        }
    }
}

fn connect(server: &Arc<Server>, caller: Caller) -> Connection {
    let (near, far) = pair();
    tokio::spawn(server.serve_as(far, caller));
    let (conn, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    conn
}

fn desk(policy: impl Fn(&Caller, &str, &[&str]) -> bool + Send + Sync + 'static) -> Server {
    let mut server = Server::new();
    desk::serve(desk::Desk, &mut server, "desk");
    server.authorize_grants(policy);
    server
}

async fn text(conn: &Connection, method: &str) -> String {
    serde_json::from_str(conn.call(method, ()).await.unwrap().get()).unwrap()
}

#[tokio::test]
async fn a_method_reads_the_session_its_connection_was_served_as() {
    let server = Arc::new(desk(|_, _, _| true));
    let signed_in = connect(&server, Caller::new("user:ada").with_session("s-1"));
    let other = connect(&server, Caller::new("user:ada").with_session("s-2"));
    let agent = connect(&server, Caller::new("key:ab"));
    assert_eq!(text(&signed_in, "desk.who").await, "user:ada s-1");
    assert_eq!(text(&other, "desk.who").await, "user:ada s-2");
    assert_eq!(text(&agent, "desk.who").await, "key:ab -");
    assert_eq!(
        agent.call("desk.session", ()).await.unwrap().get(),
        r#""none""#
    );
}

#[tokio::test]
async fn a_session_changes_nothing_else_of_the_caller() {
    let plain = Caller::new("user:ada");
    assert_eq!(plain.session(), None);
    let named = plain.clone().with_session("s-1");
    assert_eq!(named.session(), Some("s-1"));
    assert_eq!(named.principal(), "user:ada");
    assert_eq!(named.peer(), "user:ada");
    assert_eq!(named.clone().with_session("s-2").session(), Some("s-2"));
}

#[tokio::test]
async fn a_grant_policy_reads_the_session_ceiling_and_refuses_past_it() {
    // The application's own table: a session id to the grants it may use.
    let ceilings: HashMap<&str, Vec<&str>> = HashMap::from([("pass", vec!["desk.who"])]);
    let server = Arc::new(desk(move |caller, grant, roles| {
        let held = caller.principal() == "user:ada" && roles.contains(&"writer");
        let under = match caller.session() {
            None => true,
            Some(id) => ceilings.get(id).is_some_and(|only| only.contains(&grant)),
        };
        held && under
    }));
    let pass = connect(&server, Caller::new("user:ada").with_session("pass"));
    assert_eq!(text(&pass, "desk.who").await, "user:ada pass");
    assert_eq!(pass.call("desk.stamp", ()).await.unwrap_err().code(), Some("forbidden"));

    let whole = connect(&server, Caller::new("user:ada"));
    assert_eq!(text(&whole, "desk.who").await, "user:ada -");
    assert_eq!(text(&whole, "desk.stamp").await, "stamped by user:ada");

    // A session the table does not know holds nothing.
    let unknown = connect(&server, Caller::new("user:ada").with_session("gone"));
    assert_eq!(unknown.call("desk.who", ()).await.unwrap_err().code(), Some("forbidden"));
}

#[tokio::test]
async fn a_trusted_forwarder_carries_the_session_across_the_hop() {
    let mut back = desk(|caller, _, _| caller.peer() == "front");
    back.trust_forwarder("front", "desk.who");
    back.trust_forwarder("front", "desk.session");
    let back = Arc::new(back);

    // The front mounts the back's desk and forwards each call as its caller.
    let mut front = Server::new();
    front.mount("desk", Box::new(Remote::new(connect(&back, Caller::new("front")), "desk").for_caller()));
    let front = Arc::new(front);

    let ada = connect(&front, Caller::new("user:ada").with_session("s-1"));
    assert_eq!(text(&ada, "desk.who").await, "user:ada s-1");
    assert_eq!(
        ada.call("desk.session", ()).await.unwrap().get(),
        r#"{"some":"s-1"}"#
    );
    let bob = connect(&front, Caller::new("user:bob").with_session("s-9"));
    assert_eq!(text(&bob, "desk.who").await, "user:bob s-9");
    let agent = connect(&front, Caller::new("key:ab"));
    assert_eq!(text(&agent, "desk.who").await, "key:ab -");
}

#[tokio::test]
async fn the_forwarders_own_session_is_never_the_forwarded_callers() {
    let mut back = desk(|_, _, _| true);
    back.trust_forwarder("front", "desk.who");
    let back = Arc::new(back);
    let front = connect(&back, Caller::new("front").with_session("fronts-own"));

    let with = json!({"method":"desk.who","principal":"user:ada","session":"s-1"});
    let got: String = serde_json::from_str(front.call("_as", with).await.unwrap().get()).unwrap();
    assert_eq!(got, "user:ada s-1");

    let without = json!({"method":"desk.who","principal":"user:ada"});
    let got: String = serde_json::from_str(front.call("_as", without).await.unwrap().get()).unwrap();
    assert_eq!(got, "user:ada -");

    let empty = json!({"method":"desk.who","principal":"user:ada","session":""});
    assert_eq!(front.call("_as", empty).await.unwrap_err().code(), Some("invalid-params"));

    // A peer that is not a trusted forwarder cannot name a session at all.
    let stranger = connect(&back, Caller::new("user:mallory"));
    let claim = json!({"method":"desk.who","principal":"user:ada","session":"s-1"});
    assert_eq!(stranger.call("_as", claim).await.unwrap_err().code(), Some("forbidden"));
}

/// A back whose desk the front may forward to, and which wants every
/// forwarded caller named as a session: `sessions` is the application's own
/// table of session id to principal.
fn strict_back(sessions: &'static [(&'static str, &'static str)]) -> Arc<Server> {
    let mut back = desk(|_, _, _| true);
    back.trust_forwarder("front", "desk.who");
    back.require_forwarded_session(move |principal, session| sessions.contains(&(session, principal)));
    Arc::new(back)
}

#[tokio::test]
async fn a_forwarded_call_with_no_session_is_refused_where_one_is_required() {
    let back = strict_back(&[("s-1", "user:ada")]);
    let front = connect(&back, Caller::new("front"));

    let named = json!({"method":"desk.who","principal":"user:ada","session":"s-1"});
    let got: String = serde_json::from_str(front.call("_as", named).await.unwrap().get()).unwrap();
    assert_eq!(got, "user:ada s-1");

    let dropped = json!({"method":"desk.who","principal":"user:ada"});
    let refused = front.call("_as", dropped).await.unwrap_err();
    assert_eq!(refused.code(), Some("forbidden"));

    // Through a mounted remote, as a front forwards: a caller with no session stops at the back.
    let mut server = Server::new();
    server.mount("desk", Box::new(Remote::new(connect(&back, Caller::new("front")), "desk").for_caller()));
    let server = Arc::new(server);
    assert_eq!(text(&connect(&server, Caller::new("user:ada").with_session("s-1")), "desk.who").await, "user:ada s-1");
    assert_eq!(connect(&server, Caller::new("user:ada")).call("desk.who", ()).await.unwrap_err().code(), Some("forbidden"));

    // What the back admitted itself is not a forwarded call and is as it was.
    assert_eq!(text(&connect(&back, Caller::new("key:ab")), "desk.who").await, "key:ab -");
}

#[tokio::test]
async fn a_forwarded_session_must_be_the_forwarded_principals() {
    let back = strict_back(&[("s-1", "user:ada"), ("s-9", "user:bob")]);
    let front = connect(&back, Caller::new("front"));
    for (principal, session) in [("user:ada", "s-9"), ("user:bob", "s-1"), ("user:ada", "s-0"), ("user:mallory", "s-1")] {
        let paired = json!({"method":"desk.who","principal":principal,"session":session});
        assert_eq!(front.call("_as", paired).await.unwrap_err().code(), Some("forbidden"), "{principal} as {session}");
    }
    let own = json!({"method":"desk.who","principal":"user:bob","session":"s-9"});
    let got: String = serde_json::from_str(front.call("_as", own).await.unwrap().get()).unwrap();
    assert_eq!(got, "user:bob s-9");
    // A peer that is not trusted to forward learns nothing of which pairs stand.
    let stranger = connect(&back, Caller::new("user:mallory"));
    let claim = json!({"method":"desk.who","principal":"user:ada","session":"s-1"});
    let refusal = stranger.call("_as", claim).await.unwrap_err().to_string();
    assert!(refusal.contains("this peer may not forward the caller on this method"), "{refusal}");
}

#[tokio::test]
async fn a_caller_says_whether_a_forwarder_vouched_for_it() {
    let mut back = Server::new();
    seen::serve(seen::Seen, &mut back, "seen");
    back.authorize_grants(|_, _, _| true);
    back.trust_forwarder("front", "seen.how");
    let back = Arc::new(back);
    let direct = connect(&back, Caller::new("front"));
    assert_eq!(text(&direct, "seen.how").await, "direct");
    // Vouching for its own name is still a forwarded call.
    for principal in ["user:ada", "front"] {
        let call = json!({"method":"seen.how","principal":principal});
        let got: String = serde_json::from_str(direct.call("_as", call).await.unwrap().get()).unwrap();
        assert_eq!(got, "forwarded");
    }
    assert!(!Caller::new("user:ada").with_session("s-1").forwarded());
}

#[plexus::activation]
mod seen {
    use plexus::Caller;

    pub struct Seen;

    roles! {
        groups read;
        reader = read;
    }

    impl Seen {
        #[group(read)]
        pub fn how(&self, caller: &Caller) -> &'static str {
            if caller.forwarded() { "forwarded" } else { "direct" }
        }
    }
}

// A root that registers the desk and then sets something on the server it
// was handed, as a handwritten `Serve` may.
struct Sets(fn(&mut Server));

impl Serve for Sets {
    const NAME: &'static str = "desk";

    fn serve(self, server: &mut Server, at: &str) {
        desk::Desk.serve(server, at);
        (self.0)(server);
    }

    fn held<P, G>(&self, _: &plexus::__private::Local<P>, _: G, _: &mut Server, _: &str)
    where
        P: Send + 'static,
        G: for<'a> Fn(&'a P) -> &'a Self + Copy + Send + Sync + 'static,
    {
        unreachable!("registered as a root")
    }
}

#[tokio::test]
async fn a_root_that_sets_what_its_registry_would_drop_is_refused_by_name() {
    // What a root can set on its own server that the registry's server
    // would not carry: each is refused, named, where it was dropped before.
    type Setting = (&'static str, fn(&mut Server));
    let settings: [Setting; 5] = [
        ("require_forwarded_session", |server| server.require_forwarded_session(|_, _| false)),
        ("forwarded_session_ends", |server| server.forwarded_session_ends(|_, _| Some(futures::future::ready(())))),
        ("authorize_grants", |server| server.authorize_grants(|_, _, _| false)),
        ("trust_forwarder", |server| server.trust_forwarder("front", "desk.who")),
        ("Activations::server", |server| *server = Activations::default().server()),
    ];
    for (named, set) in settings {
        // Staged before anything is served: nothing is answered, and the
        // connection ends saying which setting it was.
        let registry = Activations::default();
        registry.insert(Sets(set)).unwrap();
        let mut server = registry.server();
        server.authorize_grants(|_, _, _| true);
        server.trust_forwarder("front", "desk.who");
        let server = Arc::new(server);
        let (near, far) = pair();
        let served = tokio::spawn(server.serve_as(far, Caller::new("front")));
        let (conn, driver) = Connection::new(near, None);
        tokio::spawn(driver);
        let call = json!({"method":"desk.who","principal":"user:ada"});
        let answered = conn.call("_as", call).await;
        assert!(answered.is_err(), "{named}: a forwarded call with no session was answered: {answered:?}");
        let refused = served.await.unwrap().unwrap_err().to_string();
        assert!(refused.contains(named), "{named}: {refused}");

        // Registered while the registry serves: the insert is refused, and
        // what was served goes on.
        let registry = Activations::default();
        let server = Arc::new(registry.server());
        let conn = connect(&server, Caller::new("front"));
        conn.call("_tree", ()).await.unwrap();
        let refused = registry.insert(Sets(set)).unwrap_err().to_string();
        assert!(refused.contains(named), "{named}: {refused}");
        assert_eq!(conn.call("desk.who", ()).await.unwrap_err().code(), Some("not-found"));
    }
}

#[tokio::test]
async fn a_root_that_sets_nothing_of_the_servers_is_registered_and_the_registrys_requirement_holds() {
    let registry = Activations::default();
    registry.insert(Sets(|_| {})).unwrap();
    let mut server = registry.server();
    server.authorize_grants(|_, _, _| true);
    server.trust_forwarder("front", "desk.who");
    server.require_forwarded_session(|principal, session| (principal, session) == ("user:ada", "s-1"));
    let front = connect(&Arc::new(server), Caller::new("front"));
    let named = json!({"method":"desk.who","principal":"user:ada","session":"s-1"});
    let got: String = serde_json::from_str(front.call("_as", named).await.unwrap().get()).unwrap();
    assert_eq!(got, "user:ada s-1");
    let dropped = json!({"method":"desk.who","principal":"user:ada"});
    assert_eq!(front.call("_as", dropped).await.unwrap_err().code(), Some("forbidden"));
}

#[plexus::activation]
mod vault {
    use plexus::Caller;

    pub struct Vault;

    roles! {
        groups read;
        reader = read;
    }

    impl Vault {
        #[group(read)]
        pub fn peek(&self, caller: &Caller) -> String {
            caller.principal().to_owned()
        }
    }
}

fn forwarded(method: &str, principal: &str, session: Option<&str>) -> serde_json::Value {
    match session {
        Some(session) => json!({"method":method,"principal":principal,"session":session}),
        None => json!({"method":method,"principal":principal}),
    }
}

#[tokio::test]
async fn a_forwarder_learns_nothing_of_sessions_where_it_may_not_forward() {
    let mut back = desk(|_, _, _| true);
    vault::serve(vault::Vault, &mut back, "vault");
    back.trust_forwarder("front", "desk.who");
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    back.require_forwarded_session(move |principal, session| {
        count.fetch_add(1, Ordering::SeqCst);
        (principal, session) == ("user:ada", "s-1")
    });
    let back = Arc::new(back);
    let front = connect(&back, Caller::new("front"));
    let stranger = connect(&back, Caller::new("user:mallory"));

    // The pair that stands, a session that does not, another principal's, and none.
    let pairs = [("user:ada", Some("s-1")), ("user:ada", Some("s-2")), ("user:bob", Some("s-1")), ("user:ada", None)];
    // Metadata and methods of a place it forwards nothing in, a place that
    // is not there, names beside and below the one it is trusted for.
    let elsewhere = ["vault._hash", "vault._ir", "vault.peek", "vault.nothing", "nowhere._hash", "nowhere._ir", "des._hash", "desk.whom._hash", "desk.stamp", "_tree", "_hash"];
    for address in elsewhere {
        for (principal, session) in pairs {
            let call = forwarded(address, principal, session);
            let said = front.call("_as", &call).await.unwrap_err();
            let to_a_stranger = stranger.call("_as", &call).await.unwrap_err();
            assert_eq!(said.to_string(), to_a_stranger.to_string(), "{address} as {principal} {session:?}");
            assert_eq!(said.code(), Some("forbidden"));
        }
    }
    assert_eq!(asked.load(Ordering::SeqCst), 0, "the session check was reached where the forwarder may not forward");

    // The method it may forward is a word a client asks about before calling
    // it. The answer is that it is no place, whatever pair is named, and the
    // session is not looked at to give it.
    for word in ["desk.who._hash", "desk.who._ir"] {
        for (principal, session) in pairs {
            let said = front.call("_as", forwarded(word, principal, session)).await.unwrap_err();
            assert_eq!(said.code(), Some("not-found"), "{word} as {principal} {session:?}");
        }
    }
    assert_eq!(asked.load(Ordering::SeqCst), 0, "the session check was reached for a word that is no place");

    // Where it may forward, the place's description is its to ask, under the same check of the session.
    for address in ["desk._hash", "desk._ir"] {
        front.call("_as", forwarded(address, "user:ada", Some("s-1"))).await.unwrap();
        for (principal, session) in &pairs[1..] {
            let refused = front.call("_as", forwarded(address, principal, *session)).await.unwrap_err();
            assert_eq!(refused.code(), Some("forbidden"), "{address} as {principal} {session:?}");
        }
    }
    // Asked directly, a description is as public as it was.
    stranger.call("vault._hash", ()).await.unwrap();
}

struct Dropped(Arc<AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[plexus::activation]
mod feed {
    use super::*;

    pub struct Feed {
        pub dropped: Arc<AtomicUsize>,
        pub waiting: Arc<AtomicBool>,
    }

    roles! {
        groups read;
        reader = read;
    }

    impl Feed {
        /// One tick, then nothing for as long as it is held.
        #[group(read)]
        pub fn ticks(&self) -> impl futures::Stream<Item = u32> {
            let held = Dropped(self.dropped.clone());
            futures::stream::once(async { 0 }).chain(futures::stream::pending()).map(move |n| {
                let _ = &held;
                n
            })
        }

        /// An answer that never comes.
        #[group(read)]
        pub async fn wait(&self) -> u32 {
            let _held = Dropped(self.dropped.clone());
            self.waiting.store(true, Ordering::SeqCst);
            futures::future::pending().await
        }
    }
}

const SOON: Duration = Duration::from_secs(2);

#[tokio::test]
async fn a_forwarded_call_ends_when_the_receiver_is_told_its_session_ended() {
    let (dropped, waiting) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    let mut back = Server::new();
    feed::serve(feed::Feed { dropped: dropped.clone(), waiting: waiting.clone() }, &mut back, "feed");
    back.authorize_grants(|_, _, _| true);
    back.trust_forwarder("front", "feed.ticks");
    back.trust_forwarder("front", "feed.wait");
    // The application's own: when the session `s-1` ends. It has nothing to say of any other.
    let (end, ending) = futures::channel::oneshot::channel::<()>();
    let ending = ending.map(|_| ()).shared();
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    back.forwarded_session_ends(move |principal, session| {
        seen.lock().unwrap().push(format!("{principal} {session}"));
        (session == "s-1").then(|| ending.clone())
    });
    let back = Arc::new(back);
    let front = connect(&back, Caller::new("front"));

    let mut under = front.stream("_as", forwarded("feed.ticks", "user:ada", Some("s-1"))).unwrap();
    under.next().await.unwrap().unwrap();
    let mut other = front.stream("_as", forwarded("feed.ticks", "user:bob", Some("s-9"))).unwrap();
    other.next().await.unwrap().unwrap();
    let mut sessionless = front.stream("_as", forwarded("feed.ticks", "key:ab", None)).unwrap();
    sessionless.next().await.unwrap().unwrap();
    let long = tokio::spawn(front.call("_as", forwarded("feed.wait", "user:ada", Some("s-1"))));
    while !waiting.load(Ordering::SeqCst) {
        tokio::task::yield_now().await;
    }
    // The same session on a connection the receiver admitted itself is not a forwarded call.
    let direct = connect(&back, Caller::new("user:ada").with_session("s-1"));
    let mut own = direct.stream("feed.ticks", ()).unwrap();
    own.next().await.unwrap().unwrap();
    assert_eq!(*asked.lock().unwrap(), ["user:ada s-1", "user:bob s-9", "user:ada s-1"]);
    assert_eq!(dropped.load(Ordering::SeqCst), 0);

    end.send(()).unwrap();
    let ended = tokio::time::timeout(SOON, under.next()).await.expect("the stream outlived its session").unwrap().unwrap_err();
    assert_eq!(ended.code(), Some("forbidden"));
    assert!(ended.to_string().contains("session ended"), "{ended}");
    assert!(tokio::time::timeout(SOON, under.next()).await.unwrap().is_none());
    let refused = tokio::time::timeout(SOON, long).await.expect("the call outlived its session").unwrap().unwrap_err();
    assert_eq!(refused.code(), Some("forbidden"));
    // The method's stream and its future are dropped, on the activation's
    // own thread, not left running unheard.
    let started = std::time::Instant::now();
    while dropped.load(Ordering::SeqCst) != 2 {
        assert!(started.elapsed() < SOON, "{} of the two were dropped", dropped.load(Ordering::SeqCst));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // Nobody else's call ended.
    for held in [&mut other, &mut sessionless, &mut own] {
        assert!(tokio::time::timeout(Duration::from_millis(100), held.next()).await.is_err());
    }
    // A call opened under the session after it ended is over before the method runs.
    let mut late = front.stream("_as", forwarded("feed.ticks", "user:ada", Some("s-1"))).unwrap();
    let first = tokio::time::timeout(SOON, late.next()).await.unwrap().unwrap();
    assert_eq!(first.unwrap_err().code(), Some("forbidden"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(dropped.load(Ordering::SeqCst), 2, "the method ran for a session that had ended");
}

// A child written by hand, which sets the requirement on the server it is held in.
pub struct Annex;

impl Serve for Annex {
    const NAME: &'static str = "annex";

    fn serve(self, _: &mut Server, _: &str) {
        unreachable!("held as a child")
    }

    fn held<P, G>(&self, _: &plexus::__private::Local<P>, _: G, server: &mut Server, at: &str)
    where
        P: Send + 'static,
        G: for<'a> Fn(&'a P) -> &'a Self + Copy + Send + Sync + 'static,
    {
        server.method(&format!("{at}.ping"), |_| async { plexus::raw(&1u32) });
        server.require_forwarded_session(|_, _| false);
    }
}

#[plexus::activation]
mod hall {
    use super::Annex;

    pub struct Hall {
        pub annex: Annex,
    }

    impl Hall {
        pub fn name(&self) -> &'static str {
            "hall"
        }

        /// Selected at each opening: its routes are made then, on a server of their own.
        #[child]
        pub fn annex(&self, floor: u32) -> &Annex {
            let _ = floor;
            &self.annex
        }
    }
}

#[tokio::test]
async fn a_child_that_sets_the_requirement_where_it_is_held_is_refused_by_name() {
    let mut server = Server::new();
    hall::serve(hall::Hall { annex: Annex }, &mut server, "hall");
    let conn = connect(&Arc::new(server), Caller::new("user:ada"));
    assert_eq!(text(&conn, "hall.name").await, "hall");
    let refused = conn.call("hall.annex[floor=1].ping", ()).await.unwrap_err();
    assert_eq!(refused.code(), Some("internal"));
    assert!(refused.to_string().contains("require_forwarded_session"), "{refused}");
}
