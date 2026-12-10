//! Whoever holds a process, at the other end of its stdin and stdout, may be
//! trusted to forward its callers: on every address, its grant decision
//! taken as made unless a policy is set here. Nobody else gains anything.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use plexus::{Activations, Caller, Connection, Remote, Serve, Server, pair};
use serde_json::json;
use tokio::process::Command;

#[path = "../src/bin/test-held/activation.rs"]
mod activation;

use activation::desk;

fn desk_server(set: impl FnOnce(&mut Server)) -> Arc<Server> {
    let mut server = Server::new();
    desk::serve(desk::Desk, &mut server, "desk");
    set(&mut server);
    Arc::new(server)
}

fn driven(near: plexus::Channel) -> Connection {
    let (conn, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    conn
}

/// A connection to `server` as its holder.
fn held(server: &Arc<Server>) -> Connection {
    let (near, far) = pair();
    tokio::spawn(server.serve_held(far));
    driven(near)
}

fn connect(server: &Arc<Server>, caller: Option<Caller>) -> Connection {
    let (near, far) = pair();
    match caller {
        Some(caller) => tokio::spawn(server.serve_as(far, caller)),
        None => tokio::spawn(server.serve(far)),
    };
    driven(near)
}

/// A front that mounts the desk of `back` and forwards each caller to it.
fn front(back: Connection) -> Arc<Server> {
    let mut front = Server::new();
    front.mount("desk", Box::new(Remote::new(back, "desk").for_caller()));
    Arc::new(front)
}

async fn text(conn: &Connection, method: &str, params: serde_json::Value) -> String {
    serde_json::from_str(conn.call(method, params).await.unwrap().get()).unwrap()
}

async fn code(conn: &Connection, method: &str, params: serde_json::Value) -> String {
    conn.call(method, params).await.unwrap_err().code().unwrap_or("-").to_owned()
}

fn as_(method: &str, principal: &str, session: Option<&str>) -> serde_json::Value {
    let mut call = json!({"method": method, "principal": principal});
    if let Some(session) = session {
        call["session"] = json!(session);
    }
    call
}

#[tokio::test]
async fn forwarded_through_the_holder_a_method_reads_its_callers_principal_and_session() {
    let back = desk_server(|s| s.trust_holder());
    let front = front(held(&back));
    let ada = connect(&front, Some(Caller::new("user:ada").with_session("s-1")));
    assert_eq!(text(&ada, "desk.who", json!({})).await, "user:ada s-1 holder forwarded held");
    assert_eq!(text(&ada, "desk.anyone", json!({})).await, "user:ada s-1 holder forwarded held");
    let agent = connect(&front, Some(Caller::new("key:ab")));
    assert_eq!(text(&agent, "desk.who", json!({})).await, "key:ab - holder forwarded held");

    // The envelope itself, as the holder sends it.
    let holder = held(&back);
    assert_eq!(text(&holder, "_as", as_("desk.who", "user:bob", Some("s-9"))).await, "user:bob s-9 holder forwarded held");
    assert_eq!(code(&holder, "_as", as_("desk.who", "", None)).await, "invalid-params");
    assert_eq!(code(&holder, "_as", as_("desk.who", "user:bob", Some(""))).await, "invalid-params");
    assert_eq!(code(&holder, "_as", json!({"principal": "user:bob"})).await, "invalid-params");
}

#[tokio::test]
async fn the_holders_own_call_runs_with_no_caller() {
    let back = desk_server(|s| s.trust_holder());
    let holder = held(&back);
    assert_eq!(code(&holder, "desk.who", json!({})).await, "unauthenticated");
    assert_eq!(code(&holder, "desk.stamp", json!({})).await, "unauthenticated");
    assert_eq!(text(&holder, "desk.anyone", json!({})).await, "nobody");
    assert_eq!(text(&holder, "desk.open", json!({})).await, "open");
    holder.call("desk._ir", ()).await.unwrap();
    holder.call("desk._hash", ()).await.unwrap();
    holder.call("_tree", ()).await.unwrap();
    // Even named as the holder is, a signed-in caller is not it.
    let named = connect(&back, Some(Caller::new("holder")));
    assert_eq!(text(&named, "desk.who", json!({})).await, "holder - holder direct unheld");
    assert_eq!(code(&named, "_as", as_("desk.who", "user:ada", None)).await, "forbidden");
}

#[tokio::test]
async fn a_grant_is_the_holders_decision_unless_a_policy_is_set_here() {
    // No policy: the holder decided before it forwarded.
    let back = desk_server(|s| s.trust_holder());
    let holder = held(&back);
    assert_eq!(text(&holder, "_as", as_("desk.stamp", "user:ada", None)).await, "user:ada - holder forwarded held");
    // ...but for nobody else.
    let ada = connect(&back, Some(Caller::new("user:ada")));
    assert_eq!(code(&ada, "desk.stamp", json!({})).await, "forbidden");

    // A policy is asked, sees the forwarded caller, and decides.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let saw = seen.clone();
    let back = desk_server(move |s| {
        s.trust_holder();
        s.authorize_grants(move |caller, grant, roles| {
            saw.lock().unwrap().push((caller.principal().to_owned(), caller.held(), grant.to_owned(), roles.join(",")));
            caller.principal() == "user:bob"
        });
    });
    let front = front(held(&back));
    let ada = connect(&front, Some(Caller::new("user:ada").with_session("s-1")));
    assert_eq!(code(&ada, "desk.stamp", json!({})).await, "forbidden");
    let bob = connect(&front, Some(Caller::new("user:bob")));
    assert_eq!(text(&bob, "desk.stamp", json!({})).await, "user:bob - holder forwarded held");
    assert_eq!(
        *seen.lock().unwrap(),
        [
            ("user:ada".to_owned(), true, "desk.stamp".to_owned(), "reader".to_owned()),
            ("user:bob".to_owned(), true, "desk.stamp".to_owned(), "reader".to_owned()),
        ]
    );
}

#[tokio::test]
async fn the_holder_forwards_on_every_address_and_a_trusted_forwarder_does_not() {
    let back = desk_server(|s| {
        s.trust_holder();
        s.authorize_grants(|_, _, _| true);
        s.trust_forwarder("front", "desk.stamp");
    });
    let holder = held(&back);
    // A method with no grant, and any reflection.
    assert_eq!(text(&holder, "_as", as_("desk.who", "user:ada", None)).await, "user:ada - holder forwarded held");
    assert_eq!(text(&holder, "_as", as_("desk.open", "user:ada", None)).await, "open");
    for reflection in ["desk._ir", "desk._hash", "desk._stores", "_tree"] {
        holder.call("_as", as_(reflection, "user:ada", None)).await.unwrap();
    }
    assert_eq!(code(&holder, "_as", as_("desk.gone", "user:ada", None)).await, "not-found");
    assert_eq!(code(&holder, "desk.gone", json!({})).await, "not-found");

    // A forwarder trusted for one method with a grant: that and nothing more.
    let peer = connect(&back, Some(Caller::new("front")));
    assert_eq!(text(&peer, "_as", as_("desk.stamp", "user:ada", None)).await, "user:ada - front forwarded unheld");
    assert_eq!(code(&peer, "_as", as_("desk.who", "user:ada", None)).await, "forbidden");
    assert_eq!(code(&peer, "_as", as_("desk.open", "user:ada", None)).await, "forbidden");
}

#[tokio::test]
async fn nobody_but_the_holder_gains_from_trusting_it() {
    let back = desk_server(|s| {
        s.trust_holder();
        s.authorize_grants(|caller, _, _| caller.forwarded());
        s.trust_forwarder("front", "desk.stamp");
    });
    // Served plainly, the envelope still needs a signed-in peer.
    let plain = connect(&back, None);
    assert_eq!(code(&plain, "_as", as_("desk.who", "user:ada", None)).await, "unauthenticated");
    assert_eq!(code(&plain, "_as", as_("desk.stamp", "user:ada", None)).await, "unauthenticated");
    // A signed-in peer that is not trusted is refused.
    let stranger = connect(&back, Some(Caller::new("user:mallory")));
    assert_eq!(code(&stranger, "_as", as_("desk.stamp", "user:ada", None)).await, "forbidden");
    assert_eq!(code(&stranger, "_as", as_("desk.who", "user:ada", None)).await, "forbidden");
    // A trusted forwarder's caller is never held.
    let peer = connect(&back, Some(Caller::new("front")));
    assert_eq!(text(&peer, "_as", as_("desk.stamp", "user:ada", None)).await, "user:ada - front forwarded unheld");
    assert!(!Caller::new("user:ada").held());
}

#[tokio::test]
async fn the_holders_forwarded_sessions_are_checked_as_any_forwarders() {
    let back = desk_server(|s| {
        s.trust_holder();
        s.require_forwarded_session(|principal, session| (principal, session) == ("user:ada", "s-1"));
    });
    let holder = held(&back);
    assert_eq!(text(&holder, "_as", as_("desk.who", "user:ada", Some("s-1"))).await, "user:ada s-1 holder forwarded held");
    assert_eq!(code(&holder, "_as", as_("desk.who", "user:ada", None)).await, "forbidden");
    assert_eq!(code(&holder, "_as", as_("desk.who", "user:ada", Some("s-2"))).await, "forbidden");
}

// A root that sets something on the server it was handed.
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
async fn a_root_that_trusts_the_holder_on_the_server_it_was_handed_is_refused_by_name() {
    // Registered while the registry serves: refused, and what was served goes on.
    let registry = Activations::default();
    let served = connect(&Arc::new(registry.server()), Some(Caller::new("front")));
    served.call("_tree", ()).await.unwrap();
    let refused = registry.insert(Sets(|server| server.trust_holder())).unwrap_err().to_string();
    assert!(refused.contains("trust_holder"), "{refused}");
    assert_eq!(code(&served, "desk.who", json!({})).await, "not-found");

    // Set on the registry's own server, it holds for every root.
    let registry = Activations::default();
    registry.insert(Sets(|_| {})).unwrap();
    let mut server = registry.server();
    server.trust_holder();
    let holder = held(&Arc::new(server));
    assert_eq!(text(&holder, "_as", as_("desk.stamp", "user:ada", None)).await, "user:ada - holder forwarded held");
}

#[tokio::test]
async fn a_child_process_that_trusts_its_holder_runs_what_the_holder_forwards() {
    let (mut child, channel) =
        plexus::stdio::child(Command::new(env!("CARGO_BIN_EXE_test-held")).kill_on_drop(true)).unwrap();
    let holder = driven(channel);
    assert_eq!(code(&holder, "desk.who", json!({})).await, "unauthenticated");
    assert_eq!(text(&holder, "desk.open", json!({})).await, "open");

    let front = front(holder);
    let ada = connect(&front, Some(Caller::new("user:ada").with_session("s-1")));
    assert_eq!(text(&ada, "desk.who", json!({})).await, "user:ada s-1 holder forwarded held");
    assert_eq!(text(&ada, "desk.stamp", json!({})).await, "user:ada s-1 holder forwarded held");

    // Closing its stdin ends the child.
    drop((ada, front));
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await.expect("the child exits").unwrap();
    assert!(status.success(), "{status}");
}

#[tokio::test]
async fn a_child_process_that_does_not_trust_its_holder_refuses_the_envelope() {
    let (mut child, channel) = plexus::stdio::child(
        Command::new(env!("CARGO_BIN_EXE_test-held")).env("PLEXUS_TEST_UNHELD", "1").kill_on_drop(true),
    )
    .unwrap();
    let conn = driven(channel);
    assert_eq!(code(&conn, "_as", as_("desk.who", "user:ada", None)).await, "unauthenticated");
    assert_eq!(code(&conn, "_as", as_("desk.stamp", "user:ada", None)).await, "unauthenticated");
    assert_eq!(code(&conn, "desk.who", json!({})).await, "unauthenticated");
    assert_eq!(text(&conn, "desk.open", json!({})).await, "open");
    drop(conn);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await.expect("the child exits").unwrap();
    assert!(status.success(), "{status}");
}
