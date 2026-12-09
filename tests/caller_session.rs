//! A caller names the session it signed in as: to the method, to the grant
//! policy, and to the far side of a trusted forwarding hop.
use std::collections::HashMap;
use std::sync::Arc;

use plexus::{Caller, Connection, Remote, Server, pair};
use serde_json::json;

#[plexus::activation(roles(reader = ["who", "session"], writer = [reader, "stamp"]))]
mod desk {
    use plexus::Caller;

    #[derive(Default)]
    pub struct Desk;

    impl Desk {
        /// The principal and the session the method was called as.
        pub fn who(&self, caller: &Caller) -> String {
            format!("{} {}", caller.principal(), caller.session().unwrap_or("-"))
        }

        pub fn session(&self, caller: &Caller) -> Option<String> {
            caller.session().map(str::to_owned)
        }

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
    assert_eq!(agent.call("desk.session", ()).await.unwrap().get(), "null");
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
    assert_eq!(text(&ada, "desk.session").await, "s-1");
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

#[plexus::activation(roles(reader = ["how"]))]
mod seen {
    use plexus::Caller;

    pub struct Seen;

    impl Seen {
        pub fn how(&self, caller: &Caller) -> &'static str {
            if caller.forwarded() { "forwarded" } else { "direct" }
        }
    }
}
