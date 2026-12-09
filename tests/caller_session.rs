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
