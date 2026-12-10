//! LGRANT-11: the platform's operators, named at start, apart from every
//! role of the application. `board` stands for a platform service (`ui`):
//! its readers are the application's to say, its writes the operators'.
//! `desk` is the application's own, with roles spelled as a platform's are.
#![cfg(feature = "tokio")]

use std::sync::{Arc, Mutex};

use futures::StreamExt;
use plexus::{Caller, Connection, Operators, Server, pair};
use serde_json::{Value, json};

#[plexus::activation]
mod board {
    use super::*;

    #[derive(Default)]
    pub struct Board;

    roles! {
        groups read, write;

        viewer = read;
        plexus::operator = all;
    }

    impl Board {
        #[group(read)]
        pub fn look(&self) -> String {
            "the page".into()
        }

        #[group(read)]
        pub fn follow(&self) -> impl futures::Stream<Item = u32> + Send + 'static {
            futures::stream::iter(0..).then(|n| async move {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                n
            })
        }

        #[group(write)]
        pub fn author(&self, caller: &Caller) -> String {
            format!("authored by {}", caller.principal())
        }
    }
}

#[plexus::activation]
mod desk {
    #[derive(Default)]
    pub struct Desk;

    // The application's roles, two of them spelled as `ui`'s and the
    // platform's are (MPORT-20).
    roles! {
        groups read, write;

        editor   = read + write;
        operator = editor;
        admin    = all;
    }

    impl Desk {
        #[group(read)]
        pub fn members(&self) -> Vec<String> {
            vec!["ada".into()]
        }

        #[group(write)]
        pub fn grant(&self) -> bool {
            true
        }
    }
}

/// The board as a child, selected under its parent's path.
#[plexus::activation]
mod house {
    use super::board::Board;

    #[derive(Default)]
    pub struct House {
        pub board: Board,
    }

    impl House {
        #[child]
        pub fn board(&self) -> &Board {
            &self.board
        }
    }
}

const OP: &str = "key:op";

fn connect(server: &Arc<Server>, caller: Option<Caller>) -> Connection {
    let (near, far) = pair();
    match caller {
        Some(caller) => tokio::spawn(server.serve_as(far, caller)),
        None => tokio::spawn(server.serve(far)),
    };
    let (conn, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    conn
}

fn who(name: &str) -> Option<Caller> {
    Some(Caller::new(name))
}

/// Every grant the application's policy was asked about, and the roles it was shown.
type Asked = Arc<Mutex<Vec<(String, Vec<String>)>>>;

/// The board at `board`, and again under `house`; the desk; `op` the
/// operator; and the application's policy as given, every role it is
/// shown kept in `asked`.
fn served(operators: Option<Operators>, policy: impl Fn(&Caller, &str, &[&str]) -> bool + Send + Sync + 'static) -> (Arc<Server>, Asked) {
    let mut server = Server::new();
    board::serve(board::Board, &mut server, "board");
    house::serve(house::House::default(), &mut server, "house");
    desk::serve(desk::Desk, &mut server, "desk");
    if let Some(operators) = operators {
        server.operators(operators);
    }
    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    server.authorize_grants(move |caller, grant, roles| {
        seen.lock().unwrap().push((grant.to_owned(), roles.iter().map(|r| r.to_string()).collect()));
        policy(caller, grant, roles)
    });
    (Arc::new(server), asked)
}

async fn code(conn: &Connection, method: &str) -> Result<Value, String> {
    match conn.call(method, json!({})).await {
        Ok(answer) => Ok(serde_json::from_str(answer.get()).unwrap()),
        Err(e) => Err(e.code().unwrap_or("none").to_owned()),
    }
}

#[tokio::test]
async fn an_operator_named_at_start_is_served_the_platform_s_writes_here_and_under_a_child() {
    let (server, _) = served(Some(Operators::named([OP])), |_, _, _| false);
    let op = connect(&server, who(OP));
    assert_eq!(code(&op, "board.author").await, Ok(json!("authored by key:op")));
    assert_eq!(code(&op, "house.board.author").await, Ok(json!("authored by key:op")), "a child selected under a path is decided by the same operators");
    assert_eq!(code(&op, "board.look").await, Ok(json!("the page")), "the platform's role holds its reads too");
}

#[tokio::test]
async fn nobody_else_is_served_them_whatever_roles_the_application_gives() {
    // The application's policy admits everybody to everything it is asked.
    let (server, asked) = served(Some(Operators::named([OP])), |_, _, _| true);
    for name in ["admin", "editor", "operator", "key:stranger"] {
        let conn = connect(&server, who(name));
        assert_eq!(code(&conn, "board.author").await, Err("forbidden".into()), "{name}");
        assert_eq!(code(&conn, "house.board.author").await, Err("forbidden".into()), "{name} under the child");
        assert_eq!(code(&conn, "board.look").await, Ok(json!("the page")), "{name}: reading is the application's to say");
    }
    assert_eq!(code(&connect(&server, None), "board.author").await, Err("unauthenticated".into()));
    let asked = asked.lock().unwrap();
    assert!(asked.iter().all(|(grant, _)| grant != "board.author"), "the policy is never asked about a method only the platform's role holds: {asked:?}");
    assert!(asked.iter().all(|(_, roles)| roles.iter().all(|r| !r.contains(':'))), "nor shown the platform's role: {asked:?}");
    assert!(asked.iter().any(|(grant, roles)| grant == "board.look" && roles == &["viewer"]), "{asked:?}");
}

#[tokio::test]
async fn an_application_role_spelled_as_a_platform_s_admits_nothing_of_the_platform() {
    // MPORT-20: the application gives `editor` and `operator` by name, as a
    // policy that reads role names does; `ui`'s writes were held by roles of
    // the same names. Its own methods are served; the board's writes are not.
    let (server, _) = served(Some(Operators::named([OP])), |caller, _, roles| {
        let held: &[&str] = if caller.principal() == "ticket-editor" { &["editor", "operator"] } else { &[] };
        held.iter().any(|h| roles.contains(h))
    });
    let editor = connect(&server, who("ticket-editor"));
    assert_eq!(code(&editor, "desk.grant").await, Ok(json!(true)), "the application's own `operator` holds its own write");
    assert_eq!(code(&editor, "board.author").await, Err("forbidden".into()));
    assert_eq!(code(&editor, "house.board.author").await, Err("forbidden".into()));
}

#[tokio::test]
async fn a_second_policy_does_not_replace_the_operators() {
    let mut server = Server::new();
    board::serve(board::Board, &mut server, "board");
    house::serve(house::House::default(), &mut server, "house");
    server.operators(Operators::named([OP]));
    server.authorize_grants(|_, _, _| false);
    // LGRANT-9: a second policy replaces the first. It never reaches the
    // platform's tier.
    server.authorize_grants(|_, _, _| true);
    let server = Arc::new(server);
    assert_eq!(code(&connect(&server, who("admin")), "board.author").await, Err("forbidden".into()));
    assert_eq!(code(&connect(&server, who("admin")), "house.board.author").await, Err("forbidden".into()));
    assert_eq!(code(&connect(&server, who(OP)), "board.author").await, Ok(json!("authored by key:op")));
}

#[tokio::test]
async fn an_operator_holds_nothing_of_the_application_s_by_being_one() {
    let (server, _) = served(Some(Operators::named([OP])), |caller, _, roles| caller.principal() == "admin" && roles.contains(&"admin"));
    let op = connect(&server, who(OP));
    assert_eq!(code(&op, "desk.members").await, Err("forbidden".into()), "an operator reading a member list is refused as anybody's would be");
    assert_eq!(code(&op, "desk.grant").await, Err("forbidden".into()));
    let admin = connect(&server, who("admin"));
    assert_eq!(code(&admin, "desk.members").await, Ok(json!(["ada"])));
    assert_eq!(code(&admin, "board.author").await, Err("forbidden".into()), "and the application's admin is no operator");
}

#[tokio::test]
async fn with_no_operators_named_nobody_writes_the_platform() {
    let (server, _) = served(None, |_, _, _| true);
    assert_eq!(code(&connect(&server, who(OP)), "board.author").await, Err("forbidden".into()));
    assert_eq!(code(&connect(&server, who(OP)), "_operator").await, Ok(json!({ "operator": false })));
}

#[tokio::test]
#[should_panic(expected = "the operators are named once")]
async fn the_operators_are_named_once() {
    let mut server = Server::new();
    server.operators(Operators::named([OP]));
    server.operators(Operators::named(["key:another"]));
}

#[tokio::test]
async fn no_call_changes_the_operators() {
    let (server, _) = served(Some(Operators::named([OP])), |_, _, _| true);
    let admin = connect(&server, who("admin"));
    for method in ["_operators", "_operator.add", "_operator.remove", "operators.add", "plexus.operators"] {
        assert_eq!(code(&admin, method).await, Err("not-found".into()), "{method}");
    }
    let tree = code(&admin, "_tree").await.unwrap();
    assert!(!tree.to_string().contains("operator"), "nothing served is about operators: {tree}");
    assert_eq!(code(&admin, "board.author").await, Err("forbidden".into()), "and asking changed nothing");
}

#[tokio::test]
async fn a_caller_learns_their_own_tier_and_nobody_else_s() {
    let (server, _) = served(Some(Operators::named([OP])), |_, _, _| true);
    assert_eq!(code(&connect(&server, who(OP)), "_operator").await, Ok(json!({ "operator": true })));
    let admin = connect(&server, who("admin"));
    assert_eq!(code(&admin, "_operator").await, Ok(json!({ "operator": false })));
    let named = admin.call("_operator", json!({ "principal": OP })).await.unwrap();
    assert_eq!(serde_json::from_str::<Value>(named.get()).unwrap(), json!({ "operator": false }), "naming another principal answers your own");
    assert_eq!(code(&connect(&server, None), "_operator").await, Err("unauthenticated".into()));
}

#[tokio::test]
async fn an_application_may_narrow_who_counts_and_a_forwarder_never_makes_one() {
    let operators = Operators::named([OP]).narrowed(|caller| caller.session() != Some("narrow"));
    let (server, _) = {
        let mut server = Server::new();
        board::serve(board::Board, &mut server, "board");
        server.operators(operators);
        server.trust_forwarder("key:service", "board.author");
        server.authorize_grants(|_, _, _| true);
        (Arc::new(server), ())
    };
    let narrowed = connect(&server, Some(Caller::new(OP).with_session("narrow")));
    assert_eq!(code(&narrowed, "board.author").await, Err("forbidden".into()));
    assert_eq!(code(&narrowed, "_operator").await, Ok(json!({ "operator": false })));
    let whole = connect(&server, Some(Caller::new(OP).with_session("whole")));
    assert_eq!(code(&whole, "board.author").await, Ok(json!("authored by key:op")));
    // A service trusted to forward on the very method still cannot vouch an operator in.
    let service = connect(&server, who("key:service"));
    let forwarded = service.call("_as", json!({ "method": "board.author", "principal": OP })).await.unwrap_err();
    assert_eq!(forwarded.code(), Some("forbidden"));
}

#[tokio::test]
async fn a_service_started_again_without_an_operator_refuses_them_at_the_next_call() {
    let (before, _) = served(Some(Operators::named([OP])), |_, _, _| false);
    let op = connect(&before, who(OP));
    let mut follow = op.stream("board.follow", json!({})).unwrap();
    assert!(matches!(follow.next().await, Some(Ok(_))), "a held-open platform stream, open");
    assert_eq!(code(&op, "board.author").await, Ok(json!("authored by key:op")));
    drop(follow);
    drop(op);
    drop(before);
    // Started again, `op` no longer named.
    let (after, _) = served(Some(Operators::named(["key:someone-else"])), |_, _, _| false);
    let op = connect(&after, who(OP));
    assert_eq!(code(&op, "board.author").await, Err("forbidden".into()));
    // Reading is the application's to say, and this one says no to all.
    let mut follow = op.stream("board.follow", json!({})).unwrap();
    assert!(matches!(follow.next().await, Some(Err(e)) if e.code() == Some("forbidden")), "nor follows the page");
}
