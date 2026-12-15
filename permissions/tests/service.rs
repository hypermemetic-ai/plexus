//! End-to-end peer injection across two edges, with public receiver methods.
use plexus::{Caller, Connection, activations};
use plexus_permissions::{
    Book, Lease,
    authority::{Boundary, Rule, Scope},
};
use serde_json::json;
use std::{
    future::pending,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::timeout};
use {archive::Archive, desk::Desk, report::Report};

struct Running(Arc<Notify>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.notify_one()
    }
}
#[plexus::activation]
mod archive {
    use super::{Arc, AtomicUsize, Notify, Ordering};
    pub struct Archive(pub Arc<AtomicUsize>, pub Arc<Notify>, pub Arc<Notify>);
    use super::Running;
    impl Archive {
        pub async fn read(&self, file: u32, who: &plexus::Caller) -> u32 {
            assert_eq!(who.principal(), "activation:report");
            self.0.fetch_add(1, Ordering::SeqCst);
            if file == 2 {
                let _guard = Running(self.2.clone());
                self.1.notify_one();
                std::future::pending::<()>().await;
            }
            file
        }
    }
}
#[plexus::activation]
mod report {
    use super::Archive;
    use plexus::Peer;
    pub struct Report;
    impl Report {
        pub async fn read(&self, file: u32, archive: Peer<Archive>) -> Result<u32, String> {
            archive.read(file).await.map_err(|e| e.to_string())
        }
    }
}
#[plexus::activation]
mod desk {
    use super::Report;
    use plexus::Peer;
    pub struct Desk;
    impl Desk {
        pub async fn read(&self, file: u32, report: Peer<Report>) -> Result<u32, String> {
            report.read(file).await.map_err(|e| e.to_string())
        }
    }
}
fn scope(root: &str, file: u32) -> Scope {
    Scope {
        group: "team".into(),
        host: format!("activation:{root}"),
        method: format!("{root}.read"),
        target: json!({"params":{"file":file},"input":false}),
    }
}
fn replace(book: &Book, scope: &Scope, members: &[&str]) {
    let rules = Boundary {
        enabled: true,
        members: members
            .iter()
            .map(|x| {
                (
                    x.to_string(),
                    Rule {
                        host_allows: true,
                        direct: true,
                        may_delegate: false,
                    },
                )
            })
            .collect(),
    };
    let rev = book.boundary(scope).unwrap().0;
    book.replace_boundary(scope, rev, &rules).unwrap();
}
fn session(c: &Caller) -> Option<Lease> {
    (c.session() == Some("test")).then(|| Lease::until(pending()))
}
fn client(host: &Arc<plexus::Server>, caller: Option<Caller>) -> Connection {
    let (a, b) = plexus::pair();
    if let Some(c) = caller {
        tokio::spawn(host.serve_as(b, c));
    } else {
        tokio::spawn(host.serve(b));
    }
    let (client, driver) = Connection::new(a, None);
    tokio::spawn(driver);
    client
}

#[tokio::test]
async fn each_hop_needs_the_user_and_every_service_and_loses_parent_authority() {
    let book = Book::new(vec![], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|s, _| s.group == "team")
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let ended = Arc::new(Notify::new());
    let archive = Archive(count.clone(), started.clone(), ended.clone());
    let first = ["user:ada", "activation:desk"];
    let all = ["user:ada", "activation:desk", "activation:report"];
    plexus::main(activations![Desk, Report, archive])
        .grant_peer::<Report>("desk", book.peer_policy("team", session))
        .grant_peer::<Archive>("report", book.peer_policy("team", session))
        .with_listener(move |host| async move {
            let user = client(&host, Some(Caller::new("user:ada").with_session("test")));
            let read = |file| user.call("desk.read", json!({"file":file}));
            let a = scope("report", 1);
            let b = scope("archive", 1);
            replace(&book, &a, &first);
            for omitted in all {
                let subset: Vec<_> = all.into_iter().filter(|x| *x != omitted).collect();
                replace(&book, &b, &subset);
                assert!(read(1).await.is_err(), "missing {omitted}");
            }
            replace(&book, &b, &all);
            for c in [
                None,
                Some(Caller::new("user:ada")),
                Some(Caller::new("user:bob").with_session("test")),
            ] {
                assert!(
                    client(&host, c)
                        .call("desk.read", json!({"file":1}))
                        .await
                        .is_err()
                );
            }
            assert!(read(3).await.is_err());
            assert_eq!(count.load(Ordering::SeqCst), 0);
            assert_eq!(read(1).await.unwrap().get(), "1");
            let upstream = scope("report", 2);
            replace(&book, &upstream, &first);
            replace(&book, &scope("archive", 2), &all);
            let running = tokio::spawn(read(2));
            timeout(Duration::from_secs(3), started.notified())
                .await
                .unwrap();
            replace(&book, &upstream, &[]);
            replace(&book, &upstream, &first);
            timeout(Duration::from_secs(3), ended.notified())
                .await
                .unwrap();
            assert!(running.await.unwrap().is_err());
            assert_eq!(read(1).await.unwrap().get(), "1");
            Ok(())
        })
        .run_async()
        .await
        .unwrap();
}

use plexus::{PeerCall, Route, Server};
use plexus_permissions::{
    Permissions,
    authority::{Protection, RoutePolicy},
    permissions,
};

fn private() -> RoutePolicy {
    RoutePolicy {
        ingress: Protection::PrivateWorkload {
            host: "studio".into(),
            workload: "terminal".into(),
        },
        egress: None,
    }
}

fn route(user: &str) -> Route {
    Route::PrivateMls {
        peer: user.into(),
        group: "team".into(),
        host: "studio".into(),
        workload: "terminal".into(),
        session: "session-1".into(),
    }
}

fn controls(book: &Book) -> Arc<Server> {
    let mut server = Server::new();
    permissions::serve(Permissions::new(book.clone()), &mut server, "permissions");
    server.operators(plexus::Operators::named(["root", "operator"]));
    Arc::new(server)
}

#[tokio::test]
async fn a_private_entry_stays_private_through_two_local_services() {
    let book = Book::new(vec![], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|s, _| s.group == "team")
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let archive = Archive(
        count.clone(),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    );
    for (root, members) in [
        ("report", vec!["user:ada", "activation:desk"]),
        (
            "archive",
            vec!["user:ada", "activation:desk", "activation:report"],
        ),
    ] {
        let s = scope(root, 1);
        replace(&book, &s, &members);
        let (rev, rules) = book.boundary(&s).unwrap();
        book.replace_policy(&s, rev, &rules, &private()).unwrap();
    }
    plexus::main(activations![Desk, Report, archive])
        .grant_peer::<Report>("desk", book.peer_policy("team", session))
        .grant_peer::<Archive>("report", book.peer_policy("team", session))
        .with_listener(move |host| async move {
            let via = |kind: u8| {
                let (a, b) = plexus::pair();
                let b = match kind {
                    0 => b,
                    1 => b.unverified(),
                    2 => b.with_group_mls("user:ada"),
                    3 => b.with_private_mls("user:ada", "other", "team", "terminal", "n"),
                    4 => b.with_private_mls("user:ada", "studio", "team", "chat", "n"),
                    5 => b.with_private_mls("user:bob", "studio", "team", "terminal", "n"),
                    6 => b.with_private_mls("user:ada", "studio", "other", "terminal", "n"),
                    7 => b.with_private_mls("user:ada", "studio", "team", "terminal", ""),
                    _ => b.with_private_mls("user:ada", "studio", "team", "terminal", "n"),
                };
                tokio::spawn(host.serve_as(b, Caller::new("user:ada").with_session("test")));
                let (conn, d) = Connection::new(a, None);
                tokio::spawn(d);
                conn
            };
            for k in 0..8 {
                assert!(
                    via(k).call("desk.read", json!({"file":1})).await.is_err(),
                    "path {k}"
                );
            }
            assert_eq!(count.load(Ordering::SeqCst), 0);
            let ok = via(8);
            assert_eq!(
                ok.call("desk.read", json!({"file":1})).await.unwrap().get(),
                "1"
            );
            assert_eq!(count.load(Ordering::SeqCst), 1);
            assert!(ok.call("desk.read", json!({"file":2})).await.is_err());
            let s = scope("archive", 1);
            let (rev, b) = book.boundary(&s).unwrap();
            assert!(
                book.replace_policy(&s, rev, &b, &RoutePolicy::local())
                    .is_err()
            );
            assert!(
                book.replace_policy(
                    &s,
                    rev,
                    &b,
                    &RoutePolicy {
                        ingress: Protection::SecurePeer,
                        egress: None
                    }
                )
                .is_err()
            );
            replace(&book, &s, &["user:ada", "activation:desk"]);
            assert_eq!(book.policy(&s).unwrap().2, Some(private()));
            assert!(ok.call("desk.read", json!({"file":1})).await.is_err());
            Ok(())
        })
        .run_async()
        .await
        .unwrap();
}

#[tokio::test]
async fn admin_edits_veto_only_the_affected_actor_and_never_revive_old_calls() {
    let book = Book::new(vec!["root".into(), "nonoperator".into()], vec![], |_, _| {
        Ok(())
    })
    .unwrap()
    .with_ceiling(|s, _| s.group == "team" && s.method == "report.read")
    .unwrap()
    .with_route_limit(|_| Some(private()))
    .unwrap();
    let s = scope("report", 1);
    let server = controls(&book);
    let rule = Rule {
        host_allows: true,
        direct: true,
        may_delegate: false,
    };
    let rules = Boundary {
        enabled: true,
        members: ["user:ada", "user:bob", "activation:desk"]
            .map(|p| (p.into(), rule))
            .into(),
    };
    let edit = |revision, b: &Boundary| json!({"scope":s,"revision":revision,"boundary":b,"route":private()});
    for who in ["operator", "nonoperator", "user:ada"] {
        let c = client(&server, Some(Caller::new(who)));
        assert!(
            c.call("permissions.set-peer-rules", edit(0, &rules))
                .await
                .is_err()
        );
        assert!(
            c.call("permissions.peer-rules", json!({"scope":s}))
                .await
                .is_err()
        );
    }
    let admin = client(&server, Some(Caller::new("root")));
    let mut weaker = edit(0, &rules);
    weaker["route"] = json!({"ingress":{"kind":"secure_peer"},"egress":null});
    assert!(
        admin
            .call("permissions.set-peer-rules", weaker)
            .await
            .is_err()
    );
    assert_eq!(book.policy(&s).unwrap().0, 0);
    let result = admin
        .call("permissions.set-peer-rules", edit(0, &rules))
        .await
        .unwrap();
    assert_eq!(result.get(), "1");
    let result = admin
        .call("permissions.peer-rules", json!({"scope":s}))
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.get()).unwrap()["route"],
        json!(private())
    );
    assert!(
        admin
            .call("permissions.set-peer-rules", edit(0, &rules))
            .await
            .is_err()
    );
    let mut outside = edit(0, &rules);
    outside["scope"]["group"] = json!("another");
    assert!(
        admin
            .call("permissions.set-peer-rules", outside)
            .await
            .is_err()
    );
    let check = book.peer_policy("team", session);
    let open = |who: &str| {
        check(&PeerCall {
            ingress: &route(who),
            egress: None,
            origin: Some(&Caller::new(who).with_session("test")),
            services: &[Caller::new("activation:desk")],
            destination: &s.host,
            method: &s.method,
            params: Some(&plexus::raw(&json!({"file":1})).unwrap()),
            input: false,
        })
    };
    let ada = open("user:ada").unwrap();
    let bob = open("user:bob").unwrap();
    let mut limited = rules.clone();
    limited.members.remove("user:ada");
    admin
        .call("permissions.set-peer-rules", edit(1, &limited))
        .await
        .unwrap();
    let exact = |actor: &str| json!({"principal":actor,"method":s.method,"target":s.target});
    admin
        .call("permissions.grant", exact("user:ada"))
        .await
        .unwrap();
    assert!(open("user:ada").is_err());
    admin
        .call("permissions.set-peer-rules", edit(2, &rules))
        .await
        .unwrap();
    assert!(!ada.live());
    assert!(bob.live());
    let new = open("user:ada").unwrap();
    admin
        .call("permissions.revoke", exact("activation:desk"))
        .await
        .unwrap();
    assert!(open("user:ada").is_err());
    assert!(open("user:bob").is_err());
    admin
        .call("permissions.grant", exact("activation:desk"))
        .await
        .unwrap();
    assert!(!new.live() && !bob.live());
    assert!(open("user:bob").unwrap().live());
}

#[tokio::test]
async fn egress_needs_its_own_route_and_is_bound_to_the_destination() {
    let book = Book::new(vec![], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|_, _| true)
        .unwrap();
    let mut s = scope("report", 1);
    s.host = "key:report".into();
    let me = Caller::new("user:ada").with_session("test");
    let path = route("user:ada");
    let source = [Caller::new("activation:desk")];
    let params = plexus::raw(&json!({"file":1})).unwrap();
    let check = book.peer_policy("team", session);
    let call = |leg: Option<&Route>, upload| {
        check(&PeerCall {
            origin: Some(&me),
            services: &source,
            destination: &s.host,
            ingress: &path,
            egress: leg,
            method: &s.method,
            params: Some(&params),
            input: upload,
        })
    };
    let tls = Route::MutualTls {
        peer: s.host.as_str().into(),
    };
    replace(&book, &s, &["user:ada", "activation:desk"]);
    let (rev, b) = book.boundary(&s).unwrap();
    assert!(call(Some(&tls), false).is_err());
    let policy = RoutePolicy {
        egress: Some(Protection::SecurePeer),
        ..private()
    };
    book.replace_policy(&s, rev, &b, &policy).unwrap();
    for wrong in [
        Route::Local,
        Route::Unverified,
        Route::MutualTls {
            peer: "key:other".into(),
        },
        Route::GroupMls {
            peer: s.host.as_str().into(),
        },
    ] {
        assert!(call(Some(&wrong), false).is_err());
    }
    assert!(call(None, false).is_err());
    assert!(call(Some(&tls), true).is_err());
    let lease = call(Some(&tls), false).unwrap();
    let next = RoutePolicy {
        egress: Some(private().ingress),
        ..private()
    };
    book.replace_policy(&s, rev + 1, &b, &next).unwrap();
    assert!(!lease.live() && call(Some(&tls), false).is_err());
    assert!(call(Some(&route(&s.host)), false).unwrap().live());
}

#[tokio::test]
async fn a_runtime_editor_cannot_turn_an_implicit_local_rule_into_a_network_grant() {
    let book = Book::new(vec!["root".into()], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|_, _| true)
        .unwrap();
    let server = controls(&book);
    let admin = client(&server, Some(Caller::new("root")));
    let s = scope("report", 1);
    let edit = |revision, rules: &Boundary, route: RoutePolicy| json!({"scope":s,"revision":revision,"boundary":rules,"route":route});
    assert!(
        admin
            .call(
                "permissions.set-peer-rules",
                edit(0, &Boundary::default(), private())
            )
            .await
            .is_err()
    );
    replace(&book, &s, &["user:ada"]);
    let (rev, b) = book.boundary(&s).unwrap();
    assert!(
        admin
            .call("permissions.set-peer-rules", edit(rev, &b, private()))
            .await
            .is_err()
    );
    assert!(book.policy(&s).unwrap().2.is_none());
    let next = book.replace_policy(&s, rev, &b, &private()).unwrap();
    let mut limited = b.clone();
    limited.enabled = false;
    admin
        .call(
            "permissions.set-peer-rules",
            edit(next, &limited, private()),
        )
        .await
        .unwrap();
    assert!(
        admin
            .call(
                "permissions.set-peer-rules",
                edit(next + 1, &b, RoutePolicy::local())
            )
            .await
            .is_err()
    );
    assert_eq!(
        book.policy(&s).unwrap(),
        (next + 1, limited, Some(private()))
    );
}

#[tokio::test]
async fn a_host_policy_and_a_second_independent_policy_both_gate_entry_and_live_calls() {
    use futures::{StreamExt, stream};
    let book = Book::new(vec![], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|_, _| true)
        .unwrap();
    let s = scope("report", 1);
    replace(&book, &s, &["user:ada"]);
    let mut server = Server::new();
    server.stream("report.read", |_| {
        stream::once(async { plexus::raw(&1) }).chain(stream::pending())
    });
    server.authorize_calls(book.peer_policy("team", session));
    let (tx, rx) = tokio::sync::watch::channel(());
    server.authorize_calls(move |call| {
        if call.origin.is_none_or(|o| o.principal() != "user:ada") {
            return Err(plexus::fail("forbidden", "wrong user", ()));
        }
        let mut closed = rx.clone();
        Ok(Lease::until(async move {
            let _ = closed.changed().await;
        }))
    });
    let server = Arc::new(server);
    let read = |who: &str, file| {
        client(&server, Some(Caller::new(who).with_session("test")))
            .stream("report.read", json!({"file":file}))
            .unwrap()
    };
    let mut a = read("user:ada", 1);
    assert_eq!(a.next().await.unwrap().unwrap().get(), "1");
    assert_eq!(
        read("user:ada", 2)
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Some("forbidden")
    );
    replace(&book, &s, &["user:ada", "user:bob"]);
    assert_eq!(
        read("user:bob", 1)
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Some("forbidden")
    );
    let mut b = read("user:ada", 1);
    assert_eq!(b.next().await.unwrap().unwrap().get(), "1");
    replace(&book, &s, &["user:bob"]);
    replace(&book, &s, &["user:ada", "user:bob"]);
    for mut x in [a, b] {
        let end = timeout(Duration::from_secs(2), x.next()).await.unwrap();
        assert!(!matches!(end, Some(Ok(_))));
    }
    let mut fresh = read("user:ada", 1);
    assert_eq!(fresh.next().await.unwrap().unwrap().get(), "1");
    drop(tx);
    assert!(!matches!(
        timeout(Duration::from_secs(2), fresh.next()).await.unwrap(),
        Some(Ok(_))
    ));
}
