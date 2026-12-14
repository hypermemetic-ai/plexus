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
