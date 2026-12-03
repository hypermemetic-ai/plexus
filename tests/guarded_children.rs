//! A declared local child and a boxed service mount beneath two typed openings.
#![cfg(feature = "tokio")]

use plexus::{Caller, Connection, Remote, Server, pair};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[plexus::activation]
mod probe {
    use super::*;

    pub struct Probe {
        pub calls: Arc<AtomicUsize>,
    }

    impl Probe {
        pub fn principal(&self, caller: &Caller) -> String {
            self.calls.fetch_add(1, Ordering::Relaxed);
            caller.principal().into()
        }
    }
}

#[plexus::activation(context = WingCx)]
mod wing {
    use super::probe::Probe;
    use super::*;

    #[derive(plexus::Context)]
    pub struct WingCx {
        room: u32,
    }

    pub enum Denied {
        WrongRoom,
    }

    pub struct Wing {
        pub checks: Arc<AtomicUsize>,
        pub probe: Probe,
        pub service: Remote,
    }

    impl Wing {
        #[open]
        fn open(&self, cx: &WingCx) -> Result<(), Denied> {
            self.checks.fetch_add(1, Ordering::Relaxed);
            if cx.room == 7 {
                Ok(())
            } else {
                Err(Denied::WrongRoom)
            }
        }

        pub fn label(&self, cx: &WingCx) -> u32 {
            cx.room
        }

        #[child]
        pub fn local(&self) -> &Probe {
            &self.probe
        }

        #[child]
        pub fn remote(&self) -> Box<dyn plexus::Activation> {
            Box::new(self.service.clone())
        }
    }
}

#[plexus::activation(context = YardCx)]
mod yard {
    use super::wing::Wing;
    use super::*;

    #[derive(plexus::Context)]
    pub struct YardCx {
        #[from(caller)]
        who: Caller,
        tenant: String,
    }

    pub enum Denied {
        NotAMember,
    }

    pub struct Yard {
        pub checks: Arc<AtomicUsize>,
        pub wing: Wing,
    }

    impl Yard {
        #[open]
        fn open(&self, cx: &YardCx) -> Result<(), Denied> {
            self.checks.fetch_add(1, Ordering::Relaxed);
            if cx.tenant == "acme" && cx.who.principal() == "alice" {
                Ok(())
            } else {
                Err(Denied::NotAMember)
            }
        }

        #[child]
        pub fn wing(&self) -> &Wing {
            &self.wing
        }
    }
}

fn connection(server: Arc<Server>, principal: &str) -> Connection {
    let (near, far) = pair();
    tokio::spawn(server.serve_as(far, Caller::new(principal)));
    let (conn, drive) = Connection::new(near, None);
    tokio::spawn(drive);
    conn
}

#[tokio::test]
async fn openings_follow_the_path_once_and_keep_the_two_hop_identities_distinct() {
    let yard_checks = Arc::new(AtomicUsize::new(0));
    let wing_checks = Arc::new(AtomicUsize::new(0));
    let hits = Arc::new(AtomicUsize::new(0));
    let mut kiln = Server::new();
    probe::serve(
        probe::Probe {
            calls: hits.clone(),
        },
        &mut kiln,
        "probe",
    );
    let service = Remote::new(connection(Arc::new(kiln), "studio-service"), "probe");
    let mut root = Server::new();
    yard::serve(
        yard::Yard {
            checks: yard_checks.clone(),
            wing: wing::Wing {
                checks: wing_checks.clone(),
                probe: probe::Probe {
                    calls: hits.clone(),
                },
                service,
            },
        },
        &mut root,
        "yard",
    );
    let root = Arc::new(root);
    let (alice, bob) = (connection(root.clone(), "alice"), connection(root, "bob"));

    for child in ["local", "remote"] {
        let path = format!("yard[tenant=acme].wing[room=7].{child}.principal");
        assert_eq!(
            bob.call(&path, ()).await.unwrap_err().code(),
            Some("not-a-member")
        );
        let expected = if child == "local" {
            "alice"
        } else {
            "studio-service"
        };
        assert_eq!(
            alice.call(&path, ()).await.unwrap().get(),
            serde_json::to_string(expected).unwrap()
        );
    }
    assert_eq!(hits.load(Ordering::Relaxed), 2);
    assert_eq!(yard_checks.load(Ordering::Relaxed), 4);
    assert_eq!(wing_checks.load(Ordering::Relaxed), 2);

    assert_eq!(
        alice
            .call("yard[tenant=acme].wing[room=7].label", ())
            .await
            .unwrap()
            .get(),
        "7"
    );
    assert_eq!(wing_checks.load(Ordering::Relaxed), 3);
    assert_eq!(
        alice
            .call("yard[tenant=acme].wing[room=9].remote.principal", ())
            .await
            .unwrap_err()
            .code(),
        Some("wrong-room")
    );
    assert_eq!(hits.load(Ordering::Relaxed), 2);
    for child in ["local", "remote"] {
        let unkeyed = format!("yard.wing.{child}._hash");
        let bound = format!("yard[tenant=acme].wing[room=7].{child}._hash");
        assert_eq!(
            alice.call(&bound, ()).await.unwrap(),
            bob.call(&unkeyed, ()).await.unwrap()
        );
        assert_eq!(
            bob.call(&bound, ()).await.unwrap_err().code(),
            Some("not-a-member")
        );
    }
}

#[plexus::activation(context = CounterCx)]
mod counter {
    use std::cell::Cell;

    #[derive(plexus::Context)]
    pub struct CounterCx {
        owner: String,
        #[from(caller)]
        caller: plexus::Caller,
    }

    pub enum Denied {
        WrongReader,
    }

    #[derive(Default)]
    pub struct Counter {
        value: Cell<u32>,
    }

    impl Counter {
        #[open]
        fn open(&self, cx: &CounterCx) -> Result<(), Denied> {
            if cx.owner == cx.caller.principal() { Ok(()) } else { Err(Denied::WrongReader) }
        }

        pub async fn bump(&self) -> u32 {
            tokio::task::yield_now().await;
            let next = self.value.get() + 1;
            self.value.set(next);
            next
        }
    }
}

#[plexus::activation(context = HallCx)]
mod hall {
    use super::counter::Counter;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(plexus::Context)]
    pub struct HallCx {
        hall: String,
    }

    pub enum Missing {
        UnknownHall,
        UnknownCounter,
    }

    #[derive(Default)]
    pub struct Hall {
        counters: [Counter; 2],
        pub waiting: Arc<AtomicUsize>,
    }

    impl Hall {
        #[open]
        fn open(&self, cx: &HallCx) -> Result<(), Missing> {
            if cx.hall == "west" { Ok(()) } else { Err(Missing::UnknownHall) }
        }

        #[child]
        pub fn current(&self) -> super::probe::Probe {
            super::probe::Probe { calls: Arc::default() }
        }

        #[child]
        pub fn scaled(&self, scale: f32) -> Result<super::probe::Probe, Missing> {
            if scale == 1.5 { Ok(self.current()) } else { Err(Missing::UnknownCounter) }
        }

        #[child]
        pub async fn waiting(&self, slot: u16) -> &Counter {
            struct Wait<'a>(&'a AtomicUsize);
            impl Drop for Wait<'_> {
                fn drop(&mut self) { self.0.fetch_sub(1, Ordering::SeqCst); }
            }
            self.waiting.fetch_add(1, Ordering::SeqCst);
            let _wait = Wait(&self.waiting);
            std::future::pending::<()>().await;
            &self.counters[usize::from(slot)]
        }

        #[child]
        pub fn counter(&self, slot: u16, owner: &str) -> Result<&Counter, Missing> {
            self.counters.get(usize::from(slot)).filter(|_| !owner.is_empty())
                .ok_or(Missing::UnknownCounter)
        }
    }
}

#[tokio::test]
async fn borrowed_children_keep_state_and_open_after_the_parent_guard() {
    let mut server = Server::new();
    hall::serve(hall::Hall::default(), &mut server, "hall");
    let server = Arc::new(server);
    let (near, far) = pair();
    tokio::spawn(server.serve(far));
    let (anonymous, drive) = Connection::new(near, None);
    tokio::spawn(drive);
    assert_eq!(anonymous.call("hall[hall=west].counter[owner=alice,slot=0]._ir", ())
        .await.unwrap_err().code(), Some("unauthenticated"));
    let alice = connection(server, "alice");
    for path in ["hall[hall=west].current.principal", "hall[hall=west].scaled[scale=1.5].principal"] {
        assert_eq!(alice.call(path, ()).await.unwrap().get(), r#""alice""#);
    }
    for (path, expected) in [
        ("hall[hall=west].counter[slot=1,owner=alice].bump", "1"),
        ("hall[hall=west].counter[owner=alice,slot=1].bump", "2"),
        ("hall[hall=west].counter[slot=0,owner=alice].bump", "1"),
    ] {
        assert_eq!(alice.call(path, ()).await.unwrap().get(), expected);
    }
    let ir = alice.call("hall[hall=west].counter[slot=0,owner=alice]._ir", ()).await.unwrap();
    assert_eq!(ir.get(), counter::IR.trim_end());
    for (path, code) in [
        ("hall[hall=west].counter[slot=1,owner=bob]._ir", "wrong-reader"),
        ("hall[hall=west].counter[slot=9,owner=alice].bump", "unknown-counter"),
        ("hall[hall=east].counter[slot=9,owner=alice]._ir", "unknown-hall"),
        ("hall[hall=west].counter[slot=bad,owner=alice].bump", "invalid-context"),
        ("hall[hall=west].counter[owner=alice].bump", "invalid-context"),
        ("hall[hall=west].counter[slot=1,owner=alice,other=x].bump", "invalid-context"),
    ] {
        assert_eq!(alice.call(path, ()).await.unwrap_err().code(), Some(code));
    }
}

#[tokio::test]
async fn cancel_drops_a_pending_child_factory_on_its_thread() {
    let hall = hall::Hall::default();
    let waiting = hall.waiting.clone();
    let mut server = Server::new();
    hall::serve(hall, &mut server, "hall");
    let alice = connection(Arc::new(server), "alice");
    let call = alice.call("hall[hall=west].waiting[slot=0].bump", ());
    let wait_for = async |n| {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while waiting.load(Ordering::SeqCst) != n { tokio::task::yield_now().await; }
        }).await.unwrap();
    };
    wait_for(1).await;
    drop(call);
    wait_for(0).await;
}

#[tokio::test]
async fn punctuation_round_trips_through_a_selected_childs_own_context() {
    let mut server = Server::new();
    hall::serve(hall::Hall::default(), &mut server, "hall");
    let owner = "西,[a=b].%2C";
    let conn = connection(Arc::new(server), owner);
    let path = "hall[hall=west].counter[slot=0,owner=西%2c%5Ba%3Db%5d.%252C].bump";
    // The child's own open checks the projected owner against this caller.
    assert_eq!(conn.call(path, ()).await.unwrap().get(), "1");
    assert_eq!(conn.call(&path.replace("%252C", "%2C"), ()).await.unwrap_err().code(), Some("wrong-reader"));
}
