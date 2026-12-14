//! A peer bound `over` a transport of the application's own: here one in
//! memory, handing each host an end of `plexus::pair()`. Built with
//! `--no-default-features --features tokio`: no TLS anywhere.
use futures::{StreamExt, channel::mpsc};
use plexus::{Caller, Connection, Link, PeerHost, RunningPeers, Side, Transport};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

#[plexus::activation]
mod kiln {
    use plexus::Caller;
    pub struct Kiln;
    impl Kiln {
        pub fn fire(&self, degrees: u32, caller: &Caller) -> (u32, String) {
            (degrees, caller.principal().to_owned())
        }
    }
}

#[plexus::activation]
mod studio {
    use super::kiln::Kiln;
    use plexus::{Caller, Peer};
    pub struct Studio;
    impl Studio {
        pub async fn fire(&self, kiln: Peer<Kiln>, degrees: u32) -> Result<(u32, String), String> {
            kiln.fire(degrees).await.map_err(|e| e.to_string())
        }
        pub fn who(&self, caller: &Caller) -> String {
            caller.principal().to_owned()
        }
        pub fn status(&self) -> String {
            "ready".into()
        }
    }
}

/// A transport in memory: each link is what the test hands it. The first
/// `fail_first` attempts fail, as a transport's failed attempt does.
struct Memory {
    links: tokio::sync::Mutex<mpsc::UnboundedReceiver<Link>>,
    attempts: Arc<AtomicU32>,
    fail_first: u32,
}
impl Transport for Memory {
    fn link(&self) -> Pin<Box<dyn Future<Output = io::Result<Link>> + Send + '_>> {
        Box::pin(async move {
            if self.attempts.fetch_add(1, Ordering::SeqCst) < self.fail_first {
                return Err(io::Error::other("far end refused this attempt"));
            }
            self.links
                .lock()
                .await
                .next()
                .await
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))
        })
    }
}
fn memory(fail_first: u32) -> (mpsc::UnboundedSender<Link>, Memory, Arc<AtomicU32>) {
    let (tell, links) = mpsc::unbounded();
    let attempts = Arc::new(AtomicU32::default());
    let transport = Memory {
        links: tokio::sync::Mutex::new(links),
        attempts: attempts.clone(),
        fail_first,
    };
    (tell, transport, attempts)
}

const STUDIO: &str = "key:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const KILN: &str = "key:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// One link between the two: the studio's end names the kiln's key and
/// allocates even IDs; the kiln's names the studio's and allocates odd.
fn join(studio: &mpsc::UnboundedSender<Link>, kiln: &mpsc::UnboundedSender<Link>) {
    let (near, far) = plexus::pair();
    studio
        .unbounded_send(Link {
            channel: near,
            principal: KILN.into(),
            side: Side::Accept,
        })
        .unwrap();
    kiln.unbounded_send(Link {
        channel: far,
        principal: STUDIO.into(),
        side: Side::Dial,
    })
    .unwrap();
}

fn rpc(host: &RunningPeers) -> Connection {
    let (a, b) = plexus::pair();
    tokio::spawn(host.server().serve_as(b, Caller::new("user:ada")));
    let (conn, driver) = Connection::new(a, None);
    tokio::spawn(driver);
    conn
}

async fn kiln_host(transport: Memory) -> RunningPeers {
    let mut kiln = PeerHost::without_identity(kiln::Kiln);
    kiln.server_mut()
        .authorize_grants(|caller, _, _| caller.principal() == STUDIO);
    kiln.inject_peer::<studio::Studio>()
        .required()
        .over(transport)
        .unwrap();
    kiln.start().await.unwrap()
}

#[tokio::test]
async fn a_transport_in_memory_carries_a_peer_and_names_each_caller() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (to_studio, studio_side, _) = memory(0);
        let (to_kiln, kiln_side, _) = memory(0);
        let mut studio = PeerHost::without_identity(studio::Studio);
        studio
            .server_mut()
            .authorize_grants(|caller, _, _| [KILN, "user:ada"].contains(&caller.principal()));
        studio
            .inject_peer::<kiln::Kiln>()
            .required()
            .over(studio_side)
            .unwrap();
        let studio = studio.start().await.unwrap();
        let kiln = kiln_host(kiln_side).await;
        join(&to_studio, &to_kiln);
        studio.ready().await;
        kiln.ready().await;

        // The injected Peer<Kiln> answers, and the kiln's caller is the key
        // the kiln's transport named for the studio.
        let client = rpc(&studio);
        let answer = client
            .call("studio.fire", serde_json::json!({"degrees": 900}))
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_str::<(u32, String)>(answer.get()).unwrap(),
            (900, STUDIO.to_owned())
        );
        // The other way, the studio's caller is the key its transport named.
        let back = kiln.peer::<studio::Studio>("studio").unwrap();
        assert_eq!(back.who().await.unwrap(), KILN);
    })
    .await
    .expect("the peers met over the transport");
}

#[tokio::test]
async fn readiness_follows_the_link() {
    tokio::time::timeout(Duration::from_secs(10), async {
        // Two failed attempts first: the host calls again after its backoff.
        let (to_studio, studio_side, attempts) = memory(2);
        let mut studio = PeerHost::without_identity(studio::Studio);
        studio
            .server_mut()
            .authorize_grants(|caller, _, _| [KILN, "user:ada"].contains(&caller.principal()));
        studio
            .inject_peer::<kiln::Kiln>()
            .required()
            .over(studio_side)
            .unwrap();
        let studio = studio.start().await.unwrap();
        let client = rpc(&studio);

        // The far end is away: link() has not resolved.
        assert!(!studio.is_ready());
        assert_eq!(
            client.call("studio.status", ()).await.unwrap_err().code(),
            Some("unavailable")
        );

        // It resolves: calls are admitted.
        let (to_kiln, kiln_side, _) = memory(0);
        let kiln = kiln_host(kiln_side).await;
        join(&to_studio, &to_kiln);
        studio.ready().await;
        assert!(attempts.load(Ordering::SeqCst) >= 3);
        assert_eq!(
            client.call("studio.status", ()).await.unwrap().get(),
            r#""ready""#
        );

        // The link's channel ends: refused again, and link() is asked again.
        let asked = attempts.load(Ordering::SeqCst);
        drop(kiln);
        while studio.is_ready() {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            client.call("studio.status", ()).await.unwrap_err().code(),
            Some("unavailable")
        );
        while attempts.load(Ordering::SeqCst) == asked {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // A new link: ready again.
        let (to_kiln, kiln_side, _) = memory(0);
        let _kiln = kiln_host(kiln_side).await;
        join(&to_studio, &to_kiln);
        studio.ready().await;
        assert!(
            client
                .call("studio.fire", serde_json::json!({"degrees": 5}))
                .await
                .is_ok()
        );
    })
    .await
    .expect("readiness followed the link");
}

#[tokio::test]
async fn a_provider_can_serve_a_group_without_a_reverse_dependency() {
    use kiln::Kiln;
    use studio::Studio;
    let (s, studio_side, _) = memory(0);
    let (k, kiln_side, _) = memory(0);
    join(&s, &k);
    let provider = plexus::main([Kiln])
        .offer::<Studio>("kiln", kiln_side)
        .accept_peer::<Studio>("kiln", |call| {
            assert_eq!(call.origin.unwrap().principal(), STUDIO);
            assert_eq!(call.method, "kiln.fire");
            Ok(plexus::PeerLease::until(std::future::pending()))
        })
        .with_listener(|_| std::future::pending());
    let consumer = plexus::main([Studio])
        .peer::<Kiln>("studio", studio_side)
        .grant_peer::<Kiln>("studio", |call| {
            assert_eq!(call.destination, KILN);
            assert_eq!(call.services[0].principal(), "activation:studio");
            Ok(plexus::PeerLease::until(std::future::pending()))
        })
        .with_listener(|host| async move {
            while !host.peer_connected::<Kiln>("studio") {
                tokio::task::yield_now().await;
            }
            let (a, b) = plexus::pair();
            tokio::spawn(host.serve(b));
            let (client, driver) = Connection::new(a, None);
            tokio::spawn(driver);
            let reply = client
                .call("studio.fire", serde_json::json!({"degrees":300}))
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_str::<(u32, String)>(reply.get()).unwrap(),
                (300, STUDIO.into())
            );
            Ok(())
        });
    tokio::select! {
        r=provider.run_async()=>panic!("provider stopped {r:?}"),
        r=consumer.run_async()=>r.unwrap(),
        _=tokio::time::sleep(Duration::from_secs(5))=>panic!("link failed"),
    }
}

#[tokio::test]
async fn an_offer_never_publishes_sibling_roots() {
    use kiln::Kiln;
    use plexus::PeerInterface;
    use studio::Studio;
    let (send, transport, _) = memory(0);
    let (a, b) = plexus::pair();
    send.unbounded_send(Link {
        channel: b,
        principal: STUDIO.into(),
        side: Side::Accept,
    })
    .unwrap();
    let app = plexus::main(plexus::activations![
        Kiln,
        plexus::namespace("private", Kiln)
    ])
    .offer::<Studio>("kiln", transport)
    .accept_peer::<Studio>("kiln", |call| {
        assert_eq!(call.origin.unwrap().principal(), STUDIO);
        if call.method == "kiln.fire" && call.params.unwrap().get() != r#"{"degrees":100}"# {
            return Err(plexus::fail("forbidden", "outside grant", ()));
        }
        Ok(plexus::PeerLease::until(std::future::pending()))
    })
    .with_listener(|_| std::future::pending());
    let probe = async {
        let mut client = plexus::Server::new();
        plexus::serve(Studio, &mut client);
        let (peer, driver) = plexus::peer::connect(
            a,
            Side::Dial,
            Caller::new(KILN),
            Arc::new(client),
            Kiln::HASH,
        )
        .await
        .unwrap();
        tokio::spawn(driver);
        let args = serde_json::json!({"degrees":100});
        assert_eq!(
            peer.call("kiln.fire", serde_json::json!({"degrees":101}))
                .await
                .unwrap_err()
                .code(),
            Some("forbidden")
        );
        assert!(peer.call("kiln.fire", &args).await.is_ok());
        assert_eq!(
            peer.call("private.fire", args).await.unwrap_err().code(),
            Some("not-found")
        );
        assert!(
            !peer
                .call("_tree", ())
                .await
                .unwrap()
                .get()
                .contains("private")
        );
    };
    tokio::select! {
        r=app.run_async()=>panic!("provider stopped {r:?}"),
        ()=probe=>{},
        _=tokio::time::sleep(Duration::from_secs(5))=>panic!("link failed"),
    }
}

#[tokio::test]
async fn transport_configuration_fails_before_listening() {
    let (_, side, _) = memory(0);
    let (_, another, _) = memory(0);
    let app = plexus::main([studio::Studio])
        .peer::<kiln::Kiln>("studio", side)
        .peer::<kiln::Kiln>("studio", another);
    assert_eq!(
        app.run_async().await.unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    let (_, side, _) = memory(0);
    let app = plexus::main([kiln::Kiln]).peer::<studio::Studio>("kiln", side);
    assert_eq!(
        app.run_async().await.unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}
