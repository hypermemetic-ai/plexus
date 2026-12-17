//! End to end through a running `simple_relay`: the relay's binary (built
//! with its server, in a target of its own, or the one `SIMPLE_RELAY_BIN`
//! names), a `Machine` on its door and a Rust `Member` on its public
//! listener, signed in as the person whose destination it is.
mod support;

use futures::StreamExt;
use plexus::{Connection, PeerHost, tls::Identity};
use plexus_mls::{Machine, Member, principal};
use std::{
    io::Read,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{OnceLock, atomic::Ordering},
    time::Duration,
};
use support::*;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{sleep, timeout},
};

const SIMPLE_RELAY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../plexus-relay");

fn relay_binary() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        if let Some(bin) = std::env::var_os("SIMPLE_RELAY_BIN") {
            return PathBuf::from(bin);
        }
        let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("relay-build");
        let ok = std::process::Command::new(env!("CARGO"))
            .current_dir(SIMPLE_RELAY)
            .args(["build", "--locked", "-p", "plexus-relay", "--bin", "simple-relay"])
            .arg("--target-dir")
            .arg(&target)
            .status()
            .unwrap();
        assert!(ok.success(), "building simple-relay with the server");
        target.join("debug/simple-relay")
    })
}

struct Key {
    identity: Identity,
    file: PathBuf,
}

impl Key {
    fn new(dir: &Path, name: &str) -> Self {
        let mut seed = [0u8; 32];
        std::fs::File::open("/dev/urandom")
            .unwrap()
            .read_exact(&mut seed)
            .unwrap();
        let file = dir.join(name);
        // As Synapse writes a key: the seed in base64 text.
        use base64::Engine;
        std::fs::write(&file, base64::engine::general_purpose::STANDARD.encode(seed)).unwrap();
        Self {
            identity: Identity::from_key_file(&file).unwrap(),
            file,
        }
    }

    fn pin(&self) -> &str {
        self.identity.principal()
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The relay, its pinned WSS URL and its door's.
async fn start(dir: &Path, relay: &Key, people: &[&Key]) -> (Child, String, String) {
    let door = format!("127.0.0.1:{}", free_port());
    let mut command = Command::new(relay_binary());
    command
        .args(["--wss", "127.0.0.1:0", "--key-file"])
        .arg(&relay.file)
        .arg("--data")
        .arg(dir.join("relay-data"))
        .env("SIMPLE_RELAY_DOOR", &door)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    for person in people {
        command.args(["--allow-key", person.pin()]);
    }
    let mut child = command.spawn().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let url = timeout(Duration::from_secs(60), lines.next_line())
        .await
        .unwrap()
        .unwrap()
        .expect("the relay prints its WSS URL");
    assert!(url.starts_with("wss://"), "{url}");
    (child, url, format!("wss://{door}/"))
}

async fn dial(me: &Key, relay: &Key, url: &str) -> Connection {
    let (channel, _) = plexus::tls::Dial::new(&me.identity, relay.pin())
        .unwrap()
        .connect(url)
        .await
        .unwrap();
    let (conn, driver) = Connection::new(channel, None);
    tokio::spawn(driver);
    conn
}

/// The relay, the person, a machine's group with `names` as members, the
/// destination accepted for the machine's door key, and the machine on it.
struct World {
    _dir: tempfile::TempDir,
    _relay: Child,
    url: String,
    relay: Key,
    person: Key,
    laptop: Key,
    machine: Machine,
    members: Vec<(String, PathBuf)>,
}

async fn world(names: &[&str]) -> World {
    world_keyed(names, false).await
}

/// `world`; when `keyed`, the first member's MLS key is the person's own key
/// (the one it signs in to the relay with), read from the same key file.
async fn world_keyed(names: &[&str], keyed: bool) -> World {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let (relay, person, laptop) = (
        Key::new(dir.path(), "relay.key"),
        Key::new(dir.path(), "person.key"),
        Key::new(dir.path(), "laptop.key"),
    );
    let (child, url, door) = start(dir.path(), &relay, &[&person]).await;
    let conn = dial(&person, &relay, &url).await;
    simple_relay::clients::relay(&conn)
        .accept("laptop".into(), laptop.pin().into())
        .await
        .unwrap();
    let given = names
        .iter()
        .enumerate()
        .map(|(at, name)| match at == 0 && keyed {
            true => plexus_mls::endpoint_from_key_file(name.as_bytes(), &person.file).unwrap(),
            false => plexus_mls::endpoint::Endpoint::new(name.as_bytes()).unwrap(),
        })
        .collect();
    let (machine_ep, endpoints) = group_of(given, names);
    drop(keep(dir.path(), "machine", &machine_ep));
    let members = names
        .iter()
        .zip(&endpoints)
        .map(|(name, ep)| {
            drop(keep(dir.path(), name, ep));
            (principal(&ep.signature_key()), dir.path().join(name))
        })
        .collect();
    let machine = Machine::open(
        plexus_mls::State::open(&dir.path().join("machine")).unwrap(),
        &door,
        relay.pin(),
        &laptop.identity,
        person.pin(),
        "laptop",
    )
    .unwrap();
    World {
        _dir: dir,
        _relay: child,
        url,
        relay,
        person,
        laptop,
        machine,
        members,
    }
}

impl World {
    fn member(&self, at: usize) -> Member {
        Member::open(
            plexus_mls::State::open(&self.members[at].1).unwrap(),
            &self.url,
            self.relay.pin(),
            &self.person.identity,
            "laptop",
        )
        .unwrap()
    }

    /// A session, once the machine's door is up.
    async fn connect(&self, member: &Member) -> plexus::Link {
        for _ in 0..100 {
            match member.connect().await {
                Ok(link) => return link,
                Err(_) => sleep(Duration::from_millis(100)).await,
            }
        }
        panic!("no session through the relay");
    }

    /// Every entry of both logs, as the relay keeps them.
    async fn logs(&self) -> Vec<Vec<u8>> {
        let conn = dial(&self.person, &self.relay, &self.url).await;
        let outbox = simple_relay::clients::outbox(&conn, self.person.pin(), "laptop").unwrap();
        let mut out = Vec::new();
        let mut after = 0;
        loop {
            let page = outbox.read(after, 100).await.unwrap();
            out.extend(page.items.iter().map(|e| e.sealed.to_vec()));
            match page.next {
                Some(next) => after = next,
                None => break,
            }
        }
        out
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rust_member_calls_the_machine_through_a_running_relay() {
    timeout(Duration::from_secs(120), async {
        let world = world(&["ada"]).await;
        let counts = Counts::default();
        let (_served, _) = serve_all(&world.machine, echo_server(&counts, None));
        let ada = world.member(0);
        let link = world.connect(&ada).await;
        assert_eq!(link.principal, world.machine.principal());
        let conn = client(link);

        // A unary call: answered, its caller the key that sealed it.
        assert_eq!(who(&conn).await, (world.members[0].0.clone(), world.members[0].0.clone(), false));
        let said = text(&conn, "echo.say", serde_json::json!({"text": "hello"})).await;
        assert_eq!(said, "hello");

        // A stream, to its end.
        let counted: Vec<u64> = conn
            .stream("echo.count", serde_json::json!({"to": 50}))
            .unwrap()
            .map(|item| serde_json::from_str::<u64>(item.unwrap().get()).unwrap())
            .collect()
            .await;
        assert_eq!(counted, (0..50).collect::<Vec<_>>());

        // A stream, cancelled: the machine's stream is dropped.
        let mut ticks = conn.stream("echo.tick", ()).unwrap();
        for n in 0..5u64 {
            let got: u64 = serde_json::from_str(ticks.next().await.unwrap().unwrap().get()).unwrap();
            assert_eq!(got, n);
        }
        drop(ticks);
        for _ in 0..200 {
            if counts.dropped.load(Ordering::SeqCst) == 1 {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(counts.dropped.load(Ordering::SeqCst), 1, "the cancel reached the machine");
        // The session carries on after the cancel.
        assert_eq!(text(&conn, "echo.say", serde_json::json!({"text": "again"})).await, "again");

        // The relay holds ciphertext alone: no record in the clear, no key in the clear.
        let kept = world.logs().await;
        assert!(!kept.is_empty());
        let hello = b"hello";
        let key = world.members[0].0.as_bytes();
        for sealed in &kept {
            assert!(sealed.starts_with(&[0, 1]), "an MLS message");
            assert!(!sealed.windows(4).any(|w| w == plexus_mls::wire::PREFIX));
            assert!(!sealed.windows(hello.len()).any(|w| w == hello));
            assert!(!sealed.windows(key.len()).any(|w| w == key));
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_studio_reaches_its_kiln_over_a_member_through_a_running_relay() {
    timeout(Duration::from_secs(120), async {
        let world = world(&["studio"]).await;
        let member = world.member(0);
        // The machine is the kiln; the studio is the member: the studio of
        // `activation-peers` given its kiln `.over(member)`.
        let mut kiln = PeerHost::without_identity(kiln::Kiln);
        kiln.inject_peer::<studio::Studio>()
            .required()
            .over(world.machine.peer(&member.principal()))
            .unwrap();
        let kiln = kiln.start().await.unwrap();
        let mut studio = PeerHost::without_identity(studio::Studio);
        studio
            .inject_peer::<kiln::Kiln>()
            .required()
            .over(member.clone())
            .unwrap();
        let studio = studio.start().await.unwrap();
        studio.ready().await;
        kiln.ready().await;
        let fired = text(&rpc(&studio), "studio.fire", serde_json::json!({"degrees": 900})).await;
        assert_eq!(fired, format!("900 degrees for {}", member.principal()));
        let asked = text(&rpc(&kiln), "kiln.ask", serde_json::json!({})).await;
        assert_eq!(asked, world.machine.principal());
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_key_is_one_caller_over_pinned_wss_and_through_the_relay_and_one_grant_admits_both() {
    timeout(Duration::from_secs(120), async {
        let world = world_keyed(&["ada", "bea"], true).await;
        let key = world.person.pin().to_owned();
        // The member's MLS key is the key it signs in to the relay with.
        assert_eq!(world.members[0].0, key);

        // One server, one grant: `write` for that key alone.
        let counts = Counts::default();
        let server = echo_server(&counts, Some(key.clone()));
        let (_served, _) = serve_all(&world.machine, server.clone());
        let direct = plexus::tls::Listen::new(&world.laptop.identity, [key.as_str()])
            .unwrap()
            .spawn("127.0.0.1:0".parse().unwrap(), server)
            .await
            .unwrap();

        // Directly, over pinned wss://, the machine's own key pinned.
        let straight = dial(&world.person, &world.laptop, &format!("wss://{direct}/")).await;
        // Through the relay, sealed.
        let relayed = client(world.connect(&world.member(0)).await);

        for conn in [&straight, &relayed] {
            assert_eq!(who(conn).await, (key.clone(), key.clone(), false));
            let wrote: String =
                serde_json::from_str(conn.call("echo.write", ()).await.unwrap().get()).unwrap();
            assert_eq!(wrote, key);
        }
        assert_eq!(counts.writes.load(Ordering::SeqCst), 2);

        // A key the grant does not name is refused the same way through the relay.
        let other = client(world.connect(&world.member(1)).await);
        assert_eq!(who(&other).await.0, world.members[1].0);
        assert_eq!(other.call("echo.write", ()).await.unwrap_err().code(), Some("forbidden"));
        assert_eq!(counts.writes.load(Ordering::SeqCst), 2);
    })
    .await
    .unwrap();
}

/// Mount a relayed activation under a different name. The verified caller
/// remains the member that opened the link. The local route alone confers no grant.
#[tokio::test(flavor = "multi_thread")]
async fn a_mounted_child_uses_the_member_link_and_keeps_its_grant() {
    use plexus::{Remote, Server, pair};
    use std::sync::Arc;

    timeout(Duration::from_secs(120), async {
        let world = world(&["writer", "reader"]).await;
        let counts = Counts::default();
        let (_served, _) = serve_all(&world.machine, echo_server(&counts, Some(world.members[0].0.clone())));
        for index in [0, 1] {
            let member = world.member(index);
            let remote = Remote::new(client(world.connect(&member).await), "echo");
            let mut studio = Server::new();
            studio.hello("73686f7000000001");
            studio.mount("studio.device", Box::new(remote));
            let (near, far) = pair();
            tokio::spawn(Arc::new(studio).serve(far));
            let (route, driver) = Connection::new(near, None);
            tokio::spawn(driver);

            let key = member.principal();
            let who: (String, String, bool) = serde_json::from_str(route.call("studio.device.who", ()).await.unwrap().get()).unwrap();
            assert_eq!(who, (key.clone(), key.clone(), false));
            let result = route.call("studio.device.write", ()).await;
            if index == 0 {
                assert_eq!(serde_json::from_str::<String>(result.unwrap().get()).unwrap(), key);
            } else {
                assert_eq!(result.unwrap_err().code(), Some("forbidden"));
            }

            let mut ticks = route.stream("studio.device.tick", ()).unwrap();
            assert_eq!(ticks.next().await.unwrap().unwrap().get(), "0");
            drop(ticks);
            timeout(Duration::from_secs(5), async {
                while counts.dropped.load(Ordering::SeqCst) < index as u32 + 1 {
                    sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("the mounted route did not pass cancellation to the machine");
        }
        assert_eq!(counts.writes.load(Ordering::SeqCst), 1);
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn grouped_applications_own_the_mls_link() {
    use kiln::Kiln;
    use studio::Studio;

    async fn ready<T: plexus::PeerInterface>(
        root: &str,
        host: std::sync::Arc<plexus::Server>,
    ) -> Connection {
        while !host.peer_connected::<T>(root) {
            sleep(Duration::from_millis(10)).await;
        }
        let (a, b) = plexus::pair();
        tokio::spawn(host.serve_as(b, plexus::Caller::new("user:ada")));
        let (conn, driver) = Connection::new(a, None);
        tokio::spawn(driver);
        conn
    }

    timeout(Duration::from_secs(45), async {
        let world = world(&["studio"]).await;
        let member = world.member(0);
        let machine = world.machine.peer(&member.principal());
        let (a, b) = tokio::sync::oneshot::channel();
        let kiln = plexus::main([Kiln])
            .peer::<Studio>("kiln", machine)
            .grant_peer::<Studio>("kiln", |call|{
                assert_eq!(call.origin.unwrap().principal(),"user:ada");
                assert_eq!(call.method,"studio.who");
                Ok(plexus::PeerLease::until(std::future::pending()))
            })
            .accept_peer::<Studio>("kiln", |call|{
                assert!(call.origin.unwrap().principal().starts_with("key:"));
                assert_eq!(call.method,"kiln.fire");
                Ok(plexus::PeerLease::until(std::future::pending()))
            })
            .with_listener(move |host| async move {
                assert!(a.send(ready::<Studio>("kiln", host).await).is_ok());
                std::future::pending().await
            });
        let principal = member.principal();
        let machine_key = world.machine.principal();
        let studio = plexus::main([Studio])
            .peer::<Kiln>("studio", member)
            .grant_peer::<Kiln>("studio", |call|{
                assert_eq!(call.origin.unwrap().principal(),"user:ada");
                assert_eq!(call.method,"kiln.fire");
                Ok(plexus::PeerLease::until(std::future::pending()))
            })
            .accept_peer::<Kiln>("studio", |call|{
                assert!(call.origin.unwrap().principal().starts_with("key:"));
                assert_eq!(call.method,"studio.who");
                Ok(plexus::PeerLease::until(std::future::pending()))
            })
            .with_listener(move |host| async move {
                let user = ready::<Kiln>("studio", host).await;
                let other = b.await.unwrap();
                let value = text(&user, "studio.fire", serde_json::json!({"degrees":900})).await;
                assert_eq!(value, format!("900 degrees for {principal}"));
                assert_eq!(
                    text(&other, "kiln.ask", serde_json::json!({})).await,
                    machine_key
                );
                Ok(())
            });
        tokio::select! {
            r=kiln.run_async()=>panic!("kiln exited {r:?}"),
            r=studio.run_async()=>r.unwrap(),
        }
    })
    .await
    .unwrap();
}
