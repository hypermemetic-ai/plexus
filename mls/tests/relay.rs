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

const SIMPLE_RELAY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../simple-relay");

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
        std::fs::write(&file, seed).unwrap();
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
    machine: Machine,
    members: Vec<(String, PathBuf)>,
}

async fn world(names: &[&str]) -> World {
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
    let (machine_ep, endpoints) = group(names);
    keep(dir.path(), "machine", &machine_ep);
    let members = names
        .iter()
        .zip(&endpoints)
        .map(|(name, ep)| {
            keep(dir.path(), name, ep);
            (principal(&ep.signature_key()), dir.path().join(name))
        })
        .collect();
    let machine = Machine::open(
        &dir.path().join("machine"),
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
        machine,
        members,
    }
}

impl World {
    fn member(&self, at: usize) -> Member {
        Member::open(
            &self.members[at].1,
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
