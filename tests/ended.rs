//! A connection ended on purpose: every call open on it, direct or passed
//! on through a server that holds it, ends with the failure it was ended
//! with (`replaced`), every call after fails the same, and the future that
//! runs it completes; a child process held over it is then gone. And a
//! child process nothing holds any more is gone without being ended.

mod common;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use plexus::{Connection, Remote, Server, fail, pair};
use tokio::process::Command;
use tokio::time::timeout;

const SHOP: &str = r#"{"hash":"73686f7000000001","name":"shop"}"#;
const MARK: &str = "PLEXUS_ENDED_TEST";

fn replaced() -> plexus::Failure {
    fail("replaced", "a newer version serves it", ())
}

/// A server holding `kiln` at `shop.kiln`; a connection to it.
fn shop(kiln: Remote) -> Connection {
    let mut server = Server::new();
    server.describe("shop", SHOP).unwrap();
    server.mount("shop.kiln", Box::new(kiln));
    let (near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    conn
}

/// The first error a stream yields, its items before it read and let go.
async fn ends<S: futures::Stream<Item = Result<plexus::Raw, E>> + Unpin, E>(mut items: S) -> Option<E> {
    let read = async {
        loop {
            match items.next().await {
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Some(e),
                None => return None,
            }
        }
    };
    timeout(Duration::from_secs(5), read).await.expect("the stream ended within 5 s")
}

#[tokio::test(flavor = "multi_thread")]
async fn every_call_on_an_ended_connection_fails_replaced() {
    let (server, _) = common::activation::kiln();
    let (near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    let (conn, driving) = Connection::new(near, None);
    let driver = tokio::spawn(driving);
    let outer = shop(Remote::new(conn.clone(), "kiln"));
    assert_eq!(conn.open_calls(), 0);

    let mut direct = conn.stream("kiln.heat", ()).unwrap();
    direct.next().await.unwrap().unwrap();
    let mut through = outer.stream("shop.kiln.heat", ()).unwrap();
    through.next().await.unwrap().unwrap();
    assert_eq!(conn.open_calls(), 2, "the direct stream and the one passed on");
    conn.call("kiln.get", ()).await.unwrap();
    assert_eq!(conn.open_calls(), 2, "a call whose end is read is not open");

    conn.end(replaced());
    assert_eq!(ends(direct).await.and_then(|e| e.code().map(String::from)).as_deref(), Some("replaced"));
    assert_eq!(ends(through).await.and_then(|e| e.code().map(String::from)).as_deref(), Some("replaced"));

    assert_eq!(conn.call("kiln.get", ()).await.unwrap_err().code(), Some("replaced"));
    assert_eq!(conn.stream("kiln.heat", ()).err().and_then(|e| e.code().map(String::from)).as_deref(), Some("replaced"));
    assert_eq!(ends(conn.pass("kiln.heat", None)).await.map(|f| f.code), Some("replaced".into()));
    assert_eq!(outer.call("shop.kiln.get", ()).await.unwrap_err().code(), Some("replaced"));
    let ran = timeout(Duration::from_secs(5), driver).await.expect("the driver completed").unwrap();
    assert!(ran.is_ok(), "{ran:?}");
    assert_eq!(conn.open_calls(), 0);
}

/// A test-kiln child process, marked so it can be found among this
/// process's children.
fn marked(mark: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_test-kiln"));
    command.env(MARK, mark);
    command
}

/// The pid of the process whose environment holds the mark.
fn pid_of(mark: &str) -> Option<u32> {
    let want = format!("{MARK}={mark}");
    std::fs::read_dir("/proc").ok()?.filter_map(Result::ok).find_map(|e| {
        let pid: u32 = e.file_name().to_str()?.parse().ok()?;
        let environ = std::fs::read(e.path().join("environ")).ok()?;
        environ.split(|b| *b == 0).any(|v| v == want.as_bytes()).then_some(pid)
    })
}

async fn gone(pid: u32) -> bool {
    for _ in 0..500 {
        if !std::path::Path::new(&format!("/proc/{pid}")).exists() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_child_process_is_gone() {
    let mark = format!("{}-ended", std::process::id());
    let kiln = Remote::child(marked(&mark), "kiln").unwrap();
    let pid = pid_of(&mark).expect("the child runs");
    let outer = shop(kiln.clone());
    let mut through = outer.stream("shop.kiln.heat", ()).unwrap();
    through.next().await.unwrap().unwrap();

    kiln.connection().end(replaced());
    assert_eq!(ends(through).await.and_then(|e| e.code().map(String::from)).as_deref(), Some("replaced"));
    assert!(gone(pid).await, "the child process {pid} is still there");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_process_nothing_holds_is_gone() {
    let mark = format!("{}-dropped", std::process::id());
    let kiln = Remote::child(marked(&mark), "kiln").unwrap();
    let pid = pid_of(&mark).expect("the child runs");
    let mut heat = kiln.connection().stream("kiln.heat", ()).unwrap();
    heat.next().await.unwrap().unwrap();
    assert_eq!(kiln.connection().open_calls(), 1);

    drop(kiln);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(std::path::Path::new(&format!("/proc/{pid}")).exists(), "held while a stream from it is open");
    heat.next().await.unwrap().unwrap();
    drop(heat);
    assert!(gone(pid).await, "the child process {pid} is still there with nothing holding it");
}
