//! A connection and a server on a pair in memory, and the bytes between them.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::activation::{HASH, IR, kiln};
use common::parse;
use futures::{FutureExt, SinkExt, StreamExt};
use plexus::bytes::Bytes;
use plexus::{Channel, Connection, Error, Server, TOP_UP, WINDOW, pair, raw};
use serde_json::json;

fn connect(server: Server, expects: Option<&str>) -> Connection {
    let (near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    let (conn, driving) = Connection::new(near, expects);
    tokio::spawn(driving);
    conn
}

async fn read(channel: &mut Channel) -> String {
    let bytes = tokio::time::timeout(Duration::from_secs(2), channel.receive.next()).await.expect("a frame").unwrap().unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn every_scenario() {
    common::all(&connect(kiln().0, Some(HASH))).await;
}

/// calls › one item, on the wire: the item, then the end.
#[tokio::test]
async fn the_server_writes_the_item_then_the_end() {
    let (mut near, far) = pair();
    tokio::spawn(Arc::new(kiln().0).serve(far));
    assert_eq!(read(&mut near).await, format!(r#"[0,0,{{"interface":"{HASH}"}}]"#));
    near.send.send(br#"[1,1,["kiln.get"]]"#.to_vec().into()).await.unwrap();
    assert_eq!(read(&mut near).await, r#"[1,{"cone":6,"id":1,"state":"cold"}]"#);
    assert_eq!(read(&mut near).await, "[1]");
    near.send.send(br#"[2,1,["kiln.fire",{"cone":11}]]"#.to_vec().into()).await.unwrap();
    assert_eq!(read(&mut near).await, r#"[2,4,{"code":"too-hot","message":"the kiln tops out at cone 10","data":11}]"#);
    near.send.send(br#"[3,1,["kiln.glaze"]]"#.to_vec().into()).await.unwrap();
    assert_eq!(read(&mut near).await, r#"[3,4,{"code":"not-found","message":"no method kiln.glaze"}]"#);
}

/// streams › on the wire: the open is credit for one, a stream adds the
/// rest of its window, tops it up as it reads, and a drop is a cancel.
#[tokio::test]
async fn the_caller_grants_credit_and_cancels() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.heat"]]"#);
    assert_eq!(read(&mut far).await, format!("[1,6,{}]", WINDOW - 1));
    for n in 0..TOP_UP {
        far.send.send(format!("[1,{n}]").into_bytes().into()).await.unwrap();
    }
    for n in 0..TOP_UP {
        assert_eq!(items.next().await.unwrap().unwrap().get(), n.to_string());
    }
    assert_eq!(read(&mut far).await, format!("[1,6,{TOP_UP}]"));
    drop(items);
    assert_eq!(read(&mut far).await, "[1,5,null]");

    // A call dropped before its end cancels too.
    let call = conn.call("kiln.get", ());
    assert_eq!(read(&mut far).await, r#"[2,1,["kiln.get"]]"#);
    drop(call);
    assert_eq!(read(&mut far).await, "[2,5,null]");
}

/// streams › on the wire: the server writes exactly as many items as it
/// was given credit for, the open's one first, then each grant's.
#[tokio::test]
async fn the_server_writes_no_further_than_its_credit() {
    let mut server = Server::new();
    server.stream("kiln.count", |_| futures::stream::iter(0..u32::MAX).map(|n| raw(&n)));
    let (mut near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    near.send.send(br#"[1,1,["kiln.count"]]"#.to_vec().into()).await.unwrap();
    assert_eq!(read(&mut near).await, "[1,0]");
    let quiet = async |near: &mut Channel| tokio::time::timeout(Duration::from_millis(50), near.receive.next()).await.is_err();
    assert!(quiet(&mut near).await, "an item past the open's credit");
    for grant in [1u32, 3, 2] {
        near.send.send(format!("[1,6,{grant}]").into_bytes().into()).await.unwrap();
        for _ in 0..grant {
            read(&mut near).await;
        }
        assert!(quiet(&mut near).await, "an item past a grant of {grant}");
    }
    near.send.send(b"[1,6,2]".to_vec().into()).await.unwrap();
    near.send.send(b"[1,6,2]".to_vec().into()).await.unwrap();
    for n in 7..11 {
        assert_eq!(read(&mut near).await, format!("[1,{n}]"));
    }
    assert!(quiet(&mut near).await, "an item past two grants at once");
}

/// A stream's items are written as they are made, a run at a time, not a
/// window's worth at once (one thread, the reader a task beside the
/// server's, so the count is what was made before it could read).
#[tokio::test(flavor = "current_thread")]
async fn a_stream_is_written_as_it_is_made() {
    tokio::spawn(written_as_made()).await.unwrap();
}

async fn written_as_made() {
    use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
    let made = Arc::new(AtomicU32::new(0));
    let mut server = Server::new();
    let counted = made.clone();
    server.stream("kiln.count", move |_| {
        let counted = counted.clone();
        futures::stream::iter(0..u32::MAX).map(move |n| {
            counted.fetch_add(1, Relaxed);
            raw(&n)
        })
    });
    let (mut near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    near.send.send(br#"[1,1,["kiln.count"]]"#.to_vec().into()).await.unwrap();
    near.send.send(format!("[1,6,{}]", WINDOW - 1).into_bytes().into()).await.unwrap();
    assert_eq!(read(&mut near).await, "[1,0]");
    let made = made.load(Relaxed);
    assert!(made < WINDOW, "{made} items were made before the first was written");
}

/// A pair holds what is fed until it is flushed, then gives it all, in order.
#[tokio::test]
async fn a_pair_gives_what_was_fed_at_the_flush() {
    let (mut near, mut far) = pair();
    for n in 0..3 {
        near.send.feed(format!("[{n}]").into_bytes().into()).await.unwrap();
    }
    assert!(tokio::time::timeout(Duration::from_millis(20), far.receive.next()).await.is_err(), "a frame before the flush");
    near.send.flush().await.unwrap();
    for n in 0..3 {
        assert_eq!(read(&mut far).await, format!("[{n}]"));
    }
}

/// What arrives for a call dropped before its end goes nowhere, and the
/// connection's next call is answered as ever.
#[tokio::test]
async fn late_answers_to_a_dropped_call_go_nowhere() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.heat"]]"#);
    assert_eq!(read(&mut far).await, format!("[1,6,{}]", WINDOW - 1));
    far.send.send(b"[1,0]".to_vec().into()).await.unwrap();
    assert_eq!(items.next().await.unwrap().unwrap().get(), "0");
    drop(items);
    assert_eq!(read(&mut far).await, "[1,5,null]");
    far.send.send(b"[1,1]".to_vec().into()).await.unwrap();
    far.send.send(b"[1]".to_vec().into()).await.unwrap();
    let call = conn.call("kiln.get", ());
    let (got, ()) = futures::join!(call, async {
        assert_eq!(read(&mut far).await, r#"[2,1,["kiln.get"]]"#);
        far.send.send(b"[2,6]".to_vec().into()).await.unwrap();
        far.send.send(b"[2]".to_vec().into()).await.unwrap();
    });
    assert_eq!(got.unwrap().get(), "6");
}

/// pace › `call` on a stream: the window granted once the first item is
/// in, topped up as items arrive, the last item the answer.
#[tokio::test]
async fn a_call_on_a_stream_grants_credit_and_answers_the_last() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let call = tokio::spawn(conn.call("kiln.count", ()));
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.count"]]"#);
    far.send.send(b"[1,0]".to_vec().into()).await.unwrap();
    assert_eq!(read(&mut far).await, format!("[1,6,{}]", WINDOW - 1));
    for n in 1..WINDOW {
        far.send.send(format!("[1,{n}]").into_bytes().into()).await.unwrap();
    }
    assert_eq!(read(&mut far).await, format!("[1,6,{TOP_UP}]"));
    far.send.send(b"[1]".to_vec().into()).await.unwrap();
    assert_eq!(call.await.unwrap().unwrap().get(), (WINDOW - 1).to_string());

    // A server's own stream, read whole by `call`.
    let mut server = Server::new();
    server.stream("kiln.count", |_| futures::stream::iter(0..1000u32).map(|n| raw(&n)));
    assert_eq!(connect(server, None).call("kiln.count", ()).await.unwrap().get(), "999");
}

/// pace › a call with one answer, its end already in, grants nothing.
#[tokio::test]
async fn a_call_with_one_answer_grants_no_credit() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let call = conn.call("kiln.get", ());
    let (got, ()) = futures::join!(call, async {
        assert_eq!(read(&mut far).await, r#"[1,1,["kiln.get"]]"#);
        far.send.send(b"[1,6]".to_vec().into()).await.unwrap();
        far.send.send(b"[1]".to_vec().into()).await.unwrap();
    });
    assert_eq!(got.unwrap().get(), "6");
    assert!(tokio::time::timeout(Duration::from_millis(50), far.receive.next()).await.is_err(), "a credit frame was sent");
}

/// streams › leaving early: the cancelled method's future is dropped, not
/// left to finish, and the call is not ended by the server.
#[tokio::test]
async fn a_cancel_drops_what_the_method_holds() {
    let state = Arc::new(Mutex::new("not started"));
    struct Held(Arc<Mutex<&'static str>>);
    impl Drop for Held {
        fn drop(&mut self) {
            *self.0.lock().unwrap() = "dropped";
        }
    }
    let mut server = Server::new();
    let s = state.clone();
    server.method("kiln.wait", move |_| {
        let held = Held(s.clone());
        async move {
            *held.0.lock().unwrap() = "running";
            futures::future::pending::<()>().await;
            raw(&json!({}))
        }
    });
    let until = async |want: &str| {
        for _ in 0..2000 {
            if *state.lock().unwrap() == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("the method is {}, not {want}", state.lock().unwrap());
    };
    let (mut near, far) = pair();
    tokio::spawn(Arc::new(server).serve(far));
    near.send.send(br#"[1,1,["kiln.wait"]]"#.to_vec().into()).await.unwrap();
    until("running").await;
    near.send.send(b"[1,5,null]".to_vec().into()).await.unwrap();
    until("dropped").await;
    assert!(tokio::time::timeout(Duration::from_millis(50), near.receive.next()).await.is_err(), "a cancelled call was answered");
}

#[tokio::test]
async fn a_caller_of_another_interface_is_refused_at_hello() {
    let conn = connect(kiln().0, Some("0000"));
    match conn.ready().await {
        Err(Error::Interface { expected, served }) => assert_eq!((expected.as_str(), served.as_str()), ("0000", HASH)),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn describe_answers_ir_hash_and_tree() {
    let conn = connect(kiln().0, None);
    assert_eq!(parse(&conn.call("_tree", ()).await.unwrap()), json!([{ "place": "kiln", "hash": HASH }]));
    assert_eq!(parse(&conn.call("kiln._hash", ()).await.unwrap()), json!(HASH));
    assert_eq!(conn.call("kiln._ir", ()).await.unwrap().get(), IR);
}

/// Many calls at once: one waits on another that comes after it.
#[tokio::test]
async fn calls_run_at_once() {
    let (release, released) = futures::channel::oneshot::channel::<()>();
    let release = Mutex::new(Some(release));
    let released = released.shared();
    let mut server = Server::new();
    server.method("kiln.wait", move |_| {
        let released = released.clone();
        async move {
            released.await.unwrap();
            raw("released")
        }
    });
    server.method("kiln.open", move |_| {
        release.lock().unwrap().take().unwrap().send(()).unwrap();
        async { raw(&json!({})) }
    });
    let conn = connect(server, None);
    let waiting = conn.call("kiln.wait", ());
    conn.call("kiln.open", ()).await.unwrap();
    assert_eq!(waiting.await.unwrap().get(), r#""released""#);
}

#[tokio::test]
async fn a_method_that_panics_fails_its_call_alone() {
    let mut server = Server::new();
    server.method("kiln.crack", |_| async { panic!("the shelf cracked") });
    server.method("kiln.get", |_| async { raw(&6) });
    let conn = connect(server, None);
    let e = conn.call("kiln.crack", ()).await.unwrap_err();
    assert_eq!((e.code(), e.to_string().as_str()), (Some("internal"), "internal: the shelf cracked"));
    assert_eq!(conn.call("kiln.get", ()).await.unwrap().get(), "6");
}

/// The driver steps aside while frames keep coming: the reader's credit
/// goes out though the far end never stops writing (one thread, so a
/// driver that never stepped aside would hold it for good).
#[tokio::test(flavor = "current_thread")]
async fn credit_goes_out_while_frames_keep_coming() {
    let (out, mut sent) = futures::channel::mpsc::unbounded::<Bytes>();
    let out = out.sink_map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe));
    let endless = futures::stream::repeat_with(|| Ok(Bytes::from_static(b"[1,7]")));
    let (conn, driving) = Connection::new(Channel::new(out, endless), None);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    tokio::spawn(driving);
    for _ in 0..TOP_UP {
        assert_eq!(items.next().await.unwrap().unwrap().get(), "7");
    }
    let mut frames = Vec::new();
    for _ in 0..3 {
        frames.push(String::from_utf8(sent.next().await.unwrap().to_vec()).unwrap());
    }
    assert_eq!(frames, [r#"[1,1,["kiln.heat"]]"#.to_owned(), format!("[1,6,{}]", WINDOW - 1), format!("[1,6,{TOP_UP}]")]);
}

/// Items in before the channel closed are read, in order, then the close.
#[tokio::test]
async fn items_in_before_a_close_are_read_then_closed() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    let driving = tokio::spawn(driving);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.heat"]]"#);
    for n in 0..100 {
        far.send.send(format!("[1,{n}]").into_bytes().into()).await.unwrap();
    }
    drop(far);
    driving.await.unwrap().unwrap();
    for n in 0..100 {
        assert_eq!(items.next().await.unwrap().unwrap().get(), n.to_string());
    }
    assert!(matches!(items.next().await, Some(Err(Error::Closed))));
    assert!(items.next().await.is_none());
}

#[tokio::test]
async fn a_closed_channel_ends_every_call() {
    let (near, far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let call = conn.call("kiln.get", ());
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    drop(far);
    assert!(matches!(call.await, Err(Error::Closed)));
    assert!(matches!(items.next().await, Some(Err(Error::Closed))));
    assert!(matches!(conn.call("kiln.get", ()).await, Err(Error::Closed)));
}

/// pace › a call whose end comes right after its first item grants no
/// credit, even where the driver steps aside between the two (every 256
/// frames): the window is the driver's to grant, once it has read all
/// there was and no end came. One thread, so the caller runs at the step.
#[tokio::test(flavor = "current_thread")]
async fn a_call_whose_end_follows_a_step_aside_grants_no_credit() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let call = tokio::spawn(conn.call("kiln.get", ()));
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.get"]]"#);
    // 254 frames for no call, then the item, the 255th, and the end, the
    // 256th: the driver steps aside between them.
    for _ in 0..254 {
        far.send.feed(Bytes::from_static(b"[99,0]")).await.unwrap();
    }
    far.send.feed(Bytes::from_static(b"[1,6]")).await.unwrap();
    far.send.feed(Bytes::from_static(b"[1]")).await.unwrap();
    far.send.flush().await.unwrap();
    assert_eq!(call.await.unwrap().unwrap().get(), "6");
    // What the caller writes next is the next call's open, no credit before it.
    let next = conn.call("kiln.get", ());
    let (_, frame) = futures::join!(next.map(drop).boxed(), async {
        let frame = read(&mut far).await;
        far.send.send(Bytes::from_static(b"[2]")).await.unwrap();
        frame
    });
    assert_eq!(frame, r#"[2,1,["kiln.get"]]"#);
}

/// A batch that holds one call's end and frames after it: each frame goes
/// to its own call, in order, and one for a call that ended goes nowhere.
#[tokio::test]
async fn a_batch_holding_an_end_and_frames_after_it() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    tokio::spawn(driving);
    let one = tokio::spawn(conn.call("kiln.get", ()));
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.get"]]"#);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    assert_eq!(read(&mut far).await, r#"[2,1,["kiln.heat"]]"#);
    assert_eq!(read(&mut far).await, format!("[2,6,{}]", WINDOW - 1));
    for frame in ["[2,0]", "[1,6]", "[1]", "[1,7]", "[2,1]", "[2,2]", "[2]"] {
        far.send.feed(Bytes::from_static(frame.as_bytes())).await.unwrap();
    }
    far.send.flush().await.unwrap();
    assert_eq!(one.await.unwrap().unwrap().get(), "6");
    let mut got = Vec::new();
    while let Some(item) = items.next().await {
        got.push(item.unwrap().get().to_owned());
    }
    assert_eq!(got, ["0", "1", "2"]);
}

/// A channel closing in the middle of a batch: every frame of the batch is
/// read, in order, then every call still open learns it closed.
#[tokio::test]
async fn a_channel_closing_mid_batch() {
    let (near, mut far) = pair();
    let (conn, driving) = Connection::new(near, None);
    let driving = tokio::spawn(driving);
    let mut items = conn.stream("kiln.heat", ()).unwrap();
    let call = conn.call("kiln.get", ());
    assert_eq!(read(&mut far).await, r#"[1,1,["kiln.heat"]]"#);
    for n in 0..1000 {
        far.send.feed(format!("[1,{n}]").into_bytes().into()).await.unwrap();
    }
    far.send.close().await.unwrap();
    drop(far);
    driving.await.unwrap().unwrap();
    for n in 0..1000 {
        assert_eq!(items.next().await.unwrap().unwrap().get(), n.to_string());
    }
    assert!(matches!(items.next().await, Some(Err(Error::Closed))));
    assert!(matches!(call.await, Err(Error::Closed)));
}

#[tokio::test]
async fn null_items_fail_and_only_streams_can_end_without_an_item() {
    let mut server = Server::new();
    server.method("lookup.empty", |_| async { raw(&json!(null)) });
    server.method("lookup.no", |_| async { raw(&false) });
    server.method("lookup.missing", |_| async {
        Err(plexus::fail("missing", "Nothing was saved.", ()))
    });
    server.stream("lookup.many", |_| {
        futures::stream::iter([raw(&42), raw(&()), raw(&0)])
    });
    server.stream("lookup.none", |_| futures::stream::empty());
    let conn = connect(server, None);
    for method in ["lookup.empty", "lookup.none", "lookup.many"] {
        let e = conn.call(method, ()).await.unwrap_err();
        assert_eq!(e.code(), Some("invalid-result"), "{method}");
    }
    assert_eq!(
        conn.call("lookup.missing", ()).await.unwrap_err().code(),
        Some("missing")
    );
    let mut stream = conn.stream("lookup.many", ()).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().get(), "42");
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        Some("invalid-result")
    );
    assert!(stream.next().await.is_none());
    assert!(
        conn.stream("lookup.none", ())
            .unwrap()
            .next()
            .await
            .is_none()
    );
    assert_eq!(conn.call("lookup.no", ()).await.unwrap().get(), "false");
}

#[plexus::activation]
mod lookup {
    pub struct Lookup;
    pub type Maybe = Option<String>;
    pub enum Problem {
        Storage,
    }
    impl Lookup {
        pub fn missing(&self) -> Option<String> {
            None
        }
        pub fn find(&self, key: String) -> Result<Maybe, Problem> {
            match key.as_str() {
                "" => Ok(None),
                "broken" => Err(Problem::Storage),
                _ => Ok(Some(key)),
            }
        }
        pub fn save(&self) -> Result<(), Problem> {
            Ok(())
        }
        pub fn changes(
            &self,
            fail: bool,
        ) -> Result<impl Iterator<Item = Result<Maybe, Problem>>, Problem> {
            if fail {
                return Err(Problem::Storage);
            }
            Ok([
                Ok(Some("first".into())),
                Ok(None),
                Err(Problem::Storage),
                Ok(Some("never".into())),
            ]
            .into_iter())
        }
        pub fn broken(&self) -> impl Iterator<Item = Result<bool, Problem>> {
            [Err(Problem::Storage)].into_iter()
        }
    }
}

#[tokio::test]
async fn absence_and_failed_reads_are_distinct_for_generated_peers() {
    use plexus::{PeerInterface, Serve};
    let mut server = Server::new();
    lookup::Lookup.serve(&mut server, "lookup");
    let conn = connect(server, None);
    assert_eq!(
        conn.call("lookup.missing", ()).await.unwrap().get(),
        r#""none""#
    );
    assert_eq!(
        conn.call("lookup.find", json!({"key":"none"}))
            .await
            .unwrap()
            .get(),
        r#"{"some":"none"}"#
    );
    assert_eq!(conn.call("lookup.save", ()).await.unwrap().get(), "{}");
    let peer = lookup::Lookup::client(conn);
    assert_eq!(peer.missing().await.unwrap(), None);
    assert_eq!(peer.find("".into()).await.unwrap(), None);
    assert_eq!(
        peer.find("none".into()).await.unwrap().as_deref(),
        Some("none")
    );
    assert_eq!(
        peer.find("broken".into()).await.unwrap_err().code(),
        Some("storage")
    );
    peer.save().await.unwrap();
    let mut items = peer.changes(false).unwrap();
    assert_eq!(
        items.next().await.unwrap().unwrap().as_deref(),
        Some("first")
    );
    assert_eq!(items.next().await.unwrap().unwrap(), None);
    assert_eq!(
        items.next().await.unwrap().unwrap_err().code(),
        Some("storage")
    );
    assert!(items.next().await.is_none());
    assert_eq!(
        peer.changes(true)
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Some("storage")
    );
    assert_eq!(
        peer.broken()
            .unwrap()
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .code(),
        Some("storage")
    );
}

#[test]
fn malformed_absence_and_null_values_are_invalid() {
    for v in [
        json!(null),
        json!({"none":null}),
        json!({"some":null}),
        json!({}),
        json!({"some":"x","other":2}),
    ] {
        assert_eq!(
            plexus::__private::peer_optional::<serde_json::Value>(raw(&v).unwrap())
                .unwrap_err()
                .code(),
            Some("invalid-result")
        );
    }
    assert_eq!(
        plexus::__private::optional(&Some(json!(null)))
            .unwrap_err()
            .code,
        "invalid-result"
    );
}

#[tokio::test]
async fn interface_alias_shares_methods_and_grants_without_another_discovery_entry() {
    let (mut server, _) = kiln();
    server.require_grant("kiln.fire".into(), "kiln.fire", &["potter"]);
    let old = r#"{"activation":"oven","hash":"6f76656e00000001","methods":[{"name":"get"},{"name":"fire"},{"name":"heat"}]}"#;
    server.alias_interface("kiln", old).unwrap();
    assert!(server.alias_interface("kiln", old).is_err());
    let conn = connect(server, Some(HASH));
    assert_eq!(conn.call("oven._ir", ()).await.unwrap().get(), old);
    assert_eq!(parse(&conn.call("oven._hash", ()).await.unwrap()), json!("6f76656e00000001"));
    assert_eq!(parse(&conn.call("_tree", ()).await.unwrap()), json!([{"place":"kiln","hash":HASH}]));
    assert_eq!(parse(&conn.call("oven.get", ()).await.unwrap()), parse(&conn.call("kiln.get", ()).await.unwrap()));
    for name in ["oven.fire", "kiln.fire"] {
        assert_eq!(conn.call(name, json!({"cone":4})).await.unwrap_err().code(), Some("unauthenticated"));
    }
    // Only the methods named by the historical interface have aliases.
    assert_eq!(conn.call("oven.heated", ()).await.unwrap_err().code(), Some("not-found"));
    let mut heat = conn.stream("oven.heat", ()).unwrap();
    assert_eq!(parse(&heat.next().await.unwrap().unwrap()), json!({"minute":0}));
    drop(heat);
    let stats = parse(&conn.call("kiln.heated", ()).await.unwrap());
    assert!(stats["made"].as_u64().unwrap() > 0);
}

#[test]
fn interface_alias_rejects_partial_or_contextual_mounts() {
    let (mut server, _) = kiln();
    let old = r#"{"activation":"oven","hash":"6f76656e00000001","methods":[{"name":"get"},{"name":"heat"}]}"#;
    for invalid in ["missing", "get", "_hash", "other.get"] {
        assert!(server.alias_interface("kiln", &old.replace("heat", invalid)).is_err());
    }
    // A failed attempt has not published the first method or its reflection.
    server.alias_interface("kiln", old).unwrap();
    let (mut gated, _) = kiln();
    gated.guard_descendants("kiln", &[], |_| async { Ok(()) });
    assert!(gated.alias_interface("kiln", old).is_err());
}
