use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use futures::{SinkExt, StreamExt};
use plexus::{Channel, Route, pair};
use plexus_mls::{endpoint::Endpoint, paired::accept};
use serde_json::{Value, json};
use tokio::time::{Duration, timeout};

fn offer(n: u8) -> (Endpoint, Value) {
    let mut state = Endpoint::new(b"paired-browser").unwrap();
    let note = json!({"id":B64.encode([n;32]),"key":B64.encode(state.signature_key()),"package":B64.encode(state.key_package().unwrap())});
    (state, note)
}
fn request() -> (Endpoint, Endpoint, Value) {
    let (r, read) = offer(1);
    let (w, write) = offer(2);
    (
        r,
        w,
        json!({"protocol":"plexus/paired/1","host":"host","browser":"browser","read":read,"write":write}),
    )
}
fn join(state: &mut Endpoint, n: u8, reply: &Value) {
    let key = B64.decode(reply["key"].as_str().unwrap()).unwrap();
    let welcome = B64.decode(reply["welcome"].as_str().unwrap()).unwrap();
    let mut other = offer(9).0;
    assert!(
        other
            .join_destination(&[n; 32], b"paired-host", &key, &welcome)
            .is_err()
    );
    assert!(
        state
            .join_destination(&[n + 1; 32], b"paired-host", &key, &welcome)
            .is_err()
    );
    state
        .join_destination(&[n; 32], b"paired-host", &key, &welcome)
        .unwrap();
    assert_eq!(state.members().unwrap().len(), 2);
}
async fn send(c: &mut Channel, msg: &Value) {
    c.send
        .send(serde_json::to_vec(msg).unwrap().into())
        .await
        .unwrap()
}
async fn receive(c: &mut Channel) -> Vec<u8> {
    timeout(Duration::from_secs(8), c.receive.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_vec()
}

#[tokio::test]
async fn refuses_unpinned_senders_mixed_offers_and_old_protocol() {
    let (_, _, v) = request();
    for outer in [pair().0, pair().0.with_group_mls("another")] {
        assert!(accept(outer, "browser", "host", "group").await.is_err());
    }
    for field in [
        "host",
        "browser",
        "protocol",
        "read",
        "write",
        "package",
        "id",
        "key",
        "plaintext",
    ] {
        let (mut a, b) = pair();
        let mut changed = v.clone();
        match field {
            "read" | "write" => changed[field] = Value::Null,
            "key" | "id" | "package" => changed["read"][field] = v["write"][field].clone(),
            "plaintext" => changed = json!({"method":"dispatch.sessions"}),
            _ => changed[field] = json!("other"),
        }
        send(&mut a, &changed).await;
        assert!(
            accept(b.with_group_mls("browser"), "browser", "host", "group")
                .await
                .is_err(),
            "{field}"
        );
    }
}

#[tokio::test]
async fn independent_private_directions_chunk_records_and_end_on_replay() {
    let (mut a, b) = pair();
    let (mut read, mut write, v) = request();
    send(&mut a, &v).await;
    let (mut wire, id, pump) = accept(b.with_group_mls("browser"), "browser", "host", "group")
        .await
        .unwrap();
    assert_eq!(id, B64.encode([1; 32]));
    assert_eq!(
        wire.route(),
        &Route::PrivateMls {
            peer: "browser".into(),
            host: "host".into(),
            group: "group".into(),
            workload: "paired".into(),
            session: id.into()
        }
    );
    let reply: Value = serde_json::from_slice(&receive(&mut a).await).unwrap();
    assert_ne!(reply["read"]["key"], reply["write"]["key"]);
    join(&mut read, 1, &reply["read"]);
    join(&mut write, 2, &reply["write"]);
    let service = tokio::spawn(pump);
    const N: usize = 768 * 1024;
    let body = vec![23; N + 100];
    let mut last = vec![];
    for (i, part) in body.chunks(N).enumerate() {
        let data = [&[i as u8][..], part].concat();
        last = write.seal(&data).unwrap();
        write.acknowledge(&last).unwrap();
        assert!(read.open_from(&last).is_err());
        a.send.send(last.clone().into()).await.unwrap();
    }
    assert_eq!(receive(&mut wire).await, body);
    wire.send.send(body.clone().into()).await.unwrap();
    for (i, part) in body.chunks(N).enumerate() {
        let record = receive(&mut a).await;
        assert!(write.open_from(&record).is_err());
        let opened = read.open_from(&record).unwrap();
        assert_eq!(opened.sender.identity, b"paired-host");
        assert_eq!(opened.plaintext[0], i as u8);
        assert_eq!(&opened.plaintext[1..], part);
    }
    a.send.send(last.into()).await.unwrap();
    assert!(
        timeout(Duration::from_secs(5), service)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(wire.receive.next().await.is_none());
}

#[tokio::test]
async fn plaintext_after_offer_cannot_be_a_plexus_frame() {
    let (mut a, b) = pair();
    send(&mut a, &request().2).await;
    let (mut wire, _, pump) = accept(b.with_group_mls("browser"), "browser", "host", "group")
        .await
        .unwrap();
    send(&mut a, &json!({"method":"dispatch.start"})).await;
    assert!(
        timeout(Duration::from_secs(3), pump)
            .await
            .unwrap()
            .is_err()
    );
    assert!(wire.receive.next().await.is_none());
}
