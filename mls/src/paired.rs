//! Ephemeral workload transport over a sender-authenticated directory.
//! Both ends pin every outer sender. The directory carries only fresh public
//! key packages, welcomes and encrypted records. A session never resumes.
use crate::endpoint::Endpoint;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use futures::{SinkExt, StreamExt};
use plexus::{Channel, Route};
use serde_json::{Value, json};
use std::{io, time::Duration};

const PROTOCOL: &str = "plexus/paired/1";
const CLIENT: &[u8] = b"paired-browser";
const HOST: &[u8] = b"paired-host";
const CHUNK: usize = 768 * 1024;
const LIMIT: usize = 32 * 1024 * 1024;
fn reject() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "private session refused")
}
fn bytes(value: &Value) -> io::Result<Vec<u8>> {
    B64.decode(value.as_str().ok_or_else(reject)?)
        .map_err(|_| reject())
}
fn key(value: &Value) -> io::Result<[u8; 32]> {
    bytes(value)?.try_into().map_err(|_| reject())
}

struct Direction {
    state: Endpoint,
    peer: [u8; 32],
}
impl Direction {
    fn invite(request: &Value) -> io::Result<(Self, Value)> {
        let id = key(&request["id"])?;
        let peer = key(&request["key"])?;
        let package = bytes(&request["package"])?;
        if package.is_empty() || package.len() > 65536 {
            return Err(reject());
        }
        let mut state = Endpoint::new(HOST).map_err(|_| reject())?;
        let welcome = state
            .invite_destination(&id, CLIENT, &peer, &package)
            .map_err(|_| reject())?;
        state.acknowledge(&welcome).map_err(|_| reject())?;
        if state.members().map_err(|_| reject())?.len() != 2 {
            return Err(reject());
        }
        let reply = json!({"id":B64.encode(id),"key":B64.encode(state.signature_key()),"welcome":B64.encode(welcome)});
        Ok((Self { state, peer }, reply))
    }
    fn seal(&mut self, part: &[u8], last: bool) -> io::Result<Vec<u8>> {
        let mut plain = Vec::with_capacity(part.len() + 1);
        plain.push(last as u8);
        plain.extend_from_slice(part);
        let msg = self.state.seal(&plain).map_err(|_| reject())?;
        self.state.acknowledge(&msg).map_err(|_| reject())?;
        Ok(msg)
    }
    fn open(&mut self, frame: &[u8], buf: &mut Vec<u8>) -> io::Result<bool> {
        if frame.len() > CHUNK + 65536 {
            return Err(reject());
        }
        let opened = self.state.open_from(frame).map_err(|_| reject())?;
        let (&last, part) = opened.plaintext.split_first().ok_or_else(reject)?;
        if opened.sender.signature_key != self.peer
            || opened.sender.identity != CLIENT
            || last > 1
            || part.is_empty()
            || part.len() > CHUNK
            || (last == 0 && part.len() != CHUNK)
            || buf.len() + part.len() > LIMIT
        {
            return Err(reject());
        }
        buf.extend_from_slice(part);
        Ok(last == 1)
    }
}

/// The caller must keep the pump alive for exactly the authenticated session.
/// Closing either direction closes both. Unsupported peers fail before hello.
pub async fn accept(
    mut outer: Channel,
    browser: &str,
    host: &str,
    group: &str,
) -> io::Result<(
    Channel,
    String,
    impl Future<Output = io::Result<()>> + Send + 'static,
)> {
    if !matches!(outer.route(),Route::GroupMls{peer} if peer.as_ref()==browser)
        || browser.is_empty()
        || host.is_empty()
        || group.is_empty()
    {
        return Err(reject());
    }
    let handshake = async {
        let offer = outer.receive.next().await.ok_or_else(reject)??;
        if offer.len() > 200000 {
            return Err(reject());
        }
        let v: Value = serde_json::from_slice(&offer).map_err(|_| reject())?;
        if v["protocol"] != PROTOCOL
            || v["host"] != host
            || v["browser"] != browser
            || v["read"]["id"] == v["write"]["id"]
            || v["read"]["key"] == v["write"]["key"]
        {
            return Err(reject());
        }
        let session = B64.encode(key(&v["read"]["id"])?);
        let (outgoing, read) = Direction::invite(&v["read"])?;
        let (incoming, write) = Direction::invite(&v["write"])?;
        let reply =
            json!({"protocol":PROTOCOL,"browser":browser,"host":host,"read":read,"write":write});
        outer.send.send(serde_json::to_vec(&reply)?.into()).await?;
        Ok::<_, io::Error>((session, incoming, outgoing))
    };
    let (session, mut incoming, mut outgoing) =
        tokio::time::timeout(Duration::from_secs(10), handshake).await??;
    let (mut local, wire) = plexus::pair();
    let wire = wire.with_private_mls(browser, host, group, "paired", &session);
    let pump = async move {
        let upload = async {
            let mut buf = Vec::new();
            while let Some(frame) = outer.receive.next().await {
                if incoming.open(&frame?, &mut buf)? {
                    local.send.send(std::mem::take(&mut buf).into()).await?;
                }
            }
            Ok(())
        };
        let download = async {
            while let Some(frame) = local.receive.next().await {
                let frame = frame?;
                if frame.is_empty() || frame.len() > LIMIT {
                    return Err(reject());
                }
                let mut parts = frame.chunks(CHUNK).peekable();
                while let Some(part) = parts.next() {
                    outer
                        .send
                        .send(outgoing.seal(part, parts.peek().is_none())?.into())
                        .await?;
                }
            }
            Ok(())
        };
        tokio::select! { result=upload=>result,result=download=>result }
    };
    Ok((wire, session, pump))
}
