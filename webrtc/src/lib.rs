#![doc = include_str!("../README.md")]
//! WebRTC links negotiated over an authenticated Plexus transport.
//!
//! [Dial] takes its remote principal from the underlying link. On the
//! accepting side [rtc::Rtc] checks the caller installed by serve_as against
//! the peer selected locally by [listen]. No identity travels in the SDP.
//! The signaling call stays open as a lease for the life of the channel.
use futures::{Stream, StreamExt, future::BoxFuture, stream};
use plexus::{Connection, Link, Side, Transport};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, mpsc, oneshot},
    time::timeout,
};
pub use webrtc::ice_transport::ice_server::RTCIceServer;
pub use webrtc::peer_connection::configuration::RTCConfiguration;
pub use webrtc::peer_connection::policy::ice_transport_policy::RTCIceTransportPolicy;
use webrtc::{
    api::{APIBuilder, setting_engine::SettingEngine},
    data_channel::RTCDataChannel,
    peer_connection::{
        RTCPeerConnection, peer_connection_state::RTCPeerConnectionState as State,
        sdp::session_description::RTCSessionDescription as Description,
    },
};

mod frames;

const CONNECT: Duration = Duration::from_secs(15);
const LABEL: &str = "plexus/1";

/// Reconnect by opening a fresh authenticated signaling link on every dial.
pub struct Dial<T> {
    signaling: T,
    config: RTCConfiguration,
}

impl<T: Transport> Dial<T> {
    pub fn new(signaling: T, config: RTCConfiguration) -> Self {
        Self { signaling, config }
    }
}

impl<T: Transport> Transport for Dial<T> {
    fn link(&self) -> BoxFuture<'_, io::Result<Link>> {
        Box::pin(async {
            let link = self.signaling.link().await?;
            check_key(&link.principal)?;
            let (conn, driver) = Connection::new(link.channel, None);
            tokio::spawn(driver);
            start(
                self.config.clone(),
                link.principal,
                LABEL,
                Exchange::Dial(conn),
            )
            .await
        })
    }
}

struct Pending {
    offer: Box<Description>,
    answer: mpsc::Sender<String>,
}

/// One authenticated peer's incoming signaling calls. Keep this scoped to
/// the session of the selected peer, and drop it when that session ends.
#[derive(Clone)]
pub struct Offers {
    principal: String,
    queue: mpsc::Sender<Pending>,
}

pub struct Listener {
    config: RTCConfiguration,
    principal: String,
    label: &'static str,
    queue: Mutex<mpsc::Receiver<Pending>>,
}

/// Create a listener and the activation to serve on an authenticated link.
/// Mount the activation at "rtc". Only the selected principal can open it.
pub fn listen(principal: &str, config: RTCConfiguration) -> io::Result<(Listener, rtc::Rtc)> {
    let (listener, offers) = listener(principal, config, LABEL)?;
    Ok((listener, rtc::Rtc::new(offers)))
}

/// For an existing wire protocol like RFB, preserve each SCTP message
/// without Plexus fragmentation headers. The application supplies its own
/// signaling method and calls [Offers::submit] after authorization.
pub fn raw_listener(
    principal: &str,
    config: RTCConfiguration,
    label: &'static str,
) -> io::Result<(Listener, Offers)> {
    if label.is_empty() || label == LABEL {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid raw protocol",
        ));
    }
    listener(principal, config, label)
}

fn check_key(key: &str) -> io::Result<()> {
    if !key.strip_prefix("key:").is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    }) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "missing authenticated peer key",
        ));
    }
    Ok(())
}

fn listener(
    principal: &str,
    config: RTCConfiguration,
    label: &'static str,
) -> io::Result<(Listener, Offers)> {
    check_key(principal)?;
    let (queue, rx) = mpsc::channel(1);
    Ok((
        Listener {
            config,
            principal: principal.into(),
            label,
            queue: Mutex::new(rx),
        },
        Offers {
            principal: principal.into(),
            queue,
        },
    ))
}

impl Offers {
    /// Supply only the caller proved by the signaling transport. Dropping
    /// the returned answer stream also withdraws the live connection.
    pub fn submit(
        &self,
        caller: &str,
        sdp: String,
    ) -> Result<impl Stream<Item = String> + Send + 'static + use<>, rtc::Refusal> {
        if caller != self.principal {
            return Err(rtc::Refusal::Denied);
        }
        let offer = description(sdp, Side::Accept).map_err(|_| rtc::Refusal::InvalidOffer)?;
        let (answer, rx) = mpsc::channel(1);
        self.queue
            .try_send(Pending {
                offer: Box::new(offer),
                answer,
            })
            .map_err(|_| rtc::Refusal::Busy)?;
        Ok(stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|sdp| (sdp, rx))
        }))
    }
}

#[plexus::activation]
pub mod rtc {
    use futures::Stream;
    use plexus::User;
    pub enum Refusal {
        Denied,
        InvalidOffer,
        Busy,
    }
    pub struct Rtc {
        offers: super::Offers,
    }
    impl Rtc {
        pub(crate) fn new(offers: super::Offers) -> Self {
            Self { offers }
        }
        /// One SDP answer. Cancel the stream to end this live link.
        pub fn open(&self, who: User, sdp: String) -> Result<impl Stream<Item = String>, Refusal> {
            self.offers.submit(who.principal(), sdp)
        }
    }
}

impl Transport for Listener {
    fn link(&self) -> BoxFuture<'_, io::Result<Link>> {
        Box::pin(async {
            loop {
                let pending = self
                    .queue
                    .lock()
                    .await
                    .recv()
                    .await
                    .ok_or_else(|| io::Error::other("signaling listener closed"))?;
                if pending.answer.is_closed() {
                    continue;
                }
                return start(
                    self.config.clone(),
                    self.principal.clone(),
                    self.label,
                    Exchange::Accept(pending),
                )
                .await;
            }
        })
    }
}

enum Exchange {
    Accept(Pending),
    Dial(Connection),
}

type Lease = BoxFuture<'static, ()>;

fn description(sdp: String, side: Side) -> anyhow::Result<Description> {
    anyhow::ensure!(sdp.len() <= 65536);
    let mut media = sdp.lines().filter(|s| s.starts_with("m="));
    anyhow::ensure!(
        media
            .next()
            .is_some_and(|m| m.starts_with("m=application ")
                && m.ends_with(" UDP/DTLS/SCTP webrtc-datachannel"))
            && media.next().is_none()
    );
    let mut pins = sdp.lines().filter_map(|l| l.strip_prefix("a=fingerprint:"));
    let pin = pins
        .next()
        .and_then(|p| p.strip_prefix("sha-256 "))
        .unwrap_or_default();
    anyhow::ensure!(
        pins.next().is_none()
            && pin.len() == 95
            && pin.split(':').count() == 32
            && pin
                .split(':')
                .all(|s| s.len() == 2 && s.bytes().all(|c| c.is_ascii_hexdigit()))
    );
    Ok(match side {
        Side::Accept => Description::offer(sdp)?,
        Side::Dial => Description::answer(sdp)?,
    })
}

async fn local(peer: &RTCPeerConnection, desc: Description) -> anyhow::Result<String> {
    let mut gathered = peer.gathering_complete_promise().await;
    peer.set_local_description(desc).await?;
    gathered.recv().await;
    Ok(peer
        .local_description()
        .await
        .ok_or_else(|| anyhow::anyhow!("missing local SDP"))?
        .sdp)
}

async fn exchange(peer: &RTCPeerConnection, signal: Exchange) -> anyhow::Result<Lease> {
    match signal {
        Exchange::Accept(Pending { offer, answer }) => {
            peer.set_remote_description(*offer).await?;
            let sdp = local(peer, peer.create_answer(None).await?).await?;
            answer
                .send(sdp)
                .await
                .map_err(|_| anyhow::anyhow!("signaling canceled"))?;
            Ok(Box::pin(async move { answer.closed().await }))
        }
        Exchange::Dial(conn) => {
            let sdp = local(peer, peer.create_offer(None).await?).await?;
            let mut answers = conn.stream("rtc.open", serde_json::json!({ "sdp": sdp }))?;
            let raw = answers
                .next()
                .await
                .ok_or_else(|| anyhow::anyhow!("no answer"))??;
            let sdp = serde_json::from_str(raw.get())?;
            peer.set_remote_description(description(sdp, Side::Dial)?)
                .await?;
            Ok(Box::pin(async move {
                let _ = answers.next().await;
                drop(conn);
            }))
        }
    }
}

type Data = Arc<webrtc::data::data_channel::DataChannel>;

fn attach(dc: &Arc<RTCDataChannel>, tx: mpsc::Sender<Data>) {
    let weak = Arc::downgrade(dc);
    dc.on_open(Box::new(move || {
        Box::pin(async move {
            if let Some(dc) = weak.upgrade()
                && let Ok(data) = dc.detach().await
                && tx.try_send(data).is_err()
            {
                let _ = dc.close().await;
            }
        })
    }));
}

async fn negotiate(
    peer: &RTCPeerConnection,
    signal: Exchange,
    label: &'static str,
) -> anyhow::Result<(Data, Lease)> {
    let (opened, mut incoming) = mpsc::channel(1);
    match signal {
        Exchange::Dial(_) => {
            let dc = peer.create_data_channel(label, None).await?;
            attach(&dc, opened);
        }
        Exchange::Accept(_) => {
            // One ordered, reliable channel per association. Never let a
            // second channel compete for a link under the same lease.
            let mut first = Some(opened);
            peer.on_data_channel(Box::new(move |dc| {
                let tx = first.take();
                Box::pin(async move {
                    if let Some(tx) = tx
                        && dc.label() == label
                        && dc.ordered()
                        && dc.max_packet_lifetime().is_none()
                        && dc.max_retransmits().is_none()
                    {
                        attach(&dc, tx);
                    } else {
                        let _ = dc.close().await;
                    }
                })
            }));
        }
    }
    let mut lease = exchange(peer, signal).await?;
    tokio::select! {
        biased;
        _ = &mut lease => anyhow::bail!("signaling ended"),
        dc = incoming.recv() => Ok((dc.ok_or_else(|| anyhow::anyhow!("channel rejected"))?,lease)),
    }
}

/// The task owns the peer even if the caller cancels link() during gathering.
async fn start(
    config: RTCConfiguration,
    principal: String,
    label: &'static str,
    signal: Exchange,
) -> io::Result<Link> {
    let side = match signal {
        Exchange::Dial(_) => Side::Dial,
        Exchange::Accept(_) => Side::Accept,
    };
    let (mut ready, rx) = oneshot::channel();
    tokio::spawn(async move {
        let mut settings = SettingEngine::default();
        settings.detach_data_channels();
        settings.set_sctp_max_message_size_can_receive(65536);
        let api = APIBuilder::new().with_setting_engine(settings).build();
        let peer = match api.new_peer_connection(config).await {
            Ok(p) => p,
            Err(e) => {
                let _ = ready.send(Err(io::Error::other(e)));
                return;
            }
        };
        let (lost, mut stopped) = mpsc::channel(1);
        peer.on_peer_connection_state_change(Box::new(move |state| {
            if matches!(state, State::Disconnected | State::Failed | State::Closed) {
                let _ = lost.try_send(());
            }
            Box::pin(async {})
        }));
        let connected = tokio::select! {
            _ = ready.closed() => None,
            _ = stopped.recv() => None,
            result = timeout(CONNECT, negotiate(&peer, signal, label)) => Some(result),
        };
        match connected {
            Some(Ok(Ok((dc, lease)))) => {
                let (channel, pump) = frames::channel(dc, label == LABEL);
                if ready
                    .send(Ok(Link {
                        channel,
                        principal,
                        side,
                    }))
                    .is_ok()
                {
                    tokio::select! { biased; _ = lease => {}, _ = stopped.recv() => {}, _ = pump => {} }
                }
            }
            Some(Ok(Err(e))) => {
                let _ = ready.send(Err(io::Error::other(e)));
            }
            Some(Err(_)) => {
                let _ = ready.send(Err(io::ErrorKind::TimedOut.into()));
            }
            None => {
                drop(ready);
            }
        }
        let _ = timeout(Duration::from_secs(5), peer.close()).await;
    });
    rx.await
        .map_err(|_| io::Error::other("WebRTC negotiation ended"))?
}
