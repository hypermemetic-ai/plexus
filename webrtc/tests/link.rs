use futures::{SinkExt, StreamExt, future::BoxFuture};
use plexus::{Caller, Link, Server, Side, Transport, bytes::Bytes};
use plexus_transport_webrtc::{Dial, listen, rtc};
use std::{io, sync::Arc, time::Duration};

struct Signaling(Arc<Server>, String, Arc<tokio::sync::Notify>);

fn key(c: char) -> String {
    format!("key:{}", c.to_string().repeat(64))
}

impl Transport for Signaling {
    fn link(&self) -> BoxFuture<'_, io::Result<Link>> {
        Box::pin(async {
            let (channel, other) = plexus::pair();
            let serve = self.0.serve_as(other, Caller::new(self.1.clone()));
            let stop = self.2.clone();
            tokio::spawn(async move {
                tokio::select! { _ = serve => {}, _ = stop.notified() => {} }
            });
            Ok(Link {
                channel,
                principal: key('b'),
                side: Side::Dial,
            })
        })
    }
}

#[tokio::test]
async fn authenticated_links() {
    tokio::time::timeout(Duration::from_secs(25), async {
        assert!(listen("anonymous", Default::default()).is_err());
        let (listener, signal) = listen(&key('a'), Default::default()).unwrap();
        let mut server = Server::new();
        rtc::serve(signal, &mut server, "rtc");
        let server = Arc::new(server);
        let stop = Arc::new(tokio::sync::Notify::new());
        let dial = |c| {
            Dial::new(
                Signaling(server.clone(), key(c), stop.clone()),
                Default::default(),
            )
        };
        assert!(dial('c').link().await.is_err());
        let client = dial('a');
        for attempt in 0..2 {
            let (mut a, mut b) = tokio::try_join!(client.link(), listener.link()).unwrap();
            assert_eq!((a.side, a.principal), (Side::Dial, key('b')));
            assert_eq!((b.side, b.principal), (Side::Accept, key('a')));
            for n in [0, 16383, 16384, 200000] {
                let data = Bytes::from(vec![0xff; n]);
                a.channel.send.send(data.clone()).await.unwrap();
                assert_eq!(b.channel.receive.next().await.unwrap().unwrap(), data);
                b.channel.send.send(data.clone()).await.unwrap();
                assert_eq!(a.channel.receive.next().await.unwrap().unwrap(), data);
            }
            if attempt == 0 {
                drop(a.channel);
            } else {
                // End only signaling while both live channels are retained.
                stop.notify_waiters();
                assert!(a.channel.receive.next().await.is_none());
            }
            assert!(b.channel.receive.next().await.is_none());
        }
    })
    .await
    .unwrap();
}
