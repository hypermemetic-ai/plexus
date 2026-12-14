# WebRTC for Plexus

Add `plexus-transport-webrtc` as a path dependency on this directory. It uses the adjacent Plexus runtime and a Tokio executor. The core runtime has no WebRTC dependency.

## Accept a connection

Select a device key from local policy and serve the signaling activation only on the authenticated connection. This example handles one live connection. The application supplies the authenticated `signaling` link, the locally allowed key, and a server containing only the services that key can use.

```rust
use plexus::{Caller, Link, Server, Transport};
use plexus_transport_webrtc::{listen, rtc};
use std::{io, sync::Arc};

async fn serve(signaling: Link, allowed: &str, app: Arc<Server>) -> io::Result<()> {
    let (listener, activation) = listen(allowed, Default::default())?;
    let mut server = Server::new();
    rtc::serve(activation, &mut server, "rtc");
    let server = Arc::new(server);
    tokio::select! {
        result = server.serve_as(signaling.channel, Caller::new(signaling.principal)) => result,
        result = async {
            let live = listener.link().await?;
            app.serve_as(live.channel, Caller::new(live.principal)).await
        } => result,
    }
}
```

End the serving future on revocation. For repeated connections, keep the signaling server alive and call `listener.link()` for each session. The `rtc.open` stream carries one SDP answer. Cancellation or loss of signaling ends the associated live link. The listener checks the caller provided by the signaling server against the selected key. Applications must authenticate that caller before calling `serve_as`. Key syntax alone proves nothing.

## Connect

Pass a trusted transport such as an MLS member into `Dial::new(member, config)`. Use the result wherever a Plexus transport is accepted, or call `link().await` directly. The remote key comes from the underlying authenticated link. Use the default ICE configuration for local routes or supply operator-selected TURN servers at each end.

For a browser, serve `browser.js` as an ES module and use the existing authenticated Plexus connection for signaling.

```js
const codec = await Codec.load();
const channel = await openPlexusChannel(signaling, { signal, rtc });
const live = new Connection(channel, codec, EchoClient.interface);
await live.ready;
const echo = new EchoClient(live);
try {
  console.log(await echo.say("hello"));
} finally {
  channel.disconnect();
}
```

Each association uses one reliable ordered data channel. The `plexus/1` protocol carries up to 32 MiB per frame. Each binary message starts with 0 for a full 16,383-byte continuation or 1 for a final fragment of up to 16,383 bytes. A single 1 represents an empty frame. For existing protocols use `raw_listener` and `openDataChannel` with a distinct label. The raw path preserves nonempty binary messages up to 64 KiB and leaves protocol validation to the application.

Run `cargo test --locked` here for native peers. The separate simple-relay fixture in `check/desktop.test.mjs` exercises browser MLS signaling, a debug-only Echo service, desktop permissions and both direct and forced TURN connections.

## Send a video track with a data channel

For remote display, create a dedicated raw listener with the label `desktop-input/1`. The caller passes `onVideo(track)` to `openDataChannel` and the browser offers one receive-only VP8 track. Where supported, the optional `videoBufferMs` sets the receiver jitter buffer target in milliseconds (default zero). The accepting application calls `offers.submit_video(caller, sdp)` only after applying its local grant. Serve the returned answer stream until the grant ends. After `listener.link()` resolves, write complete VP8 frames with `video.write(bytes, captured).await`. Supply monotonic capture times so the 90 kHz RTP clock reflects the actual gaps between frames. The track and ordered channel share the authenticated offer, certificate and cancellation lifetime.

`await live.stats()` reports the selected route and ICE round-trip time when available. Video counters include received bytes, decoded and dropped frames, lost packets, jitter and average decode time. The returned summary omits candidate addresses and identifiers. Applications decide when to poll and where to show it.
