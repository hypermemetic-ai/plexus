//! Bridge a private desktop provider to an authenticated WebRTC session.
//! The caller selects the socket and owns the lease. See the provider wire
//! format in the crate README. No destination is chosen by the remote peer.
mod video;
use crate::Video;
use futures::{SinkExt, StreamExt};
use plexus::{Channel, bytes::Bytes};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    time::{sleep_until, timeout},
};

/// Maximum access granted locally for this session.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Access {
    View,
    Control,
}

// Opt-in, local summaries only. Measure the blocked await at the boundary,
// never the time spent waiting for the next user action or screen change.
struct Meter {
    path: &'static str,
    start: std::time::Instant,
    bytes: usize,
    writes: usize,
    blocked: Duration,
    longest: Duration,
}

impl Meter {
    fn new(path: &'static str) -> Self {
        Self {
            path,
            start: std::time::Instant::now(),
            bytes: 0,
            writes: 0,
            blocked: Duration::ZERO,
            longest: Duration::ZERO,
        }
    }
    fn record(&mut self, bytes: usize, elapsed: Duration) {
        self.bytes += bytes;
        self.writes += 1;
        self.blocked += elapsed;
        self.longest = self.longest.max(elapsed);
        if self.start.elapsed() >= Duration::from_secs(5) {
            self.report();
            *self = Self::new(self.path);
        }
    }
    fn report(&mut self) {
        if self.writes == 0 {
            return;
        }
        eprintln!(
            "desktop_stats path={} window_ms={} bytes={} writes={} wait_us={} max_wait_us={}",
            self.path,
            self.start.elapsed().as_millis(),
            self.bytes,
            self.writes,
            self.blocked.as_micros(),
            self.longest.as_micros()
        );
        self.writes = 0;
    }
}

impl Drop for Meter {
    fn drop(&mut self) {
        self.report();
    }
}

/// Run one desktop until either side disconnects. Drop this future to revoke
/// the lease. The caller must also stop any provider process it launched.
/// Pass the track from Offers::submit_video, or None for legacy RFB clients.
pub async fn serve(
    dc: Channel,
    socket: UnixStream,
    access: Access,
    video: Option<Video>,
) -> anyhow::Result<()> {
    let control = access == Access::Control;
    if let Some(track) = video {
        return video::run(dc, socket, control, track).await;
    }
    let Channel {
        mut send,
        mut receive,
        ..
    } = dc;
    let (mut screen, mut input) = socket.into_split();
    let measure = std::env::var("RELAY_DESKTOP_STATS").as_deref() == Ok("1");
    let display = async {
        let mut meter = measure.then(|| Meter::new("screen_enqueue"));
        let mut buf = [0; 16384];
        loop {
            let n = screen.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            let start = meter.as_ref().map(|_| std::time::Instant::now());
            timeout(
                Duration::from_secs(5),
                send.send(Bytes::copy_from_slice(&buf[..n])),
            )
            .await??;
            if let (Some(m), Some(t)) = (&mut meter, start) {
                m.record(n, t.elapsed());
            }
        }
    };
    let keyboard = async {
        let mut meter = measure.then(|| Meter::new("rfb_write"));
        let mut filter = Input::default();
        while let Some(frame) = receive.next().await {
            let data = filter.accept(&frame?, control)?;
            if data.is_empty() {
                continue;
            }
            let start = meter.as_ref().map(|_| std::time::Instant::now());
            timeout(Duration::from_secs(5), input.write_all(data)).await??;
            if let (Some(m), Some(t)) = (&mut meter, start) {
                m.record(data.len(), t.elapsed());
            }
        }
        Ok(())
    };
    tokio::select! { r = display => r, r = keyboard => r }
}

// RFB 3.8, None on the private socket, shared session. Only complete standard
// requests pass. Never trust the browser's viewOnly property or SCTP boundaries.
#[derive(Default)]
struct Input {
    pending: Vec<u8>,
    sent: usize,
    greeting: usize,
}

impl Input {
    fn accept(&mut self, bytes: &[u8], control: bool) -> anyhow::Result<&[u8]> {
        self.pending.drain(..self.sent);
        self.sent = 0;
        self.pending.extend_from_slice(bytes);
        loop {
            let data = &self.pending[self.sent..];
            let Some(&kind) = data.first() else { break };
            let len = match self.greeting {
                0 => 12,
                1 | 2 => 1,
                _ => match kind {
                    0 => 20, // SetPixelFormat
                    2 => {
                        if data.len() < 4 {
                            break;
                        }
                        let count = u16::from_be_bytes([data[2], data[3]]) as usize;
                        anyhow::ensure!(count <= 256);
                        4 + 4 * count
                    }
                    3 => 10, // FramebufferUpdateRequest
                    4 if control => 8,
                    5 if control => 6,
                    _ => anyhow::bail!("unsupported desktop input"),
                },
            };
            if data.len() < len {
                break;
            }
            // Only advertise encodings that keep the client input grammar
            // above intact. In particular, no extended keys, fence messages,
            // continuous update commands or clipboard extensions.
            if self.greeting == 3 && kind == 2 {
                let start = self.sent + 4;
                let end = self.sent + len;
                let mut next = start;
                for pos in (start..end).step_by(4) {
                    let encoding =
                        i32::from_be_bytes(self.pending[pos..pos + 4].try_into().unwrap());
                    if matches!(encoding, 0 | 1 | 2 | 5 | 6 | 7 | 16 | 21 | -260 | -239 | -224 | -223 | -256..=-247 | -32..=-23)
                    {
                        self.pending.copy_within(pos..pos + 4, next);
                        next += 4;
                    }
                }
                self.pending[start - 2..start]
                    .copy_from_slice(&(((next - start) / 4) as u16).to_be_bytes());
                self.pending.drain(next..end);
                self.sent = next;
                continue;
            }
            match self.greeting {
                0 => anyhow::ensure!(&data[..len] == b"RFB 003.008\n"),
                1 | 2 => anyhow::ensure!(kind == 1),
                _ => {}
            }
            self.greeting = (self.greeting + 1).min(3);
            self.sent += len;
        }
        Ok(&self.pending[..self.sent])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELLO: &[u8] = b"RFB 003.008\n\x01\x01";
    const KEY: &[u8] = &[4, 1, 0, 0, 0, 0, 0, 75];
    const POINTER: &[u8] = &[5, 1, 0, 2, 0, 3];

    #[test]
    fn filters_extensions_without_losing_the_next_message() {
        let mut input = Input::default();
        input.accept(HELLO, true).unwrap();
        let encodings = b"\x02\0\0\x02\xff\xff\xfe\xc8\0\0\0\x07";
        assert!(input.accept(&encodings[..9], true).unwrap().is_empty());
        let messages = [&encodings[9..], POINTER].concat();
        let expected = [b"\x02\0\0\x01\0\0\0\x07".as_slice(), POINTER].concat();
        assert_eq!(input.accept(&messages, true).unwrap(), expected);
    }

    #[test]
    fn only_complete_messages_cross_the_input_boundary() {
        let mut input = Input::default();
        let messages = [HELLO, &[2, 0, 0, 1, 0, 0, 0, 0], KEY, POINTER].concat();
        let mut seen = Vec::new();
        for byte in &messages {
            seen.extend_from_slice(input.accept(&[*byte], true).unwrap());
        }
        assert_eq!(seen, messages);
        let mut input = Input::default();
        assert_eq!(input.accept(&messages, true).unwrap(), messages);
    }

    #[test]
    fn view_only_rejects_keys_and_pointer_even_after_a_screen_request() {
        for input in [KEY, POINTER] {
            let mut filter = Input::default();
            assert_eq!(filter.accept(HELLO, false).unwrap(), HELLO);
            assert!(
                filter
                    .accept(
                        &[&[3, 0, 0, 0, 0, 0, 0, 1, 0, 1][..], input].concat(),
                        false
                    )
                    .is_err()
            );
        }
    }

    #[test]
    fn even_control_cannot_send_clipboard_extensions_or_exclusive_init() {
        for invalid in [&[6][..], &[255], &[2, 0, 1, 1]] {
            let mut filter = Input::default();
            filter.accept(HELLO, true).unwrap();
            assert!(filter.accept(invalid, true).is_err());
        }
        assert!(
            Input::default()
                .accept(b"RFB 003.008\n\x01\x00", true)
                .is_err()
        );
    }
}
