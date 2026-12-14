//! One session's frames, both ways: whole Plexus frames from the runtime cut
//! into fragments and batches under the window, and records from the far end
//! put back together into whole frames. Moved from `local-relay/src/channel.rs`
//! (its `Session`), and shared by both roles: the page sends the same records.
use crate::wire::{
    BATCH, CHUNK, FRAME, Frames, HEADER, Id, MAX_FRAME, WINDOW_BYTES, WINDOW_ENTRIES, envelope,
};
use futures::{FutureExt, SinkExt, StreamExt};
use plexus::{Channel, bytes::Bytes};
use std::{collections::VecDeque, io, time::Instant};

pub(crate) struct Flow {
    pub(crate) id: Id,
    /// The near end of the pair whose far end the runtime holds as the link.
    wire: Channel,
    partial: Vec<u8>,
    // A whole frame that did not fit the previous batch, or the unsent
    // suffix of a fragmented frame. A suffix must use op 3 through its end.
    remaining: Bytes,
    continued: bool,
    pub(crate) window: bool,
    /// Each data entry posted and not yet acknowledged: its offset, size and
    /// when it was posted.
    pub(crate) waiting: VecDeque<(u64, usize, Instant)>,
}

impl Flow {
    pub(crate) fn new(id: Id, wire: Channel) -> Self {
        Self {
            id,
            wire,
            partial: Vec::new(),
            remaining: Bytes::new(),
            continued: false,
            window: false,
            waiting: VecDeque::new(),
        }
    }

    /// One data record from the far end: whole frames go to the runtime.
    pub(crate) async fn input(&mut self, frames: Frames) -> io::Result<()> {
        let (last, data) = match frames {
            Frames::Fragment { last, data } => (last, data),
            Frames::Batch(frames) => {
                if !self.window {
                    return Err(io::Error::other("unnegotiated channel batch"));
                }
                if !self.partial.is_empty() {
                    return Err(io::Error::other(
                        "batch interrupts a fragmented Plexus frame",
                    ));
                }
                for frame in frames {
                    self.wire.send.feed(frame).await?;
                }
                return self.wire.send.flush().await;
            }
        };
        if self.partial.len() + data.len() > MAX_FRAME {
            return Err(io::Error::other("Plexus frame exceeds 32 MiB"));
        }
        let frame = if last && self.partial.is_empty() {
            data
        } else {
            self.partial.extend_from_slice(&data);
            if !last {
                return Ok(());
            }
            std::mem::take(&mut self.partial).into()
        };
        self.wire.send.send(frame).await
    }

    /// A receipt frees the oldest entry only when it names that entry.
    /// `false` when it names another.
    pub(crate) fn acknowledge(&mut self, offset: u64) -> bool {
        if self
            .waiting
            .front()
            .is_some_and(|&(head, _, _)| head == offset)
        {
            self.waiting.pop_front();
            true
        } else {
            false
        }
    }

    pub(crate) fn posted(&mut self, offset: u64, len: usize) {
        self.waiting.push_back((offset, len, Instant::now()));
    }

    /// When the oldest unacknowledged entry was posted.
    pub(crate) fn oldest(&self) -> Option<Instant> {
        self.waiting.front().map(|&(_, _, at)| at)
    }

    /// The next record to post, once the window has room and the runtime has
    /// a frame. Cancel-safe: a frame is taken only where it is used at once.
    /// An error once the runtime's end is gone.
    pub(crate) async fn next_chunk(&mut self) -> io::Result<Vec<u8>> {
        let used: usize = self.waiting.iter().map(|&(_, bytes, _)| bytes).sum();
        let room = WINDOW_BYTES - used;
        let entries = if self.window { WINDOW_ENTRIES } else { 1 };
        if self.waiting.len() >= entries || room <= HEADER + 1 {
            return futures::future::pending().await;
        }
        if self.remaining.is_empty() {
            let frame = self
                .wire
                .receive
                .next()
                .await
                .ok_or_else(|| io::Error::other("Plexus channel ended"))??;
            self.remaining = check_frame(frame)?;
        }
        let len = self.remaining.len().min(CHUNK).min(room - HEADER - 1);
        let first = self.remaining.split_to(len);
        let last = self.remaining.is_empty();
        let was_continued = self.continued;
        self.continued = !last;
        if self.window && last && !was_continued {
            // Only frames already waiting are taken: the first frame of an
            // idle channel goes out on this poll.
            let cap = CHUNK.min(room - HEADER);
            let mut batch = Vec::new();
            let mut size = 4 + first.len();
            while size + 5 <= cap {
                let Some(Some(frame)) = self.wire.receive.next().now_or_never() else {
                    break;
                };
                let next = check_frame(frame?)?;
                size += 4 + next.len();
                if size > cap {
                    self.remaining = next;
                    break;
                }
                if batch.is_empty() {
                    batch = envelope(BATCH, &self.id, &[]);
                    push_frame(&mut batch, &first);
                }
                push_frame(&mut batch, &next);
            }
            if !batch.is_empty() {
                return Ok(batch);
            }
        }
        let mut packet = envelope(FRAME, &self.id, &[u8::from(last)]);
        packet.extend_from_slice(&first);
        Ok(packet)
    }
}

fn check_frame(frame: Bytes) -> io::Result<Bytes> {
    if frame.is_empty() || frame.len() > MAX_FRAME {
        Err(io::Error::other("Plexus frame outside channel bounds"))
    } else {
        Ok(frame)
    }
}

fn push_frame(batch: &mut Vec<u8>, frame: &Bytes) {
    batch.extend_from_slice(&(frame.len() as u32).to_be_bytes());
    batch.extend_from_slice(frame);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{Packet, decode, WINDOW};

    fn test_flow() -> (Flow, Channel) {
        let (wire, far) = plexus::pair();
        (Flow::new([23; 16], wire), far)
    }

    fn data(record: &[u8]) -> Frames {
        match decode(record) {
            Some(Packet::Data(_, frames)) => frames,
            _ => panic!("not a data record"),
        }
    }

    #[tokio::test]
    async fn a_legacy_page_gets_one_fragment_per_receipt_until_the_session_negotiates_a_window() {
        let (mut s, mut peer) = test_flow();
        for byte in b"abcd" {
            peer.send.send(Bytes::copy_from_slice(&[*byte])).await.unwrap();
        }
        let first = s.next_chunk().await.unwrap();
        assert_eq!(first, envelope(FRAME, &s.id, &[1, b'a']));
        s.posted(1, first.len());
        assert!(s.next_chunk().now_or_never().is_none());
        assert!(s.acknowledge(1));
        let second = s.next_chunk().await.unwrap();
        assert_eq!(second, envelope(FRAME, &s.id, &[1, b'b']));
        s.posted(2, second.len());
        assert!(matches!(decode(&envelope(WINDOW, &s.id, &[])), Some(Packet::Window(_))));
        s.window = true;
        let batch = s.next_chunk().await.unwrap();
        assert_eq!(batch, envelope(BATCH, &s.id, &[0, 0, 0, 1, b'c', 0, 0, 0, 1, b'd']));
    }

    #[tokio::test]
    async fn lone_frames_leave_immediately_and_waiting_frames_share_a_bounded_entry() {
        let (mut s, mut peer) = test_flow();
        s.window = true;
        let a = Bytes::from_static(b"a");
        peer.send.send(a.clone()).await.unwrap();
        let lone = s.next_chunk().now_or_never().expect("lone frame waited").unwrap();
        assert_eq!(lone, envelope(FRAME, &s.id, &[1, b'a']));

        let b = Bytes::from(vec![42; CHUNK - 9]);
        let large = Bytes::from(vec![51; CHUNK + 2]);
        for frame in [&a, &b, &large, &a] {
            peer.send.feed(frame.clone()).await.unwrap();
        }
        peer.send.flush().await.unwrap();
        let batch = s.next_chunk().await.unwrap();
        assert_eq!(batch[4], BATCH);
        assert_eq!(batch.len(), HEADER + CHUNK);
        let first = s.next_chunk().await.unwrap();
        let last = s.next_chunk().await.unwrap();
        let tail = s.next_chunk().await.unwrap();
        assert_eq!((first[21], last[21]), (0, 1));
        assert_eq!(tail, lone);
        for chunk in [&batch, &first, &last, &tail] {
            s.input(data(chunk)).await.unwrap();
        }
        for frame in [a.clone(), b, large, a] {
            assert_eq!(peer.receive.next().await.unwrap().unwrap(), frame);
        }
    }

    #[tokio::test]
    async fn a_stalled_reader_cannot_exceed_either_window_limit() {
        for size in [1, CHUNK] {
            let (mut s, mut peer) = test_flow();
            s.window = true;
            let frame = Bytes::from(vec![42; size]);
            let (mut bytes, mut count) = (0, 0);
            loop {
                peer.send.send(frame.clone()).await.unwrap();
                let Some(entry) = s.next_chunk().now_or_never() else {
                    break;
                };
                let entry = entry.unwrap();
                bytes += entry.len();
                count += 1;
                assert!(bytes <= WINDOW_BYTES && count <= WINDOW_ENTRIES);
                s.posted(count as u64, entry.len());
            }
            assert!(count > 1);
            if size == 1 {
                assert_eq!(count, WINDOW_ENTRIES);
            } else {
                assert_eq!(bytes, WINDOW_BYTES);
            }
            assert!(!s.acknowledge(count as u64), "a later receipt freed an earlier entry");
            assert!(s.next_chunk().now_or_never().is_none());
            assert!(s.acknowledge(1));
            assert!(s.next_chunk().now_or_never().unwrap().is_ok());
        }
    }

    #[tokio::test]
    async fn a_batch_cannot_interrupt_a_fragmented_frame() {
        let (mut s, mut peer) = test_flow();
        s.window = true;
        s.input(Frames::Fragment { last: false, data: Bytes::from_static(b"x") })
            .await
            .unwrap();
        let batch = envelope(BATCH, &s.id, &[0, 0, 0, 1, 42, 0, 0, 0, 1, 99]);
        assert!(s.input(data(&batch)).await.is_err());
        assert!(peer.receive.next().now_or_never().is_none());
    }
}
