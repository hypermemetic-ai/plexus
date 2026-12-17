//! The sealed channel's records (RELAY-9, RELAY-12), byte for byte as
//! `plexus-relay`'s README "Frames, receipts and session lifetime" has them
//! and as the page (`browser/channel.ts`) sends them. Each record is the
//! plaintext of one MLS private application message.
use plexus::bytes::{Buf, Bytes};

/// Starts every record: invalid UTF-8, so it is never the text API's.
pub const PREFIX: &[u8] = &[0xff, b'P', b'X', 1];
pub type Id = [u8; 16];
/// The largest fragment, and the largest batch body.
pub const CHUNK: usize = 900 * 1024;
/// The largest Plexus frame either end reassembles.
pub const MAX_FRAME: usize = 32 * 1024 * 1024;
/// Prefix, operation and session ID.
pub const HEADER: usize = PREFIX.len() + 1 + 16;
/// After operation 8: unacknowledged channel plaintext, and entries.
pub const WINDOW_BYTES: usize = 4 * 1024 * 1024;
pub const WINDOW_ENTRIES: usize = 16;

pub const OPEN: u8 = 1;
pub const READY: u8 = 2;
pub const FRAME: u8 = 3;
pub const ENDED: u8 = 4;
pub const CLOSE: u8 = 5;
pub const ACK: u8 = 6;
pub const BATCH: u8 = 7;
pub const WINDOW: u8 = 8;

pub enum Frames {
    Fragment { last: bool, data: Bytes },
    Batch(Vec<Bytes>),
}

pub enum Packet {
    /// 1: a member asks for a session, naming its key and identity.
    Open { nonce: Id, key: [u8; 32], identity: Vec<u8> },
    /// 2: the machine accepts the request `nonce` as session `id`.
    Ready { nonce: Id, id: Id },
    /// 3 and 7.
    Data(Id, Frames),
    /// 4: the machine ended the session.
    Ended(Id),
    /// 5: the member asks to end it.
    Close(Id),
    /// 6: the entry at this offset of the other log was consumed.
    Ack(Id, u64),
    /// 8: batching and the larger window, offered and echoed.
    Window(Id),
}

/// A record's plaintext, prefix included; `None` for anything else.
pub fn decode(plaintext: &[u8]) -> Option<Packet> {
    let bytes = plaintext.strip_prefix(PREFIX)?;
    let (&op, rest) = bytes.split_first()?;
    let (id, body) = rest.split_at_checked(16)?;
    let id: Id = id.try_into().ok()?;
    match op {
        OPEN => {
            let (key, identity) = body.split_at_checked(32)?;
            (1..=255).contains(&identity.len()).then(|| Packet::Open {
                nonce: id,
                key: key.try_into().expect("32-byte key"),
                identity: identity.to_vec(),
            })
        }
        READY => Some(Packet::Ready {
            nonce: id,
            id: body.try_into().ok()?,
        }),
        FRAME => {
            let (&last, data) = body.split_first()?;
            (last <= 1 && !data.is_empty() && data.len() <= CHUNK).then(|| {
                Packet::Data(
                    id,
                    Frames::Fragment {
                        last: last == 1,
                        data: Bytes::copy_from_slice(data),
                    },
                )
            })
        }
        ENDED if body.is_empty() => Some(Packet::Ended(id)),
        CLOSE if body.is_empty() => Some(Packet::Close(id)),
        ACK => Some(Packet::Ack(id, u64::from_be_bytes(body.try_into().ok()?))),
        BATCH if body.len() <= CHUNK => {
            // Every boundary is checked before any frame is handed on.
            let mut body = Bytes::copy_from_slice(body);
            let mut frames = Vec::new();
            while !body.is_empty() {
                let len = body.try_get_u32().ok()? as usize;
                if len == 0 || len > body.len() {
                    return None;
                }
                frames.push(body.split_to(len));
            }
            (frames.len() >= 2).then_some(Packet::Data(id, Frames::Batch(frames)))
        }
        WINDOW if body.is_empty() => Some(Packet::Window(id)),
        _ => None,
    }
}

/// One record: the prefix, `op`, the 16-byte `id` and `body`.
pub fn envelope(op: u8, id: &Id, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER + body.len());
    out.extend_from_slice(PREFIX);
    out.push(op);
    out.extend_from_slice(id);
    out.extend_from_slice(body);
    out
}

pub fn open(nonce: &Id, key: &[u8; 32], identity: &[u8]) -> Vec<u8> {
    envelope(OPEN, nonce, &[&key[..], identity].concat())
}

pub fn ack(id: &Id, offset: u64) -> Vec<u8> {
    envelope(ACK, id, &offset.to_be_bytes())
}

pub fn random_id() -> std::io::Result<Id> {
    let mut id = [0; 16];
    getrandom::fill(&mut id).map_err(|e| std::io::Error::other(e.to_string()))?;
    Ok(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_are_the_pages_lengths() {
        let id = [7; 16];
        // The page's own checks: READY 37, ENDED 21, ACK 29, WINDOW 21.
        assert_eq!(envelope(READY, &[1; 16], &id).len(), 37);
        assert_eq!(envelope(ENDED, &id, &[]).len(), 21);
        assert_eq!(ack(&id, 9).len(), 29);
        assert_eq!(envelope(WINDOW, &id, &[]).len(), HEADER);
        assert!(matches!(
            decode(&envelope(READY, &[1; 16], &id)),
            Some(Packet::Ready { nonce, id: got }) if nonce == [1; 16] && got == id
        ));
        assert!(matches!(decode(&ack(&id, 9)), Some(Packet::Ack(_, 9))));
        assert!(matches!(
            decode(&open(&id, &[3; 32], b"laptop")),
            Some(Packet::Open { key, identity, .. }) if key == [3; 32] && identity == b"laptop"
        ));
        assert!(decode(b"hello").is_none());
        assert!(decode(&envelope(CLOSE, &id, &[0])).is_none());
    }

    #[test]
    fn malformed_batches_never_decode() {
        let id = [23; 16];
        for body in [
            &[][..],
            &[0, 0, 0, 1, 42],
            &[0, 0, 0, 1, 42, 0, 0, 0, 0],
            &[0, 0, 0, 1, 42, 0, 0, 0, 2, 99],
        ] {
            assert!(decode(&envelope(BATCH, &id, body)).is_none());
        }
    }
}
