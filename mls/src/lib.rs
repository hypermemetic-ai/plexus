//! The sealed relayed channel as a Plexus transport.
//!
//! Plexus frames travel between two members of an MLS group through
//! `simple_relay`, which keeps only ciphertext: each record is one MLS
//! private application message on one of the destination's two logs, the
//! inbox (members to machine) and the outbox (machine to members). The
//! records are RELAY-9's and RELAY-12's, byte for byte (`plexus-relay`'s
//! README, "Frames, receipts and session lifetime"), so a Rust [`Member`]
//! and today's page are the same to a [`Machine`].
//!
//! Both roles hand the runtime a [`plexus::Link`]:
//!
//! - [`Machine`], the serving end (its group's committer): [`Machine::accept`]
//!   yields each member's session, to be served with
//!   `Server::serve_as(link.channel, Caller::new(link.principal))`, and
//!   [`Machine::peer`] is one member as a [`plexus::Transport`]. Its side is
//!   `Side::Accept`.
//! - [`Member`], the opening end: [`Member::connect`], and `Member` itself as a
//!   [`plexus::Transport`] for `PeerBuilder::over`. Its side is `Side::Dial`.
//!
//! **The principal is the key that sealed the call.** A link's principal is
//! `key:<lowercase hex>` of the far end's MLS signature key, as OpenMLS
//! authenticated it on every record (`plexus_mls_endpoint::Opened::sender`).
//! A session belongs to one member: a record whose sender is not its
//! session's member, or not in the group's current roster, is dropped before
//! any frame reaches the runtime, and a sender no longer in the roster has
//! its sessions ended. Nothing the relay sends, and no field of a record,
//! sets the caller.
//!
//! **Enrolment is the owner's.** A `Member` is made over a [`State`] that
//! holds a joined group (`State::create` with the endpoint an enrolment
//! left, or `State::import` with another store's), and answers a reason when
//! it does not. A `Machine` may start with none: every inbox entry that is
//! not a channel record (a pairing request, the text API's) goes to its
//! owner's [`Entries`] in order, in the transaction that keeps its offset,
//! and what the owner queues there or through [`State::with`] (a Welcome, a
//! commit, a reply) is posted in that order with the channel's records.
//!
//! **One key, either way in.** [`endpoint_from_key_file`] makes an endpoint
//! whose MLS key is the key file's — the file `plexus::tls::Identity`
//! reads — so a caller is the same `key:` principal over pinned `wss://` and
//! through the relay, and one grant admits it both ways.
mod flow;
mod machine;
mod member;
mod state;
pub mod wire;
pub mod workload;
pub mod paired;

pub use machine::{Attachment, Door, Inbox, Machine};
pub use member::{Member, Relay, Timing, Watched};
pub use plexus_mls_endpoint as endpoint;
pub use rusqlite;
pub use state::{Entries, Entry, Keep, OPEN_WAIT, State};

// A whole record (header, final flag and a full fragment) is one sealable
// application message.
const _: () = assert!(
    wire::HEADER + 1 + wire::CHUNK <= plexus_transport_mls::wire::limits::MAX_APPLICATION_BYTES
);

/// `key:` and the lowercase hex of a 32-byte signature key: the principal
/// pinned TLS writes for the same key.
pub fn principal(key: &[u8; 32]) -> String {
    let mut out = String::with_capacity(68);
    out.push_str("key:");
    for byte in key {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// An endpoint whose MLS signing key is the Ed25519 seed in `key_file`, the
/// file `plexus::tls::Identity::from_key_file` reads (Synapse's base64 text,
/// or a bare 32-byte seed): its `signature_key()` is that identity's key, and
/// [`principal`] of it is that identity's principal.
pub fn endpoint_from_key_file(
    identity: &[u8],
    key_file: impl AsRef<std::path::Path>,
) -> std::io::Result<endpoint::Endpoint> {
    use base64::{
        Engine,
        engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
    };
    const CONFIG: GeneralPurposeConfig =
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent);
    const ENGINES: [GeneralPurpose; 2] = [
        GeneralPurpose::new(&base64::alphabet::STANDARD, CONFIG),
        GeneralPurpose::new(&base64::alphabet::URL_SAFE, CONFIG),
    ];
    let bytes = zeroize::Zeroizing::new(std::fs::read(key_file)?);
    let mut seed = zeroize::Zeroizing::new([0u8; 32]);
    let decoded = std::str::from_utf8(&bytes).ok().is_some_and(|text| {
        ENGINES
            .iter()
            .any(|engine| engine.decode_slice(text.trim(), seed.as_mut()) == Ok(32))
    });
    if !decoded {
        let raw: &[u8; 32] = bytes.as_slice().try_into().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid Ed25519 seed file")
        })?;
        seed.copy_from_slice(raw);
    }
    endpoint::Endpoint::with_key(identity, &seed)
        .map_err(|e| std::io::Error::other(format!("MLS: {e}")))
}
