//! The sealed relayed channel as a Plexus transport.
//!
//! Plexus frames travel between two members of an MLS group through
//! `simple_relay`, which keeps only ciphertext: each record is one MLS
//! private application message on one of the destination's two logs, the
//! inbox (members to machine) and the outbox (machine to members). The
//! records are RELAY-9's and RELAY-12's, byte for byte (`simple-relay`'s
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
//! **Enrolment is not here.** A `Machine` or `Member` is made over a
//! [`State`] that already holds a joined group (`State::create` with the
//! endpoint an enrolment left), and answers a reason when it does not.
mod flow;
mod machine;
mod member;
mod state;
pub mod wire;

pub use machine::{Attachment, Door, Inbox, Machine};
pub use member::{Member, Relay, Timing, Watched};
pub use plexus_mls_endpoint as endpoint;
pub use state::State;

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
