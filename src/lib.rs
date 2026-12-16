//! The one crate a Plexus activation depends on.
//!
//! It holds `#[plexus::activation]`, the types a method's signature names,
//! and the runtime: a [`Connection`] that calls and a [`Server`] that
//! answers, over any [`Channel`] — a [`pair`] in memory, and with the
//! `tokio` feature the stdio of a process ([`stdio`]) and a WebSocket
//! ([`ws`]). Frames are plexus-proto's.
//!
//! A [`Server`] serves methods untyped: a name, a JSON body in, items out;
//! it may hold a child across a channel ([`Server::mount`], [`Remote`]).
//! `#[activation]`, in a native build, writes the typed side onto it: each
//! module gets `serve(activation, server, at)`, and its activation type
//! [`Serve`], so that one line of `main` is a process ([`main`]).
//!
//! With the `store` feature an activation keeps its state in its own SQLite
//! database, a `Store`.
//!
//! Native methods can take a [`Caller`] supplied by the connection.
//! `#[activation(describe)]` can also describe [`Input`] and [`Progress`].
//!
//! ```
//! use plexus::{Connection, Server, pair, raw};
//! use std::sync::Arc;
//!
//! # #[tokio::main(flavor = "current_thread")] async fn main() {
//! let mut server = Server::new();
//! server.method("kiln.get", |_| async { raw(&6) });
//! let (near, far) = pair();
//! tokio::spawn(Arc::new(server).serve(far)); // any executor
//! let (conn, driving) = Connection::new(near, None);
//! tokio::spawn(driving);
//! assert_eq!(conn.call("kiln.get", ()).await.unwrap().get(), "6");
//! # }
//! ```

// A stamp of `trace`, or nothing at all without the feature.
#[cfg(feature = "trace")]
macro_rules! stamp {
    (enter $key:expr, $stage:ident) => { crate::trace::enter($key, crate::trace::Stage::$stage) };
    // An activation's job, stamped as it is taken and run.
    (within $job:ident) => { let $job = crate::trace::within($job); };
    ($key:expr, $stage:ident) => { crate::trace::stamp($key, crate::trace::Stage::$stage) };
}
#[cfg(not(feature = "trace"))]
macro_rules! stamp {
    ($($t:tt)*) => {};
}

#[cfg(feature = "tokio")]
mod application;
#[cfg(feature = "tokio")]
mod backbone;
#[cfg(feature = "tokio")]
pub use application::{Application, MainInput, main, main_with};
#[cfg(not(target_arch = "wasm32"))]
mod registry;
#[cfg(not(target_arch = "wasm32"))]
pub use registry::{Activations, Registration, hold, namespace};
// The dependency order for these modules is checked in tests/module_order.rs.
mod activation;
pub mod audit;
mod base;
mod channel;
mod credit;
mod failure;
mod input;
pub use input::{Input, RawInput};
#[cfg(feature = "tokio")]
mod listener;
mod peer_access;
pub use peer_access::{PeerCall, PeerLease};
mod connection;
pub mod peer;
pub use peer::{Link, Side, Transport};
mod bindings;
pub use bindings::{Peer, PeerDependency, PeerInterface};
#[cfg(feature = "tokio")]
mod peer_host;
#[cfg(feature = "tokio")]
pub use peer_host::{PeerBuilder, PeerHost, RunningPeers};
#[cfg(feature = "tls")]
pub use peer_host::PeerKeys;
mod context;
mod grant;
pub use grant::Grant;
mod grants;
pub use grants::{OPERATOR, Operators, decide_grant};
mod remote;
#[cfg(not(target_arch = "wasm32"))]
mod served;
mod server;
#[cfg(feature = "tokio")]
pub mod stdio;
#[cfg(feature = "store")]
pub mod store;
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "trace")]
#[doc(hidden)]
pub mod trace;
#[cfg(feature = "tokio")]
pub mod ws;

pub use activation::Activation;
use base::lock;
pub use base::{Bytes, Caller, Json, Place, Progress, yield_now};
/// The authenticated user supplied to an activation method.
pub use base::Caller as User;
pub use channel::{Channel, Route, pair};
pub use credit::{TOP_UP, WINDOW};
pub use failure::{fail, raw};
/// The `bytes` crate, whose `Bytes` a [`Channel`] carries.
pub use bytes;
pub use connection::{Connection, Error, Items, Passed};
pub use context::{CallContext, Context, ContextKeys, FromCaller, require_caller};
pub use remote::Remote;
pub use plexus_macros::{activation, Context};
pub use plexus_proto::{Failure, Raw};
#[cfg(not(target_arch = "wasm32"))]
pub use served::{Serve, serve};
pub use server::{CallGuard, OPERATOR_CALL, Server};
#[cfg(feature = "store")]
pub use store::Store;

/// What the code `#[activation]` writes names. Not for hand-written code.
#[doc(hidden)]
#[cfg(not(target_arch = "wasm32"))]
pub mod __private {
    pub use crate::input::decode_input;
    pub use crate::bindings::{decode as peer_decode, peer_ack, peer_optional};
    pub use crate::failure::{ack, optional};
    pub use crate::served::{B64, Later, Local, feed, failed, params, stream, fail_stream, stream_with_caller, stream_with_context};
    pub use futures;
    pub use plexus_proto::bytes;
    pub use serde;

    /// What serving an activation calls on each of its fields,
    /// `(&self.field).__plexus_claim(at)`, with both traits in scope: a
    /// `Store` is claimed by the place it is served at (this trait, taken
    /// first by method lookup); anything else is passed by
    /// ([`ClaimNone`], reached only through one more reference).
    pub trait ClaimStore {
        fn __plexus_claim(&self, at: &str);
    }
    #[cfg(feature = "store")]
    impl ClaimStore for crate::Store {
        fn __plexus_claim(&self, at: &str) {
            self.claim(at)
        }
    }
    pub trait ClaimNone {
        fn __plexus_claim(&self, _at: &str) {}
    }
    impl<T: ?Sized> ClaimNone for &T {}
}
