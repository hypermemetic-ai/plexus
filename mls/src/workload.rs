//! Private application frames within a public directory. One fresh pair per
//! scope and direction. An authorized endpoint never joins an existing group.
//! No resume or persisted workload secrets. Reconnect with a new opening.
use crate::{endpoint::Endpoint, principal};
use futures::FutureExt;
use plexus_permissions::{
    Book, Lease,
    authority::{AuthorityContext, Certificate, Opening, Scope},
};
use sha2::{Digest, Sha256};
use std::io::{self, ErrorKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Host publishes. A recipient cannot inject control frames.
    Read,
    /// Host receives. Replies require a separate read grant.
    Write,
}

const HOST: &[u8] = b"workload-host";
const CLIENT: &[u8] = b"workload-client";

fn denied() -> io::Error {
    io::Error::new(ErrorKind::PermissionDenied, "private workload refused")
}
fn protocol<E>(_: E) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid workload envelope")
}

/// Bytes bound to the signed opening. Method, target and participants are
/// additionally covered by the book. No routing hint determines the scope.
pub fn intent(direction: Direction, package: &[u8]) -> Vec<u8> {
    let mut data = b"plexus/workload/v1\0".to_vec();
    data.push(match direction {
        Direction::Read => 0,
        Direction::Write => 1,
    });
    data.extend_from_slice(&Sha256::digest(package));
    data
}

fn destination(scope: &Scope, direction: Direction, package: &[u8]) -> io::Result<[u8; 32]> {
    let mut scope = scope.clone();
    scope.target.sort_all_objects();
    let mut h = Sha256::new();
    h.update(intent(direction, package));
    h.update(serde_json::to_vec(&scope).map_err(protocol)?);
    Ok(h.finalize().into())
}

/// Keep this state local to the requesting device until the host replies.
pub struct Pending {
    endpoint: Endpoint,
    host: [u8; 32],
    id: [u8; 32],
    direction: Direction,
    package: Vec<u8>,
}
impl Pending {
    pub fn new(
        seed: &[u8; 32],
        host: [u8; 32],
        scope: &Scope,
        direction: Direction,
    ) -> io::Result<Self> {
        if scope.host != principal(&host) {
            return Err(denied());
        }
        let mut endpoint = Endpoint::with_key(CLIENT, seed).map_err(protocol)?;
        let package = endpoint.key_package().map_err(protocol)?;
        let id = destination(scope, direction, &package)?;
        Ok(Self {
            endpoint,
            host,
            id,
            direction,
            package,
        })
    }
    pub fn package(&self) -> &[u8] {
        &self.package
    }
    pub fn join(mut self, welcome: &[u8]) -> io::Result<Channel> {
        self.endpoint
            .join_destination(&self.id, HOST, &self.host, welcome)
            .map_err(protocol)?;
        if self.endpoint.members().map_err(protocol)?.len() != 2 {
            return Err(denied());
        }
        Ok(Channel {
            endpoint: self.endpoint,
            peer: self.host,
            send: self.direction == Direction::Write,
            lease: None,
        })
    }
}

/// All fields except the proof material come from the host's trusted dispatch.
/// Keep separate read and write methods. Never accept a direction from the wire.
pub struct Resource<'a> {
    pub book: &'a Book,
    pub scope: &'a Scope,
    pub direction: Direction,
    pub host_seed: &'a [u8; 32],
}

impl Resource<'_> {
    pub fn accept(
        &self,
        ctx: &AuthorityContext,
        client: [u8; 32],
        package: &[u8],
        proofs: &[Vec<Certificate>],
        opening: &Opening,
    ) -> io::Result<(Channel, Vec<u8>)> {
        if ctx.principal() != principal(&client) || package.len() > 65536 {
            return Err(denied());
        }
        let mut endpoint = Endpoint::with_key(HOST, self.host_seed).map_err(protocol)?;
        if self.scope.host != principal(&endpoint.signature_key()) {
            return Err(denied());
        }
        let payload = intent(self.direction, package);
        let lease = self
            .book
            .authorize_workload(
                ctx,
                self.scope,
                proofs,
                opening,
                &payload,
                &plexus::Route::PrivateMls {
                    peer: principal(&client).into(),
                    host: self.scope.host.as_str().into(),
                    group: self.scope.group.as_str().into(),
                    workload: self.scope.method.as_str().into(),
                    session: opening.nonce.as_str().into(),
                },
            )
            .map_err(|_| denied())?;
        let id = destination(self.scope, self.direction, package)?;
        let welcome = endpoint
            .invite_destination(&id, CLIENT, &client, package)
            .map_err(protocol)?;
        endpoint.acknowledge(&welcome).map_err(protocol)?;
        let channel = Channel {
            endpoint,
            peer: client,
            send: self.direction == Direction::Read,
            lease: Some(lease),
        };
        channel.check()?;
        Ok((channel, welcome))
    }
}

/// The host checks before and after processing each frame. Use the lease to
/// cancel pending reads and release the underlying resource even when idle.
pub struct Channel {
    endpoint: Endpoint,
    peer: [u8; 32],
    send: bool,
    lease: Option<Lease>,
}

impl Channel {
    pub fn lease(&self) -> Option<Lease> {
        self.lease.clone()
    }
    fn check(&self) -> io::Result<()> {
        if let Some(lease) = &self.lease {
            if lease.clone().revoked().now_or_never().is_some() {
                return Err(denied());
            }
        }
        Ok(())
    }
    pub fn seal(&mut self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        if !self.send {
            return Err(denied());
        }
        self.check()?;
        let frame = self.endpoint.seal(bytes).map_err(protocol)?;
        self.endpoint.acknowledge(&frame).map_err(protocol)?;
        self.check()?;
        Ok(frame)
    }
    pub fn open(&mut self, frame: &[u8]) -> io::Result<Vec<u8>> {
        if self.send {
            return Err(denied());
        }
        self.check()?;
        let data = self.endpoint.open_from(frame).map_err(protocol)?;
        if data.sender.signature_key != self.peer {
            return Err(denied());
        }
        self.check()?;
        Ok(data.plaintext)
    }
}
