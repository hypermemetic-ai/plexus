//! Local method admission and one authenticated service hop.
use std::collections::{HashMap, HashSet};

use futures::future::BoxFuture;
use plexus_proto::Open;
use serde::{Deserialize, Serialize};

use crate::context::keyed_path;
use crate::failure::failure;
use crate::{Caller, Failure, Raw, require_caller};

// A separate open address makes a receiver without forwarding support fail
// closed. The call's normal credit, input and cancel frames keep their id.
pub(crate) const FORWARD: &str = "_as";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Forwarded {
    pub method: String,
    pub principal: String,
    // The caller's session id, when it has one. Absent on the wire otherwise,
    // so a call with no session reads as it always did. A receiver that
    // requires one refuses the call without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub params: Option<Raw>,
}

// Preserve an explicit JSON null as a parameter through the hop.
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Raw>, D::Error> {
    Raw::deserialize(d).map(Some)
}

pub(crate) type MethodGrant = (&'static str, &'static [&'static str]);

type Authorize = dyn Fn(&Caller, &str, &[&str]) -> bool + Send + Sync;

// Whether a session id names a standing session of a principal.
type Names = dyn Fn(&str, &str) -> bool + Send + Sync;

// When a session of a principal ends, if the application says.
type Ends = dyn Fn(&str, &str) -> Option<BoxFuture<'static, ()>> + Send + Sync;

/// What `resolve` answers: the call to run, who it runs as, and what ends it.
pub(crate) type Resolved = (Open, Option<Caller>, Option<BoxFuture<'static, ()>>);

#[derive(Default)]
pub(crate) struct Grants {
    forwarders: HashMap<String, HashSet<String>>,
    policy: Option<Box<Authorize>>,
    // Set: a forwarded call names a session, and it is its principal's.
    session: Option<Box<Names>>,
    // Set: a forwarded call that names a session ends when that session does.
    ends: Option<Box<Ends>>,
    // Set: the process's holder may forward any caller on any address.
    holder: bool,
}

impl Grants {
    /// The first thing set here, by the name of the `Server` method that
    /// sets it. All of it is one server's own: none of it is carried when
    /// routes are copied into another server.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn configured(&self) -> Option<&'static str> {
        if self.session.is_some() {
            Some("require_forwarded_session")
        } else if self.ends.is_some() {
            Some("forwarded_session_ends")
        } else if self.policy.is_some() {
            Some("authorize_grants")
        } else if !self.forwarders.is_empty() {
            Some("trust_forwarder")
        } else if self.holder {
            Some("trust_holder")
        } else {
            None
        }
    }

    pub fn end_with_session(&mut self, ends: impl Fn(&str, &str) -> Option<BoxFuture<'static, ()>> + Send + Sync + 'static) {
        self.ends = Some(Box::new(ends));
    }

    pub fn authorize(
        &mut self,
        policy: impl Fn(&Caller, &str, &[&str]) -> bool + Send + Sync + 'static,
    ) {
        self.policy = Some(Box::new(policy));
    }

    pub fn require_session(&mut self, names: impl Fn(&str, &str) -> bool + Send + Sync + 'static) {
        self.session = Some(Box::new(names));
    }

    pub fn trust_holder(&mut self) {
        self.holder = true;
    }

    #[cfg(feature = "tokio")]
    pub fn trusts_holder(&self) -> bool {
        self.holder
    }

    pub fn trust(&mut self, peer: &str, address: &str) {
        self.forwarders
            .entry(peer.into())
            .or_default()
            .insert(address.into());
    }

    pub fn check(
        &self,
        (grant, roles): MethodGrant,
        caller: Option<&Caller>,
    ) -> Result<(), Failure> {
        let caller = require_caller(caller)?;
        // The holder decided before it forwarded, unless a policy is set here.
        let allowed = match &self.policy {
            Some(check) => check(caller, grant, roles),
            None => caller.held(),
        };
        if allowed {
            Ok(())
        } else {
            Err(failure("forbidden", &format!("missing grant for {grant}")))
        }
    }

    /// `held`: the channel is the process's holder's (`Server::serve_held`).
    /// Its own calls run with no caller; what it forwards is admitted on
    /// every address, and the method found or not as an unforwarded call is.
    pub fn resolve(
        &self,
        open: Open,
        peer: Option<Caller>,
        held: bool,
        admit: impl FnOnce(&str, bool, bool) -> Result<(), Failure>,
    ) -> Result<Resolved, Failure> {
        if open.method != FORWARD {
            return Ok((open, if held { None } else { peer }, None));
        }
        if held {
            let call = forwarded(open.params)?;
            return self.admitted(call, open.input, Caller::held_for);
        }
        let peer = require_caller(peer.as_ref())?;
        let denied = || {
            failure(
                "forbidden",
                "this peer may not forward the caller on this method",
            )
        };
        let allowed = self.forwarders.get(peer.principal()).ok_or_else(denied)?;
        let call = forwarded(open.params)?;
        let path = keyed_path(&call.method)?;
        // A place's description may be asked for a caller only by a peer
        // that may forward to a method at or below that place.
        // The place may be the method itself: a client asks a word's
        // description to learn it is no place before calling it, and the
        // peer may already forward that call. Anywhere else
        // it is refused as any other address is, before the session is
        // looked at: a description is public, so a forwarded question about
        // one would answer nothing but whether the session stands.
        let metadata = path.groups.is_empty()
            && path.name.rsplit_once('.').is_some_and(|(place, last)| {
                matches!(last, "_ir" | "_hash" | "_stores")
                    && allowed.iter().any(|address| {
                        address
                            .strip_prefix(place)
                            .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
                    })
            });
        admit(&path.name, allowed.contains(&path.name), metadata)?;
        self.admitted(call, open.input, |principal, session| peer.vouch_for(principal, session))
    }

    // The forwarded call, once its peer may send it: the session asked
    // about, its ending found, and the caller it runs as.
    fn admitted(
        &self,
        call: Forwarded,
        input: bool,
        vouch: impl FnOnce(String, Option<String>) -> Caller,
    ) -> Result<Resolved, Failure> {
        // Asked only of a peer already allowed to forward this call, so
        // nobody else learns which sessions stand.
        if let Some(names) = &self.session {
            let session = call.session.as_deref().ok_or_else(|| {
                failure("forbidden", "a forwarded call must name its caller's session")
            })?;
            if !names(&call.principal, session) {
                return Err(failure("forbidden", "the forwarded session is not a session of the forwarded caller"));
            }
        }
        // After the check, so a session that ended between the two is
        // answered by an ending already resolved.
        let ending = match (&self.ends, call.session.as_deref()) {
            (Some(ends), Some(session)) => ends(&call.principal, session),
            _ => None,
        };
        let caller = vouch(call.principal, call.session);
        Ok((
            Open {
                method: call.method,
                params: call.params,
                input,
            },
            Some(caller),
            ending,
        ))
    }
}

// The envelope's body, read and checked: a method's path, and a principal
// and a session, if any, that are not empty.
fn forwarded(params: Option<Raw>) -> Result<Forwarded, Failure> {
    let invalid = || failure("invalid-params", "invalid forwarded call");
    let params = params.ok_or_else(invalid)?;
    let call: Forwarded = serde_json::from_str(params.get()).map_err(|_| invalid())?;
    keyed_path(&call.method)?;
    if call.principal.is_empty() || call.session.as_deref().is_some_and(str::is_empty) {
        return Err(invalid());
    }
    Ok(call)
}
