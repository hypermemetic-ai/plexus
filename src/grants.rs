//! Local method admission and one authenticated service hop.
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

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

/// The platform's role, as a method's grant names it (LGRANT-11): what
/// `plexus::operator = ..;` in a `roles!` block is written as. No role of an
/// application can be spelled so: a block's names are lower snake_case, and
/// `kebab-case` on the wire. A role with a `:` in it is never shown to an
/// application's policy.
pub const OPERATOR: &str = "plexus:operator";

type Narrow = dyn Fn(&Caller) -> bool + Send + Sync;

/// The principals who control a service's platform (LGRANT-11): its
/// interface, its record, its releases, its run-time grants, whatever a
/// platform service gives its role `plexus::operator`. They are named by
/// whoever starts the service ([`Server::operators`](crate::Server::operators),
/// once, before it serves), from a flag or a file, and by nobody else: there
/// is no method that adds or removes one, so no role an application gives
/// can make one.
///
/// It is a tier of its own, apart from the application's roles and decided
/// before its policy:
///
/// - a method whose grant names `plexus:operator` is served to an operator;
/// - a method whose grant names no other role is refused to everybody else,
///   and the application's policy is never asked about it, so a policy that
///   says yes to everything, or a role it gives that is spelled `operator`,
///   admits nobody there;
/// - the application's policy is shown a method's other roles only.
///
/// Being an operator gives nothing else: every method of the application is
/// decided by its own policy, as anybody's call is.
///
/// An operator is a caller whose principal is named, on a connection the
/// server admitted as them (or the process's holder vouched for them). A
/// caller a trusted forwarder vouched for is never an operator. An
/// application may narrow who counts further, never widen it
/// ([`narrowed`](Operators::narrowed)).
#[derive(Clone, Default)]
pub struct Operators {
    named: Arc<BTreeSet<String>>,
    narrow: Option<Arc<Narrow>>,
}

impl std::fmt::Debug for Operators {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Operators").field("named", &self.named).field("narrowed", &self.narrow.is_some()).finish()
    }
}

impl Operators {
    /// These principals, exactly as callers are named (`key:…`, `user:…`).
    /// An empty name is no principal and is left out.
    pub fn named<S: Into<String>>(principals: impl IntoIterator<Item = S>) -> Operators {
        let named = principals.into_iter().map(Into::into).filter(|p: &String| !p.is_empty()).collect();
        Operators { named: Arc::new(named), narrow: None }
    }

    /// The same, a caller counting as an operator only where `keep` also
    /// says so: a session the application has narrowed (a ceiling), say.
    /// It is asked only of a caller who is named; it can refuse, never
    /// admit. Narrowed twice, both must hold.
    pub fn narrowed(self, keep: impl Fn(&Caller) -> bool + Send + Sync + 'static) -> Operators {
        let narrow: Arc<Narrow> = match self.narrow {
            None => Arc::new(keep),
            Some(before) => Arc::new(move |caller| before(caller) && keep(caller)),
        };
        Operators { named: self.named, narrow: Some(narrow) }
    }

    /// Whether `caller` is an operator, as a grant is decided.
    pub fn holds(&self, caller: &Caller) -> bool {
        (caller.held() || !caller.forwarded())
            && self.named.contains(caller.principal())
            && self.narrow.as_ref().is_none_or(|keep| keep(caller))
    }

    /// Whether `principal` is named, whatever its session.
    pub fn names(&self, principal: &str) -> bool {
        self.named.contains(principal)
    }

    /// Every principal named, in order.
    pub fn principals(&self) -> impl Iterator<Item = &str> {
        self.named.iter().map(String::as_str)
    }
}

/// How a method's grant is decided: by the platform's tier, then by the
/// application's `policy`, which is handed the method's application roles
/// alone (none of the platform's) and is not asked at all where there are
/// none. The server decides every grant so; a launcher that decides for a
/// version it holds (`plexus-releases`) decides the same way.
pub fn decide_grant(
    operators: Option<&Operators>,
    caller: &Caller,
    grant: &str,
    roles: &[&str],
    policy: impl FnOnce(&[&str]) -> bool,
) -> Result<(), Failure> {
    if roles.contains(&OPERATOR) && operators.is_some_and(|o| o.holds(caller)) {
        return Ok(());
    }
    let application: Vec<&str> = roles.iter().copied().filter(|role| !role.contains(':')).collect();
    if application.is_empty() && roles.iter().any(|role| role.contains(':')) {
        return Err(failure("forbidden", &format!("{grant} is the platform's: only an operator named when the service started may call it")));
    }
    if policy(&application) {
        Ok(())
    } else {
        Err(failure("forbidden", &format!("missing grant for {grant}")))
    }
}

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
    // The platform's operators, named once before serving (LGRANT-11).
    operators: Option<Operators>,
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
        } else if self.operators.is_some() {
            Some("operators")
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

    pub fn name_operators(&mut self, operators: Operators) {
        assert!(self.operators.is_none(), "the operators are named once, when the service starts: a second list would replace the first");
        self.operators = Some(operators);
    }

    /// Whether `caller` is one of the platform's operators here.
    pub fn is_operator(&self, caller: &Caller) -> bool {
        self.operators.as_ref().is_some_and(|o| o.holds(caller))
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
        // The holder decided before it forwarded, the platform's tier too,
        // unless a policy is set here.
        if self.policy.is_none() && caller.held() {
            return Ok(());
        }
        decide_grant(self.operators.as_ref(), caller, grant, roles, |roles| self.policy.as_ref().is_some_and(|check| check(caller, grant, roles)))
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
        if peer.restricted() {
            return Err(denied());
        }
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
