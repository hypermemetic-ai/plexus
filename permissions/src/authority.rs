//! Host policy for a group-scoped resource. Caller identities come from
//! the authenticated runtime. Only signed chains cross the wire.
use super::{AccessError, Book, Caller, Lease, Store, Value, identity};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, AccessError>;
pub(super) type Ceiling = dyn Fn(&Scope, &Boundary) -> bool + Send + Sync;
pub(super) type RouteLimit = dyn Fn(&Scope) -> Option<RoutePolicy> + Send + Sync;
pub(super) type Active = Mutex<super::Leases<Dependency>>;
#[derive(Hash, PartialEq, Eq, Clone)]
pub(super) enum Dependency {
    Scope(String),
    Actor(String, String),
    Exact(super::Key),
    Grant(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub group: String,
    /// Stable destination identity, never the mutable display name.
    pub host: String,
    pub method: String,
    pub target: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// Independent host approval for this principal in this group.
    pub host_allows: bool,
    /// Eligible principals without a direct grant require a valid chain.
    pub direct: bool,
    pub may_delegate: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Boundary {
    /// Group ceiling for this exact method and target.
    pub enabled: bool,
    /// Missing entries deny, including for delegation intermediaries.
    pub members: BTreeMap<String, Rule>,
}

/// Which entry paths can carry one exact operation. TLS to a relay and
/// membership of a shared MLS directory are never private workload evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Protection {
    LocalOnly,
    SecurePeer,
    PrivateWorkload { host: String, workload: String },
}

impl Protection {
    pub fn accepts(&self, route: &plexus::Route, group: &str, remote: &str) -> bool {
        use plexus::Route;
        match (self, route) {
            (Self::LocalOnly, Route::Local) => true,
            (Self::SecurePeer, Route::MutualTls { peer }) => {
                identity(remote) && peer.as_ref() == remote
            }
            (
                Self::SecurePeer | Self::PrivateWorkload { .. },
                Route::PrivateMls {
                    peer,
                    host,
                    group: g,
                    workload,
                    session,
                },
            ) => {
                peer.as_ref() == remote
                    && g.as_ref() == group
                    && [peer, host, g, workload, session]
                        .iter()
                        .all(|v| identity(v))
                    && match self {
                        Self::PrivateWorkload {
                            host: h,
                            workload: w,
                        } => h == host.as_ref() && w == workload.as_ref(),
                        _ => true,
                    }
            }
            _ => false,
        }
    }

    fn valid(&self) -> bool {
        match self {
            Self::PrivateWorkload { host, workload } => identity(host) && identity(workload),
            _ => true,
        }
    }

    fn narrows(&self, old: &Self) -> bool {
        self == old
            || matches!(
                (self, old),
                (Self::PrivateWorkload { .. }, Self::SecurePeer)
            )
    }
}

/// Local forwarding keeps the original ingress. An explicit egress is
/// mandatory on a new network hop and must authenticate that destination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutePolicy {
    pub ingress: Protection,
    pub egress: Option<Protection>,
}

impl RoutePolicy {
    pub fn local() -> Self {
        Self {
            ingress: Protection::LocalOnly,
            egress: None,
        }
    }

    pub fn accepts(&self, call: &plexus::PeerCall<'_>, group: &str) -> bool {
        let Some(origin) = call.origin else {
            return false;
        };
        self.ingress.accepts(call.ingress, group, origin.peer())
            && match (&self.egress, call.egress) {
                (None, None) => true,
                (Some(need), Some(actual)) => {
                    !matches!(need, Protection::LocalOnly)
                        && need.accepts(actual, group, call.destination)
                }
                _ => false,
            }
    }

    fn narrows(&self, old: &Self) -> bool {
        self.ingress.narrows(&old.ingress)
            && match (&self.egress, &old.egress) {
                (None, None) => true,
                (Some(new), Some(old)) => new.narrows(old),
                _ => false,
            }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    boundary: Boundary,
    route: RoutePolicy,
}

enum Evidence<'a> {
    Local,
    Peer(&'a plexus::PeerCall<'a>),
    Workload(&'a plexus::Route),
}

/// The host constructs this tuple from authenticated connection and runtime
/// state. Never deserialize an actor list supplied by the requester.
pub struct AuthorityContext {
    signer: String,
    actors: BTreeSet<String>,
    session: Lease,
}

impl AuthorityContext {
    /// The actor whose key must sign a relayed request.
    pub fn principal(&self) -> &str {
        &self.signer
    }

    pub fn new(caller: &Caller, session: Lease) -> Self {
        let mut ctx = Self {
            signer: caller.principal().into(),
            actors: BTreeSet::new(),
            session,
        };
        ctx.include(caller);
        ctx
    }

    /// Forwarded calls require independent authorization of the peer too.
    pub fn include(&mut self, caller: &Caller) {
        self.actors.insert(caller.principal().into());
        self.actors.insert(caller.peer().into());
    }
}

/// The parent is the preceding certificate's digest. A root signs with
/// parent None. Re-signing the same terms cannot replenish a use budget.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Terms {
    pub scope: Scope,
    pub revision: u32,
    pub issuer: String,
    pub recipient: String,
    pub parent: Option<String>,
    pub may_delegate: bool,
    pub uses: u32,
    pub expires: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub terms: Terms,
    pub signature: String,
}

fn invalid(why: &str) -> AccessError {
    AccessError::Invalid(why.into())
}
fn encode<T: Serialize>(v: &T) -> Result<String> {
    serde_json::to_string(v).map_err(|_| invalid("invalid authority encoding"))
}

impl Terms {
    fn message(&self) -> Result<Vec<u8>> {
        let mut terms = self.clone();
        terms.scope.target.sort_all_objects();
        Ok(format!("plexus/delegation/v1\0{}", encode(&terms)?).into_bytes())
    }

    pub fn sign(self, key: &SigningKey) -> Result<Certificate> {
        if self.issuer != format!("key:{}", hex::encode(key.verifying_key().as_bytes())) {
            return Err(AccessError::Forbidden);
        }
        let signature = hex::encode(key.sign(&self.message()?).to_bytes());
        Ok(Certificate {
            terms: self,
            signature,
        })
    }
}

impl Certificate {
    pub fn id(&self) -> Result<String> {
        Ok(hex::encode(Sha256::digest(self.terms.message()?)))
    }

    fn verify(&self) -> Result<()> {
        verify(&self.terms.issuer, &self.terms.message()?, &self.signature)
    }
}
pub(crate) fn verify(issuer: &str, message: &[u8], sig: &str) -> Result<()> {
    let deny = || AccessError::Forbidden;
    let raw = issuer.strip_prefix("key:").ok_or_else(deny)?;
    let mut bytes = [0; 32];
    hex::decode_to_slice(raw, &mut bytes).map_err(|_| deny())?;
    if raw != hex::encode(bytes) {
        return Err(deny());
    }
    let key = VerifyingKey::from_bytes(&bytes).map_err(|_| deny())?;
    let mut signature = [0; 64];
    hex::decode_to_slice(sig, &mut signature).map_err(|_| deny())?;
    key.verify_strict(message, &Signature::from_bytes(&signature))
        .map_err(|_| deny())
}

/// One short-lived, single-use request for relayed operations. This authenticates
/// the entire runtime actor set, payload and selected grant chains.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Opening {
    pub nonce: String,
    pub issued: i64,
    pub expires: i64,
    pub revision: u32,
    pub signature: String,
}
impl Opening {
    fn message(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        payload: &[u8],
    ) -> Result<Vec<u8>> {
        let mut scope = scope.clone();
        scope.target.sort_all_objects();
        let ids = proofs
            .iter()
            .map(|path| path.iter().map(Certificate::id).collect::<Result<Vec<_>>>())
            .collect::<Result<Vec<_>>>()?;
        let body = encode(&(
            &self.nonce,
            self.issued,
            self.expires,
            self.revision,
            &ctx.signer,
            &ctx.actors,
            scope,
            ids,
            hex::encode(Sha256::digest(payload)),
        ))?;
        Ok(format!("plexus/open/v1\0{body}").into_bytes())
    }

    pub fn sign(
        mut self,
        key: &SigningKey,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        payload: &[u8],
    ) -> Result<Self> {
        if ctx.signer != format!("key:{}", hex::encode(key.verifying_key().as_bytes())) {
            return Err(AccessError::Forbidden);
        }
        self.signature = hex::encode(
            key.sign(&self.message(ctx, scope, proofs, payload)?)
                .to_bytes(),
        );
        Ok(self)
    }
}

struct Decision {
    expires: Option<i64>,
    charge: BTreeMap<String, u32>,
}

impl Boundary {
    /// A direct grant is usable only inside both independent ceilings.
    pub fn allows_direct(&self, actor: &str) -> bool {
        identity(actor) && self.enabled && self.rule(actor).is_ok_and(|r| r.direct)
    }
    fn rule(&self, actor: &str) -> Result<Rule> {
        self.members
            .get(actor)
            .copied()
            .filter(|r| r.host_allows)
            .ok_or(AccessError::Forbidden)
    }

    fn evaluate(
        &self,
        scope: &Scope,
        revision: u32,
        ctx: &AuthorityContext,
        proofs: &[Vec<Certificate>],
        now: i64,
    ) -> Result<Decision> {
        if !self.enabled || ctx.actors.is_empty() || proofs.len() > ctx.actors.len() {
            return Err(AccessError::Forbidden);
        }
        let mut needs = BTreeSet::new();
        for actor in &ctx.actors {
            if !self.allows_direct(actor) {
                needs.insert(actor.as_str());
            }
        }
        let mut result = Decision {
            expires: None,
            charge: BTreeMap::new(),
        };
        for chain in proofs {
            let first = chain.first().ok_or(AccessError::Forbidden)?;
            if chain.len() > 16 || !self.allows_direct(&first.terms.issuer) {
                return Err(AccessError::Forbidden);
            }
            let mut current = first.terms.issuer.as_str();
            let mut visited = BTreeSet::from([current]);
            let mut parent = None;
            let mut can_pass = true;
            let mut until = i64::MAX;
            let mut uses = u32::MAX;
            for cert in chain {
                let t = &cert.terms;
                if !can_pass
                    || t.revision != revision
                    || t.scope != *scope
                    || t.parent != parent
                    || t.issuer != current
                    || !self.rule(current)?.may_delegate
                    || !visited.insert(&t.recipient)
                    || t.expires <= now
                    || t.expires > until
                    || t.uses == 0
                    || t.uses > uses
                {
                    return Err(AccessError::Forbidden);
                }
                let recipient = self.rule(&t.recipient)?;
                if t.may_delegate && !recipient.may_delegate {
                    return Err(AccessError::Forbidden);
                }
                cert.verify()?;
                let id = cert.id()?;
                result.charge.insert(id.clone(), t.uses);
                parent = Some(id);
                current = &t.recipient;
                until = t.expires;
                can_pass = t.may_delegate;
                uses = t.uses;
            }
            if !needs.remove(current) {
                return Err(AccessError::Forbidden);
            }
            result.expires = Some(result.expires.unwrap_or(i64::MAX).min(until));
        }
        if !needs.is_empty() {
            return Err(AccessError::Forbidden);
        }
        Ok(result)
    }
}

fn read(db: &Store, key: &str) -> Result<(u32, Boundary, Option<RoutePolicy>)> {
    let row = db.query_one(
        "SELECT revision,rules FROM boundaries WHERE scope=?",
        &[key.into()],
        |row| Ok((row.get::<u32>(0)?, row.get::<String>(1)?)),
    )?;
    match row {
        None => Ok((0, Boundary::default(), None)),
        Some((n, json)) => {
            if let Ok(stored) = serde_json::from_str::<Stored>(&json) {
                Ok((n, stored.boundary, Some(stored.route)))
            } else {
                // Pre-migration rows carry no network or peer permission.
                Ok((
                    n,
                    serde_json::from_str(&json).map_err(|_| AccessError::Storage)?,
                    None,
                ))
            }
        }
    }
}

pub(crate) fn now() -> Result<i64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| AccessError::Storage)?
        .as_secs()
        .try_into()
        .map_err(|_| AccessError::Storage)
}

impl Book {
    /// Opt in before cloning the book. This trusted, immutable ceiling is
    /// consulted on installation and on reopening a persisted boundary.
    /// It must be pure and must not call back into the book.
    pub fn with_ceiling(
        mut self,
        permits: impl Fn(&Scope, &Boundary) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        std::sync::Arc::get_mut(&mut self.0)
            .ok_or_else(|| invalid("configure before sharing"))?
            .ceiling = Box::new(permits);
        Ok(self)
    }

    /// Configure the minimum route for each scope, before cloning the book.
    /// Returning None excludes the scope. Without this hook, a runtime editor
    /// may only narrow explicit policies already installed by the host.
    pub fn with_route_limit(
        mut self,
        limit: impl Fn(&Scope) -> Option<RoutePolicy> + Send + Sync + 'static,
    ) -> Result<Self> {
        std::sync::Arc::get_mut(&mut self.0)
            .ok_or_else(|| invalid("configure before sharing"))?
            .route_limit = Some(Box::new(limit));
        Ok(self)
    }

    fn route_allowed(&self, scope: &Scope, route: Option<&RoutePolicy>) -> bool {
        self.0.route_limit.as_ref().is_none_or(|limit| {
            limit(scope).is_some_and(|minimum| route.is_some_and(|p| p.narrows(&minimum)))
        })
    }

    fn scope_key(&self, scope: &Scope) -> Result<String> {
        if !identity(&scope.group) || !identity(&scope.host) || !identity(&scope.method) {
            return Err(invalid("expected exact group, host and method"));
        }
        let (_, _, target) = self.key(&scope.host, &scope.method, scope.target.clone())?;
        encode(&(&scope.group, &scope.host, &scope.method, target))
    }

    pub fn boundary(&self, scope: &Scope) -> Result<(u32, Boundary)> {
        let key = self.scope_key(scope)?;
        let db = self.db()?;
        let (rev, rules, _) = read(&db, &key)?;
        Ok((rev, rules))
    }

    pub fn policy(&self, scope: &Scope) -> Result<(u32, Boundary, Option<RoutePolicy>)> {
        let key = self.scope_key(scope)?;
        let db = self.db()?;
        read(&db, &key)
    }

    /// Host-only edit. Chains bind an exact revision. Direct sessions depend
    /// on the ceiling, route and their own actors, so unrelated edits survive.
    pub fn replace_boundary(&self, scope: &Scope, expected: u32, rules: &Boundary) -> Result<u32> {
        self.install(scope, expected, rules, None, false)
    }

    /// Install or narrow an explicit route and change actor grants atomically.
    /// Generic grant edits never erase it. To change destination or trust
    /// domain, provision a different exact scope.
    pub fn replace_policy(
        &self,
        scope: &Scope,
        expected: u32,
        rules: &Boundary,
        route: &RoutePolicy,
    ) -> Result<u32> {
        self.install(scope, expected, rules, Some(route), false)
    }

    pub(super) fn edit_policy(
        &self,
        scope: &Scope,
        expected: u32,
        rules: &Boundary,
        route: &RoutePolicy,
    ) -> Result<u32> {
        self.install(scope, expected, rules, Some(route), true)
    }

    fn install(
        &self,
        scope: &Scope,
        expected: u32,
        rules: &Boundary,
        route: Option<&RoutePolicy>,
        runtime: bool,
    ) -> Result<u32> {
        let key = self.scope_key(scope)?;
        if rules.members.keys().any(|x| !identity(x)) {
            return Err(invalid("invalid actor"));
        }
        if !(self.0.ceiling)(scope, rules) {
            return Err(AccessError::Forbidden);
        }
        let revision = expected.checked_add(1).ok_or(AccessError::Storage)?;
        let db = self.db()?;
        let (seen, prior, older) = read(&db, &key)?;
        if seen != expected {
            return Err(invalid("stale boundary revision"));
        }
        if (runtime && older.is_none() && self.0.route_limit.is_none())
            || !self.route_allowed(scope, route.or(older.as_ref()))
        {
            return Err(AccessError::Forbidden);
        }
        let encoded = if let Some(route) = route.or(older.as_ref()) {
            if !route.ingress.valid()
                || route
                    .egress
                    .as_ref()
                    .is_some_and(|p| !p.valid() || matches!(p, Protection::LocalOnly))
                || older.as_ref().is_some_and(|o| !route.narrows(o))
            {
                return Err(AccessError::Forbidden);
            }
            encode(&Stored {
                boundary: rules.clone(),
                route: route.clone(),
            })?
        } else {
            encode(rules)?
        };
        let mut active = self.0.authority.lock().map_err(|_| AccessError::Storage)?;
        let changed = if expected == 0 {
            db.execute(
                "INSERT OR IGNORE INTO boundaries(scope,revision,rules) VALUES (?,?,?)",
                &[key.as_str().into(), revision.into(), encoded.into()],
            )?
        } else {
            db.execute(
                "UPDATE boundaries SET revision=?,rules=? WHERE scope=? AND revision=?",
                &[
                    revision.into(),
                    encoded.into(),
                    key.as_str().into(),
                    expected.into(),
                ],
            )?
        };
        if changed != 1 {
            return Err(invalid("stale boundary revision"));
        }
        let changed_path = route.is_some() && route != older.as_ref();
        active.retain(|dep| match dep {
            Dependency::Scope(s) if *s == key => false,
            Dependency::Actor(s, actor) if *s == key => {
                !changed_path
                    && prior.enabled == rules.enabled
                    && prior.members.get(actor) == rules.members.get(actor)
            }
            _ => true,
        });
        Ok(revision)
    }

    /// A tombstone works even when a signed grant has not been used yet.
    pub fn revoke_certificate(&self, id: &str) -> Result<()> {
        if id.len() != 64 || hex::decode(id).is_err() {
            return Err(invalid("invalid certificate id"));
        }
        let id = id.to_lowercase();
        let db = self.db()?;
        let mut active = self.0.authority.lock().map_err(|_| AccessError::Storage)?;
        db.execute("INSERT INTO delegations(id,revoked) VALUES(?,1) ON CONFLICT(id) DO UPDATE SET revoked=1",
            &[id.as_str().into()])?;
        active.remove(&Dependency::Grant(id));
        Ok(())
    }

    /// Authorize one opening. Charge every distinct ancestor once in one
    /// transaction. Both directions of a stream must hold the returned lease.
    pub fn authorize(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
    ) -> Result<Lease> {
        self.open(ctx, scope, proofs, None, Evidence::Local)
    }

    /// For relayed requests the receiving host supplies the exact payload
    /// that will be executed. A receipt and grant charges commit together.
    pub fn authorize_signed(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        opening: &Opening,
        payload: &[u8],
    ) -> Result<Lease> {
        self.open(
            ctx,
            scope,
            proofs,
            Some((opening, payload)),
            Evidence::Local,
        )
    }

    /// The workload adapter constructs the channel binding from its verified
    /// envelope. The opening itself never asserts the connection type.
    pub fn authorize_workload(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        opening: &Opening,
        payload: &[u8],
        route: &plexus::Route,
    ) -> Result<Lease> {
        if !matches!(route, plexus::Route::PrivateMls {peer, host, group, workload, session}
            if peer.as_ref() == ctx.principal() && host.as_ref() == scope.host
            && group.as_ref() == scope.group && workload.as_ref() == scope.method
            && session.as_ref() == opening.nonce)
        {
            return Err(AccessError::Forbidden);
        }
        self.open(
            ctx,
            scope,
            proofs,
            Some((opening, payload)),
            Evidence::Workload(route),
        )
    }

    fn open(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        signed: Option<(&Opening, &[u8])>,
        evidence: Evidence<'_>,
    ) -> Result<Lease> {
        if ctx.session.clone().revoked().now_or_never().is_some() {
            return Err(AccessError::Forbidden);
        }
        let key = self.scope_key(scope)?;
        let db = self.db()?;
        let (revision, rules, route) = read(&db, &key)?;
        if !self.route_allowed(scope, route.as_ref()) {
            return Err(AccessError::Forbidden);
        }
        let permitted = match evidence {
            Evidence::Local => route
                .as_ref()
                .is_none_or(|p| signed.is_none() && p == &RoutePolicy::local()),
            Evidence::Peer(call) => route
                .unwrap_or_else(RoutePolicy::local)
                .accepts(call, &scope.group),
            Evidence::Workload(r) => route.as_ref().is_none_or(|p| {
                p.egress.is_none() && p.ingress.accepts(r, &scope.group, ctx.principal())
            }),
        };
        if !permitted {
            return Err(AccessError::Forbidden);
        }
        if !(self.0.ceiling)(scope, &rules) {
            return Err(AccessError::Forbidden);
        }
        let decision = rules.evaluate(scope, revision, ctx, proofs, now()?)?;
        // A flat revoke is a global veto on this exact actor and target.
        // A flat grant never supplies missing group or host authority.
        let mut dependencies = Vec::new();
        if proofs.is_empty() {
            dependencies.extend(
                ctx.actors
                    .iter()
                    .map(|a| Dependency::Actor(key.clone(), a.clone())),
            );
        } else {
            dependencies.push(Dependency::Scope(key));
        }
        let mut actors = ctx.actors.clone();
        for cert in proofs.iter().flatten() {
            actors.insert(cert.terms.issuer.clone());
            actors.insert(cert.terms.recipient.clone());
        }
        for actor in actors {
            let exact = self.key(&actor, &scope.method, scope.target.clone())?;
            if self.override_for(&db, &exact)? == Some(false) {
                return Err(AccessError::Forbidden);
            }
            dependencies.push(Dependency::Exact(exact));
        }
        let receipt = if let Some((intent, payload)) = signed {
            if intent.revision != revision
                || !identity(&intent.nonce)
                || intent.nonce.len() > 128
                || intent.expires.saturating_sub(intent.issued) > 300
            {
                return Err(AccessError::Forbidden);
            }
            verify(
                &ctx.signer,
                &intent.message(ctx, scope, proofs, payload)?,
                &intent.signature,
            )?;
            Some((encode(&(&ctx.signer, &intent.nonce))?, intent))
        } else {
            None
        };
        let mut active = self.0.authority.lock().map_err(|_| AccessError::Storage)?;
        let time = now()?;
        if receipt
            .as_ref()
            .is_some_and(|(_, o)| o.issued > time || o.expires <= time)
        {
            return Err(AccessError::Forbidden);
        }
        if decision.expires.is_some_and(|exp| exp <= time) {
            return Err(AccessError::Forbidden);
        }
        let deadline = decision
            .expires
            .map(|exp| {
                let end = UNIX_EPOCH
                    .checked_add(Duration::from_secs(exp as u64))
                    .ok_or(AccessError::Storage)?;
                let remaining = end
                    .duration_since(SystemTime::now())
                    .map_err(|_| AccessError::Forbidden)?;
                tokio::time::Instant::now()
                    .checked_add(remaining)
                    .ok_or(AccessError::Storage)
            })
            .transpose()?;
        if receipt.is_some() || !decision.charge.is_empty() {
            let mut denied = false;
            db.transaction(|tx| {
                let clock = tx.execute(
                    "INSERT INTO authority_clock VALUES(1,?) ON CONFLICT(singleton)
                     DO UPDATE SET high=excluded.high WHERE high<=excluded.high",
                    &[time.into()],
                )?;
                if clock != 1 {
                    denied = true;
                    return Err(plexus::store::Error("clock rollback".into()));
                }
                if let Some((id, o)) = &receipt {
                    tx.execute(
                        "DELETE FROM opening_receipts WHERE expires<=?",
                        &[time.into()],
                    )?;
                    if tx.execute(
                        "INSERT OR IGNORE INTO opening_receipts VALUES(?,?)",
                        &[id.as_str().into(), o.expires.into()],
                    )? != 1
                    {
                        denied = true;
                        return Err(plexus::store::Error("repeated opening".into()));
                    }
                }
                for (id, limit) in &decision.charge {
                    let charged = tx.execute(
                        "INSERT INTO delegations(id,spent) VALUES(?,1) ON CONFLICT(id)
                         DO UPDATE SET spent=spent+1 WHERE revoked=0 AND spent<?",
                        &[id.as_str().into(), (*limit).into()],
                    )?;
                    if charged != 1 {
                        denied = true;
                        return Err(plexus::store::Error("grant exhausted or revoked".into()));
                    }
                }
                Ok(())
            })
            .map_err(|_| {
                if denied {
                    AccessError::Forbidden
                } else {
                    AccessError::Storage
                }
            })?;
        }
        active.retain(|_| true);
        let mut lease = ctx.session.clone();
        for dep in dependencies
            .into_iter()
            .chain(decision.charge.into_keys().map(Dependency::Grant))
        {
            lease = lease.and_until(active.subscribe(dep).revoked());
        }
        if let Some(deadline) = deadline {
            lease = lease.and_until(async move {
                tokio::time::sleep_until(deadline).await;
            });
        }
        Ok(lease)
    }
}

impl Book {
    /// A policy for Application::grant_peer / accept_peer. The target covers
    /// the serialized arguments and whether the operation consumes an upload.
    /// The runtime separately bounds every lease by the parent invocation.
    pub fn peer_policy(
        &self,
        group: impl Into<String>,
        session: impl Fn(&Caller) -> Option<Lease> + Send + Sync + 'static,
    ) -> impl Fn(&plexus::PeerCall<'_>) -> std::result::Result<plexus::PeerLease, plexus::Failure>
    + Send
    + Sync
    + 'static {
        let group = group.into();
        let book = self.clone();
        move |call| {
            let deny = || plexus::fail("forbidden", "peer grant denied", ());
            let origin = call.origin.ok_or_else(deny)?;
            // An external identity must never alias a local activation.
            if origin.principal().starts_with("activation:")
                || origin.peer().starts_with("activation:")
            {
                return Err(deny());
            }
            let mut ctx = AuthorityContext::new(origin, session(origin).ok_or_else(deny)?);
            for service in call.services {
                ctx.include(service);
            }
            let arguments = call
                .params
                .map(|raw| serde_json::from_str::<Value>(raw.get()))
                .transpose()
                .map_err(|_| deny())?;
            let scope = Scope {
                group: group.clone(),
                host: call.destination.into(),
                method: call.method.into(),
                target: serde_json::json!({"params":arguments,"input":call.input}),
            };
            book.open(&ctx, &scope, &[], None, Evidence::Peer(call))
                .map_err(|_| deny())
        }
    }
}
