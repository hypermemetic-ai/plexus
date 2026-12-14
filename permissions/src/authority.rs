//! Host policy for a group-scoped resource. Caller identities come from
//! the authenticated runtime. Only signed chains cross the wire.
use super::{AccessError, Book, Caller, Lease, Store, Value, identity};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Mutex,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

type Result<T> = std::result::Result<T, AccessError>;
pub(super) type Ceiling = dyn Fn(&Scope, &Boundary) -> bool + Send + Sync;
pub(super) type Active = Mutex<HashMap<Dependency, watch::Sender<()>>>;
#[derive(Hash, PartialEq, Eq, Clone)]
pub(super) enum Dependency {
    Scope(String),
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
            if !self.rule(actor)?.direct {
                needs.insert(actor.as_str());
            }
        }
        let mut result = Decision {
            expires: None,
            charge: BTreeMap::new(),
        };
        for chain in proofs {
            let first = chain.first().ok_or(AccessError::Forbidden)?;
            if chain.len() > 16 || !self.rule(&first.terms.issuer)?.direct {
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

fn read(db: &Store, key: &str) -> Result<(u32, Boundary)> {
    let row = db.query_one(
        "SELECT revision,rules FROM boundaries WHERE scope=?",
        &[key.into()],
        |row| Ok((row.get::<u32>(0)?, row.get::<String>(1)?)),
    )?;
    match row {
        None => Ok((0, Boundary::default())),
        Some((n, json)) => Ok((
            n,
            serde_json::from_str(&json).map_err(|_| AccessError::Storage)?,
        )),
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
        read(&db, &key)
    }

    /// Host-only policy installation. Not exposed as a caller-controlled RPC.
    /// Edits invalidate all previous chains and leases on this exact scope.
    pub fn replace_boundary(&self, scope: &Scope, expected: u32, rules: &Boundary) -> Result<u32> {
        let key = self.scope_key(scope)?;
        if rules.members.keys().any(|x| !identity(x)) {
            return Err(invalid("invalid actor"));
        }
        if !(self.0.ceiling)(scope, rules) {
            return Err(AccessError::Forbidden);
        }
        let revision = expected.checked_add(1).ok_or(AccessError::Storage)?;
        let encoded = encode(rules)?;
        let db = self.db()?;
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
        active.remove(&Dependency::Scope(key));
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
        self.open(ctx, scope, proofs, None)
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
        self.open(ctx, scope, proofs, Some((opening, payload)))
    }

    fn open(
        &self,
        ctx: &AuthorityContext,
        scope: &Scope,
        proofs: &[Vec<Certificate>],
        signed: Option<(&Opening, &[u8])>,
    ) -> Result<Lease> {
        if ctx.session.clone().revoked().now_or_never().is_some() {
            return Err(AccessError::Forbidden);
        }
        let key = self.scope_key(scope)?;
        let db = self.db()?;
        let (revision, rules) = read(&db, &key)?;
        if !(self.0.ceiling)(scope, &rules) {
            return Err(AccessError::Forbidden);
        }
        let decision = rules.evaluate(scope, revision, ctx, proofs, now()?)?;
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
        active.retain(|_, s| s.receiver_count() != 0);
        let mut lease = ctx.session.clone();
        for dep in std::iter::once(Dependency::Scope(key))
            .chain(decision.charge.into_keys().map(Dependency::Grant))
        {
            let mut rx = active
                .entry(dep)
                .or_insert_with(|| watch::channel(()).0)
                .subscribe();
            lease = lease.and_until(async move {
                let _ = rx.changed().await;
            });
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
            let lease = book.authorize(&ctx, &scope, &[]).map_err(|_| deny())?;
            Ok(plexus::PeerLease::until(lease.revoked()))
        }
    }
}
