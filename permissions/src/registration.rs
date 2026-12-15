//! One-purpose enrollment. An administrator assigns a limited, short-lived
//! budget to one key. Each machine proves consent with its own signing key.
//! No workload grants, group admin privileges or host secrets are returned.
use crate::{
    AccessError,
    authority::{now, verify},
    identity,
};
use ed25519_dalek::{Signer, SigningKey};
use plexus::{Caller, Json, Store};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sponsors (
 grant_id TEXT PRIMARY KEY, gid TEXT NOT NULL, owner TEXT NOT NULL,
 agent TEXT NOT NULL, expires INTEGER NOT NULL, remaining INTEGER NOT NULL,
 canceled INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS registered (
 gid TEXT NOT NULL, host TEXT NOT NULL, name TEXT NOT NULL,
 grant_id TEXT NOT NULL, PRIMARY KEY(gid,host), UNIQUE(gid,name));";

type Result<T> = std::result::Result<T, AccessError>;
fn invalid() -> AccessError {
    AccessError::Invalid("invalid registration".into())
}
fn key(s: &str) -> bool {
    s.strip_prefix("key:").is_some_and(|k| {
        k.len() == 64
            && k.bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct HostProof {
    pub group: String,
    pub grant: String,
    pub agent: String,
    pub name: String,
    pub host: String,
    pub expires: i64,
    pub signature: String,
}
impl HostProof {
    fn message(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(&(
            "plexus/register/v1",
            &self.group,
            &self.grant,
            &self.agent,
            &self.name,
            &self.host,
            self.expires,
        ))
        .map_err(|_| invalid())?;
        Ok(bytes)
    }
    pub fn sign(
        group: String,
        grant: String,
        agent: String,
        name: String,
        expires: i64,
        signer: &SigningKey,
    ) -> Result<Self> {
        let mut p = Self {
            group,
            grant,
            agent,
            name,
            expires,
            host: format!("key:{}", hex::encode(signer.verifying_key().as_bytes())),
            signature: String::new(),
        };
        p.validate()?;
        p.signature = hex::encode(signer.sign(&p.message()?).to_bytes());
        Ok(p)
    }
    fn validate(&self) -> Result<()> {
        if !identity(&self.group)
            || self.group.len() > 128
            || !key(&self.agent)
            || !key(&self.host)
            || self.agent == self.host
            || self.grant.len() != 32
            || !self.grant.bytes().all(|c| c.is_ascii_hexdigit())
            || !(1..=48).contains(&self.name.len())
            || !self
                .name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Host {
    pub group: String,
    pub name: String,
    pub key: String,
    pub owner: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Budget {
    pub grant: String,
    pub group: String,
    pub agent: String,
    pub remaining: u32,
    pub expires: i64,
}

type Admin = dyn Fn(&Caller, &str) -> bool + Send + Sync;
type Current = dyn Fn(&str, &str) -> bool + Send + Sync;

#[derive(Clone)]
pub struct Registry {
    db: Arc<Mutex<Store>>,
    admin: Arc<Admin>,
    current: Arc<Current>,
    agent: Arc<dyn Fn(&Caller) -> bool + Send + Sync>,
}

impl Registry {
    /// Check an authenticated request, then recheck the sponsor's current
    /// group role when a registration is spent. Neither callback may reenter.
    pub fn new(
        admin: impl Fn(&Caller, &str) -> bool + Send + Sync + 'static,
        current: impl Fn(&str, &str) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            db: Arc::new(Mutex::new(Store::open("registration", SCHEMA))),
            admin: Arc::new(admin),
            current: Arc::new(current),
            agent: Arc::new(|caller| caller.session().is_none()),
        }
    }
    /// A session-based service must enforce its session ceiling here.
    pub fn with_agent_check(
        mut self,
        check: impl Fn(&Caller) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.agent = Arc::new(check);
        self
    }
    fn db(&self) -> Result<std::sync::MutexGuard<'_, Store>> {
        self.db.lock().map_err(|_| AccessError::Storage)
    }
    fn manager(&self, caller: &Caller, group: &str) -> Result<()> {
        if caller.forwarded()
            || !(self.admin)(caller, group)
            || !(self.current)(caller.principal(), group)
        {
            return Err(AccessError::Forbidden);
        }
        Ok(())
    }
    pub fn allow(
        &self,
        caller: &Caller,
        group: &str,
        agent: &str,
        uses: u32,
        lifetime: u32,
    ) -> Result<Budget> {
        self.manager(caller, group)?;
        if !key(agent)
            || !identity(group)
            || group.len() > 128
            || !(1..=100).contains(&uses)
            || !(1..=86400).contains(&lifetime)
        {
            return Err(invalid());
        }
        let db = self.db()?;
        let expires = now()? + i64::from(lifetime);
        let grant = db
            .query_one("SELECT lower(hex(randomblob(16)))", &[], |r| {
                r.get::<String>(0)
            })?
            .ok_or(AccessError::Storage)?;
        db.execute(
            "INSERT INTO sponsors(grant_id,gid,owner,agent,expires,remaining) VALUES(?,?,?,?,?,?)",
            &[
                grant.as_str().into(),
                group.into(),
                caller.principal().into(),
                agent.into(),
                expires.into(),
                uses.into(),
            ],
        )?;
        Ok(Budget {
            grant,
            group: group.into(),
            agent: agent.into(),
            remaining: uses,
            expires,
        })
    }
    pub fn cancel(&self, caller: &Caller, group: &str, grant: &str) -> Result<()> {
        self.manager(caller, group)?;
        self.db()?.execute(
            "UPDATE sponsors SET canceled=1 WHERE gid=? AND grant_id=?",
            &[group.into(), grant.into()],
        )?;
        Ok(())
    }
    pub fn status(&self, caller: &Caller, group: &str) -> Result<Vec<Budget>> {
        if caller.forwarded() {
            return Err(AccessError::Forbidden);
        }
        let all = self.manager(caller, group).is_ok();
        if !all && !(self.agent)(caller) {
            return Err(AccessError::Forbidden);
        }
        let rows = self.db()?.query(
            "SELECT grant_id,agent,remaining,expires,owner FROM sponsors
             WHERE gid=? AND (agent=? OR ?) AND canceled=0 AND expires>? ORDER BY expires,grant_id",
            &[
                group.into(),
                caller.principal().into(),
                all.into(),
                now()?.into(),
            ],
            |r| {
                let budget = Budget {
                    grant: r.get(0)?,
                    group: group.into(),
                    agent: r.get(1)?,
                    remaining: r.get(2)?,
                    expires: r.get(3)?,
                };
                Ok((budget, r.get::<String>(4)?))
            },
        )?;
        Ok(rows
            .into_iter()
            .filter(|(_, owner)| (self.current)(owner, group))
            .map(|(b, _)| b)
            .collect())
    }
    /// A retry must match all original coordinates. Unique constraints
    /// protect both keys and names. Nothing here authorizes a service call.
    pub fn add(&self, caller: &Caller, p: &HostProof) -> Result<Host> {
        p.validate()?;
        if caller.forwarded() || caller.principal() != p.agent || !(self.agent)(caller) {
            return Err(AccessError::Forbidden);
        }
        verify(&p.host, &p.message()?, &p.signature)?;
        let db = self.db()?;
        let now = now()?;
        if p.expires <= now || p.expires > now + 300 {
            return Err(AccessError::Forbidden);
        }
        let g = p.group.as_str();
        let id = p.grant.as_str();
        let owner = db.query_one(
            "SELECT owner FROM sponsors WHERE grant_id=? AND gid=? AND agent=? AND canceled=0 AND expires>?",
            &[id.into(),g.into(),p.agent.as_str().into(),now.into()], |r|r.get::<String>(0))?
            .ok_or(AccessError::Forbidden)?;
        if !(self.current)(&owner, g) {
            return Err(AccessError::Forbidden);
        }
        let params = [
            g.into(),
            p.host.as_str().into(),
            p.name.as_str().into(),
            id.into(),
        ];
        let mut refusal = false;
        db.transaction(|tx| {
            let duplicate = tx.query_one(
                "SELECT 1 FROM registered WHERE gid=? AND host=? AND name=? AND grant_id=?",
                &params,
                |_| Ok(()),
            )?;
            if duplicate.is_some() {
                return Ok(());
            }
            let changed = tx.execute(
                "UPDATE sponsors SET remaining=remaining-1
                 WHERE grant_id=? AND remaining>0 AND canceled=0 AND expires>?",
                &[id.into(), now.into()],
            )?;
            if changed != 1
                || tx.execute("INSERT OR IGNORE INTO registered VALUES(?,?,?,?)", &params)? != 1
            {
                refusal = true;
                return Err(plexus::store::Error("conflict or exhausted".into()));
            }
            Ok(())
        })
        .map_err(|_| {
            if refusal {
                AccessError::Forbidden
            } else {
                AccessError::Storage
            }
        })?;
        Ok(Host {
            group: p.group.clone(),
            name: p.name.clone(),
            key: p.host.clone(),
            owner,
        })
    }
    /// A trusted host admission from the application's authenticated relay.
    /// Never exposed on the registration RPC. A detached admission cannot be
    /// imported again. A replacement gets a distinct generation.
    pub fn paired(
        &self,
        group: &str,
        owner: &str,
        host: &str,
        name: &str,
        admission: i64,
    ) -> Result<String> {
        if !key(host) || !identity(group) || owner.is_empty() || name.is_empty() || admission <= 0 {
            return Err(invalid());
        }
        let id = format!("paired:{admission}");
        let args = [group.into(), host.into(), name.into(), id.as_str().into()];
        let db = self.db()?;
        db.transaction(|tx|{
            if tx.query_one("SELECT 1 FROM registered JOIN sponsors USING(grant_id,gid) WHERE gid=? AND host=? AND name=? AND grant_id=? AND canceled=0",&args,|_|Ok(()))?.is_some(){return Ok(())}
            tx.execute("DELETE FROM registered WHERE gid=? AND (host=? OR name=?) AND grant_id LIKE 'paired:%' AND grant_id<>?",&args)?;
            tx.execute("INSERT INTO sponsors VALUES(?,?,?, ?,0,0,0)",&[id.as_str().into(),group.into(),owner.into(),host.into()])?;
            tx.execute("INSERT INTO registered VALUES(?,?,?,?)",&args)?;
            Ok(())
        })?;
        Ok(id)
    }
    /// A forgotten relay admission can no longer keep a directory entry.
    pub fn retire_paired(&self, group: &str, host: &str, generation: &str) -> Result<()> {
        if !generation.starts_with("paired:") {
            return Err(invalid());
        }
        self.db()?.execute(
            "DELETE FROM registered WHERE gid=? AND host=? AND grant_id=?",
            &[group.into(), host.into(), generation.into()],
        )?;
        Ok(())
    }
    /// Trusted application projection. The caller must check group membership
    /// before sharing a directory. Detach retires the issuing capability too.
    pub fn hosts(&self, group: &str) -> Result<Vec<Host>> {
        Ok(self.db()?.query(
            "SELECT name,host,owner FROM registered JOIN sponsors USING(grant_id,gid)
 WHERE gid=? ORDER BY name",
            &[group.into()],
            |r| {
                Ok(Host {
                    group: group.into(),
                    name: r.get(0)?,
                    key: r.get(1)?,
                    owner: r.get(2)?,
                })
            },
        )?)
    }
    /// A capability is retired on detach. Bind host grants to this value so
    /// that registering the same public key again cannot revive old rights.
    pub fn generation(&self, group: &str, host: &str) -> Result<Option<String>> {
        Ok(self.db()?.query_one(
            "SELECT grant_id FROM registered WHERE gid=? AND host=?",
            &[group.into(), host.into()],
            |r| r.get(0),
        )?)
    }
    pub fn detach(&self, caller: &Caller, group: &str, host: &str) -> Result<()> {
        let expected = self.generation(group, host)?.ok_or_else(invalid)?;
        self.detach_generation(caller, group, host, &expected)
    }

    /// Remove only the registration an administrator actually reviewed.
    pub fn detach_generation(
        &self,
        caller: &Caller,
        group: &str,
        host: &str,
        expected: &str,
    ) -> Result<()> {
        self.manager(caller, group)?;
        if expected.is_empty() || expected.starts_with("paired:") {
            return Err(invalid());
        }
        let args = [group.into(), host.into(), expected.into()];
        let removed = self.db()?.transaction(|tx| {
            let n = tx.execute(
                "DELETE FROM registered WHERE gid=? AND host=? AND grant_id=?",
                &args,
            )?;
            if n == 1 {
                tx.execute(
                    "UPDATE sponsors SET canceled=1 WHERE grant_id=?",
                    &[expected.into()],
                )?;
            }
            Ok(n)
        })?;
        if removed != 1 {
            return Err(invalid());
        }
        Ok(())
    }
}

fn json<T: Serialize>(data: T) -> Result<Json> {
    serde_json::to_string(&data)
        .map(Json)
        .map_err(|_| AccessError::Storage)
}
#[plexus::activation]
pub mod registration {
    use super::*;
    pub struct Registration {
        pub(super) registry: Registry,
    }
    pub enum Error {
        Denied,
    }
    impl Registration {
        pub fn allow(
            &self,
            caller: &Caller,
            group: String,
            agent: String,
            uses: u32,
            lifetime: u32,
        ) -> std::result::Result<Json, Error> {
            self.registry
                .allow(caller, &group, &agent, uses, lifetime)
                .and_then(json)
                .map_err(|_| Error::Denied)
        }
        pub fn status(&self, caller: &Caller, group: String) -> std::result::Result<Json, Error> {
            self.registry
                .status(caller, &group)
                .and_then(json)
                .map_err(|_| Error::Denied)
        }
        pub fn add(&self, caller: &Caller, proof: Json) -> std::result::Result<Json, Error> {
            let p = serde_json::from_str(&proof.0).map_err(|_| Error::Denied)?;
            self.registry
                .add(caller, &p)
                .and_then(json)
                .map_err(|_| Error::Denied)
        }
        pub fn cancel(
            &self,
            caller: &Caller,
            group: String,
            grant: String,
        ) -> std::result::Result<(), Error> {
            self.registry
                .cancel(caller, &group, &grant)
                .map_err(|_| Error::Denied)
        }
        pub fn detach(
            &self,
            caller: &Caller,
            group: String,
            host: String,
            generation: String,
        ) -> std::result::Result<(), Error> {
            self.registry
                .detach_generation(caller, &group, &host, &generation)
                .map_err(|_| Error::Denied)
        }
    }
}
impl registration::Registration {
    pub fn new(registry: Registry) -> Self {
        Self { registry }
    }
}
