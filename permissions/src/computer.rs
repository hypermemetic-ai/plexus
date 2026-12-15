//! Shared policy for paired and delegated computers. The authenticated
//! transport pins the policy signer. Every reply binds the host's fresh
//! challenge to one admission, user, browser, service set and policy version.
use crate::{
    AccessError,
    authority::{Boundary, Rule, now, verify},
};
use ed25519_dalek::{Signer, SigningKey};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Rights {
    pub cap: bool,
    pub actors: BTreeSet<String>,
}
impl Rights {
    pub fn boundary(&self) -> Boundary {
        Boundary {
            enabled: self.cap,
            members: self
                .actors
                .iter()
                .map(|k| {
                    (
                        k.clone(),
                        Rule {
                            direct: true,
                            host_allows: true,
                            may_delegate: false,
                        },
                    )
                })
                .collect(),
        }
    }
}
pub const OPERATIONS: [&str; 5] = [
    "chat",
    "terminal.read",
    "terminal.write",
    "desktop.view",
    "desktop.control",
];
pub fn service(op: &str) -> Option<&'static str> {
    Some(match op {
        "chat" => "agent:inbox",
        "terminal.read" | "terminal.write" => "service:terminal",
        "desktop.view" | "desktop.control" => "service:desktop",
        _ => return None,
    })
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub generation: String,
    #[serde(flatten)]
    pub chat: Rights,
    #[serde(default)]
    pub operations: BTreeMap<String, Rights>,
}
impl Policy {
    pub fn rights(&self, op: &str) -> Option<&Rights> {
        if op == "chat" {
            Some(&self.chat)
        } else {
            self.operations.get(op)
        }
    }
    pub fn permits(&self, op: &str, user: &str, browser: &str, host: &str) -> bool {
        let Some(service) = service(op) else {
            return false;
        };
        let required = [user, browser, host, "app:menger", service];
        if required.iter().collect::<BTreeSet<_>>().len() != required.len() {
            return false;
        }
        self.rights(op)
            .is_some_and(|r| r.cap && required.iter().all(|x| r.actors.contains(*x)))
    }
    pub fn forget(&mut self, k: &str) {
        let mut changed = self.chat.actors.remove(k);
        for r in self.operations.values_mut() {
            changed |= r.actors.remove(k)
        }
        if changed {
            self.revision += 1;
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Permit {
    pub group: String,
    pub host: String,
    pub user: String,
    pub browser: String,
    pub generation: String,
    pub revision: u64,
    pub operations: BTreeSet<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delegation {
    pub permit: Permit,
    nonce: String,
    expires: i64,
    signature: String,
}
impl Delegation {
    fn body(&self) -> Vec<u8> {
        serde_json::to_vec(&(
            "plexus/computer/v1",
            &self.permit,
            &self.nonce,
            self.expires,
        ))
        .expect("serializable permit")
    }
    pub fn issue(key: &SigningKey, permit: Permit, nonce: String) -> Result<Self, AccessError> {
        if nonce.len() != 64 || !nonce.bytes().all(|x| x.is_ascii_hexdigit()) {
            return Err(AccessError::Forbidden);
        }
        let mut d = Self {
            permit,
            nonce,
            expires: now()? + 10,
            signature: String::new(),
        };
        d.signature = hex::encode(key.sign(&d.body()).to_bytes());
        Ok(d)
    }
    /// The host consumes its own random challenge by value. A fresh challenge
    /// is required for each renewal, including after reconnect.
    pub fn check(
        self,
        issuer: &str,
        nonce: String,
        host: &str,
        user: &str,
        browser: &str,
    ) -> Result<Permit, AccessError> {
        let t = now()?;
        if self.nonce != nonce
            || self.expires <= t
            || self.expires > t + 10
            || self.permit.host != host
            || self.permit.user != user
            || self.permit.browser != browser
            || self.permit.group.is_empty()
            || self.permit.generation.is_empty()
            || self.permit.operations.iter().any(|x| service(x).is_none())
        {
            return Err(AccessError::Forbidden);
        }
        verify(issuer, &self.body(), &self.signature)?;
        Ok(self.permit)
    }
}
