//! Shared policy for paired and delegated computers. The authenticated
//! transport pins the policy signer. Every reply binds the host's fresh
//! challenge to one admission, user, browser, service set and policy version.
use crate::{
    AccessError,
    authority::{Boundary, Protection, Rule, now, verify},
};
use ed25519_dalek::{Signer, SigningKey};
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
pub const OPERATIONS: [&str; 6] = [
    "chat",
    "terminal.read",
    "terminal.write",
    "desktop.view",
    "desktop.control",
    "terminal.history",
];
pub fn service(op: &str) -> Option<&'static str> {
    Some(match op {
        "chat" => "agent:inbox",
        "terminal.read" | "terminal.write" | "terminal.history" => "service:terminal",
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
    /// Last actual edit for each operation and actor. A revoke and restore
    /// within one polling interval still invalidates the old admission.
    #[serde(default)]
    pub changes: BTreeMap<String, BTreeMap<String, u64>>,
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
        let Some(svc) = service(op) else { return false };
        let required = [user, browser, host, "app:menger", svc];
        let Some(rights) = self.rights(op) else {
            return false;
        };
        let rules = rights.boundary();
        required.iter().collect::<BTreeSet<_>>().len() == required.len()
            && required.iter().all(|a| rules.allows_direct(a))
    }

    pub fn operations_for(&self, user: &str, browser: &str, host: &str) -> BTreeSet<String> {
        let mut ops: BTreeSet<_> = OPERATIONS
            .into_iter()
            .filter(|op| self.permits(op, user, browser, host))
            .map(String::from)
            .collect();
        if !ops.contains("terminal.read") {
            ops.remove("terminal.write");
            ops.remove("terminal.history");
        }
        if !ops.contains("desktop.view") {
            ops.remove("desktop.control");
        }
        ops
    }

    /// The stamp covers exactly the actors and operations a session used.
    pub fn stamp(&self, user: &str, browser: &str, host: &str, ops: &BTreeSet<String>) -> u64 {
        ops.iter()
            .filter_map(|op| {
                let changes = self.changes.get(op)?;
                ["cap", user, browser, host, "app:menger", service(op)?]
                    .into_iter()
                    .filter_map(|k| changes.get(k).copied())
                    .max()
            })
            .max()
            .unwrap_or_default()
    }

    pub fn set(&mut self, op: &str, actor: &str, allowed: bool) -> Result<bool, AccessError> {
        if service(op).is_none() || !crate::identity(actor) {
            return Err(AccessError::Forbidden);
        }
        let current = self.rights(op).is_some_and(|r| {
            if actor == "cap" {
                r.cap
            } else {
                r.actors.contains(actor)
            }
        });
        if current == allowed {
            return Ok(false);
        }
        let next = self.revision.checked_add(1).ok_or(AccessError::Storage)?;
        let r = if op == "chat" {
            &mut self.chat
        } else {
            self.operations.entry(op.into()).or_default()
        };
        if actor == "cap" {
            r.cap = allowed
        } else if allowed {
            r.actors.insert(actor.into());
        } else {
            r.actors.remove(actor);
        }
        self.revision = next;
        self.changes
            .entry(op.into())
            .or_default()
            .insert(actor.into(), next);
        Ok(true)
    }

    pub fn forget(&mut self, k: &str) {
        for op in OPERATIONS {
            if let Some(r) = if op == "chat" {
                Some(&mut self.chat)
            } else {
                self.operations.get_mut(op)
            } && r.actors.remove(k)
            {
                self.revision = self.revision.saturating_add(1);
                self.changes
                    .entry(op.into())
                    .or_default()
                    .insert(k.into(), self.revision);
            }
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Permit {
    /// Provider provisioning requires a separate roster and host opt-in.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provider_peers: BTreeMap<String, String>,
    /// Public registration pins for conversation signatures. No provider
    /// permission or access to another computer's history is implied.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub computer_peers: BTreeMap<String, String>,
    /// The issuer verified this user owns the selected computer. A shared
    /// terminal grant alone never includes private harness conversations.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub harness_history: bool,
    pub group: String,
    pub host: String,
    pub user: String,
    pub browser: String,
    pub generation: String,
    pub revision: u64,
    pub operations: BTreeSet<String>,
}
/// A host can close approved sessions when a peer is retired without
/// publishing identities of other registered computers in its policy.
pub fn roster_hash(peers: &BTreeMap<String, String>) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(
        serde_json::to_vec(peers).expect("public registrations"),
    ))
}

impl Permit {
    /// An existing owner-writer permit may predate the history operation.
    /// Read-only terminals always require explicit, signed history access.
    pub fn can_read_history(&self) -> bool {
        self.harness_history
            && self.operations.contains("terminal.read")
            && (self.operations.contains("terminal.write")
                || self.operations.contains("terminal.history"))
    }

    /// A private channel is useful only for its original session and browser.
    /// The caller and ingress are supplied by the Plexus runtime.
    pub fn admits(&self, call: &plexus::PeerCall<'_>, workload: &str, session: &str) -> bool {
        let private = Protection::PrivateWorkload {
            host: self.host.clone(),
            workload: workload.into(),
        };
        // Restrict again at dispatch even when the signed permit includes
        // several services. Only the paired connection can carry both.
        let Some((root, method)) = call.method.split_once('.') else {
            return false;
        };
        let family = match workload {
            "paired" => true,
            "terminal.read" => {
                self.operations.contains("terminal.read")
                    && matches!(root, "computer" | "dispatch" | "provisioning")
            }
            "desktop.view" => {
                self.operations.contains("desktop.view")
                    && matches!(root, "computer" | "desktop" | "turn" | "rtc" | "transfer")
            }
            _ => false,
        };
        family
            && call.input == (root == "dispatch" && method == "type")
            && call
                .origin
                .is_some_and(|c| !c.forwarded() && c.principal() == self.browser)
            && call.services.is_empty()
            && call.egress.is_none()
            && private.accepts(call.ingress, &self.group, &self.browser)
            && matches!(call.ingress, plexus::Route::PrivateMls{session:s,..} if s.as_ref()==session)
            && self.allows_method(call.method, call.params)
    }

    pub fn allows_method(&self, name: &str, raw: Option<&plexus::Raw>) -> bool {
        let Some((root, method)) = name.split_once('.') else {
            return false;
        };
        let has = |s: &str| self.operations.contains(s);
        // The connection may describe its own access. No service, including a
        // newly mounted one, inherits a method grant from this handshake.
        if name == "computer.access" {
            return has("terminal.read") || has("desktop.view");
        }
        // Only an independent relay issuer can opt into the diagnostic
        // activation. Neither Policy nor App2 includes it in OPERATIONS.
        if root == "echo" {
            return has("echo") && matches!(method, "_hash" | "_ir" | "say" | "count");
        }
        if root == "provisioning" {
            return has("terminal.read")
                && has("terminal.write")
                && !self.provider_peers.is_empty()
                && matches!(
                    method,
                    "_hash" | "_ir" | "links" | "offer" | "accept" | "withdraw"
                );
        }
        if matches!(method, "_hash" | "_ir") {
            return match root {
                "dispatch" => has("terminal.read"),
                "desktop" | "turn" | "transfer" | "rtc" => has("desktop.view"),
                _ => false,
            };
        }
        match root {
            "dispatch" => match method {
                "sessions" | "messages" | "watch" | "screen" | "events" => has("terminal.read"),
                "history" | "conversation" | "threads" | "thread" | "delivery" => {
                    self.can_read_history()
                }
                "adopt" | "assign" | "submit" | "replicate" => {
                    self.harness_history && has("terminal.read") && has("terminal.write")
                }
                "catalog" | "start" | "send" | "answer" | "type" | "write" | "attach"
                | "resize" | "stop" => has("terminal.read") && has("terminal.write"),
                _ => false,
            },
            "desktop" => match method {
                "access" | "permissions" | "revoke" => has("desktop.view"),
                "open" => {
                    has("desktop.view")
                        && match raw
                            .and_then(|r| serde_json::from_str::<Value>(r.get()).ok())
                            .and_then(|v| v["mode"].as_str().map(String::from))
                            .as_deref()
                        {
                            Some("view") => true,
                            Some("control") => has("desktop.control"),
                            _ => false,
                        }
                }
                "observe" | "snapshot" | "changes" | "recall" | "region" | "wait-for-change"
                | "inspect" | "windows" => has("desktop.view"),
                "focus" | "activate" | "pointer" | "click" | "scroll" | "keyboard" | "hotkey"
                | "type" | "supervise" => has("desktop.view") && has("desktop.control"),
                _ => false,
            },
            "turn" => method == "issue" && has("desktop.view"),
            "transfer" => matches!(method, "available" | "receive") && has("desktop.view"),
            "rtc" => method == "open" && has("desktop.view"),
            _ => false,
        }
    }

    pub fn still_valid(&self, old: &Policy, new: &Policy) -> bool {
        self.generation == old.generation
            && self.generation == new.generation
            // An old owner-writer grant has no history stamp. The first
            // explicit history policy must retire that grant immediately.
            && (!self.operations.contains("terminal.read")
                || old.rights("terminal.history").is_some() == new.rights("terminal.history").is_some())
            && old.revision <= new.revision
            && self
                .operations
                .is_subset(&new.operations_for(&self.user, &self.browser, &self.host))
            && old.stamp(&self.user, &self.browser, &self.host, &self.operations)
                == new.stamp(&self.user, &self.browser, &self.host, &self.operations)
    }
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
            || self
                .permit
                .operations
                .iter()
                .any(|x| x != "echo" && service(x).is_none())
        {
            return Err(AccessError::Forbidden);
        }
        verify(issuer, &self.body(), &self.signature)?;
        Ok(self.permit)
    }
}
