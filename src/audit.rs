//! Optional, per-host observation of RPC decisions. Runs independently of
//! benchmark tracing and never changes authorization or the wire protocol.
//! Parameters are borrowed for method-specific classification only. Completion
//! carries no message, argument, answer, failure data or context key.
use crate::{Caller, Failure, Raw, Route};
use std::{
    hash::{BuildHasher, Hasher},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub use crate::base::AuditId as Id;

fn next() -> u128 {
    static PROCESS: OnceLock<u64> = OnceLock::new();
    static SEQ: AtomicU64 = AtomicU64::new(1);
    let prefix = PROCESS.get_or_init(|| {
        std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish()
    });
    (u128::from(*prefix) << 64) | u128::from(SEQ.fetch_add(1, Ordering::Relaxed))
}

pub struct Call<'a> {
    pub id: Id,
    pub wire_id: Option<u32>,
    pub caller: Option<&'a Caller>,
    pub origin: Option<&'a Caller>,
    pub services: &'a [Caller],
    pub ingress: &'a Route,
    pub egress: Option<&'a Route>,
    /// Name with path keys removed. Unregistered addresses are untrusted.
    pub method: &'a str,
    pub registered: bool,
    pub grant: Option<(&'static str, &'static [&'static str])>,
    /// Do not log. Inspect only fields needed to classify a mixed method.
    pub params: Option<&'a Raw>,
}

#[derive(Clone, Debug)]
pub struct End {
    pub outcome: &'static str,
    pub code: Option<&'static str>,
    pub layer: &'static str,
    pub queue: Duration,
    pub authorize: Duration,
    pub execute: Duration,
    pub elapsed: Duration,
}
pub type Finish = Box<dyn FnOnce(End) + Send>;
pub(crate) type Sink = Arc<dyn Fn(&Call<'_>) -> Finish + Send + Sync>;

/// Store only known protocol codes. An activation can construct a Failure
/// containing arbitrary user input, even in its code.
fn failure(f: &Failure) -> (&'static str, Option<&'static str>) {
    let code = match f.code.as_str() {
        "invalid-result" => return ("failed", Some("invalid-result")),
        "forbidden" => "forbidden",
        "unauthenticated" => "unauthenticated",
        "invalid-proof" => return ("refused", Some("invalid-proof")),
        "host-refused" => return ("refused", Some("host-refused")),
        "protected" => return ("refused", Some("protected")),
        "conflict" => "conflict",
        "no-such-destination" => "no-such-destination",
        "no-offer" => "no-offer",
        "admin-required"
        | "agent-role-required"
        | "denied"
        | "not-yours"
        | "not-allowed"
        | "DENIED"
        | "no-access"
        | "not-admin"
        | "access-denied" => "denied",
        "no-session" => "unauthenticated",
        "not-found" => "not-found",
        "refresh" => "refresh",
        "busy" => "busy",
        "timed-out" => "timed-out",
        "offline" => "offline",
        "invalid" => "invalid",
        "expired" => "expired",
        "storage" => "storage",
        "passkey-required" => "passkey-required",
        "invalid-code" => "invalid-code",
        "invalid-params" => "invalid-params",
        "invalid-context" => "invalid-context",
        "unavailable" => "unavailable",
        "internal" => "internal",
        _ => "application",
    };
    let denied = matches!(code, "forbidden" | "unauthenticated" | "denied");
    (if denied { "refused" } else { "failed" }, Some(code))
}

#[derive(Clone)]
pub(crate) struct Link {
    pub(crate) sink: Sink,
    id: Id,
}

pub(crate) struct Span {
    link: Link,
    finish: Option<Finish>,
    start: Instant,
    queue: Duration,
    admitted: Option<Duration>,
    pub layer: &'static str,
}

impl Span {
    pub fn begin(
        sink: &Sink,
        parent: Option<&Link>,
        mut call: Call<'_>,
        start: Instant,
        queue: Duration,
        layer: &'static str,
    ) -> Self {
        let span = next();
        let id = Id {
            trace: parent.map_or(span, |p| p.id.trace),
            parent: parent.map(|p| p.id.span),
            span,
        };
        call.id = id;
        Self {
            link: Link {
                sink: sink.clone(),
                id,
            },
            finish: Some(sink(&call)),
            start,
            queue,
            admitted: None,
            layer,
        }
    }

    pub fn handoff(mut self) {
        self.finish = None;
    }

    pub fn id(&self) -> Id {
        self.link.id
    }

    pub fn dispatched(&mut self, layer: &'static str) -> Link {
        self.admitted = Some(self.start.elapsed());
        self.layer = layer;
        self.link.clone()
    }

    pub fn end(&mut self, error: Option<&Failure>) {
        let (outcome, code) = error.map_or(("answered", None), failure);
        self.complete(outcome, code)
    }

    fn complete(&mut self, outcome: &'static str, code: Option<&'static str>) {
        if let Some(finish) = self.finish.take() {
            let elapsed = self.start.elapsed();
            let admitted = self.admitted.unwrap_or(elapsed);
            finish(End {
                outcome,
                code,
                layer: self.layer,
                elapsed,
                queue: self.queue,
                authorize: admitted.saturating_sub(self.queue),
                execute: elapsed.saturating_sub(admitted),
            });
        }
    }
}
impl Id {
    pub(crate) const EMPTY: Self = Self {
        trace: 0,
        span: 0,
        parent: None,
    };
}
impl Drop for Span {
    fn drop(&mut self) {
        self.complete("cancelled", None);
    }
}
