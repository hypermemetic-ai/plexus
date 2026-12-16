//! Call-scoped peer authority. No caller or service list is taken from RPC arguments.
use crate::{Caller, failure::failure};
use futures::future::{self, BoxFuture, FutureExt, Shared};
use plexus_proto::{Failure, Raw};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// A new decision for an exact peer operation. On remote ingress the authenticated
/// endpoint is the origin. User assertions in parameters have no authority.
pub struct PeerCall<'a> {
    /// Original entry to this process, unchanged by local dispatch.
    pub ingress: &'a crate::Route,
    /// A new network hop always needs its own decision.
    pub egress: Option<&'a crate::Route>,
    pub origin: Option<&'a Caller>,
    pub services: &'a [Caller],
    pub destination: &'a str,
    pub method: &'a str,
    pub params: Option<&'a Raw>,
    pub input: bool,
}
/// The application can limit a peer call by time, session or policy revision.
#[derive(Clone)]
pub struct PeerLease(Shared<BoxFuture<'static, ()>>);
impl PeerLease {
    pub fn until(end: impl std::future::Future<Output = ()> + Send + 'static) -> Self {
        Self(end.boxed().shared())
    }
    pub async fn revoked(self) {
        self.0.await
    }
    pub(crate) fn poll_revoked(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
    /// End on either source, even if the grant is immediately restored.
    pub fn and_until(self, ending: impl Future<Output = ()> + Send + 'static) -> Self {
        self.and(Self::until(ending))
    }
    pub fn hold<S: futures::Stream>(
        &self,
        stream: S,
    ) -> impl futures::Stream<Item = S::Item> + use<S> {
        futures::StreamExt::take_until(stream, self.0.clone())
    }
    pub fn live(&self) -> bool {
        self.0.clone().now_or_never().is_none()
    }
    pub(crate) fn and(self, other: Self) -> Self {
        Self::until(async move {
            future::select(self.0, other.0).await;
        })
    }
}
pub(crate) fn denied() -> Failure {
    failure("forbidden", "peer authority missing or ended")
}
pub(crate) type Policy = Arc<dyn Fn(&PeerCall<'_>) -> Result<PeerLease, Failure> + Send + Sync>;
#[derive(Clone)]
pub(crate) struct Chain {
    pub audit: Option<crate::audit::Link>,
    pub ingress: crate::Route,
    pub origin: Option<Caller>,
    pub services: Vec<Caller>,
    pub lease: PeerLease,
}
pub(crate) type Admissions = Arc<Mutex<BTreeMap<u32, Chain>>>;
pub(crate) struct Edge {
    pub source: Caller,
    pub target: &'static str,
    pub policy: Policy,
    pub local: Option<Admissions>,
}
pub(crate) struct Outbound {
    pub edge: Arc<Edge>,
    pub parent: Chain,
}
impl Outbound {
    pub fn authorize(
        &self,
        remote: Option<&str>,
        route: &crate::Route,
        method: &str,
        params: Option<&Raw>,
        input: bool,
    ) -> Result<Chain, Failure> {
        let mut chain = self.parent.clone();
        let e = &self.edge;
        if !chain.lease.live()
            || chain.services.len() >= 32
            || method
                .split_once('.')
                .is_none_or(|(root, m)| root != e.target || m.is_empty() || m.contains('.'))
        {
            return Err(denied());
        }
        chain.services.push(e.source.clone());
        let local = format!("activation:{}", e.target);
        let destination = if e.local.is_some() {
            &local
        } else {
            remote.filter(|s| !s.is_empty()).ok_or_else(denied)?
        };
        let lease = (e.policy)(&PeerCall {
            ingress: &chain.ingress,
            egress: e.local.is_none().then_some(route),
            origin: chain.origin.as_ref(),
            services: &chain.services,
            destination,
            method,
            params,
            input,
        })?;
        chain.lease = chain.lease.and(lease);
        if !chain.lease.live() {
            return Err(denied());
        }
        Ok(chain)
    }
}
#[cfg_attr(not(feature = "tokio"), allow(dead_code))]
pub(crate) enum Inbound {
    Local(Admissions),
    Remote {
        root: String,
        policy: Option<Policy>,
    },
}
impl Inbound {
    pub(crate) fn take(
        &self,
        id: u32,
        ingress: &crate::Route,
        caller: Option<&Caller>,
        method: &str,
        params: Option<&Raw>,
        input: bool,
    ) -> Result<Chain, Failure> {
        let chain = match self {
            Self::Local(map) => crate::lock(map).remove(&id).ok_or_else(denied)?,
            Self::Remote { root, policy } => {
                let caller = caller
                    .filter(|c| !c.forwarded() && !c.principal().is_empty())
                    .ok_or_else(denied)?;
                let policy = policy.as_ref().ok_or_else(denied)?;
                let call = PeerCall {
                    ingress,
                    egress: None,
                    origin: Some(caller),
                    services: std::slice::from_ref(caller),
                    destination: root,
                    method,
                    params,
                    input,
                };
                Chain {
                    audit: None,
                    ingress: ingress.clone(),
                    origin: Some(caller.clone()),
                    services: vec![caller.clone()],
                    lease: policy(&call)?,
                }
            }
        };
        if !chain.lease.live() {
            return Err(denied());
        }
        Ok(chain)
    }
}

impl crate::audit::Span {
    pub fn outbound(
        gate: &crate::peer_access::Outbound,
        route: &crate::Route,
        method: &str,
        params: Option<&Raw>,
        start: std::time::Instant,
    ) -> Option<Self> {
        let parent = gate.parent.audit.as_ref()?;
        let mut services = gate.parent.services.clone();
        services.push(gate.edge.source.clone());
        let call = crate::audit::Call {
            id: crate::audit::Id::EMPTY,
            wire_id: None,
            caller: Some(&gate.edge.source),
            origin: gate.parent.origin.as_ref(),
            services: &services,
            ingress: &gate.parent.ingress,
            egress: Some(route),
            method,
            registered: false,
            grant: None,
            params,
        };
        Some(Self::begin(
            &parent.sink,
            Some(parent),
            call,
            start,
            std::time::Duration::ZERO,
            "peer",
        ))
    }
}
