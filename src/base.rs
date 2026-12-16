pub(crate) fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Raw octets.
pub type Bytes = Vec<u8>;

/// Any JSON value, kept as its text. In a body it is the value itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Json(pub String);

impl serde::Serialize for Json {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serde_json::value::RawValue::from_string(self.0.clone()).map_err(serde::ser::Error::custom)?.serialize(s)
    }
}

impl<'de> serde::Deserialize<'de> for Json {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Json, D::Error> {
        Ok(Json(Box::<serde_json::value::RawValue>::deserialize(d)?.get().to_owned()))
    }
}

/// A hop within a process. IDs are diagnostic labels, never authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditId {
    pub trace: u128,
    pub span: u128,
    pub parent: Option<u128>,
}

/// Who is calling. A method that takes one is refused to a caller who has
/// not signed in; `Option<&Caller>` lets anyone call and says who, if known.
/// It is not a parameter a caller sends.
#[derive(Debug, Clone)]
pub struct Caller {
    principal: std::sync::Arc<str>,
    via: Option<std::sync::Arc<str>>,
    session: Option<std::sync::Arc<str>>,
    // Vouched for by the process's holder: set only inside the crate, so no
    // sign-in of an application's can make a caller that reads as one.
    held: bool,
    restricted: bool,
    client: Option<std::net::IpAddr>,
    pub(crate) audit: Option<AuditId>,
}

impl Caller {
    pub fn new(principal: impl Into<String>) -> Caller {
        Caller {
            principal: std::sync::Arc::from(principal.into()),
            via: None,
            session: None,
            held: false,
            restricted: false,
            client: None,
            audit: None,
        }
    }

    /// A server-issued diagnostic label for joining application events to
    /// this invocation. It is absent without a sink and conveys no authority.
    pub fn audit_id(&self) -> Option<AuditId> {
        self.audit
    }

    /// Address resolved by the admitting transport. Diagnostic only. Never
    /// serialized as a forwarded caller or interpreted as grant authority.
    pub fn with_client_address(mut self, client: std::net::IpAddr) -> Self {
        self.client = Some(client);
        self
    }

    pub fn client_address(&self) -> Option<std::net::IpAddr> {
        self.client
    }

    /// The same caller, named as one session of its principal. The id is
    /// opaque to the runtime: whoever admitted the connection chose it, and
    /// the application's grant policy and methods read it back.
    pub fn with_session(mut self, id: impl Into<String>) -> Caller {
        self.session = Some(std::sync::Arc::from(id.into()));
        self
    }

    /// Mark a server-selected, restricted connection. This flag does not
    /// grant a role. A host checks both the session and its own restrictions.
    /// No wire field sets it and it is never forwarded to another service.
    pub fn restricted_session(mut self) -> Self {
        self.restricted = true;
        self
    }

    pub fn restricted(&self) -> bool {
        self.restricted
    }

    // The session is the forwarded caller's, never the forwarder's own.
    pub(crate) fn vouch_for(&self, principal: String, session: Option<String>) -> Self {
        Self {
            principal: principal.into(),
            via: Some(self.principal.clone()),
            session: session.map(Into::into),
            held: false,
            restricted: false,
            client: self.client,
            audit: None,
        }
    }

    // A caller the process's holder forwarded: its peer reads `holder`.
    pub(crate) fn held_for(principal: String, session: Option<String>) -> Self {
        Self {
            principal: principal.into(),
            via: Some(std::sync::Arc::from("holder")),
            session: session.map(Into::into),
            held: true,
            restricted: false,
            client: None,
            audit: None,
        }
    }

    /// The authenticated connection peer, including when it vouches for a user.
    pub fn peer(&self) -> &str {
        self.via.as_deref().unwrap_or(&self.principal)
    }

    /// Whether a trusted forwarder vouched for this caller, rather than the
    /// connection having been admitted as it. A forwarded caller's session
    /// is whatever the forwarder sent, or none: a policy that reads a
    /// session's limit decides what a forwarded caller with no session
    /// holds, and [`Server::require_forwarded_session`](crate::Server::require_forwarded_session)
    /// refuses such a call before any policy is asked.
    pub fn forwarded(&self) -> bool {
        self.via.is_some()
    }

    /// Whether the process's holder vouched for this caller: the one at the
    /// other end of its stdin and stdout, on a server that called
    /// [`Server::trust_holder`](crate::Server::trust_holder). Its
    /// [`peer`](Caller::peer) then reads `holder`. False for every other
    /// caller, one a [`trust_forwarder`](crate::Server::trust_forwarder)
    /// peer vouched for included, whatever its peer is named.
    pub fn held(&self) -> bool {
        self.held
    }

    /// The signed-in identity: `key:54a9…`, `user:ada@example.com`.
    pub fn principal(&self) -> &str {
        &self.principal
    }

    /// The session this caller signed in as, when the connection was
    /// admitted under one. A trusted forwarder carries it with the principal;
    /// for a forwarded caller it is the forwarder's word, checked only where
    /// the receiver set [`Server::require_forwarded_session`](crate::Server::require_forwarded_session).
    pub fn session(&self) -> Option<&str> {
        self.session.as_deref()
    }
}

/// Where a method reports how far along it is. Not a parameter, and never
/// part of the answer.
pub struct Progress<T>(Box<dyn FnMut(T)>);

impl<T> Progress<T> {
    pub fn to(sink: impl FnMut(T) + 'static) -> Progress<T> {
        Progress(Box::new(sink))
    }
    pub fn report(&mut self, value: T) {
        (self.0)(value)
    }
}

/// Step aside once, so other calls can run. Works under any executor.
pub fn yield_now() -> impl Future<Output = ()> {
    struct Once(bool);
    impl Future for Once {
        type Output = ();
        fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            if self.0 {
                return std::task::Poll::Ready(());
            }
            self.0 = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    }
    Once(false)
}

/// A place something is served at, and its interface hash: one entry of
/// `_tree`. The hash is `None` when it is not known (a child that cannot
/// be reached now); a bare name, as plexus-rt's server answers, reads as a
/// place with none.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Place {
    pub place: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
}

impl<'de> serde::Deserialize<'de> for Place {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Place, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Either {
            Name(String),
            Place {
                place: String,
                #[serde(default)]
                hash: Option<String>,
            },
        }
        Ok(match Either::deserialize(d)? {
            Either::Name(place) => Place { place, hash: None },
            Either::Place { place, hash } => Place { place, hash },
        })
    }
}
