// A mandatory host receipt must settle before *any* data leaves the call.
use futures::StreamExt;
use plexus::{CallGuard, Caller, Connection, Failure, Raw, Server};
use std::sync::{Arc, Mutex};

#[plexus::activation]
mod demo {
    pub struct Demo;
    roles! { groups read; reader = read; }
    impl Demo {
        #[group(read)]
        pub fn one(&self) -> u32 {
            41
        }
        #[group(read)]
        pub fn many(&self) -> impl futures::Stream<Item = u32> {
            futures::stream::iter([1, 2, 3])
        }
    }
}

struct Limit {
    remaining: usize,
    finished: Arc<Mutex<Vec<String>>>,
}
impl CallGuard for Limit {
    fn before_item(&mut self, _: &Raw) -> Result<(), Failure> {
        if self.remaining == 0 {
            return Err(plexus::fail("unavailable", "receipt unavailable", ()));
        }
        self.remaining -= 1;
        Ok(())
    }
    fn finish(&mut self, error: Option<&Failure>) {
        self.finished
            .lock()
            .unwrap()
            .push(error.unwrap().code.clone());
    }
}
#[tokio::test]
async fn suppress_unreceipted_answers_and_forbid_restricted_forwarding() {
    let finished = Arc::new(Mutex::new(vec![]));
    let copy = finished.clone();
    let mut server = Server::new();
    demo::serve(demo::Demo, &mut server, "demo");
    server.authorize_grants(|_, _, _| true);
    server.trust_forwarder("alice", "demo.one");
    server.guard_calls(move |who, method, registered, _| {
        assert!(who.unwrap().restricted());
        assert!(registered);
        Ok(Some(Box::new(Limit {
            remaining: usize::from(method == "demo.many"),
            finished: copy.clone(),
        })))
    });
    let (near, far) = plexus::pair();
    tokio::spawn(Arc::new(server).serve_as(far, Caller::new("alice").restricted_session()));
    let (conn, driver) = Connection::new(near, None);
    tokio::spawn(driver);
    let forgery = serde_json::json!({"method":"demo.one","principal":"bob"});
    assert_eq!(
        conn.call("_as", forgery).await.unwrap_err().code(),
        Some("forbidden")
    );
    assert_eq!(
        conn.call("demo.one", ()).await.unwrap_err().code(),
        Some("unavailable")
    );
    let mut stream = conn.stream("demo.many", ()).unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().get(), "1");
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code(),
        Some("unavailable")
    );
    assert!(stream.next().await.is_none());
    assert_eq!(*finished.lock().unwrap(), ["unavailable", "unavailable"]);
}

#[tokio::test]
async fn scoped_auditing_preserves_unaudited_protocol_failures() {
    let mut server = Server::new();
    demo::serve(demo::Demo, &mut server, "demo");
    server.audit_calls(|_| Box::new(|_| {}));
    server.audit_filter(|caller, _| caller.is_some_and(Caller::restricted));
    let server = Arc::new(server);
    for who in [
        Caller::new("normal"),
        Caller::new("viewer").restricted_session(),
    ] {
        let restricted = who.restricted();
        let (near, far) = plexus::pair();
        tokio::spawn(server.serve_as(far, who));
        let (conn, driver) = Connection::new(near, None);
        tokio::spawn(driver);
        let err = conn.call("demo.one", ()).await.unwrap_err();
        assert_eq!(err.code(), Some("forbidden"));
        assert_eq!(err.to_string().contains("[trace "), restricted);
    }
}
