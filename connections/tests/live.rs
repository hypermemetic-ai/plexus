//! Every way a service is connected, over mutually pinned TLS.
use futures::StreamExt;
use plexus::tls::{Dial, Identity, Listen};
use plexus::{Activations, Connection, Serve, Server};
use plexus_connections::{Control, offer};
use serde_json::{Value, json};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle, time::{sleep, timeout}};

#[plexus::activation]
mod kiln {
    use futures::Stream;
    use plexus::Caller;
    pub struct Kiln(pub u32);
    roles! {
        groups run;
        operator = run;
    }

    impl Kiln {
        #[group(run)]
        pub fn heat(&self, cone: u8) -> impl Stream<Item = u32> {
            let mine = self.0;
            futures::stream::iter(0..20_000).map(move |_| mine + u32::from(cone))
        }
        #[group(run)]
        pub fn who(&self, caller: &Caller) -> (u32, String) {
            (self.0, caller.principal().to_owned())
        }
        #[group(run)]
        pub fn ready(&self) -> bool { true }
    }
    use futures::StreamExt;
}

/// A service at the same place whose `heat` takes another type.
mod other {
    #[plexus::activation]
    pub mod kiln {
        pub struct Kiln;
        impl Kiln {
            pub fn heat(&self, cone: u16) -> u32 { cone.into() }
        }
    }
}

#[plexus::activation]
mod studio {
    pub struct Studio;
    impl Studio {
        pub fn open(&self) -> bool { true }
    }
}

fn key(seed: u8) -> Identity { Identity::from_seed([seed; 32]).unwrap() }
const HOME: u8 = 1;
const ADA: u8 = 2;
const BOB: u8 = 3;

struct Home { url: String, dial_in: String }

async fn home() -> Home {
    let roots = Activations::default();
    roots.insert(studio::Studio).unwrap();
    let control = Control::new(roots.clone(), key(HOME));
    roots.insert(control.activation()).unwrap();
    let mut server = roots.server();
    let ada = key(ADA).principal().to_owned();
    server.authorize_grants(move |who, _, roles| who.principal() == ada && roles.contains(&"operator"));
    let listen = Listen::new(&key(HOME), [key(ADA).principal(), key(BOB).principal()]).unwrap();
    let addr = listen.spawn("127.0.0.1:0".parse().unwrap(), Arc::new(server)).await.unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dial_in = format!("wss://{}/", tcp.local_addr().unwrap());
    tokio::spawn(async move { control.dial_in(tcp).await });
    Home { url: format!("wss://{addr}/"), dial_in }
}

async fn client(home: &Home, who: u8) -> Connection {
    let (channel, _) = Dial::new(&key(who), key(HOME).principal()).unwrap().connect(&home.url).await.unwrap();
    let (conn, driver) = Connection::new(channel, None);
    tokio::spawn(driver);
    conn
}

/// A kiln that lets Ada in, and lets home speak for its callers.
fn kiln_server(n: u32) -> Arc<Server> {
    let mut server = Server::new();
    kiln::Kiln(n).serve(&mut server, "kiln");
    let ada = key(ADA).principal().to_owned();
    server.authorize_grants(move |who, _, _| who.principal() == ada);
    for method in ["kiln.heat", "kiln.who", "kiln.ready"] {
        server.trust_forwarder(key(HOME).principal(), method);
    }
    Arc::new(server)
}

async fn listening(seed: u8, server: Arc<Server>) -> String {
    let listen = Listen::new(&key(seed), [key(HOME).principal()]).unwrap();
    format!("wss://{}/", listen.spawn("127.0.0.1:0".parse().unwrap(), server).await.unwrap())
}

fn dial_in(seed: u8, home: &Home, server: Arc<Server>) -> JoinHandle<()> {
    tokio::spawn(offer(&key(seed), &home.dial_in, key(HOME).principal(), server).unwrap())
}

async fn call(c: &Connection, method: &str, params: Value) -> Result<Value, String> {
    match c.call(method, params).await {
        Ok(raw) => Ok(serde_json::from_str(raw.get()).unwrap()),
        Err(e) => Err(e.code().unwrap_or("closed").to_owned()),
    }
}
async fn until<F: Future<Output = bool>>(what: &str, mut f: impl FnMut() -> F) {
    let end = tokio::time::Instant::now() + Duration::from_secs(8);
    while !f().await {
        assert!(tokio::time::Instant::now() < end, "never: {what}");
        sleep(Duration::from_millis(20)).await;
    }
}
fn interface() -> Value {
    let mut ir: Value = serde_json::from_str(kiln::IR).unwrap();
    let methods = ir["methods"].as_array_mut().unwrap();
    methods.retain(|m| m["name"] == "heat" || m["name"] == "who");
    let o = ir.as_object_mut().unwrap();
    o.remove("hash");
    o.remove("roles");
    ir
}
fn accept(seed: u8) -> Value {
    json!({"name":"kiln","key":key(seed).principal(),"interface":interface()})
}
async fn tree(c: &Connection) -> String { c.call("_tree", ()).await.unwrap().get().to_owned() }

#[tokio::test]
async fn a_kiln_is_connected_and_decides_each_caller_itself() {
    let home = home().await;
    let (ada, bob) = (client(&home, ADA).await, client(&home, BOB).await);
    let url = listening(10, kiln_server(100)).await;
    let params = json!({"name":"kiln","url":url,"key":key(10).principal(),"interface":interface()});
    assert_eq!(call(&bob, "connections.connect", params.clone()).await.unwrap_err(), "forbidden");
    assert!(!tree(&ada).await.contains("kiln"));
    call(&ada, "connections.connect", params.clone()).await.unwrap();
    assert!(tree(&ada).await.contains(kiln::HASH));
    assert_eq!(call(&ada, "kiln.who", json!({})).await.unwrap(), json!([100, key(ADA).principal()]));
    assert_eq!(call(&bob, "kiln.who", json!({})).await.unwrap_err(), "forbidden");
    assert_eq!(call(&ada, "connections.connect", params).await.unwrap_err(), "taken");
    call(&ada, "connections.remove", json!({"name":"kiln"})).await.unwrap();
    assert_eq!(call(&ada, "kiln.who", json!({})).await.unwrap_err(), "not-found");
}

#[tokio::test]
async fn a_refused_connect_dials_nothing() {
    let home = home().await;
    let bob = client(&home, BOB).await;
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("wss://{}/", tcp.local_addr().unwrap());
    let params = json!({"name":"kiln","url":url,"key":key(10).principal()});
    assert_eq!(call(&bob, "connections.connect", params).await.unwrap_err(), "forbidden");
    assert!(timeout(Duration::from_millis(150), tcp.accept()).await.is_err());
}

#[tokio::test]
async fn the_wrong_service_adds_no_name() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    let url = listening(10, kiln_server(1)).await;
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = format!("wss://{}/", silent.local_addr().unwrap());
    let mut differs = Server::new();
    other::kiln::Kiln.serve(&mut differs, "kiln");
    let differs = listening(11, Arc::new(differs)).await;
    for (url, seed, at, code) in [
        (&url, 12, "kiln", "unreachable"),
        (&url, 10, "oven", "unreachable"),
        (&silent, 10, "kiln", "unreachable"),
        (&differs, 11, "kiln", "does-not-fit"),
        (&url, 10, "kiln._ir", "invalid"),
    ] {
        let params = json!({"name":"kiln","url":url,"key":key(seed).principal(),"at":at,"interface":interface()});
        assert_eq!(call(&ada, "connections.connect", params).await.unwrap_err(), code);
        assert!(!tree(&ada).await.contains("kiln"));
    }
}

#[tokio::test]
async fn a_replaced_kiln_finishes_the_stream_it_had_open() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    let (first, second) = (listening(10, kiln_server(100)).await, listening(11, kiln_server(200)).await);
    call(&ada, "connections.connect", json!({"name":"kiln","url":first,"key":key(10).principal()})).await.unwrap();
    let mut open = ada.stream("kiln.heat", json!({"cone":6})).unwrap();
    assert_eq!(open.next().await.unwrap().unwrap().get(), "106");
    call(&ada, "connections.replace", json!({"name":"kiln","url":second,"key":key(11).principal()})).await.unwrap();
    assert_eq!(call(&ada, "kiln.who", json!({})).await.unwrap()[0], 200);
    let mut rest = 1;
    while let Some(item) = open.next().await {
        assert_eq!(item.unwrap().get(), "106");
        rest += 1;
    }
    // More than the 4096 items a caller lets the kiln make ahead.
    assert_eq!(rest, 20_000);
}

#[tokio::test]
async fn the_authors_own_activations_cannot_be_changed() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    let url = listening(10, kiln_server(1)).await;
    for name in ["studio", "connections"] {
        let params = json!({"name":name,"url":url,"key":key(10).principal(),"at":"kiln"});
        assert_eq!(call(&ada, "connections.replace", params.clone()).await.unwrap_err(), "not-managed");
        assert_eq!(call(&ada, "connections.connect", params).await.unwrap_err(), "taken");
        assert_eq!(call(&ada, "connections.remove", json!({"name":name})).await.unwrap_err(), "not-managed");
    }
    assert_eq!(call(&ada, "studio.open", json!({})).await.unwrap(), true);
}

#[tokio::test]
async fn a_worker_dials_in_goes_and_comes_back() {
    let home = home().await;
    let (ada, bob) = (client(&home, ADA).await, client(&home, BOB).await);
    assert_eq!(call(&bob, "connections.accept", accept(20)).await.unwrap_err(), "forbidden");
    call(&ada, "connections.accept", accept(20)).await.unwrap();
    assert_eq!(call(&ada, "kiln.who", json!({})).await.unwrap_err(), "unavailable");
    // It serves `ready` too, which the interface doesn't ask for.
    let worker = dial_in(20, &home, kiln_server(300));
    until("bound", || async { call(&ada, "kiln.who", json!({})).await.is_ok() }).await;
    assert_eq!(call(&ada, "kiln.who", json!({})).await.unwrap(), json!([300, key(ADA).principal()]));
    assert_eq!(call(&bob, "kiln.who", json!({})).await.unwrap_err(), "forbidden");
    let mut open = ada.stream("kiln.heat", json!({"cone":1})).unwrap();
    assert_eq!(open.next().await.unwrap().unwrap().get(), "301");
    worker.abort();
    until("gone", || async { call(&ada, "kiln.who", json!({})).await == Err("unavailable".into()) }).await;
    let _worker = dial_in(20, &home, kiln_server(301));
    until("back", || async { call(&ada, "kiln.who", json!({})).await.is_ok_and(|v| v[0] == 301) }).await;
}

#[tokio::test]
async fn a_worker_that_does_not_fit_is_named_and_not_bound_until_it_does() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    call(&ada, "connections.accept", accept(20)).await.unwrap();
    let mut wrong = Server::new();
    other::kiln::Kiln.serve(&mut wrong, "kiln");
    let worker = dial_in(20, &home, Arc::new(wrong));
    until("refused", || async {
        let said = call(&ada, "connections.list", json!({})).await.unwrap().to_string();
        said.contains("heat differs") && said.contains("who is missing")
    }).await;
    assert_eq!(call(&ada, "kiln.heat", json!({"cone":1})).await.unwrap_err(), "unavailable");
    worker.abort();
    let _worker = dial_in(20, &home, kiln_server(5));
    until("fits now", || async { call(&ada, "kiln.who", json!({})).await.is_ok() }).await;
}

#[tokio::test]
async fn only_an_accepted_key_dials_in_and_it_reaches_nothing() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    let shake = |seed: u8| {
        let dial = Dial::new(&key(seed), key(HOME).principal()).unwrap();
        let url = home.dial_in.clone();
        async move {
            let (channel, pin) = dial.connect(&url).await?;
            plexus::peer::connect(channel, plexus::peer::Side::Dial, plexus::Caller::new(pin), kiln_server(1), "plexus-connections/1").await
        }
    };
    assert!(shake(20).await.is_err());
    call(&ada, "connections.accept", accept(20)).await.unwrap();
    assert!(shake(21).await.is_err());
    let (up, driver) = shake(20).await.unwrap();
    tokio::spawn(driver);
    for method in ["studio.open", "connections.list", "kiln.who"] {
        assert_eq!(call(&up, method, json!({})).await.unwrap_err(), "not-found");
    }
    call(&ada, "connections.remove", json!({"name":"kiln"})).await.unwrap();
    until("let go", || async { call(&up, "studio.open", json!({})).await == Err("closed".into()) }).await;
    assert!(shake(20).await.is_err());
}

#[tokio::test]
async fn an_interface_that_checks_nothing_or_a_key_used_twice_is_refused() {
    let home = home().await;
    let ada = client(&home, ADA).await;
    let mut empty = accept(20);
    empty["interface"]["methods"] = json!([]);
    assert_eq!(call(&ada, "connections.accept", empty).await.unwrap_err(), "invalid");
    call(&ada, "connections.accept", accept(20)).await.unwrap();
    let mut again = accept(20);
    again["name"] = json!("glaze");
    assert_eq!(call(&ada, "connections.accept", again).await.unwrap_err(), "taken");
}
