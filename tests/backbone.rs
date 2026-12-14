use kiln::Kiln;
use plexus::{PeerDependency, activations};
use serde_json::json;
use studio::Studio;

#[plexus::activation]
mod kiln {
    use plexus::Caller;
    pub struct Kiln(pub u32);
    roles! { groups firing; worker = firing; }
    impl Kiln {
        #[group(firing)]
        pub fn fire(&self, degrees: u32, caller: &Caller) -> u32 {
            assert_eq!(caller.principal(), "activation:studio");
            degrees + self.0
        }
    }
}

#[plexus::activation]
mod studio {
    use super::Kiln;
    use plexus::Peer;
    pub struct Studio;
    impl Studio {
        pub async fn fire(&self, kiln: Peer<Kiln>, degrees: u32) -> Result<u32, String> {
            kiln.fire(degrees).await.map_err(|e| e.to_string())
        }
    }
}

#[tokio::test]
async fn automatic_peer_tracks_the_group_and_uses_host_policy() {
    let app = plexus::main(activations![Studio, Kiln(1)]);
    let roots = app.activations();
    assert_eq!(
        roots.peer_requirements()["studio"],
        &[PeerDependency::of::<Kiln>()]
    );
    app.grant_peer::<Kiln>("studio", |call| {
        if call.method != "kiln.fire" {
            return Err(plexus::fail("forbidden", "only fire is granted", ()));
        }
        Ok(plexus::PeerLease::until(std::future::pending()))
    })
    .configure(|server| {
        server.authorize_grants(|caller, _, _| caller.principal() == "activation:studio")
    })
    .with_listener(move |host| async move {
        let (a, b) = plexus::pair();
        tokio::spawn(host.serve_as(b, plexus::Caller::new("user:rae")));
        let (client, driver) = plexus::Connection::new(a, None);
        tokio::spawn(driver);
        let fire = || client.call("studio.fire", json!({"degrees":800}));
        assert!(
            client
                .call("kiln.fire", json!({"degrees":800}))
                .await
                .is_err()
        );
        assert_eq!(fire().await.unwrap().get(), "801");
        roots.replace(Kiln(2))?;
        assert_eq!(fire().await.unwrap().get(), "802");
        roots.remove("kiln")?;
        assert!(fire().await.is_err());
        roots.insert(plexus::namespace("kiln", Studio))?;
        assert!(fire().await.is_err());
        roots.replace(Kiln(3))?;
        assert_eq!(fire().await.unwrap().get(), "803");
        Ok(())
    })
    .run_async()
    .await
    .unwrap()
}

#[tokio::test]
async fn unresolved_requirements_stop_before_listening() {
    let err = plexus::main([Studio])
        .with_listener(|_| async { panic!() })
        .run_async()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("kiln"));
}

#[tokio::test]
async fn automatic_peers_cannot_skip_application_guards() {
    plexus::main(activations![Studio, Kiln(1)])
        .grant_peer::<Kiln>("studio", |call| {
            if call.method != "kiln.fire" {
                return Err(plexus::fail("forbidden", "only fire is granted", ()));
            }
            Ok(plexus::PeerLease::until(std::future::pending()))
        })
        .configure(|host| {
            host.authorize_grants(|_, _, _| true);
            host.guard_descendants("kiln", &[], |_| async {
                Err(plexus::fail("closed", "guard refused", ()))
            });
        })
        .with_listener(|host| async move {
            let (a, b) = plexus::pair();
            tokio::spawn(host.serve(b));
            let (client, driver) = plexus::Connection::new(a, None);
            tokio::spawn(driver);
            let err = client
                .call("studio.fire", json!({"degrees":800}))
                .await
                .unwrap_err();
            assert!(format!("{err:?}").contains("guard refused"), "{err:?}");
            Ok(())
        })
        .run_async()
        .await
        .unwrap()
}

#[tokio::test]
async fn declaration_is_not_authority_and_extra_or_duplicate_grants_are_errors() {
    let app = || plexus::main(activations![Studio, Kiln(1)]);
    let allow = |_: &plexus::PeerCall<'_>| Ok(plexus::PeerLease::until(std::future::pending()));
    for invalid in [
        app(),
        app().grant_peer::<Kiln>("unknown", allow),
        app()
            .grant_peer::<Kiln>("studio", allow)
            .grant_peer::<Kiln>("studio", allow),
        app()
            .grant_peer::<Kiln>("studio", allow)
            .grant_peer::<Studio>("kiln", allow),
    ] {
        let error = invalid
            .with_listener(|_| async { panic!("listener was reached") })
            .run_async()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("peer grant"), "{error}");
    }
}

#[tokio::test]
async fn service_replacement_cannot_inherit_the_binding() {
    let app = plexus::main(activations![Studio, Kiln(1)]);
    let roots = app.activations();
    app.grant_peer::<Kiln>("studio", |call| {
        assert_eq!(call.method, "kiln.fire");
        Ok(plexus::PeerLease::until(std::future::pending()))
    })
    .configure(|host| host.authorize_grants(|_, _, _| true))
    .with_listener(move |server| async move {
        let (a, b) = plexus::pair();
        tokio::spawn(server.serve_as(b, plexus::Caller::new("user:ada")));
        let (client, driver) = plexus::Connection::new(a, None);
        tokio::spawn(driver);
        let fire = || client.call("studio.fire", json!({"degrees":10}));
        assert_eq!(fire().await.unwrap().get(), "11");
        roots.replace(Studio)?;
        assert!(fire().await.is_err());
        Ok(())
    })
    .run_async()
    .await
    .unwrap()
}

#[plexus::activation]
mod holder {
    use super::Kiln;
    use plexus::Peer;
    use std::sync::{Arc, Mutex};
    pub struct Holder(pub Arc<Mutex<Option<Peer<Kiln>>>>);
    impl Holder {
        pub fn save(&self, kiln: Peer<Kiln>) -> bool {
            *self.0.lock().unwrap() = Some(kiln);
            true
        }
    }
}

#[tokio::test]
async fn a_saved_peer_cannot_outlive_its_parent_invocation() {
    let saved = std::sync::Arc::default();
    let holder = holder::Holder(std::sync::Arc::clone(&saved));
    plexus::main(activations![holder, Kiln(1)])
        .grant_peer::<Kiln>("holder", |_| {
            panic!("expired clients must never reach policy")
        })
        .with_listener(move |host| async move {
            let (a, b) = plexus::pair();
            tokio::spawn(host.serve_as(b, plexus::Caller::new("user:rae")));
            let (client, driver) = plexus::Connection::new(a, None);
            tokio::spawn(driver);
            client.call("holder.save", ()).await.unwrap();
            let kiln = saved.lock().unwrap().take().unwrap();
            assert_eq!(kiln.fire(1).await.unwrap_err().code(), Some("forbidden"));
            Ok(())
        })
        .run_async()
        .await
        .unwrap();
}
