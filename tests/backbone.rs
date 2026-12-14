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
    app.configure(|server| {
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
