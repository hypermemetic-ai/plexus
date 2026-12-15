use ed25519_dalek::SigningKey;
use plexus::Caller;
use plexus_permissions::registration::{HostProof, Registry};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[test]
fn scope_expiry_collisions_and_detach() {
    let live = Arc::new(AtomicBool::new(true));
    let admin = live.clone();
    let reg = Registry::new(
        |c, g| c.principal() == "admin" && g == "team",
        move |a, _| a == "admin" && admin.load(Ordering::SeqCst),
    );
    let owner = Caller::new("admin");
    let agent = Caller::new(format!("key:{}", "ab".repeat(32)));
    let grant = reg
        .allow(&owner, "team", agent.principal(), 2, 300)
        .unwrap()
        .grant;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let sign = |n: u8, name: &str, end| {
        HostProof::sign(
            "team".into(),
            grant.clone(),
            agent.principal().into(),
            name.into(),
            end,
            &SigningKey::from_bytes(&[n; 32]),
        )
        .unwrap()
    };
    let proof = sign(1, "studio", now + 30);
    for altered in [
        HostProof {
            name: "other".into(),
            ..proof.clone()
        },
        HostProof {
            group: "other".into(),
            ..proof.clone()
        },
        sign(1, "studio", now - 1),
    ] {
        assert!(reg.add(&agent, &altered).is_err());
    }
    assert!(reg.add(&owner, &proof).is_err());
    assert!(
        reg.add(&agent.clone().with_session("limited"), &proof)
            .is_err()
    );
    let host = reg.add(&agent, &proof).unwrap();
    assert_eq!(
        reg.generation("team", &host.key).unwrap().as_deref(),
        Some(proof.grant.as_str())
    );
    assert!(reg.add(&agent, &sign(2, "studio", now + 30)).is_err());
    assert_eq!(reg.status(&agent, "team").unwrap()[0].remaining, 1);
    live.store(false, Ordering::SeqCst);
    assert!(reg.add(&agent, &sign(2, "lab", now + 30)).is_err());
    live.store(true, Ordering::SeqCst);
    assert!(reg.detach(&agent, "team", &host.key).is_err());
    assert!(
        reg.detach_generation(&owner, "team", &host.key, "previous")
            .is_err()
    );
    assert_eq!(reg.status(&agent, "team").unwrap()[0].remaining, 1);
    assert_eq!(
        reg.generation("team", &host.key).unwrap(),
        Some(proof.grant.clone())
    );
    reg.detach_generation(&owner, "team", &host.key, &proof.grant)
        .unwrap();
    assert!(reg.generation("team", &host.key).unwrap().is_none());
    assert!(reg.add(&agent, &proof).is_err());
    assert!(reg.hosts("team").unwrap().is_empty());
}
