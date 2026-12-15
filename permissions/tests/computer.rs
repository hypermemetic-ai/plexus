use ed25519_dalek::SigningKey;
use plexus::Caller;
use plexus_permissions::{computer::*, registration::Registry};
use serde_json::json;

#[test]
fn signed_renewal_requires_original_request_and_issuer() {
    let key = SigningKey::from_bytes(&[1; 32]);
    let issuer = format!("key:{}", hex::encode(key.verifying_key().as_bytes()));
    let permit = Permit {
        group: "studio".into(),
        generation: "paired:2".into(),
        host: "host".into(),
        user: "user".into(),
        browser: "browser".into(),
        revision: 2,
        operations: ["desktop.view".into()].into(),
    };
    let nonce = "a".repeat(64);
    let ticket = || Delegation::issue(&key, permit.clone(), nonce.clone()).unwrap();
    assert_eq!(
        ticket()
            .check(&issuer, nonce.clone(), "host", "user", "browser")
            .unwrap(),
        permit
    );
    for (signer, n, h, u, b) in [
        ("untrusted", nonce.clone(), "host", "user", "browser"),
        (issuer.as_str(), "b".repeat(64), "host", "user", "browser"),
        (&issuer, nonce.clone(), "other", "user", "browser"),
        (&issuer, nonce.clone(), "host", "other", "browser"),
        (&issuer, nonce.clone(), "host", "user", "other"),
    ] {
        assert!(ticket().check(signer, n, h, u, b).is_err())
    }
    for (field, value) in [
        ("group", json!("other")),
        ("generation", json!("paired:3")),
        ("revision", json!(3)),
        ("operations", json!(["desktop.control"])),
    ] {
        let mut v = json!(ticket());
        v["permit"][field] = value;
        assert!(
            serde_json::from_value::<Delegation>(v)
                .unwrap()
                .check(&issuer, nonce.clone(), "host", "user", "browser")
                .is_err()
        );
    }
}
#[test]
fn import_is_idempotent_and_forgotten_generation_stays_retired() {
    let registry = Registry::new(|_, _| true, |_, _| true);
    let pin = format!("key:{}", "ab".repeat(32));
    let import = |n| registry.paired("studio", "owner", &pin, "desk", n);
    let generation = import(7).unwrap();
    assert_eq!(import(7).unwrap(), generation);
    assert!(
        registry
            .detach(&Caller::new("owner"), "studio", &pin)
            .is_err()
    );
    registry.retire_paired("studio", &pin, &generation).unwrap();
    assert!(import(7).is_err());
    assert_ne!(import(8).unwrap(), generation);
    assert!(import(7).is_err());
    assert_eq!(
        registry.generation("studio", &pin).unwrap().unwrap(),
        "paired:8"
    );
}
#[test]
fn legacy_chat_never_gains_terminal_or_desktop() {
    let mut p:Policy=serde_json::from_value(json!({"revision":1,"generation":"old","cap":true,"actors":["app:menger","agent:inbox","user","browser","host"]})).unwrap();
    assert!(p.permits("chat", "user", "browser", "host"));
    assert!(!p.permits("chat", "host", "browser", "host"));
    for op in &OPERATIONS[1..] {
        assert!(!p.permits(op, "user", "browser", "host"))
    }
    p.forget("browser");
    assert!(!p.permits("chat", "user", "browser", "host"));
}
