use ed25519_dalek::SigningKey;
use plexus::Caller;
use plexus_permissions::{computer::*, registration::Registry};
use serde_json::json;

#[test]
fn signed_renewal_requires_original_request_and_issuer() {
    let key = SigningKey::from_bytes(&[1; 32]);
    let issuer = format!("key:{}", hex::encode(key.verifying_key().as_bytes()));
    let permit = Permit {
        harness_history: false,
        computer_peers: Default::default(),
        provider_peers: Default::default(),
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
        ("provider_peers", json!({"third":"paired:5"})),
        ("computer_peers", json!({"third":"paired:5"})),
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

fn grant(policy: &mut Policy, op: &str) {
    for actor in [
        "cap",
        "ada",
        "key:browser",
        "host",
        "app:menger",
        service(op).unwrap(),
    ] {
        policy.set(op, actor, true).unwrap();
    }
}
fn permit(ops: &[&str]) -> Permit {
    Permit {
        harness_history: false,
        computer_peers: Default::default(),
        provider_peers: Default::default(),
        group: "studio".into(),
        generation: "first".into(),
        host: "host".into(),
        user: "ada".into(),
        browser: "key:browser".into(),
        revision: 1,
        operations: ops.iter().map(|x| x.to_string()).collect(),
    }
}

#[test]
fn a_session_tracks_its_own_actors_even_across_a_rapid_restore() {
    let mut policy = Policy {
        generation: "first".into(),
        ..Default::default()
    };
    grant(&mut policy, "terminal.write");
    assert!(
        policy
            .operations_for("ada", "key:browser", "host")
            .is_empty()
    );
    grant(&mut policy, "terminal.read");
    let session = permit(&["terminal.read", "terminal.write"]);
    let stamp = |p: &Policy| p.stamp("ada", "key:browser", "host", &session.operations);
    let mut next = policy.clone();
    assert!(!next.set("terminal.read", "ada", true).unwrap());
    assert_eq!(next, policy);
    grant(&mut next, "desktop.view");
    next.set("terminal.read", "bea", true).unwrap();
    assert_eq!(stamp(&policy), stamp(&next));
    assert!(session.still_valid(&policy, &next));
    let mut other = next.clone();
    other.generation = "second".into();
    assert!(!session.still_valid(&policy, &other));
    for op in ["terminal.read", "terminal.write"] {
        for actor in [
            "cap",
            "ada",
            "key:browser",
            "host",
            "app:menger",
            "service:terminal",
        ] {
            let mut changed = next.clone();
            changed.set(op, actor, false).unwrap();
            assert!(!session.still_valid(&policy, &changed));
            changed.set(op, actor, true).unwrap();
            assert_eq!(
                changed.operations_for("ada", "key:browser", "host"),
                next.operations_for("ada", "key:browser", "host")
            );
            assert!(stamp(&changed) > stamp(&next));
            assert!(!session.still_valid(&policy, &changed));
            assert!(session.still_valid(&changed, &changed));
        }
    }
    next.forget("key:browser");
    assert!(!session.still_valid(&policy, &next));
    assert!(next.operations_for("ada", "key:browser", "host").is_empty());
    assert!(next.set("unknown", "ada", true).is_err());
}

#[test]
fn management_needs_a_separate_issuer_roster_and_both_terminal_grants() {
    let mut both = permit(&["terminal.read", "terminal.write"]);
    both.computer_peers.insert("peer".into(), "paired:8".into());
    let mut only_read = permit(&["terminal.read"]);
    let mut only_write = permit(&["terminal.write"]);
    let mut owner = both.clone();
    for p in [&mut owner, &mut only_read, &mut only_write] {
        p.provider_peers.insert("peer".into(), "paired:8".into());
    }
    for op in ["links", "offer", "accept", "withdraw", "_hash", "_ir"] {
        let method = format!("provisioning.{op}");
        for denied in [&only_read, &only_write, &both] {
            assert!(!denied.allows_method(&method, None))
        }
        assert!(owner.allows_method(&method, None));
    }
    assert!(!owner.allows_method("provisioning.export", None));
    both.provider_peers.insert("peer".into(), "paired:9".into());
    assert_ne!(
        roster_hash(&both.provider_peers),
        roster_hash(&owner.provider_peers)
    );
}

#[test]
fn operations_are_exact_and_input_needs_both_grants() {
    let read = permit(&["terminal.read"]);
    let write = permit(&["terminal.write"]);
    let both = permit(&["terminal.read", "terminal.write"]);
    for action in [
        "catalog", "start", "send", "answer", "write", "type", "attach", "resize", "stop",
    ] {
        let name = format!("dispatch.{action}");
        assert!(!read.allows_method(&name, None));
        assert!(!write.allows_method(&name, None));
        assert!(both.allows_method(&name, None));
    }
    for name in [
        "dispatch.sessions",
        "dispatch.events",
        "dispatch.messages",
        "dispatch.watch",
        "dispatch.screen",
        "dispatch._hash",
    ] {
        assert!(read.allows_method(name, None));
        assert!(!write.allows_method(name, None));
    }
    let view = permit(&["desktop.view"]);
    let full = permit(&["desktop.view", "desktop.control"]);
    let mode = |m| plexus::raw(&json!({"mode":m})).unwrap();
    assert!(view.allows_method("desktop.open", Some(&mode("view"))));
    assert!(!view.allows_method("desktop.open", Some(&mode("control"))));
    assert!(full.allows_method("desktop.open", Some(&mode("control"))));
    assert!(!full.allows_method("desktop.open", Some(&mode("unknown"))));
    assert!(!full.allows_method("desktop.open", None));
    for name in [
        "desktop.keyboard",
        "desktop.activate",
        "desktop.pointer",
        "desktop.type",
        "desktop.supervise",
    ] {
        assert!(!view.allows_method(name, None));
        assert!(full.allows_method(name, None));
    }
    for name in [
        "desktop.snapshot",
        "turn.issue",
        "rtc.open",
        "transfer.available",
        "transfer.receive",
    ] {
        assert!(view.allows_method(name, None));
        assert!(!both.allows_method(name, None));
    }
    for name in [
        "desktop.new",
        "dispatch.unknown",
        "echo.say",
        "transfer.upload",
        "transfer.receive.extra",
        "rtc.new",
        "turn.new",
        "other._hash",
        "other._ir",
        "computer.admin",
    ] {
        assert!(!permit(&OPERATIONS).allows_method(name, None), "{name}");
    }
    assert!(!permit(&[]).allows_method("computer.access", None));
    let diagnostic = permit(&["echo"]);
    assert!(diagnostic.allows_method("echo.say", None));
    assert!(!diagnostic.allows_method("echo.start", None));
    assert!(!diagnostic.allows_method("dispatch.start", None));
    assert!(Policy::default().set("echo", "cap", true).is_err());
}

#[test]
fn workload_requires_its_own_live_browser_identity_and_route() {
    use plexus::{PeerCall, Route};
    let user = Caller::new("key:browser");
    let scope = permit(&["terminal.read"]);
    let (wire, _) = plexus::pair();
    let wire = wire.with_private_mls("key:browser", "host", "studio", "terminal.read", "s");
    let mut call = PeerCall {
        origin: Some(&user),
        ingress: wire.route(),
        egress: None,
        services: &[],
        method: "dispatch.watch",
        destination: "dispatch",
        params: None,
        input: false,
    };
    assert!(scope.admits(&call, "terminal.read", "s"));
    assert!(!scope.admits(&call, "terminal.read", "old"));
    assert!(!scope.admits(&call, "desktop.view", "s"));
    call.egress = Some(wire.route());
    assert!(!scope.admits(&call, "terminal.read", "s"));
    call.egress = None;
    let other = Caller::new("key:other");
    call.origin = Some(&other);
    assert!(!scope.admits(&call, "terminal.read", "s"));
    call.origin = Some(&user);
    for ingress in [
        Route::Unverified,
        Route::Local,
        Route::MutualTls {
            peer: "key:browser".into(),
        },
        Route::GroupMls {
            peer: "key:browser".into(),
        },
    ] {
        let changed = PeerCall {
            ingress: &ingress,
            ..call
        };
        assert!(!scope.admits(&changed, "terminal.read", "s"));
    }
}

#[test]
fn only_dispatch_calls_get_terminal_grants_and_receipts() {
    use plexus::{PeerCall, Route};
    use plexus_permissions::receipt::classify;

    let user = Caller::new("key:browser");
    let reader = permit(&["terminal.read", "desktop.view"]);
    let writer = permit(&["terminal.read", "terminal.write", "desktop.view"]);
    for workload in ["paired", "terminal.read", "desktop.view"] {
        let ingress = Route::PrivateMls {
            peer: "key:browser".into(),
            host: "host".into(),
            group: "studio".into(),
            workload: workload.into(),
            session: "s".into(),
        };
        for (method, write) in [
            ("sessions", false),
            ("events", false),
            ("messages", false),
            ("screen", false),
            ("watch", false),
            ("_ir", false),
            ("_hash", false),
            ("catalog", true),
            ("start", true),
            ("send", true),
            ("write", true),
            ("attach", true),
            ("stop", true),
            ("resize", true),
            ("type", true),
        ] {
            let name = format!("dispatch.{method}");
            let old = format!("locus.{method}");
            assert!(!writer.allows_method(&old, None), "{old}");
            assert_eq!(classify(&old, false), None, "{old}");
            let op = if write {
                "terminal.write"
            } else {
                "terminal.read"
            };
            assert_eq!(
                classify(&name, false),
                Some((op, write && method != "catalog"))
            );
            for input in [false, true] {
                let call = PeerCall {
                    origin: Some(&user),
                    ingress: &ingress,
                    egress: None,
                    services: &[],
                    method: &name,
                    destination: "dispatch",
                    params: None,
                    input,
                };
                let allowed = workload != "desktop.view" && input == (method == "type");
                let retired = PeerCall {
                    method: &old,
                    destination: "locus",
                    ..call
                };
                assert!(!writer.admits(&retired, workload, "s"), "{old}");
                assert_eq!(
                    reader.admits(&call, workload, "s"),
                    allowed && !write,
                    "{name}"
                );
                assert_eq!(writer.admits(&call, workload, "s"), allowed, "{name}");
            }
        }
    }
    for name in [
        "locus.unknown",
        "dispatch.unknown",
        "dispatch.write.extra",
        "locus2.start",
    ] {
        assert!(!permit(&OPERATIONS).allows_method(name, None));
        assert_eq!(classify(name, false), None);
    }
}

#[test]
fn private_history_requires_a_signed_owner_grant() {
    let key = SigningKey::from_bytes(&[21; 32]);
    let issuer = format!("key:{}", hex::encode(key.verifying_key().as_bytes()));
    let nonce = "dc".repeat(32);
    let check = |value| {
        serde_json::from_value::<Delegation>(value).unwrap().check(
            &issuer,
            nonce.clone(),
            "host",
            "ada",
            "key:browser",
        )
    };
    for owner in [false, true] {
        let mut p = permit(&["terminal.read", "terminal.write"]);
        p.harness_history = owner;
        let mut wire = json!(Delegation::issue(&key, p.clone(), nonce.clone()).unwrap());
        // Existing delegations omit the grant and must stay ordinary writers.
        assert_eq!(
            wire["permit"].get("harness_history"),
            owner.then_some(&json!(true))
        );
        let checked = check(wire.clone()).unwrap();
        assert_eq!(checked, p);
        assert!(checked.allows_method("dispatch.start", None));
        for name in [
            "dispatch.history",
            "dispatch.conversation",
            "dispatch.threads",
            "dispatch.thread",
            "dispatch.delivery",
            "dispatch.adopt",
            "dispatch.assign",
            "dispatch.submit",
            "dispatch.replicate",
        ] {
            assert_eq!(checked.allows_method(name, None), owner);
        }
        wire["permit"]["harness_history"] = json!(!owner);
        assert!(check(wire).is_err(), "unsigned ownership change");
    }
}

#[test]
fn history_and_continuation_require_the_owners_terminal_route() {
    use plexus::{PeerCall, Route};
    use plexus_permissions::receipt::classify;

    let caller = Caller::new("key:browser");
    let other = Caller::new("key:other");
    // A caller-supplied claim must not grant authority on a shared terminal.
    let params = plexus::raw(&json!({"harness_history":true,"canReadHistory":true})).unwrap();
    let mut p = permit(&[]);
    p.provider_peers.insert("peer".into(), "paired:1".into());
    for (name, audit) in [
        ("dispatch.history", false),
        ("dispatch.conversation", false),
        ("dispatch.threads", false),
        ("dispatch.thread", false),
        ("dispatch.delivery", false),
        ("dispatch.adopt", true),
        ("dispatch.assign", true),
        ("dispatch.submit", true),
        ("dispatch.replicate", true),
        ("dispatch.answer", true),
    ] {
        let operation = if audit {
            "terminal.write"
        } else {
            "terminal.read"
        };
        assert_eq!(classify(name, false), Some((operation, audit)));
        for workload in ["paired", "terminal.read", "desktop.view", "chat"] {
            let route = Route::PrivateMls {
                peer: "key:browser".into(),
                host: "host".into(),
                group: "studio".into(),
                workload: workload.into(),
                session: "live".into(),
            };
            let call = PeerCall {
                origin: Some(&caller),
                ingress: &route,
                egress: None,
                services: &[],
                method: name,
                destination: "dispatch",
                params: Some(&params),
                input: false,
            };
            for mask in 0..(1 << OPERATIONS.len()) {
                p.operations = OPERATIONS
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1 << i) != 0)
                    .map(|(_, op)| op.to_string())
                    .collect();
                for owner in [false, true] {
                    p.harness_history = owner;
                    let allow = (owner || name == "dispatch.answer")
                        && p.operations.contains("terminal.read")
                        && (p.operations.contains("terminal.write")
                            || (!audit && p.operations.contains("terminal.history")))
                        && matches!(workload, "paired" | "terminal.read");
                    let admits = |c: &PeerCall<'_>| p.admits(c, workload, "live");
                    assert_eq!(admits(&call), allow, "{name} {workload} {mask} {owner}");
                    assert!(!p.admits(&call, workload, "expired"));
                    let different = if workload == "paired" {
                        "terminal.read"
                    } else {
                        "paired"
                    };
                    assert!(!p.admits(&call, different, "live"));
                    assert!(!admits(&PeerCall {
                        origin: Some(&other),
                        ..call
                    }));
                    assert!(!admits(&PeerCall {
                        input: true,
                        ..call
                    }));
                    assert!(!admits(&PeerCall {
                        egress: Some(&route),
                        ..call
                    }));
                }
            }
        }
    }
}

#[test]
fn explicit_history_is_independent_of_input_and_retires_legacy_grants() {
    let mut legacy = Policy {
        generation: "first".into(),
        ..Policy::default()
    };
    grant(&mut legacy, "terminal.read");
    grant(&mut legacy, "terminal.write");
    let mut owner = permit(&["terminal.read", "terminal.write"]);
    owner.harness_history = true;
    assert!(owner.can_read_history());
    let mut explicit = legacy.clone();
    grant(&mut explicit, "terminal.history");
    assert!(!owner.still_valid(&legacy, &explicit));
    owner.operations = explicit.operations_for("ada", "key:browser", "host");
    assert!(owner.operations.contains("terminal.history"));
    let mut restored = explicit.clone();
    restored
        .set("terminal.history", "key:browser", false)
        .unwrap();
    restored
        .set("terminal.history", "key:browser", true)
        .unwrap();
    assert!(!owner.still_valid(&explicit, &restored));
    explicit
        .set("terminal.write", "key:browser", false)
        .unwrap();
    owner.operations = explicit.operations_for("ada", "key:browser", "host");
    assert!(owner.can_read_history());
    for method in [
        "dispatch.history",
        "dispatch.conversation",
        "dispatch.threads",
        "dispatch.thread",
        "dispatch.delivery",
    ] {
        assert!(owner.allows_method(method, None));
    }
    for method in [
        "dispatch.adopt",
        "dispatch.assign",
        "dispatch.submit",
        "dispatch.answer",
        "dispatch.replicate",
    ] {
        assert!(!owner.allows_method(method, None));
    }
    owner.harness_history = false;
    assert!(!owner.can_read_history());
    explicit.set("terminal.read", "app:menger", false).unwrap();
    let operations = explicit.operations_for("ada", "key:browser", "host");
    assert!(!operations.contains("terminal.history"));
}
