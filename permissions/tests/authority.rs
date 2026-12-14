use ed25519_dalek::SigningKey;
use futures::{FutureExt, StreamExt};
use plexus::Caller;
use plexus_permissions::{AccessError, Book, Lease, authority::*};
use serde_json::json;
use std::{
    future::pending,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn book() -> Book {
    Book::new(vec![], vec![], |m, t| {
        if matches!(m, "chat" | "view") && t.get("folder").is_some() {
            Ok(())
        } else {
            Err("unknown target".into())
        }
    })
    .unwrap()
    .with_ceiling(|_, b| {
        b.members
            .iter()
            .all(|(k, r)| !r.may_delegate || k.starts_with("key:"))
    })
    .unwrap()
}
fn signer(n: u8) -> SigningKey {
    SigningKey::from_bytes(&[n; 32])
}
fn id(n: u8) -> String {
    format!("key:{}", hex::encode(signer(n).verifying_key().to_bytes()))
}
fn ctx(n: u8) -> AuthorityContext {
    AuthorityContext::new(&Caller::new(id(n)), Lease::until(pending()))
}
fn time() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
fn scope() -> Scope {
    Scope {
        group: "team".into(),
        host: id(8),
        method: "chat".into(),
        target: json!({"folder":"/studio"}),
    }
}
fn rules() -> Boundary {
    let mut b = Boundary {
        enabled: true,
        ..Default::default()
    };
    for n in 1..=5 {
        b.members.insert(
            id(n),
            Rule {
                direct: n == 1 || n == 5,
                host_allows: true,
                may_delegate: n <= 2,
            },
        );
    }
    b
}
fn cert(from: u8, to: u8, parent: Option<&Certificate>, uses: u32, expires: i64) -> Certificate {
    Terms {
        scope: scope(),
        revision: 1,
        issuer: id(from),
        recipient: id(to),
        parent: parent.map(|p| p.id().unwrap()),
        may_delegate: to == 2,
        uses,
        expires,
    }
    .sign(&signer(from))
    .unwrap()
}
fn setup() -> Book {
    let b = book();
    b.replace_boundary(&scope(), 0, &rules()).unwrap();
    b
}
fn denied(r: Result<Lease, AccessError>) {
    assert!(matches!(r, Err(AccessError::Forbidden)))
}

#[test]
fn exact_scopes_and_signature() {
    let b = setup();
    let a = cert(1, 3, None, 1, time() + 300);
    let mut altered = a.clone();
    altered.terms.uses = 99;
    denied(b.authorize(&ctx(3), &scope(), &[vec![altered]]));
    for alt in [
        Scope {
            host: id(9),
            ..scope()
        },
        Scope {
            group: "elsewhere".into(),
            ..scope()
        },
        Scope {
            method: "view".into(),
            ..scope()
        },
        Scope {
            target: json!({"folder":"/lab"}),
            ..scope()
        },
    ] {
        b.replace_boundary(&alt, 0, &rules()).unwrap();
        denied(b.authorize(&ctx(3), &alt, &[vec![a.clone()]]));
    }
    denied(b.authorize(&ctx(4), &scope(), &[vec![a.clone()]]));
    b.authorize(&ctx(3), &scope(), &[vec![a.clone()]]).unwrap();
    denied(b.authorize(&ctx(3), &scope(), &[vec![a]]));
}

#[test]
fn attenuation_and_cycles() {
    let b = setup();
    let end = time() + 100;
    let mut a = cert(1, 2, None, 2, end);
    for child in [
        cert(2, 3, Some(&a), 3, end),
        cert(2, 3, Some(&a), 1, end + 1),
        cert(2, 3, None, 1, end),
        cert(2, 3, Some(&a), 1, time() - 1),
        cert(2, 1, Some(&a), 1, end),
    ] {
        denied(b.authorize(&ctx(3), &scope(), &[vec![a.clone(), child]]));
    }
    a.terms.may_delegate = false;
    a = a.terms.sign(&signer(1)).unwrap();
    let child = cert(2, 3, Some(&a), 1, end);
    denied(b.authorize(&ctx(3), &scope(), &[vec![a, child]]));
    denied(b.authorize(&ctx(3), &scope(), &[vec![cert(2, 3, None, 1, end)]]));
}

#[test]
fn budget_is_shared_by_descendants_and_failures_do_not_spend_it() {
    let b = setup();
    let end = time() + 300;
    let a = cert(1, 2, None, 2, end);
    let one = cert(2, 3, Some(&a), 1, end);
    let two = cert(2, 4, Some(&a), 2, end);
    let proofs = [vec![a.clone(), one]];
    b.authorize(&ctx(3), &scope(), &proofs).unwrap();
    denied(b.authorize(&ctx(3), &scope(), &proofs));
    let proofs = [vec![a, two]];
    b.authorize(&ctx(4), &scope(), &proofs).unwrap();
    denied(b.authorize(&ctx(4), &scope(), &proofs));
}

#[test]
fn concurrent_final_use() {
    let b = setup();
    let grant = cert(1, 3, None, 1, time() + 90);
    let barrier = std::sync::Barrier::new(8);
    std::thread::scope(|s| {
        let joins: Vec<_> = (0..8)
            .map(|_| {
                s.spawn(|| {
                    barrier.wait();
                    b.authorize(&ctx(3), &scope(), &[vec![grant.clone()]])
                        .is_ok()
                })
            })
            .collect();
        assert_eq!(
            joins
                .into_iter()
                .map(|j| j.join().unwrap())
                .filter(|ok| *ok)
                .count(),
            1
        );
    });
}
#[tokio::test]
async fn every_actor_and_parent_veto_live_input_and_output() {
    let b = setup();
    let mut c = ctx(5);
    c.include(&Caller::new(id(3)));
    denied(b.authorize(&c, &scope(), &[]));
    let end = time() + 100;
    let a = cert(1, 2, None, 3, end);
    let proofs = [vec![a.clone(), cert(2, 3, Some(&a), 1, end)]];
    let l = b.authorize(&c, &scope(), &proofs).unwrap();
    let input = l.hold(futures::stream::repeat(1));
    let output = l.hold(futures::stream::repeat(2));
    futures::pin_mut!(input, output);
    assert_eq!(input.next().await, Some(1));
    assert_eq!(output.next().await, Some(2));
    b.revoke_certificate(&a.id().unwrap()).unwrap();
    assert_eq!(input.next().await, None);
    assert_eq!(output.next().await, None);
    denied(b.authorize(&ctx(2), &scope(), &[vec![a]]));
    let old = b.authorize(&ctx(1), &scope(), &[]).unwrap();
    let alt = Scope {
        host: id(9),
        ..scope()
    };
    b.replace_boundary(&alt, 0, &rules()).unwrap();
    let sibling = b.authorize(&ctx(1), &alt, &[]).unwrap();
    b.replace_boundary(&scope(), 1, &Boundary::default())
        .unwrap();
    b.replace_boundary(&scope(), 2, &rules()).unwrap();
    assert!(old.revoked().now_or_never().is_some());
    assert!(sibling.revoked().now_or_never().is_none());
    denied(b.authorize(&ctx(3), &scope(), &[vec![cert(1, 3, None, 1, end)]]));
}
#[tokio::test]
async fn expiry_and_ended_session() {
    let b = setup();
    let closed = AuthorityContext::new(&Caller::new(id(1)), Lease::until(async {}));
    denied(b.authorize(&closed, &scope(), &[]));
    let a = cert(1, 3, None, 3, time() + 2);
    let l = b.authorize(&ctx(3), &scope(), &[vec![a.clone()]]).unwrap();
    tokio::time::timeout(Duration::from_secs(4), l.revoked())
        .await
        .unwrap();
    denied(b.authorize(&ctx(3), &scope(), &[vec![a]]));
}
#[test]
fn disabled_ceiling_and_stale_edits() {
    let b = setup();
    let mut bad = rules();
    bad.members.insert(
        "untrusted".into(),
        Rule {
            host_allows: true,
            direct: true,
            may_delegate: true,
        },
    );
    assert!(b.replace_boundary(&scope(), 1, &bad).is_err());
    assert!(b.replace_boundary(&scope(), 0, &rules()).is_err());
    let mut no = rules();
    no.enabled = false;
    b.replace_boundary(&scope(), 1, &no).unwrap();
    denied(b.authorize(&ctx(1), &scope(), &[]));
}

#[test]
fn durable() {
    if std::env::var_os("LAUTH_CHILD").is_some() {
        let end = 4_000_000_000;
        let a = cert(1, 3, None, 1, end);
        let d = cert(1, 4, None, 5, end);
        {
            let b = setup();
            b.authorize(&ctx(3), &scope(), &[vec![a.clone()]]).unwrap();
            b.revoke_certificate(&d.id().unwrap()).unwrap();
        }
        let b = book();
        assert_eq!(b.boundary(&scope()).unwrap(), (1, rules()));
        denied(b.authorize(&ctx(3), &scope(), &[vec![a]]));
        denied(b.authorize(&ctx(4), &scope(), &[vec![d]]));
    } else {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "durable"])
                .env("PLEXUS_DATA", dir.path())
                .env("LAUTH_CHILD", "1")
                .status()
                .unwrap()
                .success()
        );
    }
}

#[test]
fn signed_opening_binds_payload_actor_revision_and_nonce() {
    let b = setup();
    let mut c = ctx(3);
    c.include(&Caller::new(id(5)));
    let grant = [vec![cert(1, 3, None, 2, time() + 300)]];
    let req = Opening {
        nonce: "first".into(),
        issued: time(),
        expires: time() + 60,
        revision: 1,
        signature: String::new(),
    }
    .sign(&signer(3), &c, &scope(), &grant, b"ask")
    .unwrap();
    denied(b.authorize_signed(&c, &scope(), &grant, &req, b"other"));
    denied(b.authorize_signed(&ctx(3), &scope(), &grant, &req, b"ask"));
    let future = Opening {
        issued: time() + 10,
        ..req.clone()
    }
    .sign(&signer(3), &c, &scope(), &grant, b"ask")
    .unwrap();
    denied(b.authorize_signed(&c, &scope(), &grant, &future, b"ask"));
    b.authorize_signed(&c, &scope(), &grant, &req, b"ask")
        .unwrap();
    denied(b.authorize_signed(&c, &scope(), &grant, &req, b"ask"));
    let next = Opening {
        nonce: "second".into(),
        ..req
    }
    .sign(&signer(3), &c, &scope(), &grant, b"ask")
    .unwrap();
    b.authorize_signed(&c, &scope(), &grant, &next, b"ask")
        .unwrap();
}
