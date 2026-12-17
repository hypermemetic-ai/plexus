mod support;
use ed25519_dalek::SigningKey;
use plexus::Caller;
use plexus_mls::{endpoint::Endpoint, principal, workload::*};
use plexus_permissions::{Book, Lease, authority::*};
use serde_json::json;
use std::{
    future::pending,
    time::{SystemTime, UNIX_EPOCH},
};

const HOST: [u8; 32] = [42; 32];
fn key(n: u8) -> [u8; 32] {
    SigningKey::from_bytes(&[n; 32]).verifying_key().to_bytes()
}
fn context(n: u8) -> AuthorityContext {
    AuthorityContext::new(&Caller::new(principal(&key(n))), Lease::until(pending()))
}
fn policy() -> Book {
    Book::new(vec![], vec![], |m, _| {
        if matches!(m, "read" | "write") {
            Ok(())
        } else {
            Err("method".into())
        }
    })
    .unwrap()
    .with_ceiling(|s, _| s.host == principal(&key(42)))
    .unwrap()
}
fn scope(method: &str) -> Scope {
    Scope {
        host: principal(&key(42)),
        group: "team".into(),
        method: method.into(),
        target: json!({"session": "kiln"}),
    }
}
fn grant(book: &Book, s: &Scope, rev: u32) {
    let mut b = Boundary {
        enabled: true,
        ..Default::default()
    };
    b.members.insert(
        principal(&key(1)),
        Rule {
            host_allows: true,
            direct: true,
            may_delegate: false,
        },
    );
    book.replace_boundary(s, rev, &b).unwrap();
}
fn request(n: u8, scope: &Scope, dir: Direction, rev: u32) -> (Pending, Opening) {
    let p = Pending::new(&[n; 32], key(42), scope, dir).unwrap();
    let issued = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let o = Opening {
        nonce: format!("open-{rev}"),
        issued,
        expires: issued + 30,
        revision: rev,
        signature: String::new(),
    }
    .sign(
        &SigningKey::from_bytes(&[n; 32]),
        &context(n),
        scope,
        &[],
        &intent(dir, p.package()),
    )
    .unwrap();
    (p, o)
}
#[tokio::test]
async fn shared_directory_cannot_open_the_private_workload() {
    let mut group = support::group_of(
        vec![
            Endpoint::with_key(b"one", &[1; 32]).unwrap(),
            Endpoint::with_key(b"two", &[2; 32]).unwrap(),
        ],
        &["one", "two"],
    );
    let roster = group.0.seal(b"kiln online").unwrap();
    for member in &mut group.1 {
        assert_eq!(member.open(&roster).unwrap(), b"kiln online");
    }
    let book = policy();
    let s = scope("read");
    grant(&book, &s, 0);
    let res = Resource {
        book: &book,
        scope: &s,
        direction: Direction::Read,
        host_seed: &HOST,
    };
    let (p, o) = request(1, &s, Direction::Read, 1);
    let (other, proof) = request(2, &s, Direction::Read, 1);
    assert!(
        res.accept(&context(2), key(2), other.package(), &[], &proof)
            .is_err()
    );
    assert!(
        res.accept(&context(1), key(1), other.package(), &[], &o)
            .is_err()
    );
    let (mut host, welcome) = res
        .accept(&context(1), key(1), p.package(), &[], &o)
        .unwrap();
    assert!(
        res.accept(&context(1), key(1), p.package(), &[], &o)
            .is_err()
    );
    assert!(other.join(&welcome).is_err());
    let mut client = p.join(&welcome).unwrap();
    assert!(client.seal(b"control").is_err());
    let frame = host.seal(b"private").unwrap();
    for member in &mut group.1 {
        assert!(member.open(&frame).is_err());
    }
    assert_eq!(client.open(&frame).unwrap(), b"private");
    assert!(client.open(&frame).is_err());
    book.replace_boundary(&s, 1, &Boundary::default()).unwrap();
    grant(&book, &s, 2);
    assert!(host.seal(b"next").is_err());
    let (p, o) = request(1, &s, Direction::Read, 3);
    let (mut new_host, welcome) = res
        .accept(&context(1), key(1), p.package(), &[], &o)
        .unwrap();
    let mut new_client = p.join(&welcome).unwrap();
    let next = new_host.seal(b"next").unwrap();
    assert!(client.open(&next).is_err());
    assert_eq!(new_client.open(&next).unwrap(), b"next");
}

#[tokio::test]
async fn input_must_have_its_own_live_grant() {
    let book = policy();
    let s = scope("write");
    grant(&book, &scope("read"), 0);
    let res = Resource {
        book: &book,
        scope: &s,
        direction: Direction::Write,
        host_seed: &HOST,
    };
    let (p, o) = request(1, &s, Direction::Write, 1);
    assert!(
        res.accept(&context(1), key(1), p.package(), &[], &o)
            .is_err()
    );
    grant(&book, &s, 0);
    let wrong = Resource {
        direction: Direction::Read,
        ..res
    };
    assert!(
        wrong
            .accept(&context(1), key(1), p.package(), &[], &o)
            .is_err()
    );
    let (mut host, welcome) = res
        .accept(&context(1), key(1), p.package(), &[], &o)
        .unwrap();
    let mut client = p.join(&welcome).unwrap();
    assert_eq!(host.open(&client.seal(b"one").unwrap()).unwrap(), b"one");
    assert!(host.seal(b"reverse").is_err());
    let pending = client.seal(b"two").unwrap();
    let lease = host.lease().unwrap();
    book.replace_boundary(&s, 1, &Boundary::default()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), lease.revoked())
        .await
        .unwrap();
    assert!(host.open(&pending).is_err());
}
