//! Print the decision vector consumed by formal/Native.lean.
use ed25519_dalek::SigningKey;
use plexus::Caller;
use plexus_permissions::{AccessError, Book, Lease, authority::*};
use serde_json::json;

fn main() {
    assert!(
        std::env::var_os("PLEXUS_DATA").is_none(),
        "matrix needs an in-memory store"
    );
    let book = Book::new(vec![], vec![], |_, _| Ok(()))
        .unwrap()
        .with_ceiling(|_, _| true)
        .unwrap();
    let key = SigningKey::from_bytes(&[42; 32]);
    let owner = format!("key:{}", hex::encode(key.verifying_key().as_bytes()));
    let mut ctx = AuthorityContext::new(&Caller::new("user"), Lease::until(std::future::pending()));
    for actor in ["browser", "app", "agent"] {
        ctx.include(&Caller::new(actor));
    }
    let scope = Scope {
        group: "workshop".into(),
        host: "kiln".into(),
        method: "read".into(),
        target: json!({"channel":3}),
    };
    let mut out = String::new();
    for mask in 0u32..512 {
        let bit = |n: u32| mask & (1 << n) != 0;
        let mut rules = Boundary {
            enabled: bit(0),
            ..Default::default()
        };
        for (name, n) in [("user", 1), ("browser", 2), ("app", 3)] {
            rules.members.insert(
                name.into(),
                Rule {
                    host_allows: true,
                    direct: bit(n),
                    may_delegate: false,
                },
            );
        }
        rules.members.insert(
            "agent".into(),
            Rule {
                host_allows: bit(4),
                direct: false,
                may_delegate: false,
            },
        );
        rules.members.insert(
            owner.clone(),
            Rule {
                host_allows: true,
                direct: bit(5),
                may_delegate: bit(6),
            },
        );
        let revision = book.replace_boundary(&scope, mask, &rules).unwrap();
        let t = Terms {
            scope: scope.clone(),
            issuer: owner.clone(),
            recipient: "agent".into(),
            revision: if bit(7) { revision } else { revision - 1 },
            parent: None,
            may_delegate: false,
            uses: 1,
            expires: 4_000_000_000,
        };
        let mut grant = t.sign(&key).unwrap();
        if !bit(8) {
            grant.signature.clear()
        }
        match book.authorize(&ctx, &scope, &[vec![grant]]) {
            Ok(_) => out.push('1'),
            Err(AccessError::Forbidden) => out.push('0'),
            Err(e) => panic!("{e:?}"),
        }
    }
    println!("{out}");
}
