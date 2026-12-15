// Exhaust every subset of cap, host, user, browser, app and service per action.
use plexus_permissions::computer::{OPERATIONS, Policy, Rights, service};
fn main() {
    for op in OPERATIONS {
        for mask in 0..64 {
            let mut policy = Policy::default();
            let actors = [
                "host",
                "user",
                "browser",
                "app:menger",
                service(op).unwrap(),
            ]
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (2 << i) != 0)
            .map(|(_, a)| a.to_string())
            .collect();
            let rights = Rights {
                cap: mask & 1 != 0,
                actors,
            };
            if op == "chat" {
                policy.chat = rights
            } else {
                policy.operations.insert(op.into(), rights);
            }
            let permitted = |action| policy.permits(action, "user", "browser", "host");
            assert!(
                OPERATIONS
                    .into_iter()
                    .all(|other| other == op || !permitted(other))
            );
            print!("{}", u8::from(permitted(op)));
        }
    }
}
