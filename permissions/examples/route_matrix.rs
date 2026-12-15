// The order is shared with RoutePolicy.wireMatrix. Results come from the
// actual Rust validators. Each corrupted value differs on one axis.
use plexus::{Caller, PeerCall, Route};
use plexus_permissions::authority::{Protection, RoutePolicy};
fn main() {
    let private =
        |peer: &str, host: &str, group: &str, work: &str, nonce: &str| Route::PrivateMls {
            peer: peer.into(),
            host: host.into(),
            group: group.into(),
            workload: work.into(),
            session: nonce.into(),
        };
    let routes = |p: &str| {
        [
            Route::Local,
            Route::Unverified,
            Route::GroupMls { peer: p.into() },
            Route::MutualTls {
                peer: "foreign".into(),
            },
            Route::MutualTls { peer: p.into() },
            private("foreign", "host", "g", "op", "n"),
            private(p, "host", "other", "op", "n"),
            private(p, "host", "g", "op", ""),
            private(p, "wrong", "g", "op", "n"),
            private(p, "host", "g", "other", "n"),
            private(p, "host", "g", "op", "n"),
        ]
    };
    let identity = Caller::new("origin");
    let needs = [
        Protection::LocalOnly,
        Protection::SecurePeer,
        Protection::PrivateWorkload {
            host: "host".into(),
            workload: "op".into(),
        },
    ];
    for need in &needs {
        for entry in &routes("origin") {
            for out in [
                None,
                Some(needs[0].clone()),
                Some(needs[1].clone()),
                Some(needs[2].clone()),
            ] {
                let rule = RoutePolicy {
                    ingress: need.clone(),
                    egress: out,
                };
                for next in std::iter::once(None).chain(routes("destination").iter().map(Some)) {
                    let call = PeerCall {
                        origin: Some(&identity),
                        services: &[],
                        destination: "destination",
                        method: "application.op",
                        input: false,
                        params: None,
                        ingress: entry,
                        egress: next,
                    };
                    print!("{}", if rule.accepts(&call, "g") { '1' } else { '0' });
                }
            }
        }
    }
    println!();
}
