// One browser, one host, all subsets of five actor-approved operations.
// Exercise the same gates and route bindings as a real computer dispatch.
use plexus::{Caller, PeerCall, Route};
use plexus_permissions::computer::{OPERATIONS, Permit};
use serde_json::json;
fn main() {
    let user = Caller::new("browser");
    let cases = [
        ("computer.access", "", false),
        ("locus.sessions", "", false),
        ("locus.events", "", false),
        ("locus.watch", "", false),
        ("locus.screen", "", false),
        ("locus._hash", "", false),
        ("locus._ir", "", false),
        ("locus.start", "", false),
        ("locus.type", "", true),
        ("locus.write", "", false),
        ("locus.stop", "", false),
        ("locus.resize", "", false),
        ("locus.attach", "", false),
        ("desktop.open", "view", false),
        ("desktop.access", "", false),
        ("desktop.permissions", "", false),
        ("desktop.revoke", "", false),
        ("desktop.observe", "", false),
        ("desktop.snapshot", "", false),
        ("desktop.changes", "", false),
        ("desktop.recall", "", false),
        ("desktop.region", "", false),
        ("desktop.wait-for-change", "", false),
        ("desktop.inspect", "", false),
        ("desktop.windows", "", false),
        ("desktop._hash", "", false),
        ("desktop._ir", "", false),
        ("turn.issue", "", false),
        ("turn._hash", "", false),
        ("turn._ir", "", false),
        ("rtc.open", "", false),
        ("rtc._hash", "", false),
        ("rtc._ir", "", false),
        ("transfer.available", "", false),
        ("transfer.receive", "", false),
        ("transfer._hash", "", false),
        ("transfer._ir", "", false),
        ("desktop.open", "control", false),
        ("desktop.focus", "", false),
        ("desktop.activate", "", false),
        ("desktop.pointer", "", false),
        ("desktop.click", "", false),
        ("desktop.scroll", "", false),
        ("desktop.keyboard", "", false),
        ("desktop.hotkey", "", false),
        ("desktop.type", "", false),
        ("desktop.supervise", "", false),
        ("locus.type", "", false),
        ("locus.watch", "", true),
        ("locus.unknown", "", false),
        ("desktop.open", "admin", false),
        ("desktop.open", "", false),
        ("desktop.open", "control", true),
        ("desktop.unknown", "", false),
        ("desktop.click", "", true),
        ("transfer.upload", "", false),
        ("transfer.receive.extra", "", false),
        ("rtc.new", "", false),
        ("turn.new", "", false),
        ("other._hash", "", false),
        ("other._ir", "", false),
        ("echo.say", "", false),
        ("echo.count", "", false),
        ("computer.admin", "", false),
    ];
    for workload in ["paired", "terminal.read", "desktop.view"] {
        let route = Route::PrivateMls {
            peer: "browser".into(),
            host: "studio".into(),
            group: "group".into(),
            workload: workload.into(),
            session: "live".into(),
        };
        for mask in 0..32 {
            let ops = OPERATIONS
                .iter()
                .enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0)
                .map(|(_, x)| x.to_string())
                .collect();
            let permit = Permit {
                browser: "browser".into(),
                user: "user".into(),
                group: "group".into(),
                host: "studio".into(),
                generation: "one".into(),
                revision: 1,
                operations: ops,
            };
            for (method, mode, input) in cases {
                let params = plexus::raw(&json!({"mode":mode})).unwrap();
                let call = PeerCall {
                    ingress: &route,
                    egress: None,
                    origin: Some(&user),
                    services: &[],
                    destination: "local",
                    method,
                    params: Some(&params),
                    input,
                };
                print!("{}", u8::from(permit.admits(&call, workload, "live")));
            }
        }
    }
    println!();
}
