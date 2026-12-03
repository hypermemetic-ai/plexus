use plexus::Grant;
use serde_json::json;
use std::process::Command;

#[test]
fn grant_keeps_its_serde_shape() {
    let value = json!({"principal": "operator", "method": "agent.connect", "target": 7});
    let grant: Grant<String, String, u32> = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(grant).unwrap(), value);
}

#[test]
fn only_grant_file_adds_syn_to_runtime_dependencies() {
    for target in [None, Some("wasm32-unknown-unknown")] {
        for grant_file in [false, true] {
            let mut tree = Command::new(env!("CARGO"));
            // With proc-macro subtrees pruned, all remaining paths are runtime dependencies.
            tree.current_dir(env!("CARGO_MANIFEST_DIR")).args([
                "tree",
                "--locked",
                "--color",
                "never",
                "-e",
                "normal,no-proc-macro",
                "--prefix",
                "none",
            ]);
            if let Some(target) = target {
                tree.args(["--target", target]);
            }
            if grant_file {
                tree.args(["--features", "grant-file"]);
            }
            let output = tree.output().unwrap();
            assert!(
                output.status.success(),
                "{tree:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let packages = String::from_utf8(output.stdout).unwrap();
            let has_syn = packages.lines().any(|line| line.starts_with("syn v"));
            assert_eq!(has_syn, grant_file, "{tree:?}\n{packages}");
        }
    }
}
