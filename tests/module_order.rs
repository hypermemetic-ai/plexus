//! The core's module order, lowest first. `lib` is its public facade.
//! Check all feature and target branches, including code inside macros.
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

const ORDER: &[&str] = &[
    "store",
    "base",
    "failure",
    "credit",
    "channel",
    "audit",
    "input",
    "peer_access",
    "connection",
    "activation",
    "bindings",
    "context",
    "grant",
    "grants",
    "server",
    "served",
    "registry",
    "stdio",
    "ws",
    "tls",
    "listener",
    "remote",
    "peer",
    "peer_host",
    "backbone",
    "application",
    "lib",
];

fn module(file: &str) -> Result<Option<&str>, String> {
    match file {
        // Instrumentation crosses layers. The test services are other crates.
        "trace.rs" | "trace/tls.rs" | "bin/test-kiln/main.rs" | "bin/test-kiln/activation.rs"
        | "bin/test-held/main.rs" | "bin/test-held/activation.rs" => Ok(None),
        // The native and component implementations share store's layer.
        "store/native.rs" | "store/packed.rs" | "store/wasm.rs" | "store/declared.rs" | "store/migration.rs" => Ok(Some("store")),
        _ => file
            .strip_suffix(".rs")
            .filter(|name| ORDER.contains(name))
            .map(Some)
            .ok_or_else(|| format!("src/{file} is missing from the module order")),
    }
}

// Keep identifiers and punctuation. Comments, docs and literal text cannot introduce an edge.
fn tokens(mut src: &str) -> Vec<&str> {
    let mut out = Vec::new();
    while !src.is_empty() {
        let ch = src.chars().next().unwrap();
        if ch.is_whitespace() {
            src = src.trim_start();
        } else if src.starts_with("//") {
            src = src.split_once('\n').map_or("", |(_, tail)| tail);
        } else if src.starts_with("/*") {
            let mut depth = 1;
            src = &src[2..];
            while depth > 0 {
                if let Some(tail) = src.strip_prefix("/*") {
                    src = tail;
                    depth += 1;
                } else if let Some(tail) = src.strip_prefix("*/") {
                    src = tail;
                    depth -= 1;
                } else {
                    src = &src[src.chars().next().expect("unterminated comment").len_utf8()..];
                }
            }
        } else if let Some(raw) = src
            .strip_prefix("br")
            .or_else(|| src.strip_prefix("cr"))
            .or_else(|| src.strip_prefix('r'))
            && let hashes = raw.len() - raw.trim_start_matches('#').len()
            && let Some(body) = raw[hashes..].strip_prefix('"')
        {
            let end = format!("\"{}", &raw[..hashes]);
            src = body.split_once(&end).expect("unterminated raw string").1;
            out.push("literal");
        } else if ch == '"' || ch == '\'' && is_char_literal(&src[1..]) {
            let mut chars = src[1..].chars();
            loop {
                match chars.next().expect("unterminated literal") {
                    '\\' => {
                        chars.next();
                    }
                    end if end == ch => break,
                    _ => {}
                }
            }
            src = chars.as_str();
            out.push("literal");
        } else {
            // A raw identifier and an ordinary identifier name the same item.
            src = src.strip_prefix("r#").unwrap_or(src);
            let word = |c: char| c.is_alphanumeric() || c == '_';
            let len = if src.starts_with(word) {
                src.find(|c| !word(c)).unwrap_or(src.len())
            } else if src.starts_with("::") {
                2
            } else {
                ch.len_utf8()
            };
            out.push(&src[..len]);
            src = &src[len..];
        }
    }
    out
}

fn is_char_literal(after_quote: &str) -> bool {
    after_quote.starts_with('\\')
        || after_quote
            .chars()
            .next()
            .is_some_and(|c| after_quote[c.len_utf8()..].starts_with('\''))
}

// Expand grouped imports into (path, local name) pairs, including nested groups and aliases.
fn use_tree<'a>(rest: &mut &[&'a str], path: &mut Vec<&'a str>, visit: &mut impl FnMut(&[&'a str], &'a str)) {
    let prefix = path.len();
    loop {
        let (&word, tail) = rest.split_first().expect("incomplete use tree");
        *rest = tail;
        match word {
            "::" => continue,
            "{" => {
                while rest.first() != Some(&"}") {
                    use_tree(rest, path, visit);
                    if rest.first() == Some(&",") {
                        *rest = &rest[1..];
                    }
                }
                *rest = &rest[1..];
                break;
            }
            _ => path.push(word),
        }
        if rest.first() == Some(&"::") {
            continue;
        }
        let local = if let ["as", name, tail @ ..] = *rest {
            *rest = tail;
            name
        } else if word == "self" && path.len() > 1 {
            path[path.len() - 2]
        } else {
            word
        };
        visit(path, local);
        break;
    }
    path.truncate(prefix);
}

type Ranks<'a> = BTreeMap<&'a str, usize>;

fn root_names(src: &str) -> Ranks<'_> {
    let mut ranks: Ranks = ORDER.iter().copied().enumerate().map(|(i, m)| (m, i)).collect();
    ranks.insert("trace", 0);
    let mut imports = Vec::new();
    let words = tokens(src);
    let mut depth = 0;
    for (i, word) in words.iter().enumerate() {
        match *word {
            "{" => depth += 1,
            "}" => depth -= 1,
            "use" if depth == 0 => {
                use_tree(&mut &words[i + 1..], &mut Vec::new(), &mut |path, local| {
                    let path = path
                        .strip_prefix(&["crate"])
                        .or_else(|| path.strip_prefix(&["self"]))
                        .unwrap_or(path);
                    assert_ne!(local, "*", "use named re-exports in lib.rs so each has an owner");
                    imports.push((local, path.first().copied().unwrap_or("lib")));
                });
            }
            "struct" | "type" | "fn" | "enum" | "trait" | "mod" | "const" | "static" if depth == 0 => {
                ranks.entry(words[i + 1]).or_insert(ORDER.len() - 1);
            }
            _ => {}
        }
    }
    // Follow aliases to their owners regardless of declaration order. An external import
    // has no core dependencies; a same-named external derive cannot hide a local type.
    loop {
        let mut changed = false;
        for &(name, owner) in &imports {
            let rank = ranks.get(owner).copied().unwrap_or(0);
            let old = ranks.entry(name).or_default();
            if *old < rank {
                *old = rank;
                changed = true;
            }
        }
        if !changed {
            return ranks;
        }
    }
}

fn check(file: &str, src: &str, ranks: &Ranks<'_>) -> Result<(), String> {
    let Some(owner) = module(file)? else { return Ok(()) };
    let mut violation = None;
    let mut check_path = |path: &[&str], module_depth| {
        let supers = path.iter().take_while(|&&word| word == "super").count();
        let root = match path {
            ["crate", tail @ ..] => tail,
            _ if supers > 0 && supers == module_depth => &path[supers..],
            _ => return,
        };
        // An unexported root definition, a root alias or a root glob needs the facade.
        let rank = root
            .first()
            .and_then(|name| ranks.get(name))
            .copied()
            .unwrap_or(ORDER.len() - 1);
        if rank > ranks[owner] && violation.is_none() {
            violation = Some(format!(
                "src/{file}: {} names {} above {owner}",
                path.join("::"),
                ORDER[rank]
            ));
        }
    };
    let words = tokens(src);
    let mut rest = words.as_slice();
    let file_depth = if owner == "lib" { 0 } else { file.split('/').count() };
    let mut braces = 0;
    let mut inline_modules = Vec::new();
    while let Some((&word, tail)) = rest.split_first() {
        let depth = file_depth + inline_modules.len();
        rest = tail;
        match word {
            "use" => use_tree(&mut rest, &mut Vec::new(), &mut |path, _| check_path(path, depth)),
            "crate" | "super" if rest.starts_with(&["::"]) => {
                let mut path = vec![word];
                while let ["::", name, tail @ ..] = rest {
                    if !name.starts_with(|c: char| c.is_alphabetic() || c == '_') {
                        break;
                    }
                    path.push(name);
                    rest = tail;
                }
                check_path(&path, depth);
            }
            "mod" if rest.get(1) == Some(&"{") => inline_modules.push(braces + 1),
            "{" => braces += 1,
            "}" => {
                if inline_modules.last() == Some(&braces) {
                    inline_modules.pop();
                }
                braces -= 1;
            }
            _ => {}
        }
    }
    violation.map_or(Ok(()), Err)
}

fn visit_sources(root: &Path, dir: &Path, visit: &mut impl FnMut(&str, String)) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            visit_sources(root, &path, visit);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let relative = path.strip_prefix(root).unwrap().to_str().unwrap();
            visit(
                &relative.replace(std::path::MAIN_SEPARATOR, "/"),
                fs::read_to_string(&path).unwrap(),
            );
        }
    }
}

#[test]
fn the_order_holds() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let lib = fs::read_to_string(src.join("lib.rs")).unwrap();
    let ranks = root_names(&lib);
    let mut errors = Vec::new();
    visit_sources(&src, &src, &mut |file, contents| {
        if let Err(error) = check(file, &contents, &ranks) {
            errors.push(error);
        }
    });
    errors.sort();
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn upward_imports_name_the_file_and_path() {
    let ranks = root_names("pub use server::{Server, Server as Host}; use base::lock;");
    for (code, path) in [
        ("use crate::server::Server;", "crate::server::Server"),
        (
            "use crate::{base::lock,\nserver::{Server as S}};",
            "crate::server::Server",
        ),
        ("use crate::Server;", "crate::Server"),
        ("fn new() { let _ = crate::Host::new(); }", "crate::Host::new"),
        ("mod tests { use super::super::Host; }", "super::super::Host"),
    ] {
        let error = check("context.rs", code, &ranks).unwrap_err();
        assert_eq!(error, format!("src/context.rs: {path} names server above context"));
    }
}

#[test]
fn only_paths_in_code_count() {
    let ranks = root_names("pub use context::Context; pub use plexus_macros::Context; use base::lock;");
    let src = r##"
        //! use crate::Context;
        /* /* inner */ crate::Context::new() */
        const A: &str = "crate::Context";
        const B: &str = r#"use crate::{server::Server};"#;
        use crate::{base, lock};
        mod local { use super::*; }
    "##;
    check("input.rs", src, &ranks).unwrap();
    assert!(check("input.rs", "use crate::Context;", &ranks).is_err());
}

#[test]
fn unlisted_source_names_the_file() {
    let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("module-order-{}", std::process::id()));
    let files = ["store/unlisted.rs", "trace/unlisted.rs", "unlisted.rs"];
    for file in files {
        let path = root.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "").unwrap();
    }
    let mut errors = Vec::new();
    visit_sources(&root, &root, &mut |file, src| {
        errors.push(check(file, &src, &Ranks::new()).unwrap_err())
    });
    fs::remove_dir_all(root).unwrap();
    errors.sort();
    assert_eq!(
        errors,
        files.map(|file| format!("src/{file} is missing from the module order"))
    );
}
