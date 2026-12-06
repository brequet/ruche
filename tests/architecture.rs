//! Layering guard: `domain` and `app` never reach outward.
//!
//! The check is textual on purpose: it catches imports, fully-qualified paths
//! and doc links alike. Do not name the outer layer or its crates in inner-layer
//! comments, even to say they are forbidden.

use std::fs;
use std::path::{Path, PathBuf};

/// Layers that must stay independent from adapters and I/O crates.
const INNER_LAYERS: [&str; 2] = ["domain", "app"];

/// Crates owned by the adapter layer.
const FORBIDDEN_CRATES: [&str; 6] = [
    "axum",
    "sqlx",
    "rusqlite",
    "reqwest",
    "tokio",
    "process_wrap",
];

#[test]
fn inner_layers_do_not_reach_outward() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut violations = Vec::new();

    for layer in INNER_LAYERS {
        let mut files = Vec::new();
        collect_layer_files(root, layer, &mut files);

        assert!(
            !files.is_empty(),
            "src/{layer} has no Rust source; the guard would pass vacuously"
        );

        for file in files {
            let source = fs::read_to_string(&file).unwrap_or_else(|error| {
                panic!("cannot read {}: {error}", file.display());
            });
            for hit in forbidden_hits(&source) {
                let path = file.strip_prefix(root).unwrap_or(&file);
                violations.push(format!("{} uses `{hit}`", path.display()));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "layering violation(s):\n{}\n\n\
         Only `domain` and `app` are inner layers; adapters may depend on them, \
         never the reverse.",
        violations.join("\n")
    );
}

#[test]
fn guard_detects_known_violations() {
    assert_eq!(forbidden_hits("use axum::Router;"), ["axum"]);
    assert_eq!(
        forbidden_hits("use process_wrap::std::CommandWrap;"),
        ["process_wrap"]
    );
    assert_eq!(
        forbidden_hits("use crate :: adapters :: http;"),
        ["crate::adapters"]
    );
    assert!(forbidden_hits("use crate::domain::Run;").is_empty());
    assert!(forbidden_hits("// an axum_extra crate is fine").is_empty());
}

fn collect_layer_files(root: &Path, layer: &str, out: &mut Vec<PathBuf>) {
    let flat = root.join("src").join(format!("{layer}.rs"));
    if flat.is_file() {
        out.push(flat);
    }

    let dir = root.join("src").join(layer);
    if dir.is_dir() {
        collect_rust_files(&dir, out);
    }
}

fn collect_rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) => panic!("cannot read {}: {error}", dir.display()),
    };

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => panic!("cannot read an entry in {}: {error}", dir.display()),
        };
        let path = entry.path();
        if path.is_dir() {
            collect_rust_files(&path, out);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            out.push(path);
        }
    }
}

fn forbidden_hits(source: &str) -> Vec<&'static str> {
    let compact: String = source.chars().filter(|c| !c.is_whitespace()).collect();
    let mut hits = Vec::new();

    if compact.contains("crate::adapters") {
        hits.push("crate::adapters");
    }
    for name in FORBIDDEN_CRATES {
        if contains_identifier(source, name) {
            hits.push(name);
        }
    }

    hits
}

fn contains_identifier(haystack: &str, needle: &str) -> bool {
    haystack.match_indices(needle).any(|(start, _)| {
        let before = haystack[..start].chars().next_back();
        let after = haystack[start + needle.len()..].chars().next();
        !before.is_some_and(is_identifier_char) && !after.is_some_and(is_identifier_char)
    })
}

fn is_identifier_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}
