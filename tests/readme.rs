//! Checks that every Rust snippet in README.md comes verbatim from a complete program in
//! `examples/`, and that every example program is shown in the README. Those programs are
//! compiled with the crate and run against the live API before a release, so the README cannot
//! show code that does not work.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

fn normalize(text: &str) -> String {
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    format!("\n{}\n", lines.join("\n"))
}

#[test]
fn readme_examples_match_programs() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let readme = fs::read_to_string(root.join("README.md")).expect("README.md");

    let mut programs: BTreeMap<String, String> = BTreeMap::new();
    for entry in fs::read_dir(root.join("examples")).expect("examples/") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
            programs.insert(name, normalize(&text));
        }
    }
    assert!(!programs.is_empty(), "no example programs found in examples/");

    let parts: Vec<&str> = readme.split("```").collect();
    let mut blocks = 0usize;
    let mut used = BTreeSet::new();
    for i in (1..parts.len()).step_by(2) {
        let block = parts[i];
        let (lang, code) = block.split_once('\n').unwrap_or((block, ""));
        if lang.trim() != "rust" {
            continue;
        }
        blocks += 1;
        let want = normalize(code);
        let mut found = false;
        for (name, program) in &programs {
            if program.contains(&want) {
                found = true;
                used.insert(name.clone());
            }
        }
        assert!(
            found,
            "Rust block {blocks} of README.md is not part of any program in examples/:\n{code}"
        );
    }
    assert!(blocks > 0, "README.md has no Rust blocks");
    for name in programs.keys() {
        assert!(used.contains(name), "examples/{name} is not shown in README.md");
    }
}
