//! Deploy catalog fixture parsing tests.

use std::path::Path;

use super::*;

#[test]
fn test_deploy_catalogs_parse() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for rel in [
        "deploy/compose/catalog.toml",
        "deploy/k8s/examples/gr8/catalog.toml",
    ] {
        let path = root.join(rel);
        let c = load(&path).unwrap_or_else(|e| panic!("{rel}: {e}"));
        let m = &c.models[0];
        assert!(
            m.segment_size_for("experts/exlr8-layer-003.k4.safetensors") == 65536
                && m.segment_size_for("experts/exlr8-layer-003.index.safetensors") == 0,
            "{rel}: segment sizes {:?}",
            m.segment_sizes
        );
    }
}

#[test]
fn test_k8s_base_configmap_catalog_parses() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("deploy/k8s/base/configmap.yaml");
    let raw =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    let mut lines = raw.lines();
    let header = lines
        .find(|line| line.trim_start().starts_with("catalog.toml: |"))
        .expect("configmap.yaml should define data['catalog.toml']");
    let key_indent = header.len() - header.trim_start().len();

    let mut block_lines = Vec::new();
    let mut block_indent: Option<usize> = None;
    for line in lines {
        if line.trim().is_empty() {
            block_lines.push("");
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if indent <= key_indent {
            break;
        }
        let strip = *block_indent.get_or_insert(indent);
        block_lines.push(line.get(strip..).unwrap_or_else(|| line.trim_start()));
    }
    let body = block_lines.join("\n");
    let c = parse(body.as_bytes())
        .unwrap_or_else(|e| panic!("configmap.yaml embedded catalog.toml: {e}\n{body}"));
    assert!(
        c.models.is_empty(),
        "base configmap catalog should start empty, got {:?}",
        c.models
    );
}
