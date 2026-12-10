//! Deploy catalog fixture parsing tests.
//!
//! Uses inline TOML fixtures matching the compose and k8s deploy catalogs;
//! Wave 3 wires this back to `deploy/*.toml` once `fix-ops` lands.

use super::*;

const COMPOSE_CATALOG: &str = r#"
[[models]]
name = "glm-4.7-flash-exlr8"
revision = "main"
notes = "Compose example catalog"

[models.source]
type = "huggingface"
repo = "kindlingai/glm-4.7-flash-exlr8"

[[models.segment_sizes]]
path = "experts/*.k?.safetensors"
size = 65536
"#;

const K8S_GR8_CATALOG: &str = r#"
[[models]]
name = "glm-4.7-flash-exlr8"
revision = "main"
notes = "Kubernetes gr8 example catalog"

[models.source]
type = "huggingface"
repo = "kindlingai/glm-4.7-flash-exlr8"

[[models.segment_sizes]]
path = "experts/*.k?.safetensors"
size = 65536
"#;

#[test]
fn test_deploy_catalogs_parse() {
    for (name, body) in [("compose", COMPOSE_CATALOG), ("k8s-gr8", K8S_GR8_CATALOG)] {
        let c = parse(body.as_bytes()).unwrap_or_else(|e| panic!("{name}: {e}"));
        let m = &c.models[0];
        assert!(
            m.segment_size_for("experts/exlr8-layer-003.k4.safetensors") == 65536
                && m.segment_size_for("experts/exlr8-layer-003.index.safetensors") == 0,
            "{name}: segment sizes {:?}",
            m.segment_sizes
        );
    }
}
