//! Go `segments_test.go`.

use super::*;

#[test]
fn test_segment_sizes() {
    let c = parse(
        br#"
models:
  - name: glm
    revision: main
    source: {type: huggingface, repo: kindlingai/glm}
    segment_sizes:
      - {path: "experts/*.k?.safetensors", size: 65536}
      - {path: "experts/**", size: 1048576}
"#,
    )
    .expect("parse");
    let m = &c.models[0];
    for (path, want) in [
        ("experts/exlr8-layer-003.k4.safetensors", 65536),
        ("experts/exlr8-layer-003.index.safetensors", 1 << 20),
        ("dense/a.safetensors", 0),
    ] {
        assert_eq!(m.segment_size_for(path), want, "{path}");
    }
    for (name, rule) in [
        ("not a block multiple", r#"{path: "a", size: 5000}"#),
        ("too small", r#"{path: "a", size: 0}"#),
        ("too large", r#"{path: "a", size: 134217728}"#),
        ("bad glob", r#"{path: "[", size: 65536}"#),
    ] {
        let doc = format!(
            "
models:
  - name: glm
    revision: main
    source: {{type: huggingface, repo: kindlingai/glm}}
    segment_sizes: [{rule}]
"
        );
        assert!(parse(doc.as_bytes()).is_err(), "{name}: parsed");
    }
}
