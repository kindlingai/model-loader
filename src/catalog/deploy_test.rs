//! Go `deploy_test.go`.

use super::*;

// The deploy trees' catalogs parse, and give the release's width files, and
// only those, small segments.
#[test]
fn test_deploy_catalogs_parse() {
    for p in [
        "deploy/compose/catalog.yaml",
        "deploy/k8s/examples/gr8/catalog.yaml",
    ] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(p);
        let c = load(&path).unwrap_or_else(|e| panic!("{p}: {e}"));
        let m = &c.models[0];
        assert!(
            m.segment_size_for("experts/exlr8-layer-003.k4.safetensors") == 65536
                && m.segment_size_for("experts/exlr8-layer-003.index.safetensors") == 0,
            "{p}: segment sizes {:?}",
            m.segment_sizes
        );
    }
}
