//! Go `catalog_test.go`.

use super::*;

const VALID_DOC: &str = "
models:
  - name: nemotron-3-nano
    source:
      type: huggingface
      repo: nvidia/nemotron-3-nano-30b-a3b
    revision: abc1234
    size_hint: 19400000000
  - name: tiny-http-model
    source:
      type: http
      url: https://example.com/models/tiny
    revision: v1
";

#[test]
fn test_parse_valid() {
    let c = parse(VALID_DOC.as_bytes()).expect("parse");
    assert_eq!(c.models.len(), 2);
    let m = &c.models[0];
    assert_eq!(m.name, "nemotron-3-nano");
    assert!(
        m.source.kind == SourceType::HuggingFace
            && m.source.repo == "nvidia/nemotron-3-nano-30b-a3b",
        "unexpected source: {:?}",
        m.source
    );
    assert_eq!(m.revision, "abc1234");
    assert_eq!(m.size_hint, 19400000000);
}

// Beyond the Go tests: yaml.v3 merge keys (review S3).
#[test]
fn parse_merge_keys() {
    // Unknown keys are still refused on this path.
    let doc = "anchors: &x {revision: r}\nmodels:\n  - <<: *x\n    name: a\n";
    let err = parse(doc.as_bytes()).expect_err("unknown top-level key");
    assert!(err.to_string().contains("anchors"), "{err}");
    let doc = "
models:
  - &a
    name: a
    source: {type: huggingface, repo: org/m}
    revision: abc1234
  - <<: *a
    name: b
    revision: def5678
";
    let c = parse(doc.as_bytes()).expect("parse");
    let got: Vec<_> = c
        .models
        .iter()
        .map(|m| (&*m.name, &*m.revision, &*m.source.repo))
        .collect();
    assert_eq!(got, [("a", "abc1234", "org/m"), ("b", "def5678", "org/m")]);
}

#[test]
fn test_parse_rejects_unknown_fields() {
    let doc = "
models:
  - name: x
    source:
      type: http
      url: https://example.com
    revision: v1
    typo_field: oops
";
    assert!(
        parse(doc.as_bytes()).is_err(),
        "expected error for unknown field"
    );
}

#[test]
fn test_validate_requires_revision() {
    let doc = "
models:
  - name: x
    source:
      type: http
      url: https://example.com
";
    assert!(
        parse(doc.as_bytes()).is_err(),
        "expected error for missing revision"
    );
}

#[test]
fn test_validate_rejects_duplicate_name_and_revision() {
    let doc = "
models:
  - name: dup
    source: {type: http, url: https://example.com/a}
    revision: v1
  - name: dup
    source: {type: http, url: https://example.com/b}
    revision: v1
";
    assert_eq!(
        parse(doc.as_bytes()).unwrap_err().0,
        "catalog: duplicate model dup@v1"
    );
}

#[test]
fn test_validate_allows_one_name_at_two_revisions() {
    let doc = "
models:
  - name: drafter
    source: {type: http, url: https://example.com/a}
    revision: v1
  - name: drafter
    source: {type: http, url: https://example.com/a}
    revision: v2
";
    parse(doc.as_bytes()).expect("two revisions of one name");
}

#[test]
fn test_validate_rejects_slash_in_name() {
    let doc = "
models:
  - name: nvidia/model
    source: {type: http, url: https://example.com/a}
    revision: v1
";
    assert!(
        parse(doc.as_bytes()).is_err(),
        "expected error for '/' in name"
    );
}

#[test]
fn test_validate_requires_source_fields() {
    for doc in [
        "models: [{name: x, source: {type: huggingface}, revision: v1}]",
        "models: [{name: x, source: {type: http}, revision: v1}]",
        "models: [{name: x, source: {type: bogus, url: https://example.com}, revision: v1}]",
    ] {
        assert!(
            parse(doc.as_bytes()).is_err(),
            "expected error for doc {doc:?}"
        );
    }
}

#[test]
fn test_selection_matches() {
    for (wanted, name, want) in [
        (vec!["*"], "anything", true),
        (vec!["nemotron-*"], "nemotron-3-nano", true),
        (vec!["nemotron-*"], "qwen-image", false),
        (vec!["exact-name"], "exact-name", true),
        (vec![], "anything", false),
    ] {
        let s = Selection {
            wanted: wanted.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        };
        assert_eq!(
            s.matches(name),
            want,
            "matches({name:?}) with wanted={wanted:?}"
        );
    }
}

#[test]
fn test_catalog_wanted() {
    let c = parse(VALID_DOC.as_bytes()).expect("parse");
    let sel = Selection {
        wanted: vec!["nemotron-*".into()],
        ..Default::default()
    };
    let got = c.wanted(&sel);
    assert!(
        got.len() == 1 && got[0].name == "nemotron-3-nano",
        "wanted = {got:?}"
    );
}

// Beyond the Go tests: the exact validation error text, which the CLI
// prints.
#[test]
fn validate_error_text() {
    for (doc, want) in [
        (
            "models: [{source: {type: http, url: u}, revision: v1}]",
            "catalog: entry 0: name is required",
        ),
        (
            "models: [{name: a/b, source: {type: http, url: u}, revision: v1}]",
            r#"catalog: model "a/b": name must not contain '/' (it is a URL path segment)"#,
        ),
        (
            "models: [{name: x, source: {type: http, url: u}}]",
            r#"catalog: model "x": revision is required (pin it)"#,
        ),
        (
            "models: [{name: x, source: {type: huggingface}, revision: v1}]",
            r#"catalog: model "x": huggingface source requires repo"#,
        ),
        (
            "models: [{name: x, source: {type: http}, revision: v1}]",
            r#"catalog: model "x": http source requires url"#,
        ),
        (
            "models: [{name: x, revision: v1}]",
            r#"catalog: model "x": source.type is required"#,
        ),
        (
            "models: [{name: x, source: {type: bogus}, revision: v1}]",
            r#"catalog: model "x": unknown source type "bogus""#,
        ),
        (
            "models: [{name: x, source: {type: http, url: u}, revision: v1, segment_sizes: [{path: '[', size: 4096}]}]",
            r#"catalog: model "x": segment_sizes: glob "[": syntax error in pattern"#,
        ),
        (
            "models: [{name: x, source: {type: http, url: u}, revision: v1, segment_sizes: [{path: a, size: 5000}]}]",
            r#"catalog: model "x": segment_sizes: a: size 5000 is not a multiple of 4 KiB from 4 KiB to 64 MiB"#,
        ),
    ] {
        assert_eq!(parse(doc.as_bytes()).unwrap_err().0, want, "doc {doc:?}");
    }
}

// Beyond the Go tests: YAML decoding as yaml.v3 does it.
#[test]
fn yaml_like_go() {
    // No document at all is EOF; a null document is an empty catalog.
    assert_eq!(parse(b"").unwrap_err().0, "parse catalog: EOF");
    assert_eq!(
        parse(b"# only a comment\n").unwrap_err().0,
        "parse catalog: EOF"
    );
    assert_eq!(parse(b"\n\n").unwrap_err().0, "parse catalog: EOF");
    assert_eq!(parse(b"~\n").expect("null doc"), Catalog::default());
    assert_eq!(parse(b"---\n").expect("empty doc"), Catalog::default());
    assert_eq!(
        parse(b"models:\n").expect("null models"),
        Catalog::default()
    );
    // Any scalar decodes into a string field as written.
    let c = parse(b"models: [{name: 123, source: {type: http, url: u}, revision: 1e10, notes: true, size_hint: 0x10}]")
        .expect("parse");
    assert_eq!(c.models[0].size_hint, 16);
    assert_eq!(
        (c.models[0].name.as_str(), c.models[0].revision.as_str()),
        ("123", "1e10")
    );
    assert_eq!(c.models[0].notes, "true");
    // Later documents are ignored.
    parse(b"models: []\n---\nbogus: 1\n").expect("second document");
    // Duplicate keys are an error.
    assert!(parse(b"models: []\nmodels: []\n").is_err());
}

#[test]
fn load_missing_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path().join("nope.yaml");
    assert_eq!(
        load(&p).unwrap_err().0,
        format!(
            "load catalog: open {}: no such file or directory",
            p.display()
        )
    );
}
