//! Catalog and selection TOML parsing and validation tests.

use super::*;

const VALID_DOC: &str = r#"
[[models]]
name = "nemotron-3-nano"
revision = "abc1234"
size_hint = 19400000000

[models.source]
type = "huggingface"
repo = "nvidia/nemotron-3-nano-30b-a3b"

[[models]]
name = "tiny-http-model"
revision = "v1"

[models.source]
type = "http"
url = "https://example.com/models/tiny"
"#;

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

#[test]
fn test_parse_rejects_unknown_fields() {
    let doc = r#"
[[models]]
name = "x"
revision = "v1"
typo_field = "oops"

[models.source]
type = "http"
url = "https://example.com"
"#;
    assert!(
        parse(doc.as_bytes()).is_err(),
        "expected error for unknown field"
    );
}

#[test]
fn test_validate_requires_revision() {
    let doc = r#"
[[models]]
name = "x"

[models.source]
type = "http"
url = "https://example.com"
"#;
    assert!(
        parse(doc.as_bytes()).is_err(),
        "expected error for missing revision"
    );
}

#[test]
fn test_validate_rejects_duplicate_name_and_revision() {
    let doc = r#"
[[models]]
name = "dup"
revision = "v1"
source = { type = "http", url = "https://example.com/a" }

[[models]]
name = "dup"
revision = "v1"
source = { type = "http", url = "https://example.com/b" }
"#;
    assert_eq!(
        parse(doc.as_bytes()).unwrap_err().0,
        "catalog: duplicate model dup@v1"
    );
}

#[test]
fn test_validate_allows_one_name_at_two_revisions() {
    let doc = r#"
[[models]]
name = "drafter"
revision = "v1"
source = { type = "http", url = "https://example.com/a" }

[[models]]
name = "drafter"
revision = "v2"
source = { type = "http", url = "https://example.com/a" }
"#;
    parse(doc.as_bytes()).expect("two revisions of one name");
}

#[test]
fn test_validate_rejects_unsafe_names_and_revisions() {
    for bad_name in ["nvidia/model", ".", "..", "a\\b", "a\0b"] {
        let c = Catalog {
            models: vec![Model {
                name: bad_name.into(),
                revision: "v1".into(),
                source: Source {
                    kind: SourceType::Http,
                    url: "https://example.com/a".into(),
                    ..Default::default()
                },
                ..Default::default()
            }],
        };
        assert!(
            c.validate().is_err(),
            "expected error for model name {bad_name:?}"
        );
    }
    for bad_rev in [
        ".",
        "..",
        "/main",
        "main/",
        "refs/../main",
        "refs/./main",
        "refs//pr/1",
        "refs\\pr",
        "v1\0x",
    ] {
        let c = Catalog {
            models: vec![Model {
                name: "ok".into(),
                revision: bad_rev.into(),
                source: Source {
                    kind: SourceType::Http,
                    url: "https://example.com/a".into(),
                    ..Default::default()
                },
                ..Default::default()
            }],
        };
        assert!(
            c.validate().is_err(),
            "expected error for revision {bad_rev:?}"
        );
    }
    // Nested branch/ref revisions with clean slash segments are permitted.
    let c = Catalog {
        models: vec![Model {
            name: "ok".into(),
            revision: "refs/pr/1".into(),
            source: Source {
                kind: SourceType::Http,
                url: "https://example.com/a".into(),
                ..Default::default()
            },
            ..Default::default()
        }],
    };
    c.validate().expect("refs/pr/1 is a valid revision");
}

#[test]
fn test_validate_requires_source_fields() {
    for doc in [
        r#"[[models]]
name = "x"
revision = "v1"
source = { type = "huggingface" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { type = "http" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { type = "bogus" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { url = "https://example.com", repo = "org/model" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { url = "https://example.com", magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { magnet = "https://not-a-magnet" }"#,
        r#"[[models]]
name = "x"
revision = "v1"
source = { magnet = "magnet:?dn=missing-hash" }"#,
    ] {
        assert!(
            parse(doc.as_bytes()).is_err(),
            "expected error for doc {doc:?}"
        );
    }
}

#[test]
fn test_validate_p2p_and_optional_type_locator_table() {
    let v2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let v1 = "0123456789abcdef0123456789abcdef01234567";
    let doc = format!(
        r#"
[[models]]
name = "p2p-only"
revision = "abc1234"
[models.source]
magnet = "magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}"

[[models]]
name = "hub-only"
revision = "abc1234"
[models.source]
repo = "kindlingai/demo"

[[models]]
name = "dual"
revision = "abc1234"
[models.source]
magnet = "magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}"
repo = "kindlingai/demo"

[[models]]
name = "plain-http"
revision = "v1"
[models.source]
url = "https://files.example/m"

[[models]]
name = "ignored-type"
revision = "v1"
[models.source]
type = "ignored-legacy"
repo = "kindlingai/demo"
"#
    );
    let c = parse(doc.as_bytes()).expect("valid locator table");
    assert_eq!(c.models.len(), 5);
    assert!(c.models[0].source.is_p2p_only());
    assert_eq!(c.models[0].source.api_kind(), "p2p");
    assert!(!c.models[1].source.is_p2p_only());
    assert_eq!(c.models[1].source.api_kind(), "huggingface");
    assert!(c.models[2].source.has_magnet() && c.models[2].source.has_repo());
    assert_eq!(c.models[2].source.api_kind(), "huggingface");
    assert!(c.models[3].source.has_url());
    assert_eq!(c.models[3].source.api_kind(), "http");
    assert_eq!(
        c.models[4].source.origin_kind(),
        Some(SourceType::HuggingFace)
    );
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
fn test_selection_remove_entries() {
    let rev = "0123456789abcdef0123456789abcdef01234567";
    let s = parse_selection(
        format!("[[remove]]\nid = \"abc123def456\"\nmodel = \"m\"\nrevision = \"{rev}\"\n")
            .as_bytes(),
    )
    .expect("valid removal");
    assert_eq!(s.remove.len(), 1);
    assert_eq!(s.remove[0].revision, rev);
    let bad = |id: &str, model: &str, revision: &str| {
        let doc =
            format!("[[remove]]\nid = \"{id}\"\nmodel = \"{model}\"\nrevision = \"{revision}\"\n");
        parse_selection(doc.as_bytes()).is_err()
    };
    assert!(bad("short", "m", rev), "id length");
    assert!(bad("ABC123DEF456", "m", rev), "id case");
    assert!(bad("abc123def456", "../m", rev), "model path");
    assert!(bad("abc123def456", "m", "main"), "branch revision");
    assert!(
        bad("abc123def456", "m", &rev.to_uppercase()),
        "revision case"
    );
    let dup = format!(
        "[[remove]]\nid = \"abc123def456\"\nmodel = \"m\"\nrevision = \"{rev}\"\n[[remove]]\nid = \"abc123def456\"\nmodel = \"n\"\nrevision = \"{rev}\"\n"
    );
    assert!(parse_selection(dup.as_bytes()).is_err(), "duplicate id");
    assert!(
        parse_selection(
            b"[[remove]]\nid = \"abc123def456\"\nmodel = \"m\"\nrevision = \"x\"\nextra = 1\n"
        )
        .is_err(),
        "unknown field"
    );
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

#[test]
fn validate_error_text() {
    for (doc, want) in [
        (
            r#"[[models]]
revision = "v1"
source = { type = "http", url = "u" }"#,
            "catalog: entry 0: name is required",
        ),
        (
            r#"[[models]]
name = "a/b"
revision = "v1"
source = { type = "http", url = "u" }"#,
            r#"catalog: model "a/b": name must not contain '/' (it is a URL path segment)"#,
        ),
        (
            r#"[[models]]
name = "x"
source = { type = "http", url = "u" }"#,
            r#"catalog: model "x": revision is required (pin it)"#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1"
source = { type = "huggingface" }"#,
            r#"catalog: model "x": huggingface source requires repo"#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1"
source = { type = "http" }"#,
            r#"catalog: model "x": http source requires url"#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1""#,
            r#"catalog: model "x": source requires repo, magnet, or url"#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1"
source = { type = "bogus" }"#,
            r#"catalog: model "x": unknown source type "bogus""#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1"
source = { type = "http", url = "u" }
segment_sizes = [{ path = "[", size = 4096 }]"#,
            r#"catalog: model "x": segment_sizes: glob "[": syntax error in pattern"#,
        ),
        (
            r#"[[models]]
name = "x"
revision = "v1"
source = { type = "http", url = "u" }
segment_sizes = [{ path = "a", size = 5000 }]"#,
            r#"catalog: model "x": segment_sizes: a: size 5000 is not a multiple of 4 KiB from 4 KiB to 64 MiB"#,
        ),
    ] {
        assert_eq!(parse(doc.as_bytes()).unwrap_err().0, want, "doc {doc:?}");
    }
}

#[test]
fn toml_empty_and_duplicate_keys() {
    assert_eq!(parse(b"").expect("empty toml"), Catalog::default());
    assert_eq!(
        parse(b"# only a comment\n").expect("comment toml"),
        Catalog::default()
    );
    assert_eq!(
        parse_selection(b"").expect("empty selection"),
        Selection::default()
    );
    // Duplicate keys are rejected by TOML.
    assert!(parse(b"models = []\nmodels = []\n").is_err());
}

#[test]
fn load_missing_file_is_not_found() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path().join("nope.toml");
    let err = load(&p).unwrap_err();
    assert!(err.is_not_found(), "expected NotFound, got {err:?}");
    assert_eq!(
        err.0,
        format!("load catalog: open {}: {}", p.display(), gofmt::NOT_FOUND)
    );
    let sel_err = load_selection(&p).unwrap_err();
    assert!(sel_err.is_not_found(), "expected NotFound, got {sel_err:?}");
}
