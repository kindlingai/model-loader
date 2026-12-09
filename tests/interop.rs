//! Cross-implementation interop gates against the Go reference binary.
//!
//! Runs `tests/interop/run.py` (Python 3 stdlib), which starts Go and Rust
//! nodes on loopback against a local HTTP origin and checks they interoperate
//! (see the script's docstring for the gates). Ignored by default; run it with
//!
//! ```text
//! MODEL_LOADER_GO_BIN=/path/to/model-loader-go cargo test --test interop -- --ignored --nocapture
//! ```
//!
//! `MODEL_LOADER_RUST_BIN` picks the Rust binary; unset, it is the one this
//! crate builds. Setting both to the Go binary is the harness's own baseline.

use std::ffi::OsString;
use std::path::Path;
use std::process::Command;

#[test]
#[ignore = "needs MODEL_LOADER_GO_BIN and python3; run with --ignored"]
fn interop_go_rust() {
    let Some(go) = std::env::var_os("MODEL_LOADER_GO_BIN").filter(|v| !v.is_empty()) else {
        eprintln!("interop: skipped, MODEL_LOADER_GO_BIN is not set");
        return;
    };
    let rust = std::env::var_os("MODEL_LOADER_RUST_BIN")
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| OsString::from(env!("CARGO_BIN_EXE_model-loader")));
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/interop/run.py");
    let mut cmd = Command::new("python3");
    cmd.arg(&script)
        .env("MODEL_LOADER_GO_BIN", &go)
        .env("MODEL_LOADER_RUST_BIN", &rust);
    if let Some(gates) = std::env::var_os("INTEROP_GATES") {
        cmd.arg("--gates").arg(gates);
    }
    let status = cmd
        .status()
        .unwrap_or_else(|e| panic!("run {}: {e}", script.display()));
    assert!(status.success(), "interop gates failed: {status}");
}
