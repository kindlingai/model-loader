//! Process environment configuration.
//!
//! All `std::env::var*` lookups live here so runtime configuration is
//! explicit and testable without mutating process-global state.

#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};

/// Environment variable holding the bearer token for a TCP local API.
pub const LOCAL_TOKEN_ENV: &str = "MODEL_LOADER_LOCAL_TOKEN";

/// Default Hugging Face Hub endpoint when `HF_ENDPOINT` is unset.
pub const DEFAULT_HF_ENDPOINT: &str = "https://huggingface.co";

/// Trimmed value of an environment variable, or `None` if unset or blank.
fn trimmed_var(key: &str) -> Option<String> {
    let val = std::env::var_os(key)?;
    let s = val.to_string_lossy();
    let t = s.trim();
    (!t.is_empty()).then(|| t.to_string())
}

/// The local request API bearer token from `MODEL_LOADER_LOCAL_TOKEN`,
/// trimmed; empty when unset.
pub fn local_token() -> String {
    trimmed_var(LOCAL_TOKEN_ENV).unwrap_or_default()
}

/// The Windows machine name from `COMPUTERNAME`.
#[cfg(windows)]
pub fn computer_name() -> Option<String> {
    trimmed_var("COMPUTERNAME")
}

/// Resolves the Hugging Face token from `HF_TOKEN`, falling back to
/// `$HF_HOME/token` and then `~/.cache/huggingface/token`. Returns an empty
/// string when no token is configured.
pub fn hf_token() -> String {
    let env_token = trimmed_var("HF_TOKEN");
    let hf_home = std::env::var_os("HF_HOME").map(PathBuf::from);
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    hf_token_from(env_token.as_deref(), hf_home.as_deref(), home.as_deref())
}

/// Pure resolver for [`hf_token`], taking explicit overrides for testing.
pub(crate) fn hf_token_from(
    env_token: Option<&str>,
    hf_home: Option<&Path>,
    home: Option<&Path>,
) -> String {
    if let Some(tok) = env_token.map(str::trim).filter(|s| !s.is_empty()) {
        return tok.to_string();
    }
    if let Some(dir) = hf_home.filter(|p| !p.as_os_str().is_empty())
        && let Some(tok) = read_token_file(&dir.join("token"))
    {
        return tok;
    }
    if let Some(dir) = home.filter(|p| !p.as_os_str().is_empty())
        && let Some(tok) = read_token_file(&dir.join(".cache").join("huggingface").join("token"))
    {
        return tok;
    }
    String::new()
}

fn read_token_file(path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(path).ok()?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Resolves the Hugging Face Hub base URL from `HF_ENDPOINT`, defaulting to
/// [`DEFAULT_HF_ENDPOINT`].
pub fn hf_endpoint() -> String {
    hf_endpoint_from(trimmed_var("HF_ENDPOINT").as_deref())
}

/// Pure resolver for [`hf_endpoint`], taking an explicit override for testing.
pub(crate) fn hf_endpoint_from(val: Option<&str>) -> String {
    match val.map(str::trim).filter(|s| !s.is_empty()) {
        Some(v) => v.trim_end_matches('/').to_string(),
        None => DEFAULT_HF_ENDPOINT.to_string(),
    }
}

/// Test-only URL passed to an isolated subprocess when testing `SSL_CERT_FILE`.
#[cfg(test)]
pub(crate) fn test_tls_url() -> Option<String> {
    trimmed_var("MODEL_LOADER_TEST_TLS_URL")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hf_token_resolution_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hf_home = dir.path().join("hf_home");
        let home = dir.path().join("home");
        std::fs::create_dir_all(&hf_home).expect("mkdir hf_home");
        std::fs::create_dir_all(home.join(".cache/huggingface")).expect("mkdir home cache");
        std::fs::write(hf_home.join("token"), "  from_hf_home \n").expect("write");
        std::fs::write(home.join(".cache/huggingface/token"), "  from_home \n").expect("write");

        // Explicit HF_TOKEN takes precedence.
        assert_eq!(
            hf_token_from(Some("  from_env  "), Some(&hf_home), Some(&home)),
            "from_env"
        );
        // Blank HF_TOKEN falls through to $HF_HOME/token.
        assert_eq!(
            hf_token_from(Some("   "), Some(&hf_home), Some(&home)),
            "from_hf_home"
        );
        assert_eq!(
            hf_token_from(None, Some(&hf_home), Some(&home)),
            "from_hf_home"
        );
        // Missing $HF_HOME/token falls through to ~/.cache/huggingface/token.
        std::fs::remove_file(hf_home.join("token")).expect("rm");
        assert_eq!(
            hf_token_from(None, Some(&hf_home), Some(&home)),
            "from_home"
        );
        // Blank file yields empty string.
        std::fs::write(home.join(".cache/huggingface/token"), "  \n").expect("write");
        assert_eq!(hf_token_from(None, Some(&hf_home), Some(&home)), "");
    }

    #[test]
    fn hf_endpoint_resolution() {
        assert_eq!(hf_endpoint_from(None), DEFAULT_HF_ENDPOINT);
        assert_eq!(hf_endpoint_from(Some("   ")), DEFAULT_HF_ENDPOINT);
        assert_eq!(
            hf_endpoint_from(Some(" https://hf.internal:8443/ ")),
            "https://hf.internal:8443"
        );
    }
}
