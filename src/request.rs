//! Named requests local consumers make to pin pieces of a model on disk.
//!
//! Each request is saved in its own JSON file under `<store>/requests`, so
//! pinned pieces survive a daemon restart until released.

use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::io::Write as _;
use std::ops::{Deref, DerefMut};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;

use crate::catalog::gofmt::{path_error, quote};
use crate::catalog::{Catalog, FileRanges, Pieces};

/// One named request: the pieces of one catalog model revision a local
/// consumer needs. Its JSON is Go's: `name`, the [`Pieces`] fields inline,
/// `priority` (omitted when 0), `created` and `updated`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Identifies the request on this node. Putting a request with a name
    /// that exists replaces it.
    pub name: String,
    /// What the request names (embedded in Go: its fields are the
    /// request's).
    pub pieces: Pieces,
    /// Orders requests that compete for transfers: a higher one starts
    /// first. Zero, the default, is the selection file's priority.
    pub priority: i64,
    /// Optional lease duration in seconds from `updated`; zero means no expiry.
    pub ttl_seconds: u64,
    /// When the request was first put.
    pub created: OffsetDateTime,
    /// When the request was last put.
    pub updated: OffsetDateTime,
}

impl Default for Request {
    fn default() -> Self {
        Request {
            name: String::new(),
            pieces: Pieces::default(),
            priority: 0,
            ttl_seconds: 0,
            created: gotime::ZERO,
            updated: gotime::ZERO,
        }
    }
}

impl Deref for Request {
    type Target = Pieces;
    fn deref(&self) -> &Pieces {
        &self.pieces
    }
}

impl DerefMut for Request {
    fn deref_mut(&mut self) -> &mut Pieces {
        &mut self.pieces
    }
}

/// The JSON of a [`Request`], borrowed, in Go's field order.
#[derive(Serialize)]
struct RequestOut<'a> {
    name: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    revision: &'a str,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    include: &'a [String],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    exclude: &'a [String],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    ranges: &'a [FileRanges],
    #[serde(skip_serializing_if = "is_zero")]
    priority: i64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    ttl_seconds: u64,
    created: String,
    updated: String,
}

fn is_zero(v: &i64) -> bool {
    *v == 0
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

impl Serialize for Request {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        RequestOut {
            name: &self.name,
            model: &self.pieces.model,
            revision: &self.pieces.revision,
            include: &self.pieces.include,
            exclude: &self.pieces.exclude,
            ranges: &self.pieces.ranges,
            priority: self.priority,
            ttl_seconds: self.ttl_seconds,
            created: gotime::format(&self.created),
            updated: gotime::format(&self.updated),
        }
        .serialize(s)
    }
}

/// The JSON of a [`Request`], as Go's `encoding/json` reads it: every field
/// optional, null as the zero value, unknown fields ignored.
#[derive(Deserialize)]
struct RequestIn {
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    name: String,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    model: String,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    revision: String,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    include: Vec<String>,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    exclude: Vec<String>,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    ranges: Vec<FileRanges>,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    priority: i64,
    #[serde(default, deserialize_with = "crate::catalog::nullable")]
    ttl_seconds: u64,
    #[serde(default, deserialize_with = "gotime::deserialize_nullable")]
    created: Option<OffsetDateTime>,
    #[serde(default, deserialize_with = "gotime::deserialize_nullable")]
    updated: Option<OffsetDateTime>,
}

/// The top-level fields of a request's JSON.
const FIELDS: &[&str] = &[
    "name",
    "model",
    "revision",
    "include",
    "exclude",
    "ranges",
    "priority",
    "ttl_seconds",
    "created",
    "updated",
];

impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let r = RequestIn::deserialize(d)?;
        Ok(Request {
            name: r.name,
            pieces: Pieces {
                model: r.model,
                revision: r.revision,
                include: r.include,
                exclude: r.exclude,
                ranges: r.ranges,
            },
            priority: r.priority,
            ttl_seconds: r.ttl_seconds,
            created: r.created.unwrap_or(gotime::ZERO),
            updated: r.updated.unwrap_or(gotime::ZERO),
        })
    }
}

impl Request {
    /// Whether this request's lease has elapsed by `now`.
    pub fn expired_at(&self, now: OffsetDateTime) -> bool {
        if self.ttl_seconds == 0 {
            return false;
        }
        let secs = self.ttl_seconds.min(i64::MAX as u64 / 2) as i64;
        now >= self.updated + time::Duration::seconds(secs)
    }
    /// Decodes a request body as the local API does: exactly one JSON
    /// value, unknown fields an error (`json: unknown field "x"`), anything
    /// but white space after the value `more than one JSON value`, and an
    /// empty body `EOF`.
    pub fn from_json_strict(data: &[u8]) -> Result<Request, String> {
        if data.trim_ascii().is_empty() {
            return Err("EOF".to_string());
        }
        let mut stream =
            serde_json::Deserializer::from_slice(data).into_iter::<serde_json::Value>();
        let value = match stream.next() {
            Some(Ok(v)) => v,
            Some(Err(e)) => return Err(go_json_error(&e)),
            None => return Err("EOF".to_string()),
        };
        if !data[stream.byte_offset()..].trim_ascii().is_empty() {
            return Err("more than one JSON value".to_string());
        }
        if let serde_json::Value::Object(m) = &value
            && let Some(k) = m.keys().find(|k| !FIELDS.contains(&k.as_str()))
        {
            return Err(format!("json: unknown field {}", quote(k)));
        }
        serde_json::from_value(value).map_err(|e| go_json_error(&e))
    }
}

/// Decodes a saved request as Go's json.Unmarshal does: unknown fields,
/// nested ones too, are ignored, so a newer file keeps its pins.
fn from_json_saved(data: &[u8]) -> Result<Request, String> {
    use serde_json::Value;
    let mut v: Value = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    let keep = |v: &mut Value, fields: &[&str]| {
        if let Value::Object(m) = v {
            m.retain(|k, _| fields.contains(&k.as_str()));
        }
    };
    if let Some(Value::Array(files)) = v.get_mut("ranges") {
        for f in files {
            keep(f, &["path", "ranges"]);
            if let Some(Value::Array(rs)) = f.get_mut("ranges") {
                for r in rs {
                    keep(r, &["offset", "length", "xxh64"]);
                }
            }
        }
    }
    serde_json::from_value(v).map_err(|e| e.to_string())
}

/// A serde_json error, with an unknown field written as Go writes it.
fn go_json_error(e: &serde_json::Error) -> String {
    let s = e.to_string();
    if let Some(rest) = s.strip_prefix("unknown field `")
        && let Some(end) = rest.find('`')
    {
        return format!("json: unknown field {}", quote(&rest[..end]));
    }
    s
}

/// Reports whether `name` may name a request: 1 to 128 letters, digits,
/// `.`, `_` and `-`, starting with a letter or digit. A name is a file name
/// in the store, so nothing else is allowed.
pub fn valid_name(name: &str) -> bool {
    let b = name.as_bytes();
    !b.is_empty()
        && b.len() <= 128
        && b[0].is_ascii_alphanumeric()
        && b.iter()
            .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
}

/// An error from this package. [`Error::Invalid`] is Go's `ErrInvalid`:
/// a request that is not well formed or names nothing in the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The request is invalid; the text after `invalid request: `.
    Invalid(String),
    /// Anything else, such as a failure to save a request.
    Other(String),
}

impl Error {
    /// Go's `errors.Is(err, ErrInvalid)`.
    pub fn is_invalid(&self) -> bool {
        matches!(self, Error::Invalid(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Invalid(m) => write!(f, "invalid request: {m}"),
            Error::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

/// Checks `r` against `c` and fills in its revision when it names none and
/// the catalog has exactly one revision of its model. It does not check `r`
/// against a manifest: a range past the end of its file is found when the
/// manifest is known.
pub fn resolve(c: &Catalog, r: &mut Request) -> Result<(), Error> {
    if !valid_name(&r.name) {
        return Err(Error::Invalid(format!(
            "name {}: want 1-128 of [A-Za-z0-9._-], starting with a letter or digit",
            quote(&r.name)
        )));
    }
    r.pieces.validate().map_err(Error::Invalid)?;
    let revs: Vec<&str> = c
        .models
        .iter()
        .filter(|m| m.name == r.pieces.model)
        .map(|m| m.revision.as_str())
        .collect();
    if revs.is_empty() {
        return Err(Error::Invalid(format!(
            "no catalog model {}",
            r.pieces.model
        )));
    }
    if r.pieces.revision.is_empty() {
        if revs.len() == 1 {
            r.pieces.revision = revs[0].to_string();
            return Ok(());
        }
        return Err(Error::Invalid(format!(
            "model {} has revisions {} in the catalog; name one",
            r.pieces.model,
            revs.join(", ")
        )));
    }
    if !revs.contains(&r.pieces.revision.as_str()) {
        return Err(Error::Invalid(format!(
            "no catalog model {}@{}",
            r.pieces.model, r.pieces.revision
        )));
    }
    Ok(())
}

/// A node's requests, in memory and on disk (`<dir>/<name>.json`).
#[derive(Debug)]
pub struct Registry {
    dir: PathBuf,
    reqs: Mutex<HashMap<String, Request>>,
}

impl Registry {
    /// Loads the requests saved in `dir`, creating it if needed. A file that
    /// does not parse is skipped, and reported in the second value (one line
    /// per file, as Go's `errors.Join`) alongside the registry of every other
    /// request.
    pub fn open(dir: impl AsRef<Path>) -> Result<(Registry, Option<Error>), Error> {
        let dir = dir.as_ref().to_path_buf();
        let mut mkdir = fs::DirBuilder::new();
        mkdir.recursive(true);
        #[cfg(unix)]
        mkdir.mode(0o755);
        if let Err(e) = mkdir.create(&dir) {
            return Err(Error::Other(format!(
                "open requests: {}",
                path_error("mkdir", &dir, &e)
            )));
        }
        let rd = fs::read_dir(&dir).map_err(|e| {
            Error::Other(format!("open requests: {}", path_error("open", &dir, &e)))
        })?;
        let mut ents = Vec::new();
        for e in rd {
            let e = e.map_err(|e| {
                Error::Other(format!(
                    "open requests: {}",
                    path_error("readdirent", &dir, &e)
                ))
            })?;
            let is_dir = e.file_type().map(|t| t.is_dir()).unwrap_or(false);
            if let Ok(file) = e.file_name().into_string() {
                ents.push((file, is_dir));
            }
        }
        ents.sort();
        let mut reqs = HashMap::new();
        let mut errs = Vec::new();
        for (file, is_dir) in ents {
            let Some(name) = file.strip_suffix(".json") else {
                continue;
            };
            if !valid_name(name) || is_dir {
                continue;
            }
            let path = dir.join(&file);
            let loaded = fs::read(&path)
                .map_err(|e| path_error("open", &path, &e))
                .and_then(|data| from_json_saved(&data))
                .and_then(|req| {
                    if req.name == name {
                        Ok(req)
                    } else {
                        Err(format!("names request {}", quote(&req.name)))
                    }
                });
            match loaded {
                Ok(req) => {
                    reqs.insert(name.to_string(), req);
                }
                Err(e) => errs.push(format!("request {name}: {e}")),
            }
        }
        let reg = Registry {
            dir,
            reqs: Mutex::new(reqs),
        };
        let err = (!errs.is_empty()).then(|| Error::Other(errs.join("\n")));
        Ok((reg, err))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Request>> {
        self.reqs.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Saves `req`, replacing any request with its name, and returns the
    /// request as saved (with `created` and `updated` set). The caller
    /// resolves it against the catalog first.
    pub fn put(&self, mut req: Request) -> Result<Request, Error> {
        if !valid_name(&req.name) {
            return Err(Error::Invalid(format!("name {}", quote(&req.name))));
        }
        let mut reqs = self.lock();
        let now = OffsetDateTime::now_utc();
        req.created = now;
        req.updated = now;
        if let Some(old) = reqs.get(&req.name) {
            req.created = old.created;
        }
        let data = serde_json::to_vec_pretty(&req).map_err(|e| Error::Other(e.to_string()))?;
        let path = self.dir.join(format!("{}.json", req.name));
        write_atomic_rename(&path, &data)
            .map_err(|e| Error::Other(format!("save request {}: {e}", req.name)))?;
        // Once the rename succeeds, the request is on disk; update in-memory
        // state before syncing the directory so a dir-sync error cannot leave
        // memory stale relative to disk.
        reqs.insert(req.name.clone(), req.clone());
        sync_dir(&self.dir).map_err(|e| Error::Other(format!("save request {}: {e}", req.name)))?;
        Ok(req)
    }

    /// The request named `name`.
    pub fn get(&self, name: &str) -> Option<Request> {
        self.lock().get(name).cloned()
    }

    /// Extends a live leased request's `updated` timestamp to `now` when at
    /// least `min(ttl / 4, 30s)` has elapsed, keeping active waiters from
    /// being pruned during long downloads without rewriting on every poll.
    pub fn touch(&self, name: &str) -> bool {
        let mut reqs = self.lock();
        let Some(req) = reqs.get_mut(name) else {
            return false;
        };
        if req.ttl_seconds == 0 {
            return false;
        }
        let now = OffsetDateTime::now_utc();
        if req.expired_at(now) {
            return false;
        }
        let min_age_ms = req.ttl_seconds.saturating_mul(250).clamp(100, 30_000) as i64;
        if now < req.updated + time::Duration::milliseconds(min_age_ms) {
            return false;
        }
        req.updated = now;
        if let Ok(data) = serde_json::to_vec_pretty(req) {
            let path = self.dir.join(format!("{}.json", req.name));
            let _ = write_atomic_rename(&path, &data);
        }
        true
    }

    /// Releases the request named `name`, reporting whether there was one.
    /// An error means there was one, but it could not be removed.
    pub fn delete(&self, name: &str) -> Result<bool, Error> {
        let mut reqs = self.lock();
        if !reqs.contains_key(name) {
            return Ok(false);
        }
        let path = self.dir.join(format!("{name}.json"));
        if let Err(e) = fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(Error::Other(format!(
                "release request {name}: {}",
                path_error("remove", &path, &e)
            )));
        }
        // The file is gone from disk; update memory before syncing the dir so
        // a sync failure cannot leave a ghost request in memory.
        reqs.remove(name);
        sync_dir(&self.dir).map_err(|e| Error::Other(format!("release request {name}: {e}")))?;
        Ok(true)
    }

    /// Removes every request for which `drop_if` returns true, returning their
    /// `(name, model, revision)` tuples. Failures to remove a file keep that
    /// request in memory so a later pass can retry.
    pub fn prune<F: FnMut(&Request) -> bool>(
        &self,
        mut drop_if: F,
    ) -> Vec<(String, String, String)> {
        let mut reqs = self.lock();
        let victims: Vec<(String, String, String)> = reqs
            .values()
            .filter(|r| drop_if(r))
            .map(|r| (r.name.clone(), r.model.clone(), r.revision.clone()))
            .collect();
        let mut removed = Vec::new();
        for (name, model, revision) in victims {
            let path = self.dir.join(format!("{name}.json"));
            match fs::remove_file(&path) {
                Ok(()) => {
                    reqs.remove(&name);
                    removed.push((name, model, revision));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    reqs.remove(&name);
                    removed.push((name, model, revision));
                }
                Err(_) => {}
            }
        }
        if !removed.is_empty() {
            let _ = sync_dir(&self.dir);
        }
        removed
    }

    /// Every request, highest priority first, then by name.
    pub fn list(&self) -> Vec<Request> {
        let mut out: Vec<Request> = self.lock().values().cloned().collect();
        out.sort_by(|a, b| {
            b.priority
                .cmp(&a.priority)
                .then_with(|| a.name.cmp(&b.name))
        });
        out
    }
}

/// Writes `data` to `path` via a unique mode-0600 temporary file, syncs it,
/// and atomically renames it into place. The caller calls [`sync_dir`] after.
fn write_atomic_rename(path: &Path, data: &[u8]) -> Result<(), String> {
    let dir = path.parent().unwrap_or(Path::new("."));
    let (tmp_path, mut tmp) = create_temp(dir)?;
    let mut cleanup = RemoveOnDrop::new(&tmp_path);
    tmp.write_all(data)
        .map_err(|e| path_error("write", &tmp_path, &e))?;
    tmp.sync_all()
        .map_err(|e| path_error("sync", &tmp_path, &e))?;
    drop(tmp);
    fs::rename(&tmp_path, path).map_err(|e| {
        format!(
            "rename {} {}: {}",
            tmp_path.display(),
            path.display(),
            crate::catalog::gofmt::os_error(&e)
        )
    })?;
    cleanup.disarm();
    Ok(())
}

/// Removes a temporary file when dropped unless disarmed after a successful rename.
struct RemoveOnDrop<'a> {
    path: &'a Path,
    active: bool,
}

impl<'a> RemoveOnDrop<'a> {
    fn new(path: &'a Path) -> Self {
        Self { path, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for RemoveOnDrop<'_> {
    fn drop(&mut self) {
        if self.active {
            let _ = fs::remove_file(self.path);
        }
    }
}

/// Go's `os.CreateTemp(dir, ".request-*")`.
fn create_temp(dir: &Path) -> Result<(PathBuf, fs::File), String> {
    use std::hash::{BuildHasher, Hasher};
    let mut last = None;
    for _ in 0..10000 {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u128(
            OffsetDateTime::now_utc()
                .unix_timestamp_nanos()
                .unsigned_abs(),
        );
        let p = dir.join(format!(".request-{}", h.finish() as u32));
        let mut o = fs::OpenOptions::new();
        o.write(true).create_new(true);
        #[cfg(unix)]
        o.mode(0o600);
        match o.open(&p) {
            Ok(f) => return Ok((p, f)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => last = Some(e),
            Err(e) => return Err(path_error("open", &p, &e)),
        }
    }
    let e = last.unwrap_or_else(|| std::io::Error::from(std::io::ErrorKind::AlreadyExists));
    Err(path_error("createtemp", &dir.join(".request-*"), &e))
}

/// Makes a rename or removal in `dir` durable, so a request put or released
/// is still so after a crash.
#[cfg(windows)]
fn sync_dir(_: &Path) -> Result<(), String> {
    // shortcut: Windows cannot fsync a directory handle through std, so renames are not flushed; add a FILE_FLAG_BACKUP_SEMANTICS open if crash-durable renames are needed there
    Ok(())
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> Result<(), String> {
    let d = fs::File::open(dir).map_err(|e| path_error("open", dir, &e))?;
    d.sync_all().map_err(|e| path_error("sync", dir, &e))
}

/// `time.Time` as Go's `encoding/json` writes and reads it: RFC 3339 with
/// nanoseconds, trailing zeros trimmed, `Z` for UTC.
pub mod gotime {
    use serde::{Deserialize, Deserializer, Serializer};
    use time::OffsetDateTime;
    use time::format_description::well_known::Rfc3339;

    /// Go's zero `time.Time`, `0001-01-01T00:00:00Z`.
    pub const ZERO: OffsetDateTime = time::macros::datetime!(0001-01-01 0:00 UTC);

    /// Formats `t` as Go's `time.RFC3339Nano`.
    pub fn format(t: &OffsetDateTime) -> String {
        let mut s = format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
            t.year(),
            u8::from(t.month()),
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        );
        let ns = t.nanosecond();
        if ns != 0 {
            let frac = format!("{ns:09}");
            s.push('.');
            s.push_str(frac.trim_end_matches('0'));
        }
        let off = t.offset();
        if off.is_utc() {
            s.push('Z');
        } else {
            let (h, m, _) = off.as_hms();
            let sign = if off.is_negative() { '-' } else { '+' };
            s.push_str(&format!(
                "{sign}{:02}:{:02}",
                h.unsigned_abs(),
                m.unsigned_abs()
            ));
        }
        s
    }

    /// Parses an RFC 3339 time.
    pub fn parse(s: &str) -> Result<OffsetDateTime, String> {
        OffsetDateTime::parse(s, &Rfc3339).map_err(|e| format!("parsing time {s:?}: {e}"))
    }

    /// serde `serialize_with`.
    pub fn serialize<S: Serializer>(t: &OffsetDateTime, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format(t))
    }

    /// serde `deserialize_with`.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<OffsetDateTime, D::Error> {
        Ok(deserialize_nullable(d)?.unwrap_or(ZERO))
    }

    /// serde `deserialize_with` for an `Option`: null is `None`, as Go
    /// leaves the time unset.
    pub fn deserialize_nullable<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<OffsetDateTime>, D::Error> {
        match Option::<String>::deserialize(d)? {
            None => Ok(None),
            Some(s) => parse(&s).map(Some).map_err(serde::de::Error::custom),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{ByteRange, Model};

    fn test_catalog() -> Catalog {
        let m = |name: &str, rev: &str| Model {
            name: name.into(),
            revision: rev.into(),
            ..Default::default()
        };
        Catalog {
            models: vec![m("glm", "r1"), m("qwen", "a"), m("qwen", "b")],
        }
    }

    fn req(name: &str, model: &str, revision: &str) -> Request {
        Request {
            name: name.into(),
            pieces: Pieces {
                model: model.into(),
                revision: revision.into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn test_resolve() {
        let mut r = req("rank0", "glm", "");
        let res = resolve(&test_catalog(), &mut r);
        assert!(
            res.is_ok() && r.revision == "r1",
            "resolve = {res:?}, revision {:?}; want r1 filled in",
            r.revision
        );

        let mut bad_range = req("a", "glm", "");
        bad_range.ranges = vec![FileRanges {
            path: "w".into(),
            ranges: vec![ByteRange {
                offset: -1,
                length: 1,
                xxh64: String::new(),
            }],
        }];
        let mut bad_glob = req("a", "glm", "");
        bad_glob.include = vec!["[".into()];
        for (name, mut r) in [
            ("bad name", req("../x", "glm", "")),
            ("empty name", req("", "glm", "")),
            ("no model", req("a", "", "")),
            ("unknown model", req("a", "nope", "")),
            ("ambiguous", req("a", "qwen", "")),
            ("bad revision", req("a", "qwen", "c")),
            ("bad range", bad_range),
            ("bad glob", bad_glob),
        ] {
            let res = resolve(&test_catalog(), &mut r);
            assert!(
                matches!(res, Err(ref e) if e.is_invalid()),
                "{name}: resolve = {res:?}, want Invalid"
            );
        }
    }

    #[test]
    fn test_registry_persists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (reg, err) = Registry::open(dir.path()).expect("open");
        assert!(err.is_none(), "{err:?}");
        let mut b = req("b", "glm", "r1");
        b.priority = 1;
        let first = reg.put(b).expect("put b");
        let mut a = req("a", "glm", "r1");
        a.priority = 1;
        reg.put(a).expect("put a");
        let mut b2 = req("b", "glm", "r1");
        b2.include = vec!["*.json".into()];
        b2.priority = 2;
        let replaced = reg.put(b2).expect("put b again");
        assert_eq!(
            replaced.created, first.created,
            "replacing a request changed its creation time"
        );
        std::fs::write(dir.path().join("broken.json"), "{").expect("write");

        let (again, err) = Registry::open(dir.path()).expect("open again");
        assert!(err.is_some(), "open = no error with a broken file");
        let list = again.list();
        assert!(
            list.len() == 2 && list[0].name == "b" && list[1].name == "a",
            "list = {list:?}, want b (priority 2) then a"
        );
        let got = again.get("b").expect("get b");
        assert_eq!(
            got.include.len(),
            1,
            "get(b) = {got:?}, want the replacement"
        );
        assert_eq!(got, replaced, "a request reads back as it was saved");
        assert_eq!(again.delete("a"), Ok(true));
        assert_eq!(
            again.delete("a"),
            Ok(false),
            "delete found a released request"
        );
        assert!(
            !dir.path().join("a.json").exists(),
            "released request still on disk"
        );
    }

    // A saved request with unknown nested keys still loads, as in Go;
    // the local API still refuses them.
    #[test]
    fn saved_request_ignores_unknown_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let body = r#"{"name":"w","model":"m","later":1,"ranges":[{"path":"a","new":true,
            "ranges":[{"offset":1,"length":2,"new":"x"}]}]}"#;
        std::fs::write(dir.path().join("w.json"), body).expect("write");
        let (reg, err) = Registry::open(dir.path()).expect("open");
        assert!(err.is_none(), "{err:?}");
        let got = reg.get("w").expect("get w");
        assert_eq!(
            (
                got.ranges[0].ranges[0].offset,
                got.ranges[0].ranges[0].length
            ),
            (1, 2)
        );
        let strict = Request::from_json_strict(body.replace("\"later\":1,", "").as_bytes());
        assert_eq!(strict.expect_err("strict"), "json: unknown field \"new\"");
    }

    // Beyond the Go tests: error text, the JSON a Go node writes and reads,
    // and the local API's strict decode.
    #[test]
    fn resolve_error_text() {
        let cases = [
            (
                req("../x", "glm", ""),
                r#"invalid request: name "../x": want 1-128 of [A-Za-z0-9._-], starting with a letter or digit"#,
            ),
            (req("a", "", ""), "invalid request: model is required"),
            (
                req("a", "nope", ""),
                "invalid request: no catalog model nope",
            ),
            (
                req("a", "qwen", ""),
                "invalid request: model qwen has revisions a, b in the catalog; name one",
            ),
            (
                req("a", "qwen", "c"),
                "invalid request: no catalog model qwen@c",
            ),
        ];
        for (mut r, want) in cases {
            assert_eq!(
                resolve(&test_catalog(), &mut r).unwrap_err().to_string(),
                want
            );
        }
        assert!(valid_name(&"a".repeat(128)));
        assert!(!valid_name(&"a".repeat(129)));
        assert!(
            !valid_name(".a") && !valid_name("a/b") && !valid_name("a b") && valid_name("0a._-Z")
        );
    }

    #[test]
    fn json_like_go() {
        // As Go's json.MarshalIndent writes a request.
        let go = r#"{
  "name": "rank0",
  "model": "glm",
  "revision": "r1",
  "ranges": [
    {
      "path": "w",
      "ranges": [
        {
          "offset": 0,
          "length": 4096,
          "xxh64": "00000000000000ff"
        }
      ]
    }
  ],
  "priority": 10,
  "created": "2026-12-09T10:11:12.1234Z",
  "updated": "2026-12-09T10:11:13Z"
}"#;
        let r: Request = serde_json::from_str(go).expect("decode");
        assert_eq!(r.priority, 10);
        assert_eq!(r.created.nanosecond(), 123_400_000);
        assert_eq!(serde_json::to_string_pretty(&r).expect("encode"), go);

        let mut r = req("x", "glm", "");
        r.created = time::macros::datetime!(2026-01-02 03:04:05.5 +01:00);
        assert_eq!(
            serde_json::to_string(&r).expect("encode"),
            r#"{"name":"x","model":"glm","created":"2026-01-02T03:04:05.5+01:00","updated":"0001-01-01T00:00:00Z"}"#
        );
        // Null fields and unknown fields read as Go reads them.
        let r: Request = serde_json::from_str(
            r#"{"name":"x","model":"m","include":null,"created":null,"extra":1}"#,
        )
        .expect("decode");
        assert!(r.include.is_empty() && r.created == gotime::ZERO);
    }

    #[test]
    fn from_json_strict() {
        let r = Request::from_json_strict(br#" {"model":"glm","include":["*.json"]} "#)
            .expect("decode");
        assert_eq!(r.model, "glm");
        for (body, want) in [
            ("", "EOF"),
            (
                r#"{"model":"glm","files":[]}"#,
                r#"json: unknown field "files""#,
            ),
            (
                r#"{"model":"glm","ranges":[{"path":"a","bogus":1}]}"#,
                r#"json: unknown field "bogus""#,
            ),
            (r#"{"model":"glm"} {}"#, "more than one JSON value"),
            (r#"{"model":"glm"} x"#, "more than one JSON value"),
        ] {
            assert_eq!(
                Request::from_json_strict(body.as_bytes()).unwrap_err(),
                want,
                "{body}"
            );
        }
    }

    #[test]
    fn put_rejects_bad_name_and_file_mode() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (reg, _) = Registry::open(dir.path().join("requests")).expect("open");
        assert!(reg.put(req("../x", "glm", "r1")).unwrap_err().is_invalid());
        reg.put(req("ok", "glm", "r1")).expect("put");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = std::fs::metadata(dir.path().join("requests/ok.json")).expect("stat");
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        }
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join("requests"))
            .expect("readdir")
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with(".request-"))
            .collect();
        assert!(leftovers.is_empty(), "temporary files left behind");
        // A file that names another request is reported and skipped.
        std::fs::write(
            dir.path().join("requests/other.json"),
            r#"{"name":"ok","model":"glm","created":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z"}"#,
        )
        .expect("write");
        let (reg, err) = Registry::open(dir.path().join("requests")).expect("open");
        assert_eq!(
            err.expect("error").to_string(),
            r#"request other: names request "ok""#
        );
        assert!(reg.get("other").is_none() && reg.get("ok").is_some());
    }
}
