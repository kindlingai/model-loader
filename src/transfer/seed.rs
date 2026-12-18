use std::io::{Seek, SeekFrom};
use std::path::Path;

use tokio::io::AsyncReadExt;

use super::{Claims, Ctx, Error, Fetched, Fetcher, blocking};
use crate::catalog::Model;
use crate::source::BoxFuture;
use crate::store::{Manifest, Store};

#[derive(Clone)]
pub(crate) struct SeedFetcher {
    store: Store,
    model: String,
    revision: String,
}

impl SeedFetcher {
    pub(crate) fn new(root: &Path, m: &Model) -> Self {
        Self {
            store: Store::seed(root),
            model: m.name.clone(),
            revision: m.revision.clone(),
        }
    }

    pub(crate) fn manifest(&self) -> Option<Manifest> {
        let m = self.store.load_manifest(&self.model, &self.revision).ok()?;
        (m.model == self.model && m.revision == self.revision && m.validate().is_ok()).then_some(m)
    }

    fn range(&self, path: &str, offset: i64, length: i64) -> Option<Fetched> {
        let m = self.manifest()?;
        let fm = m.find(path)?;
        let end = if length > 0 {
            offset.checked_add(length)?
        } else {
            fm.size
        };
        let state = self.store.load_state(&m).ok()?;
        if !state.range_ready(fm, offset, end) {
            return None;
        }
        // Lazy manifests need recorded hashes even when a consumer wants only part of a file.
        let claims = if fm.hashed() {
            Claims::default()
        } else {
            let (sums, trusts) = crate::server::claims(&self.store, &m, fm, &state, offset, end)?;
            Claims {
                sums,
                trusts,
                origin: false,
                p2p: false,
            }
        };
        let mut file = self.store.read_file(&m, path).ok()?;
        if !file.metadata().ok()?.is_file() {
            return None;
        }
        file.seek(SeekFrom::Start(offset as u64)).ok()?;
        let body = Box::pin(tokio::fs::File::from_std(file).take((end - offset) as u64));
        Some(Fetched { body, claims })
    }
}

impl Fetcher for SeedFetcher {
    fn open<'a>(
        &'a self,
        ctx: &'a Ctx,
        path: &'a str,
        offset: i64,
        length: i64,
    ) -> BoxFuture<'a, Result<Fetched, Error>> {
        Box::pin(async move {
            let seed = self.clone();
            let path = path.to_owned();
            tokio::select! {
                _ = ctx.cancel.cancelled() => Err(ctx.done().await),
                result = blocking(move || seed.range(&path, offset, length)) => result?.ok_or_else(Error::range_unavailable),
            }
        })
    }
}
