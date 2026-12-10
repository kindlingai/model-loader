//! Relay mode: serving ranges this node does not hold from the nodes it
//! relays for.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::{BoxFuture, join_all};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::peer::AVAILABILITY_TIMEOUT;
use super::{Daemon, Error, lock};
use crate::server::{self, DoneFn, HEADER_PRIORITY, RelayResponse, RelayedHolder};
use crate::transfer::{self, Ctx, Limiter};

/// How long a relay reuses what a node it relays for said it holds, so a
/// burst of askers costs that node one `/segments`.
const RELAY_SEGMENTS_TTL: Duration = Duration::from_secs(5);

/// Maximum cached entries retained in `Daemon::relayed`.
const MAX_CACHED_RELAYED: usize = 512;

/// What a node relayed for last said it holds.
pub(super) struct CachedRelayed {
    holder: Option<RelayedHolder>, // None: the node did not answer, or holds nothing
    at: Instant,
}

/// Gives back a transfer slot when dropped, unless taken.
struct Slot(Option<Arc<Limiter>>);

impl Slot {
    fn take(mut self) -> Arc<Limiter> {
        self.0.take().expect("a slot is taken once")
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if let Some(l) = self.0.take() {
            l.release();
        }
    }
}

impl Daemon {
    /// Go's `RelayedSegments` (server.Relayer): what each node this one
    /// relays for holds of model@revision. Each is asked as a relay, so it
    /// answers with what it holds itself.
    pub(super) async fn relayed_segments(
        &self,
        ctx: &Ctx,
        model: &str,
        revision: &str,
    ) -> Vec<RelayedHolder> {
        join_all(
            self.relay_for
                .iter()
                .map(|addr| self.relayed_at(ctx, addr, model, revision)),
        )
        .await
        .into_iter()
        .flatten()
        .collect()
    }

    /// What the node at addr holds of model@revision, from an answer at
    /// most RELAY_SEGMENTS_TTL old, or `None`.
    async fn relayed_at(
        &self,
        ctx: &Ctx,
        addr: &str,
        model: &str,
        revision: &str,
    ) -> Option<RelayedHolder> {
        let key = format!("{addr}\x00{model}\x00{revision}");
        if let Some(c) = lock(&self.relayed).get(&key)
            && c.at.elapsed() < RELAY_SEGMENTS_TTL
        {
            return c.holder.clone();
        }
        let v = self
            .relayed_calls
            .once(ctx, &format!("relayed {key}"), || {
                let d = self.arc();
                let (ctx, key) = (ctx.clone(), key.clone());
                let (addr, model, revision) =
                    (addr.to_string(), model.to_string(), revision.to_string());
                async move {
                    // Its own clock: the asker that started it may go away
                    // while others wait on it.
                    let (qctx, _cancel) = ctx
                        .without_cancel()
                        .with_relayed()
                        .with_timeout(AVAILABILITY_TIMEOUT);
                    let mut h = None;
                    if let Ok(resp) = d.peers.segments(&qctx, &addr, &model, &revision).await
                        && resp.model == model
                        && resp.revision == revision
                        && resp.node_id != d.node_id
                        && !resp.files.is_empty()
                    {
                        h = Some(RelayedHolder {
                            node_id: resp.node_id,
                            files: resp.files,
                        });
                    }
                    {
                        let mut cache = lock(&d.relayed);
                        cache.retain(|_, c| c.at.elapsed() < RELAY_SEGMENTS_TTL);
                        if cache.len() >= MAX_CACHED_RELAYED
                            && let Some(oldest) = cache
                                .iter()
                                .min_by_key(|(_, c)| c.at)
                                .map(|(k, _)| k.clone())
                        {
                            cache.remove(&oldest);
                        }
                        cache.insert(
                            key,
                            CachedRelayed {
                                holder: h.clone(),
                                at: Instant::now(),
                            },
                        );
                    }
                    Ok(h)
                }
            })
            .await;
        v.ok().flatten()
    }

    /// Go's `Relay` (server.Relayer). It holds one of this node's
    /// -max-concurrent-transfers slots, at the asker's priority, from before
    /// it asks a node it relays for until the caller calls the function it
    /// returns. It asks the nodes the cached answers say hold a segment of
    /// path first, then the others, and returns the first that serves the
    /// range. NotRelayed means none did; any other error, that one failed
    /// and none served it.
    pub(super) async fn relay(
        &self,
        ctx: &Ctx,
        model: &str,
        revision: &str,
        path: &str,
        r: &server::Request,
    ) -> Result<(RelayResponse, DoneFn), Error> {
        if self.relay_for.is_empty() {
            return Err(Error::not_relayed());
        }
        let addrs = self.relay_order(model, revision, path);
        if addrs.is_empty() {
            return Err(Error::not_relayed());
        }
        let p: i64 = r.header(HEADER_PRIORITY).parse().unwrap_or(0);
        self.limit.acquire(ctx, p).await?;
        let slot = Slot(Some(self.limit.clone()));
        let mut errs = Vec::new();
        for addr in addrs {
            if let Some(e) = ctx.err() {
                return Err(e.into());
            }
            match self
                .peers
                .relay_blob(ctx, &addr, model, revision, path, &r.method, &r.headers)
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    let headers = resp.headers().clone();
                    let body = resp
                        .bytes_stream()
                        .map(|c| c.map_err(std::io::Error::other))
                        .boxed();
                    let limit = slot.take();
                    return Ok((
                        RelayResponse {
                            status,
                            headers,
                            body,
                        },
                        Box::new(move || limit.release()),
                    ));
                }
                // The holder's bytes are what they are; another holder's
                // would be checked the same way.
                Err(e) if e.is(transfer::ErrorKind::CheckFailed) => return Err(e.into()),
                Err(e) if !e.is(transfer::ErrorKind::RangeUnavailable) => errs.push(Error::from(e)),
                Err(_) => {}
            }
        }
        drop(slot);
        Err(Error::join(errs).unwrap_or_else(Error::not_relayed))
    }

    /// The nodes this one relays for to ask for path of model@revision:
    /// those whose last answer holds some of it, then those with no answer
    /// cached. One whose cached answer holds none of the file is left out;
    /// it is asked again once the answer is RELAY_SEGMENTS_TTL old.
    fn relay_order(&self, model: &str, revision: &str, path: &str) -> Vec<String> {
        let (mut holders, mut unknown) = (Vec::new(), Vec::new());
        let relayed = lock(&self.relayed);
        for addr in &self.relay_for {
            match relayed.get(&format!("{addr}\x00{model}\x00{revision}")) {
                Some(c) if c.at.elapsed() < RELAY_SEGMENTS_TTL => {
                    if c.holder
                        .as_ref()
                        .is_some_and(|h| h.files.contains_key(path))
                    {
                        holders.push(addr.clone());
                    }
                }
                _ => unknown.push(addr.clone()),
            }
        }
        holders.extend(unknown);
        holders
    }
}

/// Parses -relay, a comma-separated host:port list.
pub fn parse_relay_for(list: &str) -> Vec<String> {
    list.split(',')
        .map(str::trim)
        .filter(|a| !a.is_empty())
        .map(String::from)
        .collect()
}

impl server::Relayer for Daemon {
    fn relayed_segments<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Vec<RelayedHolder>> {
        Box::pin(async move {
            Daemon::relayed_segments(self, &Ctx::new(cancel.clone()), model, revision).await
        })
    }

    fn relay<'a>(
        &'a self,
        cancel: &'a CancellationToken,
        model: &'a str,
        revision: &'a str,
        path: &'a str,
        req: &'a server::Request,
    ) -> BoxFuture<'a, Result<(RelayResponse, DoneFn), server::Error>> {
        Box::pin(async move {
            Daemon::relay(self, &Ctx::new(cancel.clone()), model, revision, path, req)
                .await
                .map_err(|e| e.to_server())
        })
    }
}
