//! Transfer slots, admitted by priority.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use tokio::sync::oneshot;

use super::{Ctx, Error, lock};

/// Bounds how many transfers run at once on a node, and admits the
/// waiting transfer with the highest priority first (the oldest among
/// equals) when a slot comes free. A running transfer is never stopped for
/// a higher one. Share it behind an `Arc`.
#[derive(Debug)]
pub struct Limiter {
    size: usize,
    inner: Mutex<Inner>,
}

/// A waiter's place in the queue: highest priority first, then oldest.
type Key = (Reverse<i64>, u64);

#[derive(Debug, Default)]
pub(crate) struct Inner {
    pub(crate) used: usize,
    seq: u64,
    /// Each waiter's grant channel; a waiter granted a slot is removed.
    pub(crate) waiting: BTreeMap<Key, oneshot::Sender<()>>,
}

impl Limiter {
    /// A Limiter of `n` slots, at least one.
    pub fn new(n: usize) -> Limiter {
        Limiter {
            size: n.max(1),
            inner: Mutex::default(),
        }
    }

    /// How many slots it has.
    pub fn cap(&self) -> usize {
        self.size
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner> {
        lock(&self.inner)
    }

    /// Waits for a slot, or for `ctx` to end. The caller gives back a slot
    /// it got with [`Limiter::release`]. A wait that is dropped leaves the
    /// queue, passing on a slot granted meanwhile.
    pub async fn acquire(&self, ctx: &Ctx, priority: i64) -> Result<(), Error> {
        if let Some(e) = ctx.err() {
            return Err(e);
        }
        let (key, rx) = {
            let mut g = self.lock();
            if g.used < self.size && g.waiting.is_empty() {
                g.used += 1;
                return Ok(());
            }
            let key = (Reverse(priority), g.seq);
            g.seq += 1;
            let (tx, rx) = oneshot::channel();
            g.waiting.insert(key, tx);
            (key, rx)
        };
        let mut w = Waiting {
            l: self,
            key,
            rx,
            settled: false,
        };
        tokio::select! {
            r = &mut w.rx => {
                // A sender is only dropped unsent by a granted waiter's
                // removal, which this one's own guard does.
                w.settled = true;
                match r {
                    Ok(()) => Ok(()),
                    Err(_) => Err(Error::other("limiter: wait ended without a slot")),
                }
            }
            e = ctx.done() => {
                w.leave();
                Err(e)
            }
        }
    }

    /// Gives back a slot, to the highest-priority waiter if there is one.
    pub fn release(&self) {
        release_locked(&mut self.lock());
    }

    /// Number of callers currently queued waiting for a slot.
    #[cfg(test)]
    pub fn waiting_count(&self) -> usize {
        self.lock().waiting.len()
    }
}

fn release_locked(g: &mut Inner) {
    // The slot moves to the first waiter; used is unchanged. A waiter
    // holds its receiver until it has left the queue under the lock, so a
    // send cannot fail.
    if let Some((_, tx)) = g.waiting.pop_first() {
        let _ = tx.send(());
        return;
    }
    g.used -= 1;
}

/// A waiter in the queue; dropping it before it is settled leaves the
/// queue.
struct Waiting<'a> {
    l: &'a Limiter,
    key: Key,
    rx: oneshot::Receiver<()>,
    settled: bool,
}

impl Waiting<'_> {
    /// Leaves the queue; a slot granted just as the wait ended is passed
    /// on.
    fn leave(&mut self) {
        if self.settled {
            return;
        }
        self.settled = true;
        let mut g = self.l.lock();
        if g.waiting.remove(&self.key).is_none() {
            release_locked(&mut g);
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.leave();
    }
}

/// Holds one slot of a Limiter until dropped.
pub(crate) struct Slot<'a>(pub(crate) &'a Limiter);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;

    // A freed slot goes to the waiting transfer with the highest priority,
    // then the oldest.
    #[tokio::test]
    async fn limiter_priority() {
        let l = Arc::new(Limiter::new(1));
        l.acquire(&Ctx::default(), 0).await.expect("acquire");
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for p in [0, 10, 5, 10] {
            let (l, order) = (Arc::clone(&l), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                l.acquire(&Ctx::default(), p).await.expect("acquire");
                order.lock().expect("lock").push(p);
                l.release();
            }));
            tokio::time::sleep(Duration::from_millis(20)).await; // queue in this order
        }
        l.release();
        for t in tasks {
            t.await.expect("task");
        }
        let order = order.lock().expect("lock").clone();
        assert_eq!(order, vec![10, 10, 5, 0], "admitted in order {order:?}");
    }

    // A waiter whose context ends leaves the queue, and a slot granted as
    // it ends is passed on rather than lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn limiter_cancel() {
        let l = Arc::new(Limiter::new(1));
        l.acquire(&Ctx::default(), 0).await.expect("acquire");
        let ctx = Ctx::default();
        let waiter = tokio::spawn({
            let (l, ctx) = (Arc::clone(&l), ctx.clone());
            async move { l.acquire(&ctx, 1).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        ctx.cancel.cancel();
        assert!(
            waiter.await.expect("task").is_err(),
            "acquire = ok after cancel"
        );
        l.release();
        let (c2, _g) = Ctx::default().with_timeout(Duration::from_secs(1));
        l.acquire(&c2, 0)
            .await
            .expect("slot lost after a cancelled waiter");
        // Cancel and release at once, many times: the one slot is never
        // lost or doubled. The test holds it at the start of each round.
        for _ in 0..200 {
            let ctx = Ctx::default();
            let got = tokio::spawn({
                let (l, ctx) = (Arc::clone(&l), ctx.clone());
                async move { l.acquire(&ctx, 0).await }
            });
            tokio::spawn(async move { ctx.cancel.cancel() });
            l.release();
            if got.await.expect("task").is_ok() {
                l.release(); // the waiter won the slot; give it back
            }
            let (c, _g) = Ctx::default().with_timeout(Duration::from_secs(1));
            l.acquire(&c, 0)
                .await
                .expect("slot lost when a waiter was cancelled as it was granted");
        }
        let g = l.lock();
        assert!(
            g.used == 1 && g.waiting.is_empty(),
            "used {}, waiting {}; want 1, 0",
            g.used,
            g.waiting.len()
        );
    }

    // A wait that is dropped (its future abandoned) leaves the queue and
    // loses no slot.
    #[tokio::test]
    async fn limiter_dropped_wait() {
        let l = Limiter::new(1);
        l.acquire(&Ctx::default(), 0).await.expect("acquire");
        let r =
            tokio::time::timeout(Duration::from_millis(20), l.acquire(&Ctx::default(), 0)).await;
        assert!(r.is_err(), "acquire with the slot held did not wait");
        assert!(l.lock().waiting.is_empty(), "a dropped wait stayed queued");
        l.release();
        assert_eq!(l.lock().used, 0);
    }

    // Fast path must honor an already-cancelled context without taking a slot.
    #[tokio::test]
    async fn limiter_acquire_rejects_canceled_fast_path() {
        let l = Limiter::new(2);
        let ctx = Ctx::default();
        ctx.cancel.cancel();
        let err = l
            .acquire(&ctx, 10)
            .await
            .expect_err("already-cancelled ctx must not acquire a free slot");
        assert!(err.is_context(), "err = {err}");
        assert_eq!(
            l.lock().used,
            0,
            "cancelled fast-path acquire leaked a slot"
        );
    }
}
