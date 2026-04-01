use std::{cell::RefCell, future::Future, panic::resume_unwind, rc::Rc};

use compio::runtime::{self, JoinHandle};
use futures::{
    future::{join_all, FusedFuture, FutureExt, LocalBoxFuture},
    stream::{FuturesUnordered, StreamExt},
};

use crate::token::CancellationToken;

// ─── NurserySpawner ───────────────────────────────────────────────────────────
// Spawn via &self (not &mut self) so the body closure can hold a shared
// reference while run_nursery independently polls the join set.

pub(crate) struct SpawnerInner<E> {
    pub queue: RefCell<Vec<JoinHandle<Result<(), E>>>>,
    pub token: CancellationToken,
}

pub struct NurserySpawner<E> {
    pub(crate) inner: Rc<SpawnerInner<E>>,
}

impl<E: 'static> NurserySpawner<E> {
    /// Clone of the nursery's cancellation token to hand to spawned tasks.
    pub fn token(&self) -> CancellationToken {
        self.inner.token.clone()
    }

    pub fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = Result<(), E>> + 'static,
    {
        self.inner.queue.borrow_mut().push(runtime::spawn(fut));
    }
}

// ─── run_nursery ──────────────────────────────────────────────────────────────

pub async fn run_nursery<E, F>(closure: F) -> Result<(), E>
where
    E: 'static,
    F: for<'a> FnOnce(&'a NurserySpawner<E>) -> LocalBoxFuture<'a, Result<(), E>>,
{
    let token = CancellationToken::new();
    let spawner = NurserySpawner {
        inner: Rc::new(SpawnerInner {
            queue: RefCell::new(Vec::new()),
            token: token.clone(),
        }),
    };

    let mut children: FuturesUnordered<JoinHandle<Result<(), E>>> = FuturesUnordered::new();
    // `body` borrows &spawner (immutable), so children can be polled independently.
    let mut body = closure(&spawner).fuse();

    loop {
        // Absorb tasks spawned during the previous poll into the join set.
        children.extend(spawner.inner.queue.borrow_mut().drain(..));

        if body.is_terminated() {
            if children.is_empty() {
                return Ok(());
            }
            // Body done — drain remaining children.
            match children.next().await.unwrap() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    flush_and_cancel(&spawner, &token, &mut children).await;
                    return Err(e);
                }
                Err(panic) => {
                    flush_and_cancel(&spawner, &token, &mut children).await;
                    resume_unwind(panic);
                }
            }
        } else {
            // Body still running — drive body and children concurrently so a
            // child failure cancels the body eagerly, not after it drains.
            futures::select! {
                result = body => {
                    if let Err(e) = result {
                        flush_and_cancel(&spawner, &token, &mut children).await;
                        return Err(e);
                    }
                }
                child_result = children.select_next_some() => {
                    match child_result {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            flush_and_cancel(&spawner, &token, &mut children).await;
                            return Err(e);
                        }
                        Err(panic) => {
                            flush_and_cancel(&spawner, &token, &mut children).await;
                            resume_unwind(panic);
                        }
                    }
                }
            }
        }
    }
}

/// Drain the spawn queue, signal cooperative cancellation, then force-cancel
/// all remaining children concurrently.
///
/// The signal happens before force-cancel so tasks currently parked on
/// `token.cancelled()` get scheduled and can do synchronous cleanup before
/// their future is dropped by the executor.
async fn flush_and_cancel<E: 'static>(
    spawner: &NurserySpawner<E>,
    token: &CancellationToken,
    children: &mut FuturesUnordered<JoinHandle<Result<(), E>>>,
) {
    children.extend(spawner.inner.queue.borrow_mut().drain(..));
    token.cancel();
    let remaining: Vec<_> = std::mem::take(children).into_iter().collect();
    join_all(remaining.into_iter().map(|h| h.cancel())).await;
}
