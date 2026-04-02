use std::{cell::RefCell, future::Future, panic::resume_unwind, rc::Rc};

use compio::runtime::{self, JoinHandle};
use futures::{
    future::{FusedFuture, FutureExt, LocalBoxFuture},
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

/// Handle for spawning tasks inside a [`nursery!`][crate::nursery] scope.
///
/// A `NurserySpawner` is passed to the body closure of [`run_nursery`] (or the
/// [`nursery!`][crate::nursery] macro). Spawn as many tasks as you like via
/// [`spawn`][NurserySpawner::spawn]; the nursery will wait for all of them
/// before it returns.
///
/// The spawner uses shared (`&self`) methods so you can hold a reference to it
/// while simultaneously awaiting other futures — no `&mut` borrow conflict.
pub struct NurserySpawner<E> {
    pub(crate) inner: Rc<SpawnerInner<E>>,
}

impl<E: 'static> NurserySpawner<E> {
    /// Clone of the nursery's cancellation token to hand to spawned tasks.
    pub fn token(&self) -> CancellationToken {
        self.inner.token.clone()
    }

    /// Spawn a task that runs concurrently inside this nursery scope.
    ///
    /// The task is scheduled on the compio runtime immediately. If the task
    /// returns `Err`, the nursery cancels the token, waits for all other
    /// tasks to stop, and surfaces the error to the caller.
    ///
    /// Tasks can be spawned at any point during the body closure — including
    /// after an `await` in the middle of the body.
    pub fn spawn<F>(&self, fut: F)
    where
        F: Future<Output = Result<(), E>> + 'static,
    {
        self.inner.queue.borrow_mut().push(runtime::spawn(fut));
    }
}

// ─── run_nursery ──────────────────────────────────────────────────────────────

/// Run a structured-concurrency nursery (low-level entry point).
///
/// Prefer the [`nursery!`][crate::nursery] macro, which removes the
/// `Box::pin` boilerplate. Use `run_nursery` directly when you need to build
/// your own wrapper or pass the closure as a value.
///
/// # Behaviour
///
/// * The `closure` is given a [`NurserySpawner`] it can use to launch tasks.
/// * `run_nursery` drives the body and all spawned tasks concurrently.
/// * It returns only after every task has finished.
/// * If the body **or any child** returns `Err`, the nursery cancels the
///   shared [`CancellationToken`], force-drops all remaining tasks, and
///   returns that error. The first error wins; others are discarded.
/// * If a task panics, the nursery propagates the panic after cleaning up.
///
/// # Example
///
/// ```
/// # use std::io;
/// # use futures::future::LocalBoxFuture;
/// # #[compio::main] async fn main() -> io::Result<()> {
/// use famio::{run_nursery, NurserySpawner};
///
/// run_nursery(|n: &NurserySpawner<io::Error>| -> LocalBoxFuture<_> {
///     Box::pin(async move {
///         n.spawn(async { Ok(()) });
///         Ok(())
///     })
/// })
/// .await
/// # }
/// ```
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

/// Signal cooperative cancellation, drain the spawn queue, then wait for all
/// remaining children to finish.
///
/// After `token.cancel()` the executor is not yielded to until we `.await`
/// below, so calling `h.cancel()` before that point would mark tasks as
/// cancelled before they ever get to run their cleanup branches. Instead we
/// drive the remaining children normally — tasks that hold the token will
/// observe it on their next poll and exit through their own cleanup path.
async fn flush_and_cancel<E: 'static>(
    spawner: &NurserySpawner<E>,
    token: &CancellationToken,
    children: &mut FuturesUnordered<JoinHandle<Result<(), E>>>,
) {
    children.extend(spawner.inner.queue.borrow_mut().drain(..));
    token.cancel();
    // Drain cooperatively: tasks that hold the token will take their
    // cancellation branch and run async cleanup before returning. Tasks that
    // don't hold the token will finish whatever they were doing. Errors and
    // panics from these tasks are discarded — we already have the first error.
    loop {
        children.extend(spawner.inner.queue.borrow_mut().drain(..));
        if children.is_empty() {
            break;
        }
        // Ignore the result — we're tearing down, not propagating new errors.
        let _ = children.next().await;
    }
}
