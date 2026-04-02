use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

// ─── CancellationToken ────────────────────────────────────────────────────────
// !Send + !Sync by virtue of Rc. Safe for single-threaded async.

pub(crate) struct CancelInner {
    cancelled: Cell<bool>,
    wakers: RefCell<HashMap<(usize, usize), Waker>>,
}

/// A cooperative cancellation signal shared across tasks in a nursery scope.
///
/// Tokens are cheap to clone — each clone points to the same underlying
/// signal. Cancelling any clone wakes every task that is currently awaiting
/// [`cancelled()`][CancellationToken::cancelled].
///
/// A token is created automatically by the nursery and can be obtained from
/// [`NurserySpawner::token`][crate::NurserySpawner::token]. You can also
/// create a standalone token with [`CancellationToken::new`] for use outside
/// a nursery.
///
/// # `!Send` + `!Sync`
///
/// Tokens use [`Rc`] internally and are confined to the thread on which they
/// were created. This matches compio's thread-per-core model: each OS thread
/// runs its own independent runtime, and tokens (like tasks) never cross
/// thread boundaries.
#[derive(Clone)]
pub struct CancellationToken {
    pub(crate) inner: Rc<CancelInner>,
}

impl CancellationToken {
    /// Create a new, uncancelled token.
    pub fn new() -> Self {
        CancellationToken {
            inner: Rc::new(CancelInner {
                cancelled: Cell::new(false),
                wakers: RefCell::new(HashMap::new()),
            }),
        }
    }

    /// Cancel the token, waking all tasks currently awaiting [`cancelled()`][Self::cancelled].
    ///
    /// Cancellation is permanent — once set, `is_cancelled` always returns
    /// `true` and all future calls to `cancelled()` resolve immediately.
    pub fn cancel(&self) {
        self.inner.cancelled.set(true);
        for (_, waker) in self.inner.wakers.borrow_mut().drain() {
            waker.wake();
        }
    }

    /// Returns `true` if this token has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.get()
    }

    /// Returns a future that resolves as soon as this token is cancelled.
    pub fn cancelled(&self) -> CancelledFuture<'_> {
        CancelledFuture { token: self }
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

/// Future returned by [`CancellationToken::cancelled`].
///
/// Resolves immediately if the token is already cancelled, otherwise parks
/// until [`CancellationToken::cancel`] is called.
///
/// Designed to be used with `futures::select!` via `.fuse()`:
///
/// ```
/// # use famio::CancellationToken;
/// # use futures::future::FutureExt;
/// # async fn example(token: CancellationToken) {
/// futures::select! {
///     _ = do_work().fuse() => {}
///     _ = token.cancelled().fuse() => { /* clean up */ }
/// }
/// # }
/// # async fn do_work() {}
/// ```
pub struct CancelledFuture<'a> {
    token: &'a CancellationToken,
}

impl Future for CancelledFuture<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }
        // Register waker before the second check to avoid missing a wakeup
        // in the window between the first check and push.
        //
        // Deduplicate by task in O(1): the key is the (data, vtable) pointer
        // pair, which is exactly what `will_wake` compares internally.
        // Re-polling the same task overwrites the existing entry.
        {
            let w = cx.waker();
            let key = (w.data() as usize, w.vtable() as *const _ as usize);
            self.token.inner.wakers.borrow_mut().insert(key, w.clone());
        }
        if self.token.is_cancelled() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}
