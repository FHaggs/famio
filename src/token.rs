use std::{
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

// ─── CancellationToken ────────────────────────────────────────────────────────
// !Send + !Sync by virtue of Rc. Safe for single-threaded async.

pub(crate) struct CancelInner {
    cancelled: Cell<bool>,
    wakers: RefCell<Vec<Waker>>,
}

#[derive(Clone)]
pub struct CancellationToken {
    pub(crate) inner: Rc<CancelInner>,
}

impl CancellationToken {
    pub fn new() -> Self {
        CancellationToken {
            inner: Rc::new(CancelInner {
                cancelled: Cell::new(false),
                wakers: RefCell::new(Vec::new()),
            }),
        }
    }

    pub fn cancel(&self) {
        self.inner.cancelled.set(true);
        for waker in self.inner.wakers.borrow_mut().drain(..) {
            waker.wake();
        }
    }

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
        // Deduplicate by task: if a waker for this task is already registered
        // (same task re-polling from a select! loop), replace it in-place
        // rather than accumulating unbounded clones.
        {
            let mut wakers = self.token.inner.wakers.borrow_mut();
            match wakers.iter_mut().find(|w| w.will_wake(cx.waker())) {
                Some(slot) => *slot = cx.waker().clone(),
                None => wakers.push(cx.waker().clone()),
            }
        }
        if self.token.is_cancelled() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}
