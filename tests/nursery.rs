use std::{cell::Cell, io, rc::Rc, time::Duration};

use compio::time::sleep;
use famio::nursery;
use futures::future::FutureExt;

// ─── Basic structure ──────────────────────────────────────────────────────────

#[compio::test]
async fn test_empty_nursery_returns_ok() {
    let result: io::Result<()> = nursery!(|_n| { Ok(()) }).await;
    assert!(result.is_ok());
}

#[compio::test]
async fn test_yield_before_first_spawn_prevents_panic() {
    // If the loop mishandles an empty child stream while the body is still
    // running, this test panics immediately.
    let result: io::Result<()> = nursery!(|n| {
        sleep(Duration::from_millis(50)).await;
        n.spawn(async move { Ok(()) });
        Ok(())
    })
    .await;

    assert!(result.is_ok(), "must survive a yield before the first spawn");
}

// ─── Error propagation ──────────────────────────────────────────────────────────

#[compio::test]
async fn test_body_error_propagates() {
    let result: io::Result<()> =
        nursery!(|_n| { Err(io::Error::other("body failed")) }).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().to_string(), "body failed");
}

#[compio::test]
async fn test_child_error_propagates() {
    let result: io::Result<()> = nursery!(|n| {
        n.spawn(async { Err(io::Error::other("child failed")) });
        Ok(())
    })
    .await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().to_string(), "child failed");
}

// ─── Child lifecycle ────────────────────────────────────────────────────────────

#[compio::test]
async fn test_multiple_children_all_run() {
    let counter = Rc::new(Cell::new(0u32));

    let result: io::Result<()> = {
        let counter = counter.clone();
        nursery!(|n| {
            for _ in 0..5 {
                let counter = counter.clone();
                n.spawn(async move {
                    counter.set(counter.get() + 1);
                    Ok(())
                });
            }
            Ok(())
        })
    }
    .await;

    assert!(result.is_ok());
    assert_eq!(counter.get(), 5, "all children must have executed");
}

#[compio::test]
async fn test_nursery_waits_for_children_after_body() {
    // The body finishes before the child; the nursery must wait for it.
    let done = Rc::new(Cell::new(false));

    let result: io::Result<()> = {
        let done = done.clone();
        nursery!(|n| {
            n.spawn(async move {
                sleep(Duration::from_millis(50)).await;
                done.set(true);
                Ok(())
            });
            Ok(()) // body finishes immediately
        })
    }
    .await;

    assert!(result.is_ok());
    assert!(done.get(), "child must have completed before the nursery returns");
}

// ─── Cancellation token ─────────────────────────────────────────────────────────

#[compio::test]
async fn test_child_error_cancels_siblings_via_token() {
    // A failing child must cancel the token; the sibling observes the
    // cancellation and returns Ok — the nursery still surfaces the first error.
    let result: io::Result<()> = nursery!(|n| {
        let token = n.token();
        n.spawn(async { Err(io::Error::other("error")) });
        n.spawn(async move {
            token.cancelled().await;
            Ok(())
        });
        Ok(())
    })
    .await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().to_string(), "error");
}

#[compio::test]
async fn test_body_error_cancels_token() {
    // When the body fails, a child waiting on the token must be unblocked.
    let result: io::Result<()> = nursery!(|n| {
        let token = n.token();
        n.spawn(async move {
            token.cancelled().await;
            Ok(())
        });
        Err(io::Error::other("body failed"))
    })
    .await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().to_string(), "body failed");
}

// ─── FusedFuture correctness ─────────────────────────────────────────────────

#[compio::test]
async fn test_cancelled_branch_fires_in_select_when_token_cancelled() {
    // Regression: if CancelledFuture::is_terminated() returns true based solely
    // on the token state (not whether this future was polled to Ready), select!
    // silently skips the cancellation branch and the task takes the wrong path.
    let took_cancel_branch = Rc::new(Cell::new(false));

    let result: io::Result<()> = {
        let took_cancel_branch = took_cancel_branch.clone();
        nursery!(|n| {
            let token = n.token();

            // Sibling cancels the shared token after a short delay.
            n.spawn(async move {
                sleep(Duration::from_millis(20)).await;
                token.cancel();
                Ok(())
            });

            // This task must observe cancellation via select!, not wait 500 ms.
            let token2 = n.token();
            n.spawn(async move {
                futures::select! {
                    _ = sleep(Duration::from_millis(500)).fuse() => {}
                    _ = token2.cancelled().fuse() => {
                        took_cancel_branch.set(true);
                    }
                }
                Ok(())
            });

            Ok(())
        })
    }
    .await;

    assert!(result.is_ok());
    assert!(
        took_cancel_branch.get(),
        "must take the cancellation branch, not the sleep branch"
    );
}

#[compio::test]
async fn test_token_not_cancelled_on_success() {
    // In a successful run, the token must not be cancelled while children execute.
    let cancelled_during = Rc::new(Cell::new(false));

    let result: io::Result<()> = {
        let cancelled_during = cancelled_during.clone();
        nursery!(|n| {
            let token = n.token();
            n.spawn(async move {
                cancelled_during.set(token.is_cancelled());
                Ok(())
            });
            Ok(())
        })
    }
    .await;

    assert!(result.is_ok());
    assert!(
        !cancelled_during.get(),
        "token must not be cancelled during a normal successful run"
    );
}
