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

// ─── Async cleanup ───────────────────────────────────────────────────────────

#[compio::test]
async fn test_async_cleanup_runs_to_completion_on_sibling_error() {
    // A sibling returns Err. The token is cancelled. The cleanup task must
    // run its full async teardown — including every await point — before the
    // nursery returns the error.
    let checkpoint = Rc::new(Cell::new(0u8));

    let result: io::Result<()> = {
        let checkpoint = checkpoint.clone();
        nursery!(|n| {
            let token = n.token();

            n.spawn(async move {
                futures::select! {
                    _ = sleep(Duration::from_secs(60)).fuse() => {}
                    _ = token.cancelled().fuse() => {
                        // First async cleanup step.
                        sleep(Duration::from_millis(10)).await;
                        checkpoint.set(1);
                        // Second async cleanup step.
                        sleep(Duration::from_millis(10)).await;
                        checkpoint.set(2);
                    }
                }
                Ok(())
            });

            // Fail after a short delay, triggering cancellation.
            n.spawn(async {
                sleep(Duration::from_millis(20)).await;
                Err(io::Error::other("sibling failed"))
            });

            Ok(())
        })
    }
    .await;

    assert!(result.is_err());
    assert_eq!(
        checkpoint.get(),
        2,
        "both async cleanup steps must have completed before the nursery returned"
    );
}

#[compio::test]
async fn test_async_cleanup_runs_to_completion_on_body_error() {
    // The body itself returns Err. Cleanup task with multiple await points
    // must still run fully.
    let checkpoint = Rc::new(Cell::new(0u8));

    let result: io::Result<()> = {
        let checkpoint = checkpoint.clone();
        nursery!(|n| {
            let token = n.token();

            n.spawn(async move {
                futures::select! {
                    _ = sleep(Duration::from_secs(60)).fuse() => {}
                    _ = token.cancelled().fuse() => {
                        sleep(Duration::from_millis(10)).await;
                        checkpoint.set(1);
                        sleep(Duration::from_millis(10)).await;
                        checkpoint.set(2);
                    }
                }
                Ok(())
            });

            Err(io::Error::other("body failed"))
        })
    }
    .await;

    assert!(result.is_err());
    assert_eq!(
        checkpoint.get(),
        2,
        "both async cleanup steps must have completed before the nursery returned"
    );
}

#[compio::test]
async fn test_tasks_without_token_complete_normally_after_sibling_error() {
    // A task with no token must run to its natural end even after cancellation
    // is signalled — the nursery waits for it, it is not force-dropped.
    let ran = Rc::new(Cell::new(false));

    let result: io::Result<()> = {
        let ran = ran.clone();
        nursery!(|n| {
            // No token — just does some async work and sets a flag.
            n.spawn(async move {
                sleep(Duration::from_millis(30)).await;
                ran.set(true);
                Ok(())
            });

            n.spawn(async {
                sleep(Duration::from_millis(10)).await;
                Err(io::Error::other("trigger"))
            });

            Ok(())
        })
    }
    .await;

    assert!(result.is_err());
    assert!(
        ran.get(),
        "task without token must complete naturally, not be force-dropped"
    );
}
