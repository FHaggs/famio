// A watchdog task cancels the shared token after a deadline. Long-running
// siblings detect cancellation cooperatively and exit cleanly — no task leaks
// even when work is cut short.

use std::{io, time::Duration};

use compio::time;
use famio::{run_nursery, CancellationToken};
use futures::future::FutureExt;

async fn slow_task(label: &'static str, duration: Duration, token: CancellationToken) -> io::Result<()> {
    futures::select! {
        _ = time::sleep(duration).fuse() => println!("{label}: finished"),
        _ = token.cancelled().fuse() => println!("{label}: cancelled by deadline"),
    }
    Ok(())
}

#[compio::main]
async fn main() -> io::Result<()> {
    run_nursery(|nursery| {
        Box::pin(async move {
            let token = nursery.token();
            nursery.spawn(slow_task("worker-A", Duration::from_millis(500), token.clone()));
            nursery.spawn(slow_task("worker-B", Duration::from_millis(400), token.clone()));
            // Watchdog: signal cancellation after 150 ms.
            nursery.spawn({
                let token = token.clone();
                async move {
                    time::sleep(Duration::from_millis(150)).await;
                    println!("deadline reached — cancelling");
                    token.cancel();
                    Ok(())
                }
            });
            Ok(())
        })
    })
    .await
}
