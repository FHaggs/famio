// A task holds an open "transaction" that requires async work to close safely.
// Force-cancel drops the future at the nearest await point — the rollback never
// runs. The cooperative token lets the task catch the cancellation signal and
// issue the async rollback itself before returning, giving the resource a clean
// exit even when siblings fail or a deadline fires.

use std::{io, time::Duration};

use compio::time;
use famio::{run_nursery, CancellationToken};
use futures::future::FutureExt;

struct FakeTransaction {
    label: &'static str,
}

impl FakeTransaction {
    async fn begin(label: &'static str) -> io::Result<Self> {
        time::sleep(Duration::from_millis(10)).await;
        println!("{label}: transaction opened");
        Ok(FakeTransaction { label })
    }

    async fn commit(self) -> io::Result<()> {
        time::sleep(Duration::from_millis(10)).await;
        println!("{}: committed", self.label);
        Ok(())
    }

    async fn rollback(self) -> io::Result<()> {
        time::sleep(Duration::from_millis(10)).await;
        println!("{}: rolled back (async cleanup)", self.label);
        Ok(())
    }
}

async fn transactional_task(
    label: &'static str,
    work_ms: u64,
    token: CancellationToken,
) -> io::Result<()> {
    let tx = FakeTransaction::begin(label).await?;
    futures::select! {
        _ = time::sleep(Duration::from_millis(work_ms)).fuse() => {
            // Normal completion — commit.
            tx.commit().await?;
        }
        _ = token.cancelled().fuse() => {
            // Cancelled — rollback before returning. This await runs to
            // completion; force-cancel alone would skip it entirely.
            tx.rollback().await?;
        }
    }
    Ok(())
}

#[compio::main]
async fn main() -> io::Result<()> {
    // A trigger fires at 80 ms, cancelling siblings. Both transactional tasks
    // are mid-work; they catch the signal and roll back before exiting.
    // Without the cooperative token they would be force-dropped at whatever
    // await they're parked on — rollback never runs.
    run_nursery(|nursery| {
        Box::pin(async move {
            let token = nursery.token();
            nursery.spawn(transactional_task("tx-A", 500, token.clone()));
            nursery.spawn(transactional_task("tx-B", 400, token.clone()));
            nursery.spawn({
                let token = token.clone();
                async move {
                    time::sleep(Duration::from_millis(80)).await;
                    println!("trigger: cancelling — simulating sibling failure");
                    token.cancel();
                    Ok(())
                }
            });
            Ok(())
        })
    })
    .await
}
