// One faulty task returns an error. The nursery cancels the token immediately,
// surviving siblings exit cooperatively via their cancellation check, and the
// first error is surfaced to the caller — no error is silently swallowed.

use std::{io, time::Duration};

use compio::time;
use famio::{run_nursery, CancellationToken};
use futures::future::FutureExt;

async fn may_fail(
    label: &'static str,
    fail_after: Option<Duration>,
    token: CancellationToken,
) -> io::Result<()> {
    let deadline = fail_after.unwrap_or(Duration::from_secs(60));
    futures::select! {
        _ = time::sleep(deadline).fuse() => {
            if fail_after.is_some() {
                println!("{label}: returning error");
                return Err(io::Error::other(format!("{label} failed")));
            }
            println!("{label}: completed normally");
        }
        _ = token.cancelled().fuse() => {
            println!("{label}: cancelled by sibling error");
        }
    }
    Ok(())
}

#[compio::main]
async fn main() -> io::Result<()> {
    let result = run_nursery(|nursery| {
        Box::pin(async move {
            let token = nursery.token();
            nursery.spawn(may_fail("long-A", None, token.clone()));
            nursery.spawn(may_fail("long-B", None, token.clone()));
            nursery.spawn(may_fail("faulty", Some(Duration::from_millis(50)), token));
            Ok(())
        })
    })
    .await;
    println!("nursery result: {result:?}");
    Ok(())
}
