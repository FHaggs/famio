// Basic usage: spawn multiple I/O tasks and collect all results. The nursery
// guarantees all handles are joined before returning — no fire-and-forget.

use std::io;

use compio::{fs::File, io::AsyncReadAtExt};
use famio::{run_nursery, CancellationToken};
use futures::future::FutureExt;

async fn read_and_log(path: &'static str, token: CancellationToken) -> io::Result<()> {
    let file = futures::select! {
        r = File::open(path).fuse() => r?,
        _ = token.cancelled().fuse() => {
            println!("{path}: cancelled before open");
            return Ok(());
        }
    };

    let read_fut = file.read_to_end_at(Vec::with_capacity(1024), 0);
    futures::pin_mut!(read_fut);
    let (res, _buf) = futures::select! {
        r = read_fut.fuse() => r.into_parts(),
        _ = token.cancelled().fuse() => {
            println!("{path}: cancelled before read");
            return Ok(());
        }
    };

    match res {
        Ok(bytes) => println!("read {bytes} bytes from {path}"),
        Err(e) => return Err(e),
    }
    Ok(())
}

#[compio::main]
async fn main() -> io::Result<()> {
    run_nursery(|nursery| {
        Box::pin(async move {
            let token = nursery.token();
            nursery.spawn(read_and_log("Cargo.toml", token.clone()));
            nursery.spawn(read_and_log("src/lib.rs", token));
            Ok(())
        })
    })
    .await
}
