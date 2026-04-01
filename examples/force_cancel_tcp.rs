// A task holding a TcpStream has no cancellation token — it just sleeps
// indefinitely. When the nursery force-cancels it (via h.cancel()), its future
// is dropped, which drops the TcpStream, which closes the fd. The OS sends a
// FIN to the peer. This example proves it: a server task outside the nursery
// reads the stream and receives a clean EOF with zero bytes — no token needed
// just to close a socket cleanly.

use std::{io, panic::resume_unwind, time::Duration};

use compio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    runtime,
    time,
};
use famio::run_nursery;

#[compio::main]
async fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    println!("listening on {addr}");

    // The server task lives OUTSIDE the nursery. It accepts one connection and
    // reads until the peer closes it. run_nursery only cancels the client task.
    let server = runtime::spawn(async move {
        let (mut stream, peer) = listener.accept().await?;
        println!("server: accepted connection from {peer}");
        let (result, buf) = stream.read_to_end(Vec::new()).await.into_parts();
        result?;
        println!(
            "server: got EOF after {} bytes — TcpStream::drop sent FIN, no token needed",
            buf.len()
        );
        io::Result::<()>::Ok(())
    });

    // The client connects and sleeps forever — no cancellation token, no
    // select!, just a plain sleep. The trigger returns an error at 150 ms,
    // causing run_nursery to call h.cancel() on the client.
    // h.cancel().await waits for the task to stop running, meaning the future
    // and its TcpStream are fully dropped before run_nursery returns.
    run_nursery(|nursery| {
        Box::pin(async move {
            nursery.spawn(async move {
                let _stream = TcpStream::connect(addr).await?;
                println!("client: connected, sleeping indefinitely (no token)");
                time::sleep(Duration::from_secs(3600)).await;
                Ok(())
            });
            nursery.spawn(async {
                time::sleep(Duration::from_millis(150)).await;
                println!("trigger: returning error to force-cancel the client");
                Err(io::Error::other("trigger fired"))
            });
            Ok(())
        })
    })
    .await
    .or_else(|e| -> io::Result<()> {
        println!("nursery returned: {e} (expected — trigger fired)");
        Ok(())
    })?;

    // By the time run_nursery returns, h.cancel().await has completed, so the
    // client future is fully dropped and the fd is closed. The server will
    // see EOF on its next read wakeup.
    match server.await {
        Ok(r) => r,
        Err(panic) => resume_unwind(panic),
    }
}
