// Demonstrates the reader-writer socket split using a nursery.
//
// The reader parses line-based commands (GET / SET / DEL), executes them
// against a shared in-memory store, and posts encoded responses to the writer
// via a channel.  The writer batches ready responses and flushes them in one
// write call to minimise syscalls.
//
// Structured-concurrency properties enforced by the nursery:
//   • When the reader reaches EOF it drops the channel sender; the writer
//     drains remaining responses and returns — no half-open connection.
//   • If the writer errors (broken pipe, etc.) the nursery immediately
//     propagates the error and cancels the reader — no silent data loss.
//
// Try it:
//   cargo run --example sockets
//   telnet <addr>   →   SET name alice   GET name   DEL name

use std::{cell::RefCell, collections::HashMap, io, rc::Rc};

use compio::{
    io::{AsyncRead, AsyncWriteExt},
    net::{OwnedReadHalf, OwnedWriteHalf, TcpListener, TcpStream},
};
use famio::nursery;
use futures::{channel::mpsc, StreamExt};

// ── shared in-process key-value store ────────────────────────────────────────

// Rc<RefCell<_>> is fine here: the nursery is !Send so all tasks run on the
// same thread.  The borrow checker prevents simultaneous borrows at compile
// time; RefCell enforces the same rule at runtime.
type Db = Rc<RefCell<HashMap<String, String>>>;
type Response = Vec<u8>;

enum Command {
    Get(String),
    Set(String, String),
    Delete(String),
    Crash,
}

fn handle_command(db: &Db, cmd: Command) -> io::Result<Response> {
    let mut store = db.borrow_mut();
    match cmd {
        Command::Get(key) => match store.get(&key) {
            Some(val) => Ok(format!("+{val}\n").into_bytes()),
            None => Ok(b"$nil\n".to_vec()),
        },
        Command::Set(key, val) => {
            store.insert(key, val);
            Ok(b"+OK\n".to_vec())
        }
        Command::Delete(key) => {
            let existed = store.remove(&key).is_some();
            Ok(format!(":{}\n", existed as u8).into_bytes())
        }
        Command::Crash => {
            Err(io::Error::new(io::ErrorKind::Other, "simulated command failure: CRASH"))
        }
    }
}

/// Naive line-based parser: `GET key` | `SET key value` | `DEL key`.
///
/// Consumes the parsed line (including the newline) from `buf`.
fn try_parse(buf: &mut Vec<u8>) -> Option<Command> {
    let pos = buf.iter().position(|&b| b == b'\n')?;
    let line = String::from_utf8_lossy(&buf[..pos]).trim().to_string();
    buf.drain(..=pos);
    let mut parts = line.splitn(3, ' ');
    match parts.next()? {
        "GET" => Some(Command::Get(parts.next()?.to_string())),
        "SET" => Some(Command::Set(
            parts.next()?.to_string(),
            parts.next()?.to_string(),
        )),
        "DEL" => Some(Command::Delete(parts.next()?.to_string())),
        "CRASH" => Some(Command::Crash),
        _ => None,
    }
}

// ── connection handler ────────────────────────────────────────────────────────

async fn process(socket: TcpStream, db: Db) -> io::Result<()> {
    let peer = socket.peer_addr()?;
    println!("Accepted connection from {peer}");
    socket.set_nodelay(true)?;
    let (read_half, write_half) = socket.into_split();

    // Reader posts encoded responses here; writer consumes them.
    let (resp_tx, resp_rx) = mpsc::channel::<Response>(512);

    // The inner nursery cleans up both halves on any failure.
    // Errors are connection-local — log them and return Ok so the main
    // nursery keeps accepting new connections.
    if let Err(e) = nursery!(|n| {
        n.spawn(reader_task(read_half, db, resp_tx));
        n.spawn(writer_task(write_half, resp_rx));
        Ok(())
    }).await {
        eprintln!("Disconnecting: {peer}: {e}");
    }
    Ok(())
}

async fn reader_task(
    mut read_half: OwnedReadHalf<TcpStream>,
    db: Db,
    mut resp_tx: mpsc::Sender<Response>,
) -> io::Result<()> {
    let mut pending: Vec<u8> = Vec::with_capacity(4096);
    loop {
        let buf = Vec::with_capacity(4096);
        let (result, buf) = read_half.read(buf).await.into_parts();
        let n = result?;
        if n == 0 {
            break; // EOF — dropping resp_tx closes the channel for the writer
        }
        pending.extend_from_slice(&buf[..n]);

        while let Some(cmd) = try_parse(&mut pending) {
            let response = handle_command(&db, cmd);
            match response {
                Ok(resp) => {
                    if resp_tx.try_send(resp).is_err() {
                        return Ok(()); // writer has gone away
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

async fn writer_task(
    mut write_half: OwnedWriteHalf<TcpStream>,
    resp_rx: mpsc::Receiver<Response>,
) -> io::Result<()> {
    // ready_chunks(n) yields the next available item plus up to n-1 more that
    // are already queued — a one-liner batching strategy that avoids a
    // separate "drain ready" loop.
    let mut batches = resp_rx.ready_chunks(64);
    while let Some(batch) = batches.next().await {
        let buf: Vec<u8> = batch.into_iter().flatten().collect();
        let (result, _) = write_half.write_all(buf).await.into_parts();
        result?;
    }
    Ok(())
}

// ── main ─────────────────────────────────────────────────────────────────────

#[compio::main]
async fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    let addr = listener.local_addr()?;
    println!("Listening on {addr}");
    println!("Protocol: GET key | SET key value | DEL key — one command per line");

    let db: Db = Rc::new(RefCell::new(HashMap::new()));
    nursery!(|n| {
        loop {
            let (stream, _peer) = listener.accept().await?;
            let db = db.clone();
            n.spawn(process(stream, db));
        }
    }).await
}