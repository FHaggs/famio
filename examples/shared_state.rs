// Tasks share a counter without Arc or Mutex. This is safe because the nursery
// is !Send — all tasks run on the same thread. The compiler rejects this pattern
// with tokio::spawn, but it works here by design.

use std::{
    cell::{Cell, RefCell},
    io,
    rc::Rc,
    time::Duration,
};

use compio::time;
use famio::{ nursery};

// Shared append-only log: demonstrates Rc<RefCell<Vec>> across tasks.
type SharedLog = Rc<RefCell<Vec<String>>>;

async fn increment_after(
    counter: Rc<Cell<u32>>,
    log: SharedLog,
    by: u32,
    delay: Duration,
) -> io::Result<()> {
    time::sleep(delay).await;
    counter.set(counter.get() + by);
    let msg = format!("+{by} → {}", counter.get());
    println!("  {msg}");
    log.borrow_mut().push(msg);
    Ok(())
}

#[compio::main]
async fn main() -> io::Result<()> {
    let counter = Rc::new(Cell::new(0u32));
    let log: SharedLog = Rc::new(RefCell::new(Vec::new()));

    let counter_c = counter.clone();
    let log_c = log.clone();
    nursery!(|nursery| {
        let counter = counter_c;
        let log = log_c;
        for (i, ms) in [10u64, 20, 30, 40, 50].into_iter().enumerate() {
            nursery.spawn(increment_after(
                counter.clone(),
                log.clone(),
                (i as u32 + 1) * 10,
                Duration::from_millis(ms),
            ));
        }
        Ok(())
    })
    .await?;

    println!("final counter: {}", counter.get());
    println!("log entries: {:?}", log.borrow());
    Ok(())
}
