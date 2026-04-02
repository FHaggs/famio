//! Structured concurrency nursery for [compio], single-threaded (`!Send`).
//!
//! # What is a nursery?
//!
//! A nursery is a scope that owns a group of concurrent tasks. It enforces two
//! guarantees:
//!
//! * **No task outlives the scope.** The nursery does not return until every
//!   spawned child has finished, regardless of whether the body succeeded or
//!   failed.
//! * **Any error is surfaced.** If the body or any child returns an `Err`, the
//!   nursery cancels the token, waits for all other tasks to stop, and then
//!   returns that error to the caller.
//!
//! # `!Send` by design
//!
//! compio follows a **thread-per-core** model: each OS thread runs an
//! independent runtime with its own io_uring ring. Threads never share tasks
//! or memory — this is sometimes called *share-nothing*. Your program can
//! still use multiple threads, but each nursery lives entirely within one
//! thread's runtime.
//!
//! Because a nursery and all of its tasks are confined to one thread, shared
//! state can be held in [`Rc`] and [`Cell`] without any locking overhead.
//! `tokio::spawn` rejects this at compile time because its tasks can migrate
//! across threads; famio tasks cannot.
//!
//! # Quick start
//!
//! ```
//! # use std::io;
//! # #[compio::main] async fn main() -> io::Result<()> {
//! use famio::nursery;
//!
//! nursery!(|n| {
//!     n.spawn(async { Ok(()) });
//!     Ok(())
//! })
//! .await
//! # }
//! ```
//!
//! # Cooperative cancellation
//!
//! The nursery creates a [`CancellationToken`] for the scope. Any task can
//! obtain it via [`NurserySpawner::token`] and pass it to siblings that should
//! exit cleanly when something goes wrong:
//!
//! ```
//! # use std::{io, time::Duration};
//! # use compio::time::sleep;
//! # use futures::future::FutureExt;
//! # #[compio::main] async fn main() -> io::Result<()> {
//! use famio::{nursery, CancellationToken};
//!
//! nursery!(|n| {
//!     let token = n.token();
//!
//!     n.spawn(async move {
//!         // Wait for either work to finish or a cancellation signal.
//!         futures::select! {
//!             _ = sleep(Duration::from_secs(1)).fuse() => {}
//!             _ = token.cancelled().fuse() => {}
//!         }
//!         Ok(())
//!     });
//!
//!     // Trigger an error after 50 ms — the sibling above will be cancelled.
//!     n.spawn(async {
//!         sleep(Duration::from_millis(50)).await;
//!         Err(io::Error::other("something went wrong"))
//!     });
//!
//!     Ok(())
//! })
//! .await
//! .ok(); // error is expected in this example
//! # Ok(()) }
//! ```
//!
//! Cancellation is **opt-in and cooperative**. Tasks that do not hold a token
//! continue to run until they finish naturally or are force-dropped after the
//! scope exits.
//!
//! # Sharing state between tasks
//!
//! Because all tasks run on the same thread you can share data with plain
//! [`Rc`][std::rc::Rc] and [`Cell`][std::cell::Cell]:
//!
//! ```
//! # use std::{cell::Cell, io, rc::Rc};
//! # #[compio::main] async fn main() -> io::Result<()> {
//! use famio::nursery;
//!
//! let counter = Rc::new(Cell::new(0u32));
//! let counter2 = counter.clone(); // keep a handle outside the nursery body
//!
//! nursery!(|n| {
//!     for _ in 0..4 {
//!         let c = counter.clone();
//!         n.spawn(async move { c.set(c.get() + 1); Ok::<(), io::Error>(()) });
//!     }
//!     Ok(())
//! })
//! .await?;
//!
//! assert_eq!(counter2.get(), 4);
//! # Ok(()) }
//! ```
//!
//! [`Rc`]: std::rc::Rc
//! [`Cell`]: std::cell::Cell
//! [compio]: https://docs.rs/compio

pub mod nursery;
pub mod token;

pub use nursery::NurserySpawner;
pub use token::CancellationToken;

#[doc(hidden)]
pub use nursery::run_nursery;

/// Run a structured-concurrency nursery without `Box::pin` boilerplate.
///
/// ```
/// # use famio::nursery;
/// # use std::io;
/// # #[compio::main] async fn main() -> io::Result<()> {
/// nursery!(|n| {
///     n.spawn(async { Ok(()) });
///     Ok(())
/// }).await
/// # }
/// ```
///
/// The identifier between `|…|` is bound to the [`NurserySpawner`] for the
/// duration of the async body, identical to writing:
///
/// ```ignore
/// run_nursery(|n| Box::pin(async move { … }))
/// ```
#[macro_export]
macro_rules! nursery {
    (|$spawner:ident| $body:block) => {
        $crate::run_nursery(|$spawner| Box::pin(async move { $body }))
    };
}
