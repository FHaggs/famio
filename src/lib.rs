// famio — structured concurrency nursery for compio (!Send, single-threaded).
//
// # Quick start
//
//   use famio::{nursery, CancellationToken};
//
//   nursery!(|n| {
//       let token = n.token();
//       n.spawn(my_task(token));
//       Ok(())
//   }).await?;
//
// # Planned
// - Integration tests under `tests/`.

pub mod nursery;
pub mod token;

pub use nursery::{run_nursery, NurserySpawner};
pub use token::CancellationToken;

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
