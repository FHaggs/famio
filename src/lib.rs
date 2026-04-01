// famio — structured concurrency nursery for compio (!Send, single-threaded).
//
// # Quick start
//
//   use famio::{run_nursery, CancellationToken};
//   use futures::future::LocalBoxFuture;
//
//   run_nursery(|nursery| Box::pin(async move {
//       let token = nursery.token();
//       nursery.spawn(my_task(token));
//       Ok(())
//   })).await?;
//
// # Planned
// - `nursery!` macro to remove the `Box::pin` boilerplate at call sites.
// - Integration tests under `tests/`.

pub mod nursery;
pub mod token;

pub use nursery::{run_nursery, NurserySpawner};
pub use token::CancellationToken;
