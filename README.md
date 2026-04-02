# famio

Structured concurrency nursery for [compio](https://docs.rs/compio), single-threaded (`!Send`).

## What is a nursery?

A nursery is a scope that owns a group of concurrent tasks and enforces two guarantees:

- **No task outlives the scope.** The nursery does not return until every spawned child has finished.
- **Errors are surfaced.** If the body or any child returns `Err`, the nursery cancels the shared token, waits for all remaining tasks, and returns that error to the caller.

This is the structured-concurrency pattern described in [Notes on structured concurrency](https://vorpus.org/blog/notes-on-structured-concurrency-or-go-statement-considered-harmful/) — a nursery replaces fire-and-forget spawning with a scope that has a clear start, end, and owner.

## Why `!Send`?

compio follows a **thread-per-core** model: each OS thread runs an independent runtime with its own io_uring ring. Threads never share tasks or memory — this is sometimes called *share-nothing*. Your program can use multiple threads; each thread just runs its own nursery independently.

Within a single thread all tasks in a nursery are confined to that thread, so you can share state between them using plain `Rc<Cell<T>>` or `Rc<RefCell<T>>` — no `Arc`, no `Mutex`. The Rust compiler rejects this with `tokio::spawn` because those tasks can migrate across threads; famio tasks cannot.

## Usage

```rust
use famio::nursery;

nursery!(|n| {
    n.spawn(task_a());
    n.spawn(task_b());
    Ok(())
})
.await?;
```

The body closure receives an `n: &NurserySpawner<E>`. Spawn as many tasks as you like from it — including after intermediate `.await` points. The nursery returns only after the body and all spawned tasks have completed.

## Cooperative cancellation

The nursery creates a `CancellationToken` for the scope. Pass it to tasks that should exit cleanly when something goes wrong:

```rust
use famio::{nursery, CancellationToken};
use futures::future::FutureExt;

nursery!(|n| {
    let token = n.token();

    n.spawn(async move {
        futures::select! {
            _ = do_work().fuse() => {}
            _ = token.cancelled().fuse() => {
                // async cleanup is fine here — select! is done, this
                // runs as normal sequential code until the task returns
            }
        }
        Ok(())
    });

    n.spawn(async {
        // if this fails, the sibling above is cancelled
        fallible_task().await
    });

    Ok(())
})
.await?;
```

When any task (or the body) returns `Err`, the nursery:

1. Signals cancellation on the token.
2. Continues polling all remaining tasks until they finish — cooperative tasks run their full cleanup branch, including async work, before returning.
3. Returns the first error.

Cancellation is **opt-in**. Tasks without a token finish naturally or are force-dropped on scope exit.

## Sharing state between tasks

```rust
use std::{cell::Cell, rc::Rc};
use famio::nursery;

let counter = Rc::new(Cell::new(0u32));

nursery!(|n| {
    for _ in 0..4 {
        let c = counter.clone();
        n.spawn(async move { c.set(c.get() + 1); Ok(()) });
    }
    Ok(())
})
.await?;

assert_eq!(counter.get(), 4);
```

## `run_nursery` (low-level)

The `nursery!` macro expands to a call to `run_nursery`, which accepts any closure returning a `LocalBoxFuture`. Use it directly when you need to build your own wrapper:

```rust
use famio::run_nursery;

run_nursery(|n| Box::pin(async move {
    n.spawn(async { Ok(()) });
    Ok(())
}))
.await?;
```

## License

Licensed under the Apache License, Version 2.0.