//! The book's Rust snippets, compiled as doctests so the guide in `docs/src` cannot drift from the
//! API. Each chapter becomes the doc comment of a private item that only `cargo test` sees.

macro_rules! chapters {
    ($($chapter:ident => $path:literal),* $(,)?) => {
        $(
            #[doc = include_str!(concat!("../docs/src/", $path))]
            struct $chapter;
        )*
    };
}

chapters! {
    QuickStart => "getting-started/quick-start.md",
    Cancellation => "guide/cancellation.md",
    Client => "guide/client.md",
    Commands => "guide/commands.md",
    Concurrency => "guide/concurrency.md",
    Editing => "guide/editing.md",
    Fetching => "guide/fetching.md",
    Flows => "guide/flows.md",
    Handlers => "guide/handlers.md",
    Lifecycle => "guide/lifecycle.md",
    Middleware => "guide/middleware.md",
    PubSub => "guide/pubsub.md",
    Queues => "guide/queues.md",
    Redrive => "guide/redrive.md",
    Schedules => "guide/schedules.md",
    Sending => "guide/sending.md",
    Transactional => "guide/transactional.md",
    Typed => "guide/typed.md",
    Workers => "guide/workers.md",
    Maintenance => "operations/maintenance.md",
    Testing => "operations/testing.md",
}

// These chapters use opt-in features, so only the `--all-features` run compiles them.
#[cfg(all(feature = "codec-aes-gcm", feature = "codec-zstd"))]
chapters! {
    Codecs => "guide/codecs.md",
}

#[cfg(feature = "opentelemetry")]
chapters! {
    Observability => "operations/observability.md",
}
