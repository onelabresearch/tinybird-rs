# Tinybird for Rust

`tinybird-rs` is an async client for typed Tinybird pipe queries and acknowledged NDJSON writes. It runs on Tokio. Clone a client to share its connection pool, read slots and quota cooldowns. Use a separate client for each token.

## Installation

Add the client and the dependencies used in these examples to `Cargo.toml`. Requires Rust 1.100 or newer.

```toml
[dependencies]
tinybird-rs = { git = "https://github.com/onelabresearch/tinybird-rs", tag = "v0.1.0" }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt"] }
```

## Read a pipe

Use your regional HTTPS API origin and a token with read access to the pipe.

```no_run
use tinybird_rs::Client;
use serde::Deserialize;

#[derive(Deserialize)]
struct Count { total: u64 }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let origin = std::env::var("TINYBIRD_API_URL")?;
    let token = std::env::var("TINYBIRD_TOKEN")?;
    let client = Client::new(&origin, token)?;
    let page = client.query::<Count>("page_views", &[("day", "2026-01-01")]).await?;
    for row in page.data {
        println!("{}", row.total);
    }
    Ok(())
}
```

Each query returns one page. Pass the pipe's pagination parameters to fetch more. Reads share two slots and have a 64 MiB limit per decompressed response. The default 20-second timeout covers queueing, retries and response processing. After a 429, check `Error::retry_after_seconds()` before scheduling another read.

## Append events

Use an append token scoped to the destination. The client compresses batches of 64 KiB or more and checks the accepted and quarantined row counts.

```no_run
use tinybird_rs::{Client, Error};

async fn record_view(writer: &Client) -> Result<(), Error> {
    let rows = [serde_json::json!({"path": "/home", "views": 42})];
    writer.append("page_events", &rows).await?;
    Ok(())
}
```

`append` sends one batch and waits for acknowledgement. If the connection fails or the deadline expires, the server may already have accepted rows. Check the destination before resubmitting.

## Development

Run `cargo test --locked` to test the client and compile the examples. Tests use local HTTP fixtures and require no Tinybird account.

## License

[MIT](LICENSE)
