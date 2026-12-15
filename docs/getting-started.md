# Getting started

Install `laravel-rust-chunk-upload`, register `ChunkUploadServiceProvider`, and receive chunked uploads from Dropzone, Resumable.js, Flow.js, Plupload, or Blueimp.

## Prerequisites

- Rust 1.99 or newer (edition 2024)
- A Laravel for Rust 0.3 application with a configured storage disk (default `local`)

## Installation

Add the crate to your application:

```shellscript
cargo add --git https://github.com/bowerbird-si/laravel-rust-chunk-upload laravel-rust-chunk-upload
```

If you only need framework-free chunk handling without Laravel for Rust:

```shellscript
cargo add --git https://github.com/bowerbird-si/laravel-rust-chunk-upload laravel-rust-chunk-upload-core
```

## Register the service provider

Add `ChunkUploadServiceProvider` to your application builder. This registers the `ChunkUploadConfig` section, `DiskChunkStorage` and `HandlerFactory` singletons, the `uploads:clear` console command, and its hourly schedule (`25 * * * *`).

```rust
use laravel::Application;
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel::routing::Router;
use laravel_rust_chunk_upload::{
    ChunkUploadServiceProvider, DiskChunkStorage, DiskReceiveOutcome, HandlerFactory,
    LaravelFileReceiver, progress_json_response,
};
use tracing::error;

async fn upload_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver = LaravelFileReceiver::from_request(
        &request,
        "file",
        (*storage).clone(),
        (*factory).clone(),
    )
    .await
    .map_err(|err| {
        error!(error = %err, "chunk upload receiver failed");
        laravel::abort_with(err.http_status_code(), err.public_message())
    })?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| {
            error!(error = %err, "chunk upload save failed");
            laravel::abort_with(err.http_status_code(), err.public_message())
        })?;

    if let Some(file) = saved.file() {
        let dest = format!("uploads/{}.bin", file.storage_key().as_hex());
        file.move_to(&dest).await.map_err(|err| {
            error!(error = %err, "failed to move assembled upload");
            laravel::abort_with(err.http_status_code(), err.public_message())
        })?;
        return Ok(Json(serde_json::json!({
            "path": dest,
            "display_name": file.safe_client_name(),
            "size": file.size(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}

fn main() {
    let _app = Application::configure()
        .with_providers(|providers| {
            providers.add(ChunkUploadServiceProvider::new());
        })
        .with_routing(|routing, _| {
            routing.api(|route: &mut Router| {
                route.post("/upload", upload_chunk);
            });
        });
}
```

The example above lives in [`crates/laravel-rust-chunk-upload/examples/quickstart.rs`](../crates/laravel-rust-chunk-upload/examples/quickstart.rs) and compiles in CI. It builds an `ApplicationBuilder` rather than binding a port on its own.

## Next steps

- Review all supported client libraries in [Handlers and protocols](handlers.md).
- Tune upload quotas and storage disks in [Configuration and cleanup](configuration.md).
- See end-to-end recipes for Dropzone, Resumable.js, Flow.js, and Blueimp in [Cookbook](cookbook.md).
