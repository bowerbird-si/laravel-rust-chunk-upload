//! Quick-start example: register `ChunkUploadServiceProvider` and receive chunked uploads.
//!
//! Compiles in CI (`cargo test --examples`) and matches the README quick start.

use laravel::Application;
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel::routing::Router;
use laravel_rust_chunk_upload::{
    ChunkUploadServiceProvider, DiskChunkStorage, DiskReceiveOutcome, HandlerFactory, LaravelFileReceiver,
    progress_json_response,
};
use tracing::error;

async fn upload_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver =
        LaravelFileReceiver::from_request(&request, "file", (*storage).clone(), (*factory).clone())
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
