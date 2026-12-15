# Cookbook

Task-oriented recipes for Dropzone parallel uploads, Resumable.js chunk resume probes, Blueimp `Content-Range` uploads, and framework-free local chunk assembly.

## Recipe 1: Dropzone parallel uploads with authenticated per-user isolation

**Goal:** Accept parallel out-of-order chunks from Dropzone.js while isolating uploads per authenticated user and storing finished files at collision-free server-generated paths.

**Setup:** Register `ChunkUploadServiceProvider`, protect the route with authentication middleware, and mount `POST /api/uploads/dropzone`.

```rust
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel_rust_chunk_upload::{
    DiskChunkStorage, DiskReceiveOutcome, HandlerFactory, LaravelFileReceiver,
    progress_json_response,
};
use tracing::error;

fn authenticated_scope(request: &Request) -> laravel::Result<String> {
    let session = request
        .session()
        .map_err(|_| laravel::abort_with(401, "Authentication required."))?;
    let user_id: String = session
        .get("auth_user_id")
        .ok_or_else(|| laravel::abort_with(401, "Authentication required."))?;
    Ok(format!("user:{user_id}"))
}

pub async fn upload_dropzone(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let user_scope = authenticated_scope(&request)?;

    let receiver = LaravelFileReceiver::from_request(
        &request,
        "file",
        (*storage).clone(),
        (*factory).clone(),
    )
    .await
    .and_then(|r| r.with_custom_scope(&user_scope))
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
        let dest = format!("media/{}.bin", file.storage_key().as_hex());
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
```

**How it works and pitfalls:** Dropzone can deliver chunk `2` before chunk `0`. `DiskChunkStorage` serializes writes per lock stripe so whichever request supplies the final missing part merges chunks `1..=N` atomically and returns `Some(file)` exactly once. Derive the custom scope from an authenticated server-verified principal (never from a spoofable request header), and use `file.storage_key().as_hex()` for destination paths so two users uploading `report.pdf` never overwrite each other.

## Recipe 2: Resumable.js or Flow.js with `GET` `testChunks` resume

**Goal:** Support pausing and resuming large uploads by answering `GET` chunk-existence probes before uploading each chunk via `POST`, using the same percent-decoded filename and authenticated scope on both methods.

**Setup:** Register both `GET /api/upload` and `POST /api/upload` on the same router.

```rust
use laravel::container::Inject;
use laravel::http::{Request, StatusCode};
use laravel_rust_chunk_upload::{
    DiskChunkStorage, HandlerFactory, LaravelFileReceiver, test_chunk_status_code,
};
use tracing::error;

pub async fn test_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<StatusCode> {
    let user_scope = authenticated_scope(&request)?;

    let (kind, status) = LaravelFileReceiver::test_chunk_from_request(
        &request,
        Some(&user_scope),
        &storage,
        &factory,
    )
    .await
    .map_err(|err| {
        error!(error = %err, "chunk probe failed");
        laravel::abort_with(err.http_status_code(), err.public_message())
    })?;

    Ok(test_chunk_status_code(&kind, status))
}
```

**How it works and pitfalls:** `test_chunk_from_request` reads the percent-decoded `resumableFilename` or `flowFilename` query parameter and applies the same optional custom scope used on `POST`, so filenames containing spaces or punctuation hash identically across `GET` and `POST`.

## Recipe 3: Blueimp `jQuery-File-Upload` (`Content-Range`)

**Goal:** Receive sequential RFC 7233 `Content-Range` chunks and return the `{"files": [...]}` JSON structure expected by Blueimp on completion.

```rust
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel_rust_chunk_upload::{
    BlueimpUploadResponse, DiskChunkStorage, DiskReceiveOutcome, HandlerFactory,
    LaravelFileReceiver, progress_json_response,
};
use tracing::error;

pub async fn upload_blueimp(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver = LaravelFileReceiver::from_request(
        &request,
        "files",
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
        let display_name = file.safe_client_name();
        let size = file.size();
        let dest = format!("uploads/{}.bin", file.storage_key().as_hex());
        file.move_to(&dest).await.map_err(|err| {
            error!(error = %err, "failed to move assembled upload");
            laravel::abort_with(err.http_status_code(), err.public_message())
        })?;
        return Ok(Json(BlueimpUploadResponse::single(display_name, size)).into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}
```

**How it works and pitfalls:** Every present `Content-Range` header is validated strictly: malformed or duplicate headers fail closed with HTTP `400`, `bytes_start` must equal the bytes already committed (rejecting overlapping or gapped ranges), and the streamed chunk byte count must match `bytes_end - bytes_start + 1`.

## Recipe 4: Framework-free chunk assembly with `laravel-rust-chunk-upload-core`

**Goal:** Assemble chunked uploads and clear stale `.part` files in a CLI tool or non-Laravel service without pulling in `laravel-rust`.

```rust
use std::path::Path;
use std::time::SystemTime;
use laravel_rust_chunk_upload_core::{
    ChunkRequest, ChunkUploadError, CoreConfig, FileReceiver, HandlerFactory, LocalChunkStorage,
    UploadPayload,
};

pub fn receive_local_chunks(disk_root: &Path) -> Result<Vec<u8>, ChunkUploadError> {
    let config = CoreConfig::new()
        .with_use_session_for_name(false)
        .with_use_browser_for_name(false);
    let storage = LocalChunkStorage::new(disk_root, config.clone())?;
    let factory = HandlerFactory::default();

    for (idx, body) in [(0, b"HELLO-".as_slice()), (1, b"WORLD".as_slice())] {
        let req = ChunkRequest::new()
            .with_param("dzuuid", "local-upload-1")
            .with_param("dzchunkindex", idx.to_string())
            .with_param("dztotalchunkcount", "2");
        let payload = UploadPayload::from_bytes("greeting.txt", body.to_vec());
        let saved = FileReceiver::new(Some(payload), req, &storage, config.clone(), &factory)?
            .receive()?
            .into_saved()?;
        if let Some(file) = saved.file() {
            let bytes = file.read_bytes()?;
            file.delete()?;
            let _ = storage.clear_old_chunks(SystemTime::now())?;
            return Ok(bytes);
        }
    }

    Err(ChunkUploadError::MissingFile)
}
```

**How it works and pitfalls:** `LocalChunkStorage` uses fixed in-process mutex stripes paired with persistent OS advisory lock files (`<chunks_root>/.locks/stripe-NN.lock`), writes parts via sibling temp files + atomic rename, and refuses symbolic links inside the chunks directory.
