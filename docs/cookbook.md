# Cookbook

Task-oriented recipes for Dropzone parallel uploads, Resumable.js chunk resume probes, Blueimp `Content-Range` uploads, and framework-free local chunk assembly.

## Recipe 1: Dropzone parallel uploads with per-user isolation

**Goal:** Accept parallel out-of-order chunks from Dropzone.js on a stateless API route while isolating uploads per authenticated user ID.

**Setup:** Register `ChunkUploadServiceProvider` and mount `POST /api/uploads/dropzone`.

```rust
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel_rust_chunk_upload::{
    DiskChunkStorage, DiskReceiveOutcome, HandlerFactory, LaravelFileReceiver,
    progress_json_response,
};

pub async fn upload_dropzone(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    // Replace with your authenticated principal ID from auth middleware.
    let user_scope = request.header("x-user-id").unwrap_or("anonymous").to_owned();

    let receiver = LaravelFileReceiver::from_request(
        &request,
        "file",
        (*storage).clone(),
        (*factory).clone(),
    )
    .await
    .and_then(|r| r.with_custom_scope(user_scope))
    .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    if let Some(file) = saved.file() {
        let dest = format!("media/{}", file.safe_client_name());
        file.move_to(&dest)
            .await
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;
        return Ok(Json(serde_json::json!({
            "path": dest,
            "size": file.size(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}
```

**How it works and pitfalls:** Dropzone can deliver chunk `2` before chunk `0`. `DiskChunkStorage` serializes writes per storage key so whichever request supplies the final missing part merges chunks `1..=N` atomically and returns `Some(file)` exactly once. Calling `with_custom_scope` isolates stateless API users even when no session cookie is sent.

## Recipe 2: Resumable.js or Flow.js with `GET` `testChunks` resume

**Goal:** Support pausing and resuming large uploads by answering `GET` chunk-existence probes before uploading each chunk via `POST`.

**Setup:** Register both `GET /api/upload` and `POST /api/upload` on the same router.

```rust
use laravel::container::Inject;
use laravel::http::{Request, StatusCode};
use laravel_rust_chunk_upload::{
    DiskChunkStorage, HandlerFactory, LaravelFileReceiver, test_chunk_status_code,
};

pub async fn test_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<StatusCode> {
    // Pass the filename parameter sent by Resumable.js or Flow.js.
    let filename = request
        .uri()
        .query()
        .and_then(|q| {
            q.split('&').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                (k == "resumableFilename" || k == "flowFilename").then_some(v)
            })
        })
        .unwrap_or("upload");

    let (kind, status) =
        LaravelFileReceiver::test_chunk(&request, filename, &storage, &factory)
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    Ok(test_chunk_status_code(&kind, status))
}
```

**How it works and pitfalls:** `test_chunk` hashes the same identity tuple as `POST` uploads and checks whether `<index>.part` exists on disk. Ensure the same filename and scoping mode (session cookie or custom scope) apply on both `GET` and `POST`.

## Recipe 3: Blueimp `jQuery-File-Upload` (`Content-Range`)

**Goal:** Receive sequential RFC 7233 `Content-Range` chunks and return the `{"files": [...]}` JSON structure expected by Blueimp on completion.

```rust
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel_rust_chunk_upload::{
    BlueimpUploadResponse, DiskChunkStorage, DiskReceiveOutcome, HandlerFactory,
    LaravelFileReceiver, progress_json_response,
};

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
    .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    if let Some(file) = saved.file() {
        let name = file.safe_client_name();
        let size = file.size();
        file.move_to(&format!("uploads/{name}"))
            .await
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;
        return Ok(Json(BlueimpUploadResponse::single(name, size)).into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}
```

**How it works and pitfalls:** Every chunk's `Content-Range` header is validated strictly: `bytes_start` must equal the bytes already received (rejecting overlapping or gapped ranges with HTTP `400`), and the uploaded byte count must match `bytes_end - bytes_start + 1`.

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

**How it works and pitfalls:** `LocalChunkStorage` uses both an in-process mutex and an OS advisory file lock per storage key, writes parts via sibling temp files + atomic rename, and refuses symbolic links inside the chunks directory.
