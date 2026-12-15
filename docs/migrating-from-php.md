# Migrating from PHP

Map PHP `pion/laravel-chunk-upload` controllers, config keys, handlers, and commands to `laravel-rust-chunk-upload`, and review every deliberate difference.

## Side-by-side controller comparison

PHP (`pion/laravel-chunk-upload`):

```php
public function upload(Request $request)
{
    $receiver = new FileReceiver('file', $request, HandlerFactory::classFromRequest($request));

    if ($receiver->isUploaded() === false) {
        throw new UploadMissingFileException();
    }

    $save = $receiver->receive();

    if ($save->isFinished()) {
        return $this->saveFile($save->getFile());
    }

    $handler = $save->handler();
    return response()->json([
        'done' => $handler->getPercentageDone(),
        'status' => true,
    ]);
}
```

Rust (`laravel-rust-chunk-upload`):

```rust
use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response};
use laravel_rust_chunk_upload::{
    DiskChunkStorage, DiskReceiveOutcome, HandlerFactory, LaravelFileReceiver,
    progress_json_response,
};
use tracing::error;

pub async fn upload(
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
        let dest = format!("uploads/{}.bin", file.completion_id());
        file.move_to(&dest).await.map_err(|err| {
            error!(error = %err, "failed to move assembled upload");
            laravel::abort_with(err.http_status_code(), err.public_message())
        })?;
        return Ok(Json(serde_json::json!({
            "path": dest,
            "display_name": file.safe_client_name(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}
```

## API and config mapping

| PHP (`pion/laravel-chunk-upload` v1.6.3) | Rust (`laravel-rust-chunk-upload`) |
| --- | --- |
| `ChunkUploadServiceProvider` | `ChunkUploadServiceProvider` |
| `config('chunk-upload.storage.chunks')` | `ChunkUploadConfig::storage_chunks` / `CHUNK_UPLOAD_STORAGE_CHUNKS` |
| `config('chunk-upload.storage.disk')` | `ChunkUploadConfig::storage_disk` / `CHUNK_UPLOAD_STORAGE_DISK` |
| `config('chunk-upload.clear.timestamp')` | `ChunkUploadConfig::clear_timestamp` / `CHUNK_UPLOAD_CLEAR_TIMESTAMP` |
| `config('chunk-upload.clear.schedule.enabled')` | `ChunkUploadConfig::clear_schedule_enabled` / `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` |
| `config('chunk-upload.clear.schedule.cron')` | `ChunkUploadConfig::clear_schedule_cron` / `CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON` |
| `config('chunk-upload.chunk.name.use.session')` | `ChunkUploadConfig::use_session_for_name` / `CHUNK_UPLOAD_USE_SESSION` |
| `config('chunk-upload.chunk.name.use.browser')` | `ChunkUploadConfig::use_browser_for_name` / `CHUNK_UPLOAD_USE_BROWSER` |
| `config('chunk-upload.logging.enabled')` | `ChunkUploadConfig::logging_enabled` / `CHUNK_UPLOAD_LOGGING_ENABLED` |
| `HandlerFactory::classFromRequest($request)` | `HandlerFactory::detect(&request, None)` |
| `FileReceiver::isUploaded()` / `receive()` | `LaravelFileReceiver::is_uploaded()` / `receive().await` |
| `$save->isFinished()` / `$save->getFile()` | `saved.is_finished()` / `saved.file()` |
| `$save->handler()->getPercentageDone()` | `saved.percentage_done()` |
| `php artisan uploads:clear` | `uploads:clear` (`ClearChunksCommand`) |

## Deliberate differences from PHP

These match the `diverged` rows in [`parity.toml`](../parity.toml):

1. **Chunk file naming (`naming.chunk_file_name`):** Storage keys are derived from a lowercase SHA-256 hex digest of the upload identity `(concrete_handler_tag, original_name, scope, identifier)` instead of embedding client-supplied strings into filenames. Session, browser, combined session+browser, and session-to-browser fallback semantics match PHP.
2. **Directory sharding (`storage.directory_sharding`):** Upload directories and merged `.part` paths shard the 64-character SHA-256 hex digest into `4/32/28` lowercase hex segments rather than slicing a raw client identifier string.
3. **Configuration publishing (`provider.publish_config`):** Laravel for Rust uses the typed `ChunkUploadConfig` section and `CHUNK_UPLOAD_*` environment variables instead of `php artisan vendor:publish`.

## Behavioral notes and Rust safeguards

- **Receiver construction:** `ChunkUploadServiceProvider` registers `ChunkUploadConfig`, `HandlerFactory`, `DiskChunkStorage`, `ClearChunksCommand`, and the scheduler task; route handlers construct `LaravelFileReceiver` explicitly per request rather than resolving a request-scoped `FileReceiver` binding from the container.
- **Custom handlers:** `CHUNK_UPLOAD_HANDLERS_CUSTOM` registers additional built-in handler names by config, while custom `CustomHandlerDetector` implementations are registered programmatically via `HandlerFactory::register_custom`.
- **Relative cleanup timestamps:** `clear_timestamp` accepts explicit past relative expressions (such as `"-3 HOURS"`, `"-1 day 2 hours"`, or `"1 day 2 hours ago"`) and rejects non-past offsets or ambiguous calendar strings.
- **Strict `Content-Range` parsing:** Present `Content-Range` headers must strictly match `bytes <start>-<end>/<total>`; malformed, overflowing, or duplicate headers return HTTP `400` rather than falling back to single-file upload.
- **Pre-write quotas and manifests:** Explicit default quotas (`max_total_size = 512 MiB`, `max_chunk_size = 16 MiB`, `max_single_file_size = 16 MiB`, `max_chunk_count = 10_000`, `max_identifier_bytes = 256`) and immutable per-upload manifests are enforced before publishing chunks or merging.
- **Generic storage disks:** `DiskChunkStorage` works on any `laravel::storage::Disk` (local, S3, read-through, or `storage::fake()`) and deletes individual stale files during `uploads:clear` without calling recursive `delete_directory`, whereas `LocalChunkStorage` prunes emptied subdirectories via atomic non-recursive `remove_dir`.
