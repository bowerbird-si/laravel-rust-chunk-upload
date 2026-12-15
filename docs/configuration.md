# Configuration and cleanup

Configure chunk storage disks, directory paths, upload quotas, session or browser scoping, handler overrides, and the `uploads:clear` scheduled cleanup command.

## Configuration reference

`ChunkUploadConfig` reads `CHUNK_UPLOAD_*` environment variables when `ChunkUploadServiceProvider` is registered. Defaults match `config/chunk-upload.php` in `pion/laravel-chunk-upload` v1.6.3, plus explicit security quotas:

| Field | Environment variable | Default | PHP config key |
| --- | --- | --- | --- |
| `storage_chunks` | `CHUNK_UPLOAD_STORAGE_CHUNKS` | `"chunks"` | `storage.chunks` |
| `storage_disk` | `CHUNK_UPLOAD_STORAGE_DISK` | `"local"` | `storage.disk` |
| `clear_timestamp` | `CHUNK_UPLOAD_CLEAR_TIMESTAMP` | `"-3 HOURS"` | `clear.timestamp` |
| `clear_schedule_enabled` | `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED` | `true` | `clear.schedule.enabled` |
| `clear_schedule_cron` | `CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON` | `"25 * * * *"` | `clear.schedule.cron` |
| `use_session_for_name` | `CHUNK_UPLOAD_USE_SESSION` | `true` | `chunk.name.use.session` |
| `use_browser_for_name` | `CHUNK_UPLOAD_USE_BROWSER` | `false` | `chunk.name.use.browser` |
| `logging_enabled` | `CHUNK_UPLOAD_LOGGING_ENABLED` | `false` | `logging.enabled` |
| `handlers_custom` | `CHUNK_UPLOAD_HANDLERS_CUSTOM` | `[]` | `handlers.custom` |
| `handlers_override` | `CHUNK_UPLOAD_HANDLERS_OVERRIDE` | `[]` | `handlers.override` |
| `max_total_size` | `CHUNK_UPLOAD_MAX_TOTAL_SIZE` | `536870912` (512 MiB) | Rust security quota |
| `max_chunk_size` | `CHUNK_UPLOAD_MAX_CHUNK_SIZE` | `16777216` (16 MiB) | Rust security quota |
| `max_single_file_size` | `CHUNK_UPLOAD_MAX_SINGLE_FILE_SIZE` | `16777216` (16 MiB) | Rust security quota |
| `max_chunk_count` | `CHUNK_UPLOAD_MAX_CHUNK_COUNT` | `10000` | Rust security quota |
| `max_identifier_bytes` | `CHUNK_UPLOAD_MAX_IDENTIFIER_BYTES` | `256` | Rust security quota |
| `parallel_merge_wait_ms` | `CHUNK_UPLOAD_PARALLEL_MERGE_WAIT_MS` | `500` | Parallel poll window |

Modify configuration in Rust via `Application::configure().with_config(...)`:

```rust
use laravel::Application;
use laravel_rust_chunk_upload::{ChunkUploadConfig, ChunkUploadServiceProvider};

let _app = Application::configure()
    .with_providers(|providers| {
        providers.add(ChunkUploadServiceProvider::new());
    })
    .with_config(|config, _env| {
        let uploads = config.section_mut::<ChunkUploadConfig>();
        uploads.storage_chunks = "uploads/chunks".to_owned();
        uploads.max_total_size = 256 * 1024 * 1024;
        uploads.max_chunk_size = 8 * 1024 * 1024;
    });
```

Invalid values—such as an absolute or traversal `storage_chunks` path (`../escape`), a future `clear_timestamp` (`+1 minute`), zero quotas, `max_chunk_size > max_total_size`, or an unknown handler name—fail application boot before serving traffic.

## Stale chunk cleanup (`uploads:clear`)

Abandoned uploads leave `.part` files inside `storage_chunks`. `ChunkUploadServiceProvider` registers the `uploads:clear` console command and schedules it on `clear_schedule_cron` (default `25 * * * *`) when `clear_schedule_enabled` is `true`.

Run the command manually:

```shellscript
cargo run -- uploads:clear
cargo run -- uploads:clear -v
```

Supported `clear_timestamp` expressions accept past relative durations such as `"-3 HOURS"`, `"-30 minutes"`, `"-1 day 2 hours"`, `"-2 weeks"`, or `"45 seconds ago"` (following PHP `strtotime` relative sign rules where unsigned terms are positive). Non-past offsets and calendar strings are rejected.

`uploads:clear` deletes only `.part` files strictly inside `storage_chunks` older than the cutoff timestamp (re-checking modification time under the upload lock stripe) and exits with a non-zero status if any stale file fails to delete. `LocalChunkStorage` removes newly emptied subdirectories below `storage_chunks` via atomic non-recursive `remove_dir`; `DiskChunkStorage` deletes individual stale files without calling recursive `delete_directory`. `storage_chunks` itself, fresh `.part` files, non-`.part` files, and unrelated directories remain untouched.
