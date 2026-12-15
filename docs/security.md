# Security

Review the trust boundaries, path isolation, quota enforcement, `Content-Range` checks, atomic merge guarantees, and application responsibilities for chunked uploads.

## What this package enforces

### Path isolation via SHA-256 storage keys

Client-controlled inputs—including `dzuuid`, `flowIdentifier`, `resumableIdentifier`, `client_original_name`, `User-Agent`, and session values—never enter a filesystem path directly. `StorageKey::derive` computes a length-prefixed SHA-256 hex digest (`[0-9a-f]{64}`), and all chunk directories, part files (`<u64>.part`), temporary staging files, and merged `.part` files use only lowercase hex segments and validated positive integer chunk indices.

The configured `storage_chunks` folder is validated at startup and before every storage operation to reject empty paths, leading `/`, backslashes, NUL/control characters, drive prefixes, and `.` or `..` segments. `LocalChunkStorage` also inspects `symlink_metadata` and refuses symbolic links on chunk files, directories, and upload sources.

### Quotas enforced before writing bytes

Every upload checks `UploadQuotas` before writing chunk bytes to disk:

- `max_chunk_size` (default 16 MiB): rejects oversized single chunks and bounds streaming copies.
- `max_total_size` (default 512 MiB): checks declared totals (`Content-Range`, Dropzone, Flow.js, Resumable.js, ng-file-upload), cumulative sequential bytes, and parallel merge sums before writing.
- `max_chunk_count` (default 10,000): rejects excessive chunk counts and out-of-range chunk indices (`0` or `> total_chunks`).
- `max_identifier_bytes` (default 256 bytes): bounds client upload identifiers before hashing.

### Strict RFC 7233 `Content-Range` checks

`ContentRange::parse` requires exact `bytes <start>-<end>/<total>` syntax with `u64` bounds checking (`ContentRangeTooLarge` on overflow), `total > 0`, `start <= end`, and `end < total`. Sequential `ContentRange` saves require:

- Chunk payload byte length equals `end - start + 1`.
- First chunk starts at byte `0`.
- Every subsequent chunk starts at the exact current accumulated size (rejecting overlapping and gapped ranges).

### Atomic and parallel-safe merges

Each upload storage key is serialized by an exclusive lock (an in-process mutex plus OS advisory file lock on `LocalChunkStorage`, or per-key async mutex on `DiskChunkStorage`). Chunk parts are written atomically before becoming visible, and final assembly streams parts `1..=N` in numeric order into a staged write before atomically replacing the final `.part` path.

### Bounded `uploads:clear` cleanup

`uploads:clear` operates strictly inside the validated `storage_chunks` root, deletes only regular `.part` files older than the configured past offset, skips symbolic links, and removes only subdirectories strictly below `storage_chunks` emptied by those deletions.

## What your application must still do

- **Authenticate and authorize uploads:** Protect upload endpoints with auth middleware and per-user rate limits. On stateless API routes without session cookies, call `LaravelFileReceiver::with_custom_scope(user_id)` to isolate uploads per principal.
- **Never trust `client_original_name()` as a storage path:** Generate random destination filenames (or use `safe_client_name()` only for display metadata).
- **Validate and scan completed files:** Inspect magic bytes and run malware scanning (for example [`laravel-rust-clamav`](https://oss.bowerbird.si/clamav/)) before serving or processing assembled files.
- **Align HTTP body limits:** Set reverse-proxy and `LimitUploads` body size limits to match `max_chunk_size`.

## Threat model and vulnerability reporting

See the full [threat model](../design/threat-model.md) and our [security policy](../SECURITY.md) for private vulnerability reporting.
