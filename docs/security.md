# Security

Review the trust boundaries, path isolation, quota enforcement, `Content-Range` checks, lock coordination, and application responsibilities for chunked uploads.

## What this package enforces

### Path isolation via SHA-256 storage keys

Client-controlled inputs—including `dzuuid`, `flowIdentifier`, `resumableIdentifier`, `client_original_name`, `User-Agent`, and session values—never enter a filesystem path directly. `StorageKey::derive` computes a length-prefixed SHA-256 hex digest (`[0-9a-f]{64}`) including the concrete handler kind, and all chunk directories, part files (`<u64>.part`), temporary staging files, manifests, and merged `.part` files use only lowercase hex segments and validated positive integer chunk indices.

The configured `storage_chunks` folder is validated at startup and before every storage operation to reject empty paths, leading `/`, backslashes, NUL/control characters, drive prefixes, and `.` or `..` segments. `LocalChunkStorage` checks `symlink_metadata`, verifies canonicalized ancestors remain inside `chunks_root`, and opens files with `O_NOFOLLOW` on Unix. On `DiskChunkStorage`, `laravel::storage::LocalDisk` anchors operations at the disk root, so keep `storage_chunks` owned by the application and free of untrusted symlinks.

### Quotas enforced before publishing bytes

Every upload enforces `UploadQuotas` while streaming from an opened file handle (never buffering whole uploads into RAM):

- `max_chunk_size` (default 16 MiB): bounds every uploaded chunk stream.
- `max_single_file_size` (default 16 MiB, `<= max_total_size`): bounds single-request non-chunked uploads and copies them into a unique server-generated path.
- `max_total_size` (default 512 MiB): enforced before writing sequential chunks and before publishing each parallel part (`stored_total - previous_part_size + incoming_bytes <= max_total_size`).
- `max_chunk_count` (default 10,000): enforced on parallel, indexed sequential, and `Content-Range` uploads.
- `max_identifier_bytes` (default 256 bytes): bounds client upload identifiers before hashing.

### Strict RFC 7233 `Content-Range` checks

Any present `Content-Range` header must match exact `bytes <start>-<end>/<total>` syntax with unsigned ASCII digits, `total > 0`, `start <= end`, and `end < total`. Malformed or duplicate `Content-Range` headers fail closed with HTTP `400` and never fall through to `SingleUploadHandler`. Sequential `ContentRange` saves require:

- Streamed chunk byte length equals `end - start + 1`.
- First chunk starts at byte `0`.
- Every subsequent chunk starts at the exact current committed offset (rejecting overlapping and gapped ranges) with the same immutable total.

### Immutable upload state and bounded lock stripes

Concurrent requests are serialized on fixed-size lock stripes (`LOCK_STRIPES = 64`), bounding lock memory to a constant across the process lifetime:

- **`LocalChunkStorage`:** pairs each in-process mutex stripe with a persistent OS advisory lock file (`<chunks_root>/.locks/stripe-NN.lock`) that is never unlinked, coordinating across both threads and local processes, with POSIX atomic rename for final installation.
- **`DiskChunkStorage`:** uses fixed in-process async mutex stripes and delegates final moves to `laravel::storage::Disk::move_to` (atomic rename on local disks; copy-and-delete on object stores). When several machines share a remote disk, route all chunks of one upload to the same worker and run cleanup there, or provide a shared lock covering writes and `uploads:clear`. Sticky routing alone cannot coordinate a separate cleanup process.

Under the lock, an immutable upload manifest binds `total_chunks`, `declared_total_bytes`, sequential `next_chunk_index`, and `completed` state. Changing `total_chunks` mid-upload or sending out-of-order sequential chunks returns HTTP `400`, and replaying a completed upload returns HTTP `409 Conflict` without overwriting the already-issued file.

### Bounded `uploads:clear` cleanup

`uploads:clear` operates strictly inside the validated `storage_chunks` root, accepts only explicit past relative offsets, re-checks each file's modification time under its lock stripe before deleting it, propagates listing/metadata errors, and returns a non-zero exit status if any deletion fails. `LocalChunkStorage` removes newly emptied subdirectories with atomic non-recursive `remove_dir`; `DiskChunkStorage` deletes individual stale files without calling recursive `delete_directory`.

## What your application must still do

- **Authenticate and authorize uploads:** Protect upload endpoints with auth middleware and per-user rate limits. On stateless API routes, reject unauthenticated callers (`401`) and pass the verified principal ID to `with_custom_scope` on `POST` and `test_chunk_with_scope` / `test_chunk_from_request` on `GET`.
- **Use per-completion destination paths:** Move finished files to a fresh server-allocated path (such as `format!("uploads/{}.bin", file.completion_id())`) and keep `safe_client_name()` strictly for display metadata so neither concurrent users nor later uploads after cleanup expiration overwrite an earlier object.
- **Return public error messages:** Map `ChunkUploadError` responses with `err.http_status_code()` and `err.public_message()`, keeping detailed `err.to_string()` diagnostics in server logs.
- **Validate and scan completed files:** Inspect magic bytes and run malware scanning (for example [`laravel-rust-clamav`](https://oss.bowerbird.si/clamav/)) before serving or processing assembled files.
- **Align HTTP body limits:** Set reverse-proxy and `LimitUploads` body size limits to match `max_chunk_size` / `max_single_file_size`.

## Threat model and vulnerability reporting

See the full [threat model](../design/threat-model.md) and our [security policy](../SECURITY.md) for private vulnerability reporting.
