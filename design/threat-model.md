# Threat model: `laravel-rust-chunk-upload`

This document describes the trust boundaries, attacker capabilities, threats, mitigations, and
residual risks for `laravel-rust-chunk-upload-core` and `laravel-rust-chunk-upload`.

## Assets and trust boundaries

| Boundary / Asset | Trust level | Notes |
| --- | --- | --- |
| HTTP headers (`Content-Range`, `User-Agent`), query params, multipart fields (`dzuuid`, `flowIdentifier`, `resumableIdentifier`, `chunk`, `chunks`, `chunkNumber`, `totalChunks`, `_chunkNumber`, `_totalSize`, `_chunkSize`, `_currentChunkSize`) | Untrusted | Controlled completely by the uploading client. |
| Uploaded file name (`client_original_name`) and MIME type (`client_content_type`) | Untrusted | Client-supplied metadata; never used to construct filesystem paths. |
| Uploaded chunk bytes | Untrusted | Arbitrary bytes up to configured chunk, single-file, and total quotas; never executed or trusted as valid media. |
| Session identifier (`Session::id`) and client IP (`Request::ip`) | Semi-trusted | Session ID comes from the framework session layer; client IP may be spoofed unless trusted proxies are configured. Both are hashed into the storage key rather than interpolated directly into paths. |
| Chunk storage root (`storage.chunks` on configured `storage.disk`) | Trusted configuration | Validated as a relative, traversal-free path; all chunk writes, merges, and stale-file deletions stay strictly inside it. Storage administrators and the host OS are assumed not to plant untrusted symlinks inside `storage_chunks`. |
| Application storage outside the chunk root | Protected asset | Must never be read, overwritten, or deleted by upload handling or `uploads:clear`. |

## Threats and mitigations

### T1. Path traversal and path corruption via client identifiers or filenames

- **Attack:** A client supplies `../`, absolute paths, backslashes, NUL bytes, Windows drive
  prefixes, Unicode format/control characters, or oversized strings in `dzuuid`, `flowIdentifier`,
  `resumableIdentifier`, or the uploaded filename to escape the chunk directory or corrupt storage
  listings.
- **Mitigation:**
  - Client-supplied identifiers, filenames, session IDs, and browser fingerprints never enter a
    filesystem path directly.
  - `StorageKey::derive` computes a SHA-256 hex digest (`[0-9a-f]{64}`) over a length-prefixed
    canonical encoding of `(concrete_handler_tag, original_name, scope, client_identifier)`.
  - Concrete handler tags distinguish protocols that share the upstream `"cnr"` prefix
    (`ChunksInRequest`, `ChunksInRequestSimple`, `NgFileUpload`).
  - On-disk directories and filenames use only the lowercase hex digest
    (`<chunks>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>/`), validated positive integer chunk indices
    (`<u64>.part`), and fixed suffixes (`.part`, `.tmp`, `.chunk-upload-meta`, and fixed lock
    stripes under `.locks/stripe-NN.lock`).
  - Configured `storage.chunks` is validated at config construction, application boot, and before
    storage operations: non-empty, relative, no NUL/control bytes, no `\`, no `.` or `..`
    segments, no `:`, no leading `/`.
  - `LocalChunkStorage` validates path components with `symlink_metadata`, verifies canonicalized
    ancestors stay inside the canonicalized `chunks_root`, opens chunk/manifest/lock/source files
    with `O_NOFOLLOW` on Unix plus `fstat` regular-file checks, and restricts `merge_parts_atomic`
    to validated part indices belonging to the storage key (never arbitrary caller paths).
  - `DiskChunkStorage` anchors path syntax validation on `storage_chunks` and delegates storage
    I/O to `laravel::storage::Disk`. Because `laravel::storage::LocalDisk` anchors operations at
    the disk root, operators must treat the `storage_chunks` directory tree as owned by the
    application and free of untrusted symlinks.
- **Verification:** Security tests and `detect_and_derive_key` / `parse_query_params` fuzz targets
  verify path containment and safe key derivation across all protocols.

### T2. Disk and memory exhaustion (unbounded uploads, chunk flooding, lying headers)

- **Attack:** A client sends a huge `Content-Range` total, declares millions of chunks, sends a
  chunk larger than declared, floods parallel parts beyond `max_total_size` without completing,
  or sends oversized single uploads or huge request metadata.
- **Mitigation:**
  - Explicit `UploadQuotas` are enforced before publishing bytes:
    - `max_chunk_size` (default 16 MiB)
    - `max_single_file_size` (default 16 MiB, clamped to `<= max_total_size`)
    - `max_total_size` (default 512 MiB)
    - `max_chunk_count` (default 10,000, enforced on indexed, parallel, and `Content-Range` uploads)
    - `max_identifier_bytes` (default 256 bytes)
  - Chunk payloads and sequential appends are streamed from opened file handles in 64 KiB buffers
    (never read wholly into RAM), tracking exact streamed bytes and failing immediately if
    `max_chunk_size` or remaining `max_total_size` would be exceeded.
  - Parallel saves stage each incoming part into a temporary file, measure exact streamed bytes,
    and verify `stored_total - previous_part_size + incoming_bytes <= max_total_size` under the
    upload lock BEFORE installing the part (deleting the temp file on rejection).
  - Single uploads enforce `max_single_file_size` and stream into an isolated server-generated
    unique path so subsequent changes to the original temp file cannot bypass validation.
  - Request extraction in `laravel-rust-chunk-upload` bounds captured scalar parameters and
    propagates multipart/request parsing errors instead of silently falling back to partial
    metadata.
  - `Content-Range` numeric parsing uses checked `u64` arithmetic and rejects values overflowing
    `u64` (HTTP 400) or exceeding `max_total_size` (HTTP 413).
- **Verification:** Core and adapter security tests cover exact boundary values, pre-write
  parallel budget rejection, single-file limits, and `Content-Range` chunk-count enforcement.

### T3. Malformed, overlapping, out-of-range, or mismatched `Content-Range` headers

- **Attack:** A client sends malformed `Content-Range` syntax hoping to fall through to single-file
  upload, duplicate `Content-Range` headers, `bytes 100-50/200`, `bytes 0-200/200`, `bytes 0-0/0`,
  mismatched payload lengths, overlapping ranges, or gapped ranges.
- **Mitigation:**
  - Any present `Content-Range` header is parsed strictly as RFC 7233
    `bytes <start>-<end>/<total>` with unsigned ASCII digits only and no trailing garbage.
    Malformed headers fail closed with `InvalidContentRange` (HTTP 400) and never fall through to
    `SingleUploadHandler`.
  - Duplicate `Content-Range` headers are rejected in the HTTP adapter with HTTP 400.
  - `ContentRange` fields are private and enforce `total > 0`, `start <= end`, and `end < total`
    at construction, making invalid ranges unrepresentable.
  - Streamed chunk byte length must equal `end - start + 1`.
  - Sequential `Content-Range` saves persist an `UploadManifest` enforcing immutable `total`,
    `start == 0` on first chunk, and `start == manifest.bytes_written` on every subsequent chunk.
  - On any I/O failure or length mismatch during sequential writes, staging is rolled back
    (`set_len` in `LocalChunkStorage`, temp-file deletion in `DiskChunkStorage`) so retries remain
    consistent.
- **Verification:** Unit/security tests and `parse_content_range` fuzz target (50,000+ runs).

### T4. Parallel merge races, generation tampering, and double-completion corruption

- **Attack:** Concurrent requests race on the same upload key, a client lowers `total_chunks`
  mid-upload to publish a truncated file, replays a completed upload to overwrite an issued file,
  skips earlier chunks in a numbered sequential upload, or causes unbounded lock-table growth.
- **Mitigation:**
  - Coordination uses **fixed-size lock stripes** (`LOCK_STRIPES = 64`), bounding lock memory to a
    constant across the process lifetime.
  - `LocalChunkStorage` pairs each in-process mutex stripe with a persistent OS advisory lock file
    (`<chunks_root>/.locks/stripe-NN.lock`) that is never unlinked, eliminating inode-unlink lock
    races across local processes.
  - `DiskChunkStorage` uses fixed in-process async mutex stripes. **Deployment requirement:**
    `DiskChunkStorage` coordinates concurrent requests within a single process; multi-process
    deployments sharing a disk must coordinate **both** HTTP upload workers and any separate
    `uploads:clear` scheduler or CLI process (sticky HTTP routing alone does not synchronize a
    separate cleanup process against in-flight writes).
  - Under the lock, an immutable `UploadManifest` binds `mode`, `total_chunks`,
    `declared_total_bytes`, `next_chunk_index` (for sequential indexed uploads), and `completed`.
    - Lowering or changing `total_chunks` or `declared_total_bytes` mid-upload is rejected (400),
      and late `declared_total_bytes` declarations on parallel uploads are bound and verified.
    - Out-of-order sequential indexed chunks and repeated first chunks after 2+ committed
      sequential chunks are rejected (400).
    - Replaying any chunk after completion returns `UploadAlreadyCompleted` (HTTP 409) without
      overwriting the already-issued file.
  - On Flow.js / Resumable.js final-chunk poll timeout, the final part is rolled back under lock
    (propagating rollback failures) before returning `MissingChunkFiles` so `testChunks` GET
    probes do not deadlock retries.
  - Final assembly verifies contiguous parts `1..=N`, verifies total bytes match
    `declared_total_bytes` when declared, and streams in numeric order into a temporary file
    before promoting it (`LocalChunkStorage` uses POSIX atomic rename; `DiskChunkStorage` uses
    `Disk::move_to`, which may copy-and-delete on object stores).
- **Verification:** Multi-threaded concurrency tests, manifest tamper tests, replay tests,
  out-of-order sequential tests, and Flow.js timeout rollback tests.

### T5. Cross-user upload collision or chunk hijacking

- **Attack:** Two users upload a file with the same name and predictable client identifier and
  overwrite or splice into each other's in-progress chunks or final destination files.
- **Mitigation:**
  - By default (`chunk.name.use.session = true`), the storage key binds uploads to the active
    session ID (combining session + browser when both flags are enabled, or falling back to
    browser IP + `User-Agent` when no session is active).
  - Stateless API endpoints can pass an authenticated principal scope to both
    `LaravelFileReceiver::with_custom_scope(...)` on `POST` and
    `LaravelFileReceiver::test_chunk_with_scope(...)` / `test_chunk_from_request(...)` on `GET`.
  - `StoredUpload::completion_id()` allocates a fresh unique 64-char hex identifier per
    completed upload for permanent destinations so neither concurrent users nor future uploads
    after cleanup expiration overwrite an earlier completed object.
  - `ChunkUploadError::public_message()` provides client-safe HTTP messages so internal storage
    paths and backend errors stay in server logs.

### T6. Over-broad deletion or race conditions in `uploads:clear`

- **Attack:** Misconfiguration, symlinks, listing errors, or concurrent active writes cause
  `uploads:clear` to delete fresh chunks, non-`.part` files, or files outside `storage_chunks`.
- **Mitigation:**
  - `clear_timestamp` only accepts explicit relative past offsets (`-3 HOURS`, `-1 day 2 hours`,
    `30 minutes ago`) whose net offset is strictly negative, rejecting zero/future offsets and
    overflows.
  - Both cleaners propagate listing/metadata errors (fail closed) and re-verify each candidate's
    modification time `< cutoff` **while holding the matching upload lock stripe** before
    deleting it.
  - `LocalChunkStorage` uses atomic non-recursive `fs::remove_dir` for empty subdirectories
    strictly below `chunks_root` (never removing `.locks` or `chunks_root` itself).
  - `DiskChunkStorage` deletes only individual verified `.part`, stale `.chunk-upload-meta`, and
    abandoned `.tmp` files and never calls recursive `Disk::delete_directory`.
  - Both cleaners record any manifest or temp-file deletion failure in `ClearReport::failed`, and
    `ClearChunksCommand` exits with a non-zero error status if any deletion fails.

## Fuzzing coverage

Four `libFuzzer` targets live under `fuzz/` covering every parser of untrusted input:
- `parse_content_range`: RFC 7233 `Content-Range` parser and `ContentRange` invariants.
- `detect_and_derive_key`: protocol-selected fuzzing across all 7 chunked handlers + `Single` +
  `StorageKey` path safety.
- `parse_clear_timestamp`: relative clear-timestamp parser and checked arithmetic.
- `parse_query_params`: URL query-string and percent-decoding parser shared by the Laravel adapter.

## Residual risks and application responsibilities

- **Authentication and authorization:** Applications must protect upload routes with auth
  middleware, reject unauthenticated requests when using custom scopes, and apply per-user rate
  limiting.
- **Multi-process shared disk deployments:** When running multiple worker processes (or a
  separate `uploads:clear` scheduler/CLI process) against a shared `laravel::storage::Disk`,
  coordinate both uploads and cleanup with external locking or run cleanup in the same coordinated
  process.
- **Content inspection and malware scanning:** Assembled files contain arbitrary client bytes.
  Validate MIME types/magic bytes and scan uploads (for example with `laravel-rust-clamav`) before
  serving or processing them.
- **Reverse-proxy body limits:** Configure web server and framework body size limits (`LimitUploads`
  / `LimitBody`) to match `max_chunk_size` / `max_single_file_size`.
