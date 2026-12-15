# Threat model: `laravel-rust-chunk-upload`

This document describes the trust boundaries, attacker capabilities, threats, mitigations, and
residual risks for `laravel-rust-chunk-upload-core` and `laravel-rust-chunk-upload`.

## Assets and trust boundaries

| Boundary / Asset | Trust level | Notes |
| --- | --- | --- |
| HTTP headers (`Content-Range`, `User-Agent`), query params, multipart fields (`dzuuid`, `flowIdentifier`, `resumableIdentifier`, `chunk`, `chunks`, `chunkNumber`, `totalChunks`, `_chunkNumber`, `_totalSize`, `_chunkSize`, `_currentChunkSize`) | Untrusted | Controlled completely by the uploading client. |
| Uploaded file name (`client_original_name`) and MIME type (`client_content_type`) | Untrusted | Client-supplied metadata; never used to construct filesystem paths. |
| Uploaded chunk bytes | Untrusted | Arbitrary bytes up to configured chunk and total quotas; never executed or trusted as valid media. |
| Session identifier (`Session::id`) and client IP (`Request::ip`) | Semi-trusted | Session ID comes from the framework session layer; client IP may be spoofed unless trusted proxies are configured. Both are hashed into the storage key rather than interpolated directly into paths. |
| Chunk storage root (`storage.chunks` on configured `storage.disk`) | Trusted configuration | Validated as a relative, traversal-free path; all chunk writes, merges, and stale-file deletions stay strictly inside it. |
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
    canonical encoding of `(handler_id, original_name, scope, client_identifier)`.
  - On-disk directories and filenames use only the lowercase hex digest (`<chunks>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>/`),
    validated positive integer chunk indices (`<u64>.part`), and fixed suffixes (`.part`, `.tmp`,
    `.lock`).
  - Configured `storage.chunks` is validated at config construction and before storage operations:
    non-empty, relative, no NUL bytes, no `\`, no `.` or `..` segments, no leading `/`.
  - Local filesystem operations check `symlink_metadata` and refuse symbolic links on chunk files
    and upload directories.
- **Verification:** Unit tests, conformance tests, and `fuzz_handler_detect` assert that derived
  paths are always relative, stay under the chunks root, and contain only safe ASCII segments.

### T2. Disk and memory exhaustion (unbounded uploads, chunk flooding, lying headers)

- **Attack:** A client sends a huge `Content-Range` total, declares millions of chunks, sends a
  chunk larger than declared, or floods chunk parts to exhaust disk space or RAM.
- **Mitigation:**
  - Explicit `UploadQuotas` are enforced before writing any bytes:
    - `max_chunk_size` (default 16 MiB)
    - `max_total_size` (default 512 MiB)
    - `max_chunk_count` (default 10,000)
    - `max_identifier_bytes` (default 256 bytes)
  - Chunk payloads are streamed in fixed-size buffers (never buffered wholly into RAM), stopping
    as soon as `max_chunk_size` or remaining `max_total_size` would be exceeded.
  - Cumulative upload size is checked before appending sequential chunks and before merging
    parallel chunks.
  - `Content-Range` numeric parsing uses checked `u64` arithmetic and rejects values overflowing
    `u64` or exceeding `max_total_size`.
- **Verification:** Quota unit tests cover exact boundary values and `+1` rejections for chunk size,
  total size, chunk count, and identifier length.

### T3. Overlapping, out-of-range, or mismatched `Content-Range` headers

- **Attack:** A client sends `bytes 100-50/200`, `bytes 0-200/200` (end >= total), `bytes 0-0/0`,
  mismatched payload length (`bytes 0-9/100` with 500 bytes of body), overlapping ranges
  (`bytes 5-14/30` after `bytes 0-9/30`), or gapped ranges (`bytes 20-29/30` after `bytes 0-9/30`)
  to corrupt assembled files or bypass size checks.
- **Mitigation:**
  - `Content-Range` parsing enforces strict RFC 7233 syntax (`bytes <start>-<end>/<total>` with
    ASCII digits only, no trailing garbage) and requires `total > 0`, `start <= end`, and
    `end < total`.
  - When saving a `Content-Range` chunk, the actual payload byte length must equal
    `end - start + 1`.
  - Sequential `Content-Range` saves enforce contiguous non-overlapping offsets: the first chunk
    must have `start == 0` (resetting any stale partial upload), and every subsequent chunk must
    have `start == current_accumulated_size`.
- **Verification:** Dedicated tests and `fuzz_content_range` test malformed, inverted, zero-total,
  out-of-range, overlapping, gapped, and length-mismatched ranges.

### T4. Parallel merge races, partial reads, and double-completion corruption

- **Attack:** Concurrent requests upload chunks for the same upload ID simultaneously (normal for
  Dropzone, Resumable.js, and Flow.js, or triggered deliberately by an attacker), racing to write
  the same part file or merge the final file twice, resulting in truncated or interleaved output.
- **Mitigation:**
  - Each upload storage key is protected by an exclusive lock (in-process mutex plus OS file lock
    on local storage) during state transitions and merge finalization.
  - Parallel chunk parts are written to a unique temporary file in the upload directory and
    atomically renamed to `<index>.part`, so readers never observe half-written chunks.
  - Final merge verifies that every chunk index `1..=total_chunks` is present (and no out-of-range
    indices exist), streams them in strict ascending numerical order (`1, 2, ..., N`) into a
    sibling temporary file, flushes it, and atomically renames it into place before cleaning up the
    parts directory.
- **Verification:** Multi-threaded concurrency tests upload chunks simultaneously and assert that
  exactly one caller receives the finished file with exact expected bytes.

### T5. Cross-user upload collision or chunk hijacking

- **Attack:** Two users upload a file with the same name and client identifier (or predictable
  Dropzone/Flow identifier) and overwrite or splice into each other's in-progress chunks.
- **Mitigation:**
  - By default (`chunk.name.use.session = true`), the storage key binds the upload to the active
    Laravel session ID (falling back to a hashed IP + `User-Agent` fingerprint when no session is
    active, matching upstream behavior).
  - Applications serving authenticated API endpoints without cookies can also pass an explicit
    user/tenant scope into the receiver so uploads are isolated per authenticated principal.

### T6. Over-broad deletion in `uploads:clear`

- **Attack:** Misconfiguration, crafted chunk filenames, or symlinks inside the chunk folder trick
  `uploads:clear` into deleting application files outside the chunks root or deleting non-chunk
  files.
- **Mitigation:**
  - `uploads:clear` validates the configured chunks root as a strict relative subpath before
    scanning.
  - Only regular files (never symlinks) ending in `.part` strictly inside `<chunks_root>` whose
    modification time is older than the cutoff are deleted.
  - Empty directory cleanup only removes subdirectories strictly below `<chunks_root>` that became
    empty as a result of deleting stale `.part` files, and never deletes `<chunks_root>` itself or
    any symlinked directory.

## Residual risks and application responsibilities

- **Authentication and authorization:** This package does not authenticate uploaders or authorize
  who may upload. Applications must protect upload routes with auth middleware and per-user rate
  limiting.
- **Content inspection and malware scanning:** Assembled files contain arbitrary client bytes.
  Validate MIME types/magic bytes and scan uploads (for example with `laravel-rust-clamav`) before
  serving or processing them.
- **Storage disk capacity:** Per-upload quotas bound individual uploads, not aggregate storage
  across thousands of concurrent abandoned sessions. Keep the `uploads:clear` schedule enabled and
  monitor disk usage.
- **Reverse-proxy body limits:** Configure web server and framework body size limits (`LimitUploads`
  / `LimitBody`) to match `max_chunk_size`.
