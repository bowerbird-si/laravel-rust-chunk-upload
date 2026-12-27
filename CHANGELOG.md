# Changelog

All notable changes to this package. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow the package standards'
versioning rules: while the version is `0.x`, a minor release may break, a patch never does.

## [Unreleased]

## [0.4.0] - 2026-12-27

Requires `laravel-rust` 0.7 (was 0.5).

### Changed

- **Breaking:** requires `laravel-rust` 0.7 (was 0.5).

### Migration from 0.3
Update both dependencies if you use the Laravel adapter.
Before:

```toml
[dependencies]
laravel-rust = "0.5"
laravel-rust-chunk-upload = "0.3"
```

After:

```toml
[dependencies]
laravel-rust = "0.7"
laravel-rust-chunk-upload = "0.4"
```

If you use only `laravel-rust-chunk-upload-core`, update it to `"0.4"`. The core crate remains independent of Laravel.

## [0.3.0] - 2026-12-23

Requires `laravel-rust` 0.5 (was 0.4).

### Changed

- **Breaking:** requires `laravel-rust` 0.5 (was 0.4).

### Added

- A Discord community badge, a "Questions and help" contact in the issue chooser and `SUPPORT.md`.

### Migration from 0.2

Update both dependencies if you use the Laravel adapter.

Before:

```toml
[dependencies]
laravel-rust = "0.4"
laravel-rust-chunk-upload = "0.2"
```

After:

```toml
[dependencies]
laravel-rust = "0.5"
laravel-rust-chunk-upload = "0.3"
```

If you use only `laravel-rust-chunk-upload-core`, update it to `"0.3"`. The core crate remains independent of Laravel.

## [0.2.0] - 2026-12-17

Requires `laravel-rust` 0.4 (was 0.3).

### Changed

- **Breaking:** requires `laravel-rust` 0.4 (was 0.3).
- Framework 0.4 compatibility: fix: migrate InputValue pattern matches to accessor methods.

### Migration from 0.1

Update both dependencies if you use the Laravel adapter.

Before:

```toml
[dependencies]
laravel-rust = "0.3"
laravel-rust-chunk-upload = "0.1"
```

After:

```toml
[dependencies]
laravel-rust = "0.4"
laravel-rust-chunk-upload = "0.2"
```

If you use only `laravel-rust-chunk-upload-core`, update it to `"0.2"`. The core crate remains independent of Laravel.

## [0.1.0] - 2026-12-15

### Added

- Framework-free core crate (`laravel-rust-chunk-upload-core`) porting `pion/laravel-chunk-upload` v1.6.3 (MIT) with auto-detection for RFC 7233 `Content-Range` (Blueimp), Plupload, Flow.js, Resumable.js, Dropzone.js, `simple-uploader`, `ng-file-upload`, and `Single` fallback, verified against 79 PHP-generated parity fixtures.
- SHA-256 storage key isolation (`StorageKey`), pre-write upload quotas (`max_chunk_size`, `max_single_file_size`, `max_total_size`, `max_chunk_count`, `max_identifier_bytes`), immutable per-upload manifests, fixed lock stripes (`LOCK_STRIPES = 64`), strict non-overlapping `Content-Range` validation, and bounded stale-chunk cleanup (`LocalChunkStorage`).
- Laravel for Rust 0.3 adapter crate (`laravel-rust-chunk-upload`) providing `ChunkUploadConfig`, `ChunkUploadServiceProvider`, async `DiskChunkStorage` on any `laravel::storage::Disk`, `LaravelFileReceiver` (including scoped/percent-decoded `test_chunk_from_request` probes), and the scheduled `uploads:clear` console command.
- Threat model (`design/threat-model.md`), four `libFuzzer` targets with seed corpora (`fuzz/`), and user documentation (`docs/`).
