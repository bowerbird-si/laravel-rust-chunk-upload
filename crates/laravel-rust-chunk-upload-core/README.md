# laravel-rust-chunk-upload-core

Framework-free core for [`laravel-rust-chunk-upload`](https://github.com/bowerbird-si/laravel-rust-chunk-upload),
a Rust port of [`pion/laravel-chunk-upload`](https://github.com/pionl/laravel-chunk-upload).

Provides chunked upload handler detection (RFC 7233 `Content-Range` / Blueimp, Plupload, Flow.js,
Resumable.js, Dropzone.js, simple-uploader, ng-file-upload, and single-file fallback), SHA-256
storage key derivation, quota enforcement, sequential and parallel chunk assembly, and stale chunk
cleanup.

Community package, not affiliated with Laravel.
