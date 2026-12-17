# laravel-rust-chunk-upload

Receive resumable and parallel chunked file uploads in Laravel for Rust with automatic protocol detection, quota enforcement, and scheduled stale-chunk cleanup.

Rust port of [`pion/laravel-chunk-upload`](https://github.com/pionl/laravel-chunk-upload) v1.6.3 for Laravel for Rust 0.4, split into a framework-free core crate (`laravel-rust-chunk-upload-core`) and a Laravel adapter crate (`laravel-rust-chunk-upload`).

## Reading order

| If you want to... | Read |
| --- | --- |
| Install the crate and build your first chunked upload route | [Getting started](getting-started.md) |
| Understand supported JS upload libraries, detection order, and response shapes | [Handlers and protocols](handlers.md) |
| Configure storage disks, quotas, chunk scoping, and `uploads:clear` scheduling | [Configuration and cleanup](configuration.md) |
| Follow complete recipes for Dropzone, Resumable.js, Flow.js, Blueimp, and core usage | [Cookbook](cookbook.md) |
| Move from PHP `pion/laravel-chunk-upload` and review deliberate differences | [Migrating from PHP](migrating-from-php.md) |
| Review path isolation, quotas, range checks, and application responsibilities | [Security](security.md) |
| Diagnose common upload, range, quota, or cleanup errors | [Troubleshooting](troubleshooting.md) |

Community package, not affiliated with Laravel.
