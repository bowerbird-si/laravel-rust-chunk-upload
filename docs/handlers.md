# Handlers and protocols

Inspect every supported chunked upload protocol, the `HandlerFactory` auto-detection order, custom handler overrides, and the response payloads expected by frontend libraries.

## Auto-detection priority

`HandlerFactory::default()` checks incoming requests in the same order as `pion/laravel-chunk-upload` v1.6.3 and falls back to `HandlerKind::Single` when no chunk protocol matches:

| Priority | `HandlerKind` | Frontend library | Detection fields | Save mode |
| --- | --- | --- | --- | --- |
| 1 | `ContentRange` | Blueimp `jQuery-File-Upload` / RFC 7233 | `Content-Range: bytes start-end/total` header | Sequential |
| 2 | `ChunksInRequest` | Plupload | `chunk` (0-based), `chunks` | Sequential |
| 3 | `FlowJs` | Flow.js / `ng-flow` | `flowChunkNumber` (1-based), `flowTotalChunks`, `flowIdentifier` | Parallel |
| 4 | `ResumableJs` | Resumable.js | `resumableChunkNumber` (1-based), `resumableTotalChunks`, `resumableIdentifier` | Parallel |
| 5 | `DropZone` | Dropzone.js | `dzuuid`, `dzchunkindex` (0-based), `dztotalchunkcount` | Parallel |
| 6 | `ChunksInRequestSimple` | `simple-uploader` | `chunkNumber` (1-based), `totalChunks` | Sequential |
| 7 | `NgFileUpload` | `ng-file-upload` | `_chunkNumber` (0-based), `_totalSize`, `_chunkSize`, `_currentChunkSize` | Sequential |
| Fallback | `Single` | Standard multipart upload | None required | Single |

## Sequential vs parallel assembly

- **Single (`SaveMode::Single`)** stores the uploaded file directly and immediately reports `is_finished() == true` and `percentage_done() == 100`.
- **Sequential (`SaveMode::Sequential`)** appends chunks in order to an upload-local staging `.part` file. When `is_first_chunk()` is true, any previous partial file for that upload key is reset. On the final chunk, the assembled file is atomically moved to its merged `.part` path.
- **Parallel (`SaveMode::Parallel`)** stores each chunk as `<index>.part` under the upload's sharded directory and computes `percentage_done()` as `floor(saved_chunks / total_chunks * 100)`. When all indices `1..=total_chunks` are present, chunks are streamed in ascending numeric order (`1, 2, ..., 10`) into the final `.part` path atomically and the parts directory is removed.
  - **Dropzone (`requires_final_chunk_on_last_chunk() == false`)**: whichever request writes the last missing part performs the atomic merge.
  - **Resumable.js and Flow.js (`requires_final_chunk_on_last_chunk() == true`)**: the request carrying chunk `N` performs the merge, polling up to `parallel_merge_wait` (default 500 ms) if sibling requests are still finishing. If parts are still missing when the wait expires, `ChunkUploadError::MissingChunkFiles` is returned.

## Frontend response contracts

- **In-progress chunks**: `progress_json_response(&saved)` returns HTTP `200` with JSON `{"done": <0..=100>, "status": true}`, which Dropzone, Resumable.js, Flow.js, Plupload, simple-uploader, and ng-file-upload accept.
- **Resumable.js and Flow.js `GET` probes (`testChunks`)**: `LaravelFileReceiver::test_chunk` and `test_chunk_status_code` return `200 OK` if the requested chunk part already exists, or `404 Not Found` (Resumable.js) / `204 No Content` (Flow.js) when missing. Use `TestChunkStatus::http_status_no_content()` if you prefer `204` for both.
- **Blueimp completion**: `BlueimpUploadResponse::single(name, size)` serializes to `{"files": [{"name": ..., "size": ...}]}`.

## Overriding or extending handlers

Restrict detection to specific protocols via `CHUNK_UPLOAD_HANDLERS_OVERRIDE` or `ChunkUploadConfig::handlers_override`:

```shellscript
CHUNK_UPLOAD_HANDLERS_OVERRIDE=DropZoneUploadHandler,ResumableJSUploadHandler
```

In code, implement `CustomHandlerDetector` and register it on `HandlerFactory::register_custom`.
