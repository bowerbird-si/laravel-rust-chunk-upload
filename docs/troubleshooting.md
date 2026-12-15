# Troubleshooting

Diagnose common `ChunkUploadError` variants, quota rejections, `Content-Range` failures, parallel merge timeouts, and `uploads:clear` scheduling issues.

## Common errors and fixes

| Symptom / Error | Cause | Fix |
| --- | --- | --- |
| `ChunkUploadError::MissingFile` (HTTP `400`) | The request did not contain a file under the field name passed to `from_request` (e.g. `"file"` vs `"files"` for Blueimp). | Verify the multipart field name matches your frontend config, or use `LaravelFileReceiver::from_request_first_file`. |
| `ChunkUploadError::InvalidContentRange` (HTTP `400`) | `Content-Range` header is inverted (`start > end`), out of range (`end >= total`), zero-total, overlapping, gapped, or does not match the uploaded chunk byte length. | Ensure the client sends sequential contiguous RFC 7233 ranges starting at `0` whose body size equals `end - start + 1`. |
| `ChunkUploadError::ContentRangeTooLarge` (HTTP `500`) | A numeric value in `Content-Range` exceeded `u64::MAX`. | Reject the malformed client header; legitimate files fit within `u64`. |
| `ChunkUploadError::InvalidChunkParameters` (HTTP `400`) | Client sent `chunk == 0`, `chunk > total`, `total == 0`, negative values, or `_currentChunkSize > _chunkSize` for `ng-file-upload`. | Check the frontend chunk indexing configuration (0-based for Plupload/Dropzone/ng-file-upload; 1-based for Flow.js/Resumable.js/simple-uploader). |
| `ChunkUploadError::ChunkTooLarge` / `TotalSizeExceeded` / `ChunkCountExceeded` (HTTP `413`) | The chunk size, total file size, or chunk count exceeded `UploadQuotas`. | Raise `CHUNK_UPLOAD_MAX_CHUNK_SIZE`, `CHUNK_UPLOAD_MAX_TOTAL_SIZE`, or `CHUNK_UPLOAD_MAX_CHUNK_COUNT`, or adjust client chunk size. |
| `ChunkUploadError::MissingChunkFiles` (HTTP `500`) | Resumable.js or Flow.js sent the final chunk before earlier parallel chunks finished writing, and `parallel_merge_wait_ms` expired. | Increase `CHUNK_UPLOAD_PARALLEL_MERGE_WAIT_MS` or configure the client to send the final chunk after prior chunks complete. |
| `ChunkUploadError::InvalidConfig` at boot | `storage_chunks` contains `..` or leading `/`, `clear_timestamp` is in the future (e.g. `+1 minute`), a quota is zero, or a handler name in `handlers_override` is unknown. | Fix the invalid `CHUNK_UPLOAD_*` environment variable; `storage_chunks` must be relative and `clear_timestamp` must be a past offset like `"-3 HOURS"`. |
| Parallel chunks do not merge across requests | Session cookies are not sent by the frontend uploader, or the load balancer changes client IP between chunks while session/browser scoping is enabled. | Enable credentials/cookies in your JS uploader, or call `with_custom_scope(authenticated_user_id)` on stateless API routes. |
| `uploads:clear` does not run automatically | `CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED=false` or the application scheduler (`schedule:run`) is not executing every minute. | Ensure `clear_schedule_enabled` is `true` and run `schedule:run` from cron or `schedule:work` locally. |
| `uploads:clear` left files behind | Files are either newer than `clear_timestamp` (default 3 hours) or do not end in `.part`. | `uploads:clear` only removes `.part` files older than the cutoff; check file modification times and run `uploads:clear -v` for details. |
