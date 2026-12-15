//! Compile-checks and exercises the cookbook and `docs/home.toml` examples.

use std::path::Path;
use std::time::SystemTime;

use laravel::container::Inject;
use laravel::http::{IntoResponse, Json, Request, Response, StatusCode};
use laravel_rust_chunk_upload::{
    BlueimpUploadResponse, ChunkRequest, ChunkUploadError, CoreConfig, DiskChunkStorage, DiskReceiveOutcome,
    FileReceiver, HandlerFactory, LaravelFileReceiver, LocalChunkStorage, UploadPayload,
    progress_json_response, test_chunk_status_code,
};
use tempfile::TempDir;

#[allow(dead_code)]
async fn cookbook_dropzone(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let user_scope = request.header("x-user-id").unwrap_or("anonymous").to_owned();

    let receiver =
        LaravelFileReceiver::from_request(&request, "file", (*storage).clone(), (*factory).clone())
            .await
            .and_then(|r| r.with_custom_scope(user_scope))
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    if let Some(file) = saved.file() {
        let dest = format!("media/{}", file.safe_client_name());
        file.move_to(&dest)
            .await
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;
        return Ok(Json(serde_json::json!({
            "path": dest,
            "size": file.size(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}

#[allow(dead_code)]
async fn cookbook_test_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<StatusCode> {
    let filename = request
        .uri()
        .query()
        .and_then(|q| {
            q.split('&').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                (k == "resumableFilename" || k == "flowFilename").then_some(v)
            })
        })
        .unwrap_or("upload");

    let (kind, status) = LaravelFileReceiver::test_chunk(&request, filename, &storage, &factory)
        .await
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    Ok(test_chunk_status_code(&kind, status))
}

#[allow(dead_code)]
async fn cookbook_blueimp(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver =
        LaravelFileReceiver::from_request(&request, "files", (*storage).clone(), (*factory).clone())
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.to_string()))?;

    if let Some(file) = saved.file() {
        let name = file.safe_client_name();
        let size = file.size();
        file.move_to(&format!("uploads/{name}"))
            .await
            .map_err(|err| laravel::abort_with(500, err.to_string()))?;
        return Ok(Json(BlueimpUploadResponse::single(name, size)).into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}

fn cookbook_local_chunks(disk_root: &Path) -> Result<Vec<u8>, ChunkUploadError> {
    let config = CoreConfig::new()
        .with_use_session_for_name(false)
        .with_use_browser_for_name(false);
    let storage = LocalChunkStorage::new(disk_root, config.clone())?;
    let factory = HandlerFactory::default();

    for (idx, body) in [(0, b"HELLO-".as_slice()), (1, b"WORLD".as_slice())] {
        let req = ChunkRequest::new()
            .with_param("dzuuid", "local-upload-1")
            .with_param("dzchunkindex", idx.to_string())
            .with_param("dztotalchunkcount", "2");
        let payload = UploadPayload::from_bytes("greeting.txt", body.to_vec());
        let saved = FileReceiver::new(Some(payload), req, &storage, config.clone(), &factory)?
            .receive()?
            .into_saved()?;
        if let Some(file) = saved.file() {
            let bytes = file.read_bytes()?;
            file.delete()?;
            let _ = storage.clear_old_chunks(SystemTime::now())?;
            return Ok(bytes);
        }
    }

    Err(ChunkUploadError::MissingFile)
}

#[test]
fn cookbook_local_recipe_assembles_expected_bytes() {
    let tmp = TempDir::new().unwrap();
    let bytes = cookbook_local_chunks(tmp.path()).unwrap();
    assert_eq!(bytes, b"HELLO-WORLD");
}
