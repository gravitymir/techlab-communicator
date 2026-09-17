//! File relay: upload a file to the server and download it again by id.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;

use crate::agents;
use crate::state::{api_key_ok, json_error, now_ms, AppState};

#[derive(Debug, Deserialize)]
pub struct FileQuery {
    #[serde(default)]
    name: Option<String>,
}

/// Relay upload: stream the request body straight to disk under a new id.
/// Fallback for when peers can't transfer directly; prefer direct transfer.
pub async fn file_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<FileQuery>,
    body: Body,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let id = uuid::Uuid::new_v4().to_string().replace('-', "");
    let dir = state.files_dir();
    if let Err(e) = tokio::fs::create_dir_all(&dir).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("папка files: {e}"));
    }
    let path = dir.join(&id);
    let mut file = match tokio::fs::File::create(&path).await {
        Ok(f) => f,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("создание файла: {e}")),
    };

    let mut stream = body.into_data_stream();
    let mut size: u64 = 0;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => {
                if let Err(e) = file.write_all(&bytes).await {
                    let _ = tokio::fs::remove_file(&path).await;
                    return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("запись: {e}"));
                }
                size += bytes.len() as u64;
            }
            Err(e) => {
                let _ = tokio::fs::remove_file(&path).await;
                return json_error(StatusCode::BAD_REQUEST, &format!("обрыв загрузки: {e}"));
            }
        }
    }
    if let Err(e) = file.flush().await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("flush: {e}"));
    }

    let name = agents::safe_name(q.name.as_deref().unwrap_or("file"));
    let meta = agents::FileMeta {
        id: id.clone(),
        name: name.clone(),
        size,
        created_ms: now_ms(),
    };
    state.files.lock().unwrap().push(meta);
    state.save_files();
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "file_id": id, "name": name, "size": size })),
    )
        .into_response()
}

/// Metadata for a relayed file.
pub async fn file_meta(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    match state.files.lock().unwrap().iter().find(|f| f.id == id) {
        Some(m) => Json(m.clone()).into_response(),
        None => json_error(StatusCode::NOT_FOUND, "файл не найден"),
    }
}

/// Relay download: stream the stored bytes back.
pub async fn file_download(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let meta = match state.files.lock().unwrap().iter().find(|f| f.id == id).cloned() {
        Some(m) => m,
        None => return json_error(StatusCode::NOT_FOUND, "файл не найден"),
    };
    let path = state.files_dir().join(&id);
    let file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(_) => return json_error(StatusCode::NOT_FOUND, "файл отсутствует на диске"),
    };

    let body = Body::from_stream(ReaderStream::new(file));
    let mut resp = Response::new(body);
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    if let Ok(v) = HeaderValue::from_str(&meta.size.to_string()) {
        h.insert(header::CONTENT_LENGTH, v);
    }
    if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{}\"", meta.name)) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    resp
}
