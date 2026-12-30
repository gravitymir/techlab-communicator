//! File store: bots and agents relay files by API key; people share files in the
//! chat (phone <-> computer over the local network) with their session.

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
use crate::state::{
    api_key_ok, bearer_token, free_file_name, json_error, make_message, now_ms, viewer_name, AppState, Attachment,
};

#[derive(Debug, Deserialize)]
pub struct FileQuery {
    #[serde(default)]
    name: Option<String>,
}

/// Stream a request body to disk under a new id and register it in the store.
async fn store_body(state: &AppState, raw_name: &str, owner: Option<String>, body: Body) -> Result<agents::FileMeta, Response> {
    let id = uuid::Uuid::new_v4().to_string().replace('-', "");
    let dir = state.files_dir();
    if let Err(e) = tokio::fs::create_dir_all(&dir).await {
        return Err(json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("папка files: {e}")));
    }
    let path = dir.join(&id);
    let mut file = match tokio::fs::File::create(&path).await {
        Ok(f) => f,
        Err(e) => return Err(json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("создание файла: {e}"))),
    };

    let mut stream = body.into_data_stream();
    let mut size: u64 = 0;
    while let Some(chunk) = stream.next().await {
        let failure = match chunk {
            Ok(bytes) => match file.write_all(&bytes).await {
                Ok(()) => {
                    size += bytes.len() as u64;
                    continue;
                }
                Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("запись: {e}")),
            },
            Err(e) => json_error(StatusCode::BAD_REQUEST, &format!("обрыв загрузки: {e}")),
        };
        drop(file);
        let _ = tokio::fs::remove_file(&path).await;
        return Err(failure);
    }
    if let Err(e) = file.flush().await {
        return Err(json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("flush: {e}")));
    }

    let meta = agents::FileMeta { id, name: agents::safe_name(raw_name), size, created_ms: now_ms(), owner };
    state.files.lock().unwrap().push(meta.clone());
    state.save_files();
    Ok(meta)
}

/// Stream a stored file back, shown in place (`inline`) or saved (`attachment`).
async fn serve_file(state: &AppState, id: &str, inline: bool) -> Response {
    let meta = match state.files.lock().unwrap().iter().find(|f| f.id == id).cloned() {
        Some(m) => m,
        None => return json_error(StatusCode::NOT_FOUND, "файл не найден"),
    };
    let file = match tokio::fs::File::open(state.files_dir().join(&meta.id)).await {
        Ok(f) => f,
        Err(_) => return json_error(StatusCode::NOT_FOUND, "файл отсутствует на диске"),
    };

    let mut resp = Response::new(Body::from_stream(ReaderStream::new(file)));
    let h = resp.headers_mut();
    let mime = if inline { mime_for(&meta.name) } else { "application/octet-stream" };
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    if let Ok(v) = HeaderValue::from_str(&meta.size.to_string()) {
        h.insert(header::CONTENT_LENGTH, v);
    }
    if let Ok(v) = HeaderValue::from_str(&content_disposition(&meta.name, inline)) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    resp
}

// ---------- relay for bots / agents (X-Api-Key) ----------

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
    let owner = viewer_name(&state, &headers);
    match store_body(&state, q.name.as_deref().unwrap_or("file"), owner, body).await {
        Ok(meta) => (
            StatusCode::CREATED,
            Json(serde_json::json!({ "file_id": meta.id, "name": meta.name, "size": meta.size })),
        )
            .into_response(),
        Err(resp) => resp,
    }
}

/// The caller's own files; see `agents::files_of`.
pub async fn file_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let Some(viewer) = viewer_name(&state, &headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт или X-Api-Key с именем");
    };
    let files = state.files.lock().unwrap().clone();
    let list = agents::files_of(&files, &viewer, &state.jobs.lock().unwrap());
    Json(list).into_response()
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
    serve_file(&state, &id, false).await
}

/// Delete a stored file before its time; see `agents::check_delete` for who may.
pub async fn file_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let Some(viewer) = viewer_name(&state, &headers) else {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт или X-Api-Key с именем");
    };
    let Some(meta) = state.files.lock().unwrap().iter().find(|f| f.id == id).cloned() else {
        return json_error(StatusCode::NOT_FOUND, "файл не найден");
    };
    let allowed = agents::check_delete(&meta, &viewer, &state.jobs.lock().unwrap());
    match allowed {
        Err(agents::Refusal::NotYours) => return json_error(StatusCode::FORBIDDEN, "это не ваш файл"),
        Err(agents::Refusal::InUse) => {
            return json_error(StatusCode::CONFLICT, "файл нужен незаконченному заданию; сначала отмените его")
        }
        Ok(()) => {}
    }
    match tokio::fs::remove_file(state.files_dir().join(&meta.id)).await {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, &format!("не удалось удалить: {e}"));
        }
        _ => {}
    }
    state.files.lock().unwrap().retain(|f| f.id != meta.id);
    state.save_files();
    println!("file {} deleted by {viewer}", meta.id);
    Json(serde_json::json!({ "deleted": meta.id, "name": meta.name, "size": meta.size })).into_response()
}

// ---------- sharing in the chat (session) ----------

#[derive(Debug, Deserialize)]
pub struct ChatUploadQuery {
    #[serde(default)]
    name: Option<String>,
    /// Optional caption shown with the file.
    #[serde(default)]
    text: Option<String>,
    /// Channel to share into; default channel if absent.
    #[serde(default)]
    channel: Option<String>,
}

/// A logged-in person shares a file: it is stored and posted to the chat as a
/// message with an attachment, which every connected device sees at once.
pub async fn chat_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ChatUploadQuery>,
    body: Body,
) -> Response {
    let Some(username) = bearer_token(&headers).and_then(|t| state.username_for_token(&t)) else {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт");
    };
    let channel = match crate::chat::pick_channel(q.channel.as_deref()) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let meta = match store_body(&state, q.name.as_deref().unwrap_or("file"), Some(username.clone()), body).await {
        Ok(meta) => meta,
        Err(resp) => return resp,
    };
    copy_to_inbox(&state, &meta).await;
    let mut msg = make_message(&username, q.text.as_deref().unwrap_or(""), "web", &channel);
    msg.file = Some(attach(meta));
    state.record(msg.clone());
    (StatusCode::CREATED, Json(msg)).into_response()
}

fn attach(meta: agents::FileMeta) -> Attachment {
    Attachment { mime: mime_for(&meta.name).to_string(), id: meta.id, name: meta.name, size: meta.size }
}

/// A stored file as a message attachment.
pub fn attachment(state: &AppState, id: &str) -> Option<Attachment> {
    state.files.lock().unwrap().iter().find(|f| f.id == id).cloned().map(attach)
}

/// Put a copy of a shared file into the inbox folder under its own name.
/// Best effort: the chat message goes out even if the copy fails.
async fn copy_to_inbox(state: &AppState, meta: &agents::FileMeta) {
    let Some(dir) = &state.inbox_dir else { return };
    let name = free_file_name(&meta.name, |candidate| dir.join(candidate).exists());
    let target = dir.join(&name);
    match tokio::fs::copy(state.files_dir().join(&meta.id), &target).await {
        Ok(_) => println!("inbox: {}", target.display()),
        Err(e) => eprintln!("warn: could not copy {} to {}: {e}", meta.name, target.display()),
    }
}

#[derive(Debug, Deserialize)]
pub struct ChatFileQuery {
    /// Session token; `<img src>` and plain links can't send headers.
    #[serde(default)]
    token: Option<String>,
    /// `download=1` saves the file instead of showing it.
    #[serde(default)]
    download: Option<String>,
}

/// A logged-in person opens or downloads a shared file.
pub async fn chat_file(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<ChatFileQuery>,
) -> Response {
    let token = q.token.or_else(|| bearer_token(&headers));
    if token.and_then(|t| state.username_for_token(&t)).is_none() {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт");
    }
    let inline = q.download.as_deref() != Some("1");
    serve_file(&state, &id, inline).await
}

// ---------- helpers ----------

/// MIME type from the file extension, for the kinds people actually share.
pub fn mime_for(name: &str) -> &'static str {
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "heic" => "image/heic",
        "heif" => "image/heif",
        "svg" => "image/svg+xml",
        "mp4" | "m4v" => "video/mp4",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "ogg" | "opus" => "audio/ogg",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "txt" | "log" | "md" => "text/plain; charset=utf-8",
        "json" => "application/json",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

/// `Content-Disposition` that keeps non-ASCII (e.g. Cyrillic) file names intact:
/// an ASCII fallback plus the RFC 5987 UTF-8 form that browsers prefer.
pub fn content_disposition(name: &str, inline: bool) -> String {
    let fallback: String = name
        .chars()
        .map(|c| if c.is_ascii_graphic() && c != '"' && c != '\\' || c == ' ' { c } else { '_' })
        .collect();
    let mut encoded = String::new();
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&b) {
            encoded.push(b as char);
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    let kind = if inline { "inline" } else { "attachment" };
    format!("{kind}; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mime_follows_extension() {
        assert_eq!(mime_for("IMG_0042.JPG"), "image/jpeg");
        assert_eq!(mime_for("clip.mov"), "video/quicktime");
        assert_eq!(mime_for("report.pdf"), "application/pdf");
        assert_eq!(mime_for("no-extension"), "application/octet-stream");
    }

    #[test]
    fn disposition_keeps_cyrillic_names() {
        let v = content_disposition("фото луны.jpg", false);
        assert!(v.starts_with("attachment; filename=\"____ ____.jpg\""), "{v}");
        assert!(v.ends_with("filename*=UTF-8''%D1%84%D0%BE%D1%82%D0%BE%20%D0%BB%D1%83%D0%BD%D1%8B.jpg"), "{v}");
        assert!(HeaderValue::from_str(&v).is_ok());
        assert!(content_disposition("a.png", true).starts_with("inline; "));
    }
}
