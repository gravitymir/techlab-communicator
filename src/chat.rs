//! Chat: channels, message history, bot posting over HTTP, API keys, and the live WebSocket.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::broadcast;

use crate::state::{
    api_key_ok, channel_name, device_label, json_error, make_message, require_user, same_name, user_or_key,
    viewer_name, AppState, DEFAULT_CHANNEL,
};

/// What a bot sends over HTTP to post a message (author is free-form here; for
/// a logged-in person it is ignored and the account name is used).
#[derive(Deserialize)]
pub struct IncomingMessage {
    #[serde(default)]
    author: String,
    #[serde(default)]
    text: String,
    /// Addressee (account or key owner); everyone if absent.
    #[serde(default)]
    to: Option<String>,
    /// Read-once part, only for the addressee; destroyed once read.
    #[serde(default)]
    secret: Option<String>,
    /// Channel to post in (created on first use); default channel if absent.
    #[serde(default)]
    channel: Option<String>,
    /// A file uploaded earlier through `/api/files`, shown as an attachment.
    #[serde(default)]
    file_id: Option<String>,
}

/// What a logged-in browser sends over the WebSocket. The author is NOT taken
/// from here — it comes from the authenticated session, so it can't be spoofed.
#[derive(Debug, Deserialize)]
pub struct WsMessage {
    text: String,
    #[serde(default)]
    channel: Option<String>,
}

/// Query string for the WebSocket upgrade: `/ws?token=…`.
#[derive(Debug, Deserialize)]
pub struct WsQuery {
    token: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MessagesQuery {
    #[serde(default)]
    channel: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct NewChannel {
    name: String,
}

/// Resolve an optional requested channel: None -> default, invalid -> error.
pub fn pick_channel(requested: Option<&str>) -> Result<String, Response> {
    match requested {
        None => Ok(DEFAULT_CHANNEL.to_string()),
        Some(raw) => channel_name(raw).ok_or_else(|| {
            json_error(StatusCode::BAD_REQUEST, "имя канала: 1-32 буквы, цифры, '-' или '_'")
        }),
    }
}

pub async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok", "service": "techlab-communicator" }))
}

/// Recent message history as JSON (for bots / agents to catch up), optionally one channel.
/// Needs a login or an API key, like the channel list.
pub async fn get_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<MessagesQuery>,
) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    let viewer = viewer_name(&state, &headers);
    let mut history = state.history.lock().unwrap().clone();
    history.retain(|m| m.visible_to(viewer.as_deref()));
    match q.channel.as_deref().map(channel_name) {
        None => Json(history).into_response(),
        Some(Some(channel)) => Json(history.into_iter().filter(|m| m.channel == channel).collect::<Vec<_>>()).into_response(),
        Some(None) => json_error(StatusCode::BAD_REQUEST, "плохое имя канала"),
    }
}

/// Post a message over HTTP. Requires a valid API key in `X-Api-Key` (or a login).
/// This is the agent-friendly entry point: a bot can drive the chat
/// with a plain `curl`.
pub async fn post_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<IncomingMessage>,
) -> Response {
    let user = require_user(&state, &headers);
    if user.is_none() && !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid or missing X-Api-Key");
    }
    let secret = body.secret.filter(|s| !s.trim().is_empty());
    let to = body.to.as_deref().map(str::trim).filter(|t| !t.is_empty());
    if secret.is_some() && to.is_none() {
        return json_error(StatusCode::BAD_REQUEST, "секрету нужен адресат: поле to");
    }
    let to = match to {
        None => None,
        Some(name) => match state.recipients().into_iter().find(|r| same_name(r, name)) {
            Some(known) => Some(known),
            None => return json_error(StatusCode::NOT_FOUND, "нет такого адресата, список: GET /api/recipients"),
        },
    };
    let file = match body.file_id.as_deref() {
        None => None,
        Some(id) => match crate::files::attachment(&state, id) {
            Some(file) => Some(file),
            None => return json_error(StatusCode::NOT_FOUND, "нет файла с таким file_id"),
        },
    };
    let text = match body.text.trim() {
        "" if file.is_some() && secret.is_none() => "",
        "" if secret.is_some() => "Одноразовое сообщение",
        "" => return json_error(StatusCode::BAD_REQUEST, "text is empty"),
        text => text,
    };
    let channel = match pick_channel(body.channel.as_deref()) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let mut msg = match &user {
        Some(name) => make_message(name, text, "web", &channel),
        None => make_message(&body.author, text, "api", &channel),
    };
    msg.file = file;
    if to.is_some() {
        msg.from = viewer_name(&state, &headers);
        msg.to = to;
        msg.secret = secret.as_ref().map(|_| "waiting".to_string());
    }
    state.record_with_secret(msg.clone(), secret);
    (StatusCode::CREATED, Json(msg)).into_response()
}

/// Read a secret, once: only the addressee gets it, and it is destroyed at that
/// moment. POST, so link previews, HEAD and download managers can't burn it.
pub async fn read_secret(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    let viewer = viewer_name(&state, &headers);
    let msg = state.history.lock().unwrap().iter().find(|m| m.id == id).cloned();
    let Some(msg) = msg.filter(|m| m.secret.is_some() && m.visible_to(viewer.as_deref())) else {
        return json_error(StatusCode::NOT_FOUND, "нет такого секрета");
    };
    let addressee = matches!((&msg.to, &viewer), (Some(to), Some(v)) if same_name(to, v));
    if !addressee {
        return json_error(StatusCode::FORBIDDEN, "секрет может прочитать только адресат");
    }
    match state.take_secret(&id) {
        Some(secret) => Json(serde_json::json!({ "secret": secret })).into_response(),
        None => json_error(StatusCode::GONE, "секрет уже прочитан и удалён"),
    }
}

/// Names a message can be addressed to.
pub async fn recipients(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    Json(state.recipients()).into_response()
}

/// List channels (people and bots).
pub async fn channels_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    Json(state.channels.lock().unwrap().clone()).into_response()
}

/// A logged-in person creates a channel.
pub async fn channels_create(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<NewChannel>,
) -> Response {
    if require_user(&state, &headers).is_none() {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт");
    }
    let channel = match pick_channel(Some(&body.name)) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let created = state.ensure_channel(&channel);
    let status = if created { StatusCode::CREATED } else { StatusCode::OK };
    (status, Json(serde_json::json!({ "name": channel, "created": created }))).into_response()
}

#[derive(Debug, Deserialize)]
pub struct KeyQuery {
    /// Who the key is for, so messages can be addressed to them.
    #[serde(default)]
    name: Option<String>,
}

/// Issue a fresh API key. Only requests from the server machine itself are
/// served (hand the key to other machines out of band), unless OPEN_KEYS=1.
pub async fn create_key(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Query(q): Query<KeyQuery>,
) -> Response {
    if !state.open_keys && !peer.ip().is_loopback() {
        return json_error(
            StatusCode::FORBIDDEN,
            "ключи выдаются только с машины сервера (или запусти с OPEN_KEYS=1)",
        );
    }
    let name = q.name.as_deref().map(str::trim).filter(|n| !n.is_empty());
    if let Some(name) = name {
        // A name lets its holder read messages addressed to it, so even with
        // OPEN_KEYS=1 other machines can't pick one.
        if !peer.ip().is_loopback() {
            return json_error(StatusCode::FORBIDDEN, "именные ключи выдаются только с машины сервера");
        }
        if name.chars().count() > 32 {
            return json_error(StatusCode::BAD_REQUEST, "имя должно быть от 1 до 32 символов");
        }
        if state.recipients().iter().any(|r| same_name(r, name)) {
            return json_error(StatusCode::CONFLICT, "такое имя уже занято");
        }
    }
    let key = uuid::Uuid::new_v4().to_string().replace('-', "");
    state.add_key(key.clone());
    if let Some(name) = name {
        state.name_key(&key, name);
    }
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "api_key": key, "name": name })),
    )
        .into_response()
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<WsQuery>,
) -> Response {
    // The socket is only allowed for a valid session token.
    let username = q
        .token
        .as_deref()
        .and_then(|t| state.username_for_token(t));
    let user_agent = headers.get("user-agent").and_then(|v| v.to_str().ok()).unwrap_or("");
    let device = device_label(user_agent).to_string();
    match username {
        Some(name) => ws.on_upgrade(move |socket| handle_socket(socket, state, name, device)),
        None => json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт"),
    }
}

pub async fn handle_socket(socket: WebSocket, state: Arc<AppState>, username: String, device: String) {
    let (mut sender, mut receiver) = socket.split();
    // Subscribe before announcing ourselves so our own join reaches us too.
    let mut presence_rx = state.presence_tx.subscribe();
    state.join(&username, &device);

    // 1. Replay recent history of every channel to the newcomer; the client
    //    sorts messages into channels itself.
    //    A person also gets what bots write to each other, to read along; the
    //    text of read-once secrets is never part of a message.
    let history = state.history.lock().unwrap().clone();
    for msg in history.into_iter().filter(|m| m.visible_to(Some(&username)) || state.between_bots(m)) {
        if let Ok(text) = serde_json::to_string(&msg) {
            if sender.send(Message::Text(text)).await.is_err() {
                return;
            }
        }
    }

    // 2. Forward new messages and presence changes to this client.
    let mut rx = state.tx.subscribe();
    let viewer = username.clone();
    let send_state = state.clone();
    let mut send_task = tokio::spawn(async move {
        loop {
            let text = tokio::select! {
                msg = rx.recv() => match msg {
                    Ok(msg) if !msg.visible_to(Some(&viewer)) && !send_state.between_bots(&msg) => continue,
                    Ok(msg) => match serde_json::to_string(&msg) {
                        Ok(text) => text,
                        Err(_) => continue,
                    },
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                },
                presence = presence_rx.recv() => match presence {
                    Ok(json) => json,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                },
            };
            if sender.send(Message::Text(text)).await.is_err() {
                break;
            }
        }
    });

    // 3. Read messages coming from this client and record them. The author is
    //    always the authenticated account — the client only supplies the text.
    let recv_state = state.clone();
    let recv_author = username.clone();
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(frame)) = receiver.next().await {
            if let Message::Text(raw) = frame {
                if let Ok(incoming) = serde_json::from_str::<WsMessage>(&raw) {
                    if incoming.text.trim().is_empty() {
                        continue;
                    }
                    let Ok(channel) = pick_channel(incoming.channel.as_deref()) else {
                        continue;
                    };
                    let msg = make_message(&recv_author, &incoming.text, "web", &channel);
                    recv_state.record(msg);
                }
            }
        }
    });

    // If either side finishes, tear the other down.
    tokio::select! {
        _ = (&mut send_task) => recv_task.abort(),
        _ = (&mut recv_task) => send_task.abort(),
    }
    state.leave(&username, &device);
}
