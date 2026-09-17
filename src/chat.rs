//! Chat: channels, message history, bot posting over HTTP, API keys, and the live WebSocket.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::broadcast;

use crate::state::{
    api_key_ok, channel_name, device_label, json_error, make_message, require_user, user_or_key, AppState,
    DEFAULT_CHANNEL,
};

/// What a bot sends over HTTP to post a message (author is free-form here).
#[derive(Debug, Deserialize)]
pub struct IncomingMessage {
    author: String,
    text: String,
    /// Channel to post in (created on first use); default channel if absent.
    #[serde(default)]
    channel: Option<String>,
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
pub async fn get_messages(State(state): State<Arc<AppState>>, Query(q): Query<MessagesQuery>) -> Response {
    let history = state.history.lock().unwrap().clone();
    match q.channel.as_deref().map(channel_name) {
        None => Json(history).into_response(),
        Some(Some(channel)) => Json(history.into_iter().filter(|m| m.channel == channel).collect::<Vec<_>>()).into_response(),
        Some(None) => json_error(StatusCode::BAD_REQUEST, "плохое имя канала"),
    }
}

/// Post a message over HTTP. Requires a valid API key in `X-Api-Key`.
/// This is the agent-friendly entry point: a bot can drive the chat
/// with a plain `curl`.
pub async fn post_message(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<IncomingMessage>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "invalid or missing X-Api-Key");
    }
    if body.text.trim().is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "text is empty");
    }
    let channel = match pick_channel(body.channel.as_deref()) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let msg = make_message(&body.author, &body.text, "api", &channel);
    state.record(msg.clone());
    (StatusCode::CREATED, Json(msg)).into_response()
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

/// Issue a fresh API key. Only requests from the server machine itself are
/// served (hand the key to other machines out of band), unless OPEN_KEYS=1.
pub async fn create_key(
    State(state): State<Arc<AppState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
) -> Response {
    if !state.open_keys && !peer.ip().is_loopback() {
        return json_error(
            StatusCode::FORBIDDEN,
            "ключи выдаются только с машины сервера (или запусти с OPEN_KEYS=1)",
        );
    }
    let key = uuid::Uuid::new_v4().to_string().replace('-', "");
    state.add_key(key.clone());
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "api_key": key })),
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
    let history = state.history.lock().unwrap().clone();
    for msg in history {
        if let Ok(text) = serde_json::to_string(&msg) {
            if sender.send(Message::Text(text)).await.is_err() {
                return;
            }
        }
    }

    // 2. Forward new messages and presence changes to this client.
    let mut rx = state.tx.subscribe();
    let mut send_task = tokio::spawn(async move {
        loop {
            let text = tokio::select! {
                msg = rx.recv() => match msg {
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
