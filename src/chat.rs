//! Chat: message history, bot posting over HTTP, API keys, and the live WebSocket.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;

use crate::state::{json_error, make_message, AppState};

/// What a bot sends over HTTP to post a message (author is free-form here).
#[derive(Debug, Deserialize)]
pub struct IncomingMessage {
    author: String,
    text: String,
}

/// What a logged-in browser sends over the WebSocket. The author is NOT taken
/// from here — it comes from the authenticated session, so it can't be spoofed.
#[derive(Debug, Deserialize)]
pub struct WsMessage {
    text: String,
}

/// Query string for the WebSocket upgrade: `/ws?token=…`.
#[derive(Debug, Deserialize)]
pub struct WsQuery {
    token: Option<String>,
}

pub async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok", "service": "techlab-communicator" }))
}

/// Return recent message history as JSON (for bots / agents to catch up).
pub async fn get_messages(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let history = state.history.lock().unwrap().clone();
    Json(history)
}

/// Post a message over HTTP. Requires a valid API key in `X-Api-Key`.
/// This is the agent-friendly entry point: a bot can drive the chat
/// with a plain `curl`.
pub async fn post_message(
    State(state): State<Arc<AppState>>,
    headers: axum::http::HeaderMap,
    Json(body): Json<IncomingMessage>,
) -> impl IntoResponse {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let authorized = state.api_keys.lock().unwrap().iter().any(|k| k == key);
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "invalid or missing X-Api-Key" })),
        )
            .into_response();
    }

    if body.text.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "text is empty" })),
        )
            .into_response();
    }

    let msg = make_message(&body.author, &body.text, "api");
    state.record(msg.clone());
    (StatusCode::CREATED, Json(msg)).into_response()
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
    Query(q): Query<WsQuery>,
) -> Response {
    // The socket is only allowed for a valid session token.
    let username = q
        .token
        .as_deref()
        .and_then(|t| state.username_for_token(t));
    match username {
        Some(name) => ws.on_upgrade(move |socket| handle_socket(socket, state, name)),
        None => json_error(StatusCode::UNAUTHORIZED, "нужен вход в аккаунт"),
    }
}

pub async fn handle_socket(socket: WebSocket, state: Arc<AppState>, username: String) {
    let (mut sender, mut receiver) = socket.split();

    // 1. Replay recent history to the newcomer.
    let history = state.history.lock().unwrap().clone();
    for msg in history {
        if let Ok(text) = serde_json::to_string(&msg) {
            if sender.send(Message::Text(text)).await.is_err() {
                return;
            }
        }
    }

    // 2. Subscribe to the broadcast bus and forward everything to this client.
    let mut rx = state.tx.subscribe();
    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            match serde_json::to_string(&msg) {
                Ok(text) => {
                    if sender.send(Message::Text(text)).await.is_err() {
                        break;
                    }
                }
                Err(_) => continue,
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
                    let msg = make_message(&recv_author, &incoming.text, "web");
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
}
