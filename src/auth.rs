//! Accounts: register, password login, logout, and "who am I".

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;

use crate::state::{bearer_token, json_error, now_ms, AppState, User};

/// Body for `/api/register` and `/api/login`.
#[derive(Debug, Deserialize)]
pub struct AuthRequest {
    username: String,
    password: String,
}

/// Create an account, then log the new user straight in (returns a token).
pub async fn register(
    State(state): State<Arc<AppState>>,
    Json(body): Json<AuthRequest>,
) -> Response {
    let username = body.username.trim().to_string();
    if username.is_empty() || username.chars().count() > 32 {
        return json_error(StatusCode::BAD_REQUEST, "имя должно быть от 1 до 32 символов");
    }
    if body.password.chars().count() < 4 {
        return json_error(StatusCode::BAD_REQUEST, "пароль должен быть не короче 4 символов");
    }
    if state.find_user(&username).is_some() {
        return json_error(StatusCode::CONFLICT, "такое имя уже занято");
    }

    let hash = match bcrypt::hash(&body.password, bcrypt::DEFAULT_COST) {
        Ok(h) => h,
        Err(_) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, "не удалось создать аккаунт"),
    };
    state.add_user(User {
        username: username.clone(),
        password_hash: hash,
        created_ms: now_ms(),
        passkeys: Vec::new(),
    });

    let token = state.new_session(&username);
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "token": token, "username": username })),
    )
        .into_response()
}

/// Verify credentials and hand back a fresh session token.
pub async fn login(State(state): State<Arc<AppState>>, Json(body): Json<AuthRequest>) -> Response {
    let username = body.username.trim().to_string();
    let user = match state.find_user(&username) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "неверное имя или пароль"),
    };
    let ok = bcrypt::verify(&body.password, &user.password_hash).unwrap_or(false);
    if !ok {
        return json_error(StatusCode::UNAUTHORIZED, "неверное имя или пароль");
    }

    let token = state.new_session(&user.username);
    (
        StatusCode::OK,
        Json(serde_json::json!({ "token": token, "username": user.username })),
    )
        .into_response()
}

/// Invalidate the caller's session.
pub async fn logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(token) = bearer_token(&headers) {
        state.end_session(&token);
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Report who the caller is, so the browser can validate a stored token.
pub async fn me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    match bearer_token(&headers).and_then(|t| state.username_for_token(&t)) {
        Some(username) => (StatusCode::OK, Json(serde_json::json!({ "username": username }))).into_response(),
        None => json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    }
}
