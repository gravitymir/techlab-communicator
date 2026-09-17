//! Passkey (WebAuthn) routes: add, list, delete, and log in with a passkey.
//! The cryptographic verification itself lives in `passkey.rs`.

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;

use crate::passkey;
use crate::state::{json_error, now_ms, require_user, AppState};

#[derive(Debug, Deserialize)]
pub struct PasskeyFinish {
    flow: String,
    credential: serde_json::Value,
    #[serde(default)]
    label: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PasskeyLoginStart {
    username: String,
}

#[derive(Debug, Deserialize)]
pub struct PasskeyLoginFinish {
    flow: String,
    credential: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub struct PasskeyDelete {
    cred_id: String,
}

/// List the caller's registered passkeys (for the settings screen).
pub async fn passkey_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let username = match require_user(&state, &headers) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    };
    let list: Vec<serde_json::Value> = state
        .users
        .lock()
        .unwrap()
        .iter()
        .find(|u| u.username == username)
        .map(|u| {
            u.passkeys
                .iter()
                .map(|p| {
                    serde_json::json!({
                        "cred_id": p.cred_id,
                        "label": p.label,
                        "created_ms": p.created_ms,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Json(list).into_response()
}

/// Begin adding a passkey to the logged-in account: hand the browser a
/// PublicKeyCredentialCreationOptions and remember the challenge.
pub async fn passkey_register_start(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let username = match require_user(&state, &headers) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    };

    let challenge = passkey::random_challenge();
    let flow = uuid::Uuid::new_v4().to_string().replace('-', "");
    state
        .reg_flows
        .lock()
        .unwrap()
        .insert(flow.clone(), (username.clone(), challenge.clone()));

    let exclude: Vec<serde_json::Value> = state
        .users
        .lock()
        .unwrap()
        .iter()
        .find(|u| u.username == username)
        .map(|u| {
            u.passkeys
                .iter()
                .map(|p| serde_json::json!({ "type": "public-key", "id": p.cred_id }))
                .collect()
        })
        .unwrap_or_default();

    let public_key = serde_json::json!({
        "rp": { "id": state.rp_id, "name": "Techlab Communicator" },
        "user": {
            "id": passkey::b64url_encode(username.as_bytes()),
            "name": username,
            "displayName": username,
        },
        "challenge": passkey::b64url_encode(&challenge),
        "pubKeyCredParams": [ { "type": "public-key", "alg": -7 } ],
        "timeout": 60000,
        "attestation": "none",
        "authenticatorSelection": { "residentKey": "preferred", "userVerification": "preferred" },
        "excludeCredentials": exclude,
    });

    Json(serde_json::json!({ "flow": flow, "publicKey": public_key })).into_response()
}

/// Finish adding a passkey: verify the attestation and store the credential.
pub async fn passkey_register_finish(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<PasskeyFinish>,
) -> Response {
    let username = match require_user(&state, &headers) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    };

    let (flow_user, challenge) = match state.reg_flows.lock().unwrap().remove(&body.flow) {
        Some(v) => v,
        None => return json_error(StatusCode::BAD_REQUEST, "сессия регистрации не найдена"),
    };
    if flow_user != username {
        return json_error(StatusCode::FORBIDDEN, "чужая сессия регистрации");
    }

    let cred: passkey::RegistrationCredential = match serde_json::from_value(body.credential) {
        Ok(c) => c,
        Err(e) => return json_error(StatusCode::BAD_REQUEST, &format!("плохой формат: {e}")),
    };
    let label = body
        .label
        .map(|l| l.trim().to_string())
        .filter(|l| !l.is_empty())
        .unwrap_or_else(|| "passkey".to_string());

    match passkey::verify_registration(&state.rp_id, &challenge, &cred, now_ms(), label) {
        Ok(pk) => {
            // Ignore a duplicate credential id.
            let dup = state
                .users
                .lock()
                .unwrap()
                .iter()
                .find(|u| u.username == username)
                .map(|u| u.passkeys.iter().any(|p| p.cred_id == pk.cred_id))
                .unwrap_or(false);
            if !dup {
                state.add_passkey(&username, pk);
            }
            (StatusCode::CREATED, Json(serde_json::json!({ "ok": true }))).into_response()
        }
        Err(e) => json_error(StatusCode::BAD_REQUEST, &e),
    }
}

/// Delete one of the caller's passkeys.
pub async fn passkey_delete(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<PasskeyDelete>,
) -> Response {
    let username = match require_user(&state, &headers) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    };
    if state.remove_passkey(&username, &body.cred_id) {
        StatusCode::NO_CONTENT.into_response()
    } else {
        json_error(StatusCode::NOT_FOUND, "passkey не найден")
    }
}

/// Begin a passkey login (username-first): hand back the request options.
pub async fn passkey_login_start(
    State(state): State<Arc<AppState>>,
    Json(body): Json<PasskeyLoginStart>,
) -> Response {
    let username = body.username.trim();
    let user = match state.find_user(username) {
        Some(u) => u,
        None => return json_error(StatusCode::NOT_FOUND, "нет аккаунта или passkey"),
    };
    if user.passkeys.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "у этого аккаунта нет passkey");
    }

    let challenge = passkey::random_challenge();
    let flow = uuid::Uuid::new_v4().to_string().replace('-', "");
    state
        .auth_flows
        .lock()
        .unwrap()
        .insert(flow.clone(), (user.username.clone(), challenge.clone()));

    let allow: Vec<serde_json::Value> = user
        .passkeys
        .iter()
        .map(|p| serde_json::json!({ "type": "public-key", "id": p.cred_id }))
        .collect();

    let public_key = serde_json::json!({
        "challenge": passkey::b64url_encode(&challenge),
        "timeout": 60000,
        "rpId": state.rp_id,
        "allowCredentials": allow,
        "userVerification": "preferred",
    });

    Json(serde_json::json!({ "flow": flow, "publicKey": public_key })).into_response()
}

/// Finish a passkey login: verify the assertion and issue a session token.
pub async fn passkey_login_finish(
    State(state): State<Arc<AppState>>,
    Json(body): Json<PasskeyLoginFinish>,
) -> Response {
    let (username, challenge) = match state.auth_flows.lock().unwrap().remove(&body.flow) {
        Some(v) => v,
        None => return json_error(StatusCode::BAD_REQUEST, "сессия входа не найдена"),
    };

    let cred: passkey::AssertionCredential = match serde_json::from_value(body.credential) {
        Ok(c) => c,
        Err(e) => return json_error(StatusCode::BAD_REQUEST, &format!("плохой формат: {e}")),
    };

    let user = match state.find_user(&username) {
        Some(u) => u,
        None => return json_error(StatusCode::UNAUTHORIZED, "аккаунт не найден"),
    };
    let target = cred.raw_id.trim_end_matches('=').to_string();
    let stored = match user.passkeys.iter().find(|p| p.cred_id == target) {
        Some(p) => p.clone(),
        None => return json_error(StatusCode::UNAUTHORIZED, "passkey не зарегистрирован"),
    };

    match passkey::verify_assertion(&state.rp_id, &challenge, &stored, &cred) {
        Ok(new_count) => {
            state.update_passkey_count(&user.username, &stored.cred_id, new_count);
            let token = state.new_session(&user.username);
            (
                StatusCode::OK,
                Json(serde_json::json!({ "token": token, "username": user.username })),
            )
                .into_response()
        }
        Err(e) => json_error(StatusCode::UNAUTHORIZED, &e),
    }
}
