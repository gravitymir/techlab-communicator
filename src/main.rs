// Techlab Communicator — a small real-time messenger server.
//
// One binary that:
//   * serves the web chat UI from ./public
//   * relays messages between browsers over a WebSocket (/ws)
//   * exposes an HTTP API so bots / AI agents can post & read messages
//
// State lives in memory (message history, user accounts, sessions, and issued
// API keys) and is mirrored to disk as JSON, so a restart doesn't lose the
// conversation, the accounts, or who is logged in.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::broadcast;
use tokio_util::io::ReaderStream;
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::ServeDir;

mod agents;
mod passkey;

// ---------- data model ----------

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ChatMessage {
    id: String,
    author: String,
    text: String,
    /// Unix time in milliseconds.
    ts: u64,
    /// Where the message came in from: "web" or "api".
    source: String,
}

/// What a bot sends over HTTP to post a message (author is free-form here).
#[derive(Debug, Deserialize)]
struct IncomingMessage {
    author: String,
    text: String,
}

/// What a logged-in browser sends over the WebSocket. The author is NOT taken
/// from here — it comes from the authenticated session, so it can't be spoofed.
#[derive(Debug, Deserialize)]
struct WsMessage {
    text: String,
}

/// A registered account. The password is only ever stored as a bcrypt hash.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct User {
    username: String,
    password_hash: String,
    created_ms: u64,
    /// Passkeys (WebAuthn credentials) the user has added. May be empty.
    #[serde(default)]
    passkeys: Vec<passkey::StoredPasskey>,
}

/// Body for `/api/register` and `/api/login`.
#[derive(Debug, Deserialize)]
struct AuthRequest {
    username: String,
    password: String,
}

/// Query string for the WebSocket upgrade: `/ws?token=…`.
#[derive(Debug, Deserialize)]
struct WsQuery {
    token: Option<String>,
}

// ---------- shared state ----------

const HISTORY_LIMIT: usize = 200;

struct AppState {
    /// Fan-out bus: every connected client subscribes to this.
    tx: broadcast::Sender<ChatMessage>,
    /// Recent messages, newest last. Sent to clients on connect.
    history: Mutex<Vec<ChatMessage>>,
    /// API keys allowed to post over HTTP (for bots / agents).
    api_keys: Mutex<Vec<String>>,
    /// Registered accounts.
    users: Mutex<Vec<User>>,
    /// Active sessions: token -> username.
    sessions: Mutex<HashMap<String, String>>,
    /// WebAuthn relying-party id (effective domain, e.g. "localhost").
    rp_id: String,
    /// In-flight passkey registrations: flow id -> (username, challenge).
    reg_flows: Mutex<HashMap<String, (String, Vec<u8>)>>,
    /// In-flight passkey logins: flow id -> (username, challenge).
    auth_flows: Mutex<HashMap<String, (String, Vec<u8>)>>,
    /// Known agents (machines / bots): agent id -> Agent. Presence is live,
    /// so this is in-memory only — agents re-register after a restart.
    agents: Mutex<HashMap<String, agents::Agent>>,
    /// How long since last heartbeat an agent still counts as online (ms).
    agent_ttl_ms: u64,
    /// Job board.
    jobs: Mutex<Vec<agents::Job>>,
    /// How long a claimed job may go without a heartbeat from its claimer (ms).
    job_lease_ms: u64,
    /// Allow issuing API keys to any client, not just the server machine itself.
    open_keys: bool,
    /// Relayed file metadata (bytes live under data_dir/files/<id>).
    files: Mutex<Vec<agents::FileMeta>>,
    /// Where everything is persisted as JSON.
    data_dir: PathBuf,
}

impl AppState {
    fn messages_path(&self) -> PathBuf {
        self.data_dir.join("messages.json")
    }

    fn keys_path(&self) -> PathBuf {
        self.data_dir.join("keys.json")
    }

    fn users_path(&self) -> PathBuf {
        self.data_dir.join("users.json")
    }

    fn sessions_path(&self) -> PathBuf {
        self.data_dir.join("sessions.json")
    }

    fn jobs_path(&self) -> PathBuf {
        self.data_dir.join("jobs.json")
    }

    fn files_meta_path(&self) -> PathBuf {
        self.data_dir.join("files.json")
    }

    fn files_dir(&self) -> PathBuf {
        self.data_dir.join("files")
    }

    /// Put claimed jobs back on the board when their claimer stopped
    /// heartbeating (crashed, asleep, unplugged). Checked lazily whenever the
    /// board is read or claimed, so no background task is needed.
    fn requeue_expired_jobs(&self) {
        let now = now_ms();
        let seen: HashMap<String, u64> = self
            .agents
            .lock()
            .unwrap()
            .iter()
            .map(|(id, a)| (id.clone(), a.last_seen))
            .collect();
        let mut changed = false;
        for job in self.jobs.lock().unwrap().iter_mut() {
            let claimer_seen = job.claimed_by.as_ref().and_then(|id| seen.get(id).copied());
            if agents::claim_expired(job, claimer_seen, now, self.job_lease_ms) {
                println!("job {} ({}) requeued: claimer went silent", job.id, job.title);
                job.status = "open".to_string();
                job.claimed_by = None;
                job.updated_ms = now;
                changed = true;
            }
        }
        if changed {
            self.save_jobs();
        }
    }

    fn save_jobs(&self) {
        let jobs = self.jobs.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*jobs) {
            persist(&self.jobs_path(), &json);
        }
    }

    fn save_files(&self) {
        let files = self.files.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*files) {
            persist(&self.files_meta_path(), &json);
        }
    }

    /// Find a user by name (case-insensitive).
    fn find_user(&self, username: &str) -> Option<User> {
        let needle = username.to_lowercase();
        self.users
            .lock()
            .unwrap()
            .iter()
            .find(|u| u.username.to_lowercase() == needle)
            .cloned()
    }

    fn add_user(&self, user: User) {
        let mut users = self.users.lock().unwrap();
        users.push(user);
        if let Ok(json) = serde_json::to_string(&*users) {
            persist(&self.users_path(), &json);
        }
    }

    /// Create a fresh session token for `username` and persist it.
    fn new_session(&self, username: &str) -> String {
        let token = uuid::Uuid::new_v4().to_string().replace('-', "");
        {
            let mut sessions = self.sessions.lock().unwrap();
            sessions.insert(token.clone(), username.to_string());
            if let Ok(json) = serde_json::to_string(&*sessions) {
                persist(&self.sessions_path(), &json);
            }
        }
        token
    }

    /// Resolve a session token to its username, if the session exists.
    fn username_for_token(&self, token: &str) -> Option<String> {
        self.sessions.lock().unwrap().get(token).cloned()
    }

    fn end_session(&self, token: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        if sessions.remove(token).is_some() {
            if let Ok(json) = serde_json::to_string(&*sessions) {
                persist(&self.sessions_path(), &json);
            }
        }
    }

    fn save_users(&self) {
        let users = self.users.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*users) {
            persist(&self.users_path(), &json);
        }
    }

    /// Attach a new passkey to an account (no-op if the account vanished).
    fn add_passkey(&self, username: &str, pk: passkey::StoredPasskey) {
        {
            let mut users = self.users.lock().unwrap();
            if let Some(u) = users.iter_mut().find(|u| u.username == username) {
                u.passkeys.push(pk);
            }
        }
        self.save_users();
    }

    /// Remove a passkey by credential id. Returns true if one was removed.
    fn remove_passkey(&self, username: &str, cred_id: &str) -> bool {
        let removed = {
            let mut users = self.users.lock().unwrap();
            match users.iter_mut().find(|u| u.username == username) {
                Some(u) => {
                    let before = u.passkeys.len();
                    u.passkeys.retain(|p| p.cred_id != cred_id);
                    before != u.passkeys.len()
                }
                None => false,
            }
        };
        if removed {
            self.save_users();
        }
        removed
    }

    /// Update the stored signature counter for a credential after a login.
    fn update_passkey_count(&self, username: &str, cred_id: &str, new_count: u32) {
        {
            let mut users = self.users.lock().unwrap();
            if let Some(u) = users.iter_mut().find(|u| u.username == username) {
                if let Some(p) = u.passkeys.iter_mut().find(|p| p.cred_id == cred_id) {
                    p.sign_count = new_count;
                }
            }
        }
        self.save_users();
    }

    fn record(&self, msg: ChatMessage) {
        let mut history = self.history.lock().unwrap();
        history.push(msg.clone());
        if history.len() > HISTORY_LIMIT {
            let overflow = history.len() - HISTORY_LIMIT;
            history.drain(0..overflow);
        }
        if let Ok(json) = serde_json::to_string(&*history) {
            persist(&self.messages_path(), &json);
        }
        drop(history);
        // A send error just means nobody is currently listening — fine.
        let _ = self.tx.send(msg);
    }

    fn add_key(&self, key: String) {
        let mut keys = self.api_keys.lock().unwrap();
        keys.push(key);
        if let Ok(json) = serde_json::to_string(&*keys) {
            persist(&self.keys_path(), &json);
        }
    }
}

/// Write `data` to `path` as atomically as we can cross-platform: dump to a
/// temp file next to the target, then rename over it. Best-effort — a failure
/// to persist must never take the chat down, so errors are logged and swallowed.
fn persist(path: &Path, data: &str) {
    let tmp = path.with_extension("json.tmp");
    if let Err(e) = std::fs::write(&tmp, data) {
        eprintln!("warn: could not write {}: {e}", tmp.display());
        return;
    }
    // Windows rename fails if the destination exists; remove it first.
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        eprintln!("warn: could not replace {}: {e}", path.display());
    }
}

/// Load a JSON value from disk, returning the default if the file is missing
/// or unreadable/corrupt (so a bad file degrades to an empty start, not a crash).
fn load_json<T: serde::de::DeserializeOwned + Default>(path: &Path) -> T {
    match std::fs::read_to_string(path) {
        Ok(raw) => serde_json::from_str(&raw).unwrap_or_else(|e| {
            eprintln!("warn: {} is not valid JSON ({e}); starting empty", path.display());
            T::default()
        }),
        Err(_) => T::default(),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn make_message(author: &str, text: &str, source: &str) -> ChatMessage {
    let author = author.trim();
    ChatMessage {
        id: uuid::Uuid::new_v4().to_string(),
        author: if author.is_empty() {
            "anon".to_string()
        } else {
            author.to_string()
        },
        text: text.trim().to_string(),
        ts: now_ms(),
        source: source.to_string(),
    }
}

// ---------- HTTP handlers ----------

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok", "service": "techlab-communicator" }))
}

/// Return recent message history as JSON (for bots / agents to catch up).
async fn get_messages(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let history = state.history.lock().unwrap().clone();
    Json(history)
}

/// Post a message over HTTP. Requires a valid API key in `X-Api-Key`.
/// This is the agent-friendly entry point: a bot can drive the chat
/// with a plain `curl`.
async fn post_message(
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
async fn create_key(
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

// ---------- authentication ----------

/// Pull a session token out of an `Authorization: Bearer <token>` header.
fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|t| t.trim().to_string())
}

fn json_error(status: StatusCode, msg: &str) -> Response {
    (status, Json(serde_json::json!({ "error": msg }))).into_response()
}

/// Create an account, then log the new user straight in (returns a token).
async fn register(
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
async fn login(State(state): State<Arc<AppState>>, Json(body): Json<AuthRequest>) -> Response {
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
async fn logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(token) = bearer_token(&headers) {
        state.end_session(&token);
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Report who the caller is, so the browser can validate a stored token.
async fn me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    match bearer_token(&headers).and_then(|t| state.username_for_token(&t)) {
        Some(username) => (StatusCode::OK, Json(serde_json::json!({ "username": username }))).into_response(),
        None => json_error(StatusCode::UNAUTHORIZED, "не авторизован"),
    }
}

// ---------- passkeys (WebAuthn) ----------

#[derive(Debug, Deserialize)]
struct PasskeyFinish {
    flow: String,
    credential: serde_json::Value,
    #[serde(default)]
    label: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PasskeyLoginStart {
    username: String,
}

#[derive(Debug, Deserialize)]
struct PasskeyLoginFinish {
    flow: String,
    credential: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct PasskeyDelete {
    cred_id: String,
}

/// Resolve the caller to a username via their bearer session token.
fn require_user(state: &AppState, headers: &HeaderMap) -> Option<String> {
    bearer_token(headers).and_then(|t| state.username_for_token(&t))
}

/// List the caller's registered passkeys (for the settings screen).
async fn passkey_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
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
async fn passkey_register_start(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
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
async fn passkey_register_finish(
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
async fn passkey_delete(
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
async fn passkey_login_start(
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
async fn passkey_login_finish(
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

// ---------- agent coordination (presence / jobs / file relay) ----------

/// All agent endpoints are gated by a valid API key (same keys bots already use).
fn api_key_ok(state: &AppState, headers: &HeaderMap) -> bool {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !key.is_empty() && state.api_keys.lock().unwrap().iter().any(|k| k == key)
}

#[derive(Debug, Deserialize)]
struct AgentRegister {
    name: String,
    #[serde(default)]
    role: String,
    #[serde(default)]
    address: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    meta: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct AgentHeartbeat {
    agent_id: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    address: Option<String>,
}

/// Register (or re-register) an agent; returns its server-assigned id.
async fn agent_register(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<AgentRegister>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let id = uuid::Uuid::new_v4().to_string().replace('-', "");
    let agent = agents::Agent {
        id: id.clone(),
        name: body.name.trim().to_string(),
        role: body.role.trim().to_string(),
        address: body.address.trim().to_string(),
        status: body.status.unwrap_or_else(|| "free".to_string()),
        meta: body.meta.unwrap_or(serde_json::Value::Null),
        last_seen: now_ms(),
    };
    state.agents.lock().unwrap().insert(id.clone(), agent);
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "agent_id": id })),
    )
        .into_response()
}

/// Keep an agent marked online; optionally update its status/address.
async fn agent_heartbeat(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<AgentHeartbeat>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let mut agents = state.agents.lock().unwrap();
    match agents.get_mut(&body.agent_id) {
        Some(a) => {
            a.last_seen = now_ms();
            if let Some(s) = body.status {
                a.status = s;
            }
            if let Some(addr) = body.address {
                a.address = addr;
            }
            StatusCode::NO_CONTENT.into_response()
        }
        None => json_error(StatusCode::NOT_FOUND, "агент не найден — зарегистрируйся заново"),
    }
}

/// List agents, marking each online/offline by its heartbeat age. Agents not
/// seen for a while are pruned so the registry stays fresh.
async fn agent_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let now = now_ms();
    const PRUNE_MS: u64 = 300_000; // forget agents silent for 5 min
    let mut agents = state.agents.lock().unwrap();
    agents.retain(|_, a| now.saturating_sub(a.last_seen) <= PRUNE_MS);
    let list: Vec<serde_json::Value> = agents
        .values()
        .map(|a| {
            let online = now.saturating_sub(a.last_seen) <= state.agent_ttl_ms;
            serde_json::json!({
                "id": a.id,
                "name": a.name,
                "role": a.role,
                "address": a.address,
                "status": a.status,
                "online": online,
                "last_seen": a.last_seen,
                "meta": a.meta,
            })
        })
        .collect();
    Json(list).into_response()
}

#[derive(Debug, Deserialize)]
struct JobPost {
    title: String,
    #[serde(default)]
    payload: serde_json::Value,
    #[serde(default)]
    from_agent: Option<String>,
    #[serde(default)]
    from_address: Option<String>,
    #[serde(default)]
    target_role: Option<String>,
    #[serde(default)]
    file_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct JobFilter {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    role: Option<String>,
}

#[derive(Debug, Deserialize)]
struct JobClaim {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
struct JobDone {
    agent_id: String,
    #[serde(default)]
    result: serde_json::Value,
    #[serde(default)]
    status: Option<String>,
}

/// Post a job to the board.
async fn job_post(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<JobPost>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    if body.title.trim().is_empty() {
        return json_error(StatusCode::BAD_REQUEST, "нужен title");
    }

    // Fill the poster's address from the registry if not given explicitly.
    let from_agent = body.from_agent.unwrap_or_default();
    let from_address = body.from_address.unwrap_or_else(|| {
        state
            .agents
            .lock()
            .unwrap()
            .get(&from_agent)
            .map(|a| a.address.clone())
            .unwrap_or_default()
    });

    let now = now_ms();
    let job = agents::Job {
        id: uuid::Uuid::new_v4().to_string().replace('-', ""),
        title: body.title.trim().to_string(),
        payload: body.payload,
        from_agent,
        from_address,
        target_role: body.target_role.filter(|r| !r.trim().is_empty()),
        status: "open".to_string(),
        claimed_by: None,
        result: serde_json::Value::Null,
        file_id: body.file_id,
        created_ms: now,
        updated_ms: now,
    };

    {
        let mut jobs = state.jobs.lock().unwrap();
        jobs.push(job.clone());
        while jobs.len() > agents::JOB_LIMIT {
            let evict = agents::eviction_index(&jobs);
            jobs.remove(evict);
        }
    }
    state.save_jobs();
    (StatusCode::CREATED, Json(job)).into_response()
}

/// List jobs, optionally filtered by status and/or target role.
async fn job_list(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(filter): Query<JobFilter>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    state.requeue_expired_jobs();
    let jobs = state.jobs.lock().unwrap();
    let list: Vec<&agents::Job> = jobs
        .iter()
        .filter(|j| filter.status.as_deref().map(|s| s == j.status).unwrap_or(true))
        .filter(|j| {
            filter
                .role
                .as_deref()
                .map(|r| j.target_role.is_none() || j.target_role.as_deref() == Some(r))
                .unwrap_or(true)
        })
        .collect();
    Json(list).into_response()
}

/// Fetch a single job (e.g. the poster polling for the result).
async fn job_get(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    state.requeue_expired_jobs();
    match state.jobs.lock().unwrap().iter().find(|j| j.id == id) {
        Some(j) => Json(j.clone()).into_response(),
        None => json_error(StatusCode::NOT_FOUND, "задача не найдена"),
    }
}

/// Atomically claim an open job. The claimer's role must match target_role
/// (if any). Returns the job so the claimer sees from_address + file_id.
async fn job_claim(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(body): Json<JobClaim>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }

    state.requeue_expired_jobs();

    // Look up the claiming agent's role first (separate lock, then released).
    let agent_role = match state.agents.lock().unwrap().get(&body.agent_id) {
        Some(a) => a.role.clone(),
        None => {
            return json_error(StatusCode::BAD_REQUEST, "неизвестный агент — сначала register")
        }
    };

    let claimed = {
        let mut jobs = state.jobs.lock().unwrap();
        match jobs.iter_mut().find(|j| j.id == id) {
            None => return json_error(StatusCode::NOT_FOUND, "задача не найдена"),
            Some(j) if j.status != "open" => {
                return json_error(StatusCode::CONFLICT, "задача уже занята или закрыта")
            }
            Some(j) => {
                if let Some(role) = &j.target_role {
                    if role != &agent_role {
                        return json_error(StatusCode::FORBIDDEN, "роль агента не подходит");
                    }
                }
                j.status = "claimed".to_string();
                j.claimed_by = Some(body.agent_id.clone());
                j.updated_ms = now_ms();
                j.clone()
            }
        }
    };
    // Reflect that the agent is now busy.
    if let Some(a) = state.agents.lock().unwrap().get_mut(&body.agent_id) {
        a.status = "busy".to_string();
    }
    state.save_jobs();
    Json(claimed).into_response()
}

/// Mark a claimed job done (or failed) and report a result.
async fn job_done(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Json(body): Json<JobDone>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let updated = {
        let mut jobs = state.jobs.lock().unwrap();
        match jobs.iter_mut().find(|j| j.id == id) {
            None => return json_error(StatusCode::NOT_FOUND, "задача не найдена"),
            Some(j) => {
                let owner = j.claimed_by.as_deref() == Some(body.agent_id.as_str())
                    || j.from_agent == body.agent_id;
                if !owner {
                    return json_error(StatusCode::FORBIDDEN, "не твоя задача");
                }
                j.status = body.status.unwrap_or_else(|| "done".to_string());
                j.result = body.result;
                j.updated_ms = now_ms();
                j.clone()
            }
        }
    };
    // Free the agent again.
    if let Some(a) = state.agents.lock().unwrap().get_mut(&body.agent_id) {
        a.status = "free".to_string();
    }
    state.save_jobs();
    Json(updated).into_response()
}

#[derive(Debug, Deserialize)]
struct FileQuery {
    #[serde(default)]
    name: Option<String>,
}

/// Relay upload: stream the request body straight to disk under a new id.
/// Fallback for when peers can't transfer directly; prefer direct transfer.
async fn file_upload(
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
async fn file_meta(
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
async fn file_download(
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

// ---------- WebSocket ----------

async fn ws_handler(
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

async fn handle_socket(socket: WebSocket, state: Arc<AppState>, username: String) {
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

// ---------- entry point ----------

#[tokio::main]
async fn main() {
    // Where to keep the JSON snapshots. Overridable so several instances
    // (or tests) can use separate stores.
    let data_dir = PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| "data".to_string()));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        eprintln!("warn: could not create data dir {}: {e}", data_dir.display());
    }

    // Reload whatever a previous run left behind.
    let history: Vec<ChatMessage> = load_json(&data_dir.join("messages.json"));
    let api_keys: Vec<String> = load_json(&data_dir.join("keys.json"));
    let users: Vec<User> = load_json(&data_dir.join("users.json"));
    let sessions: HashMap<String, String> = load_json(&data_dir.join("sessions.json"));
    let jobs: Vec<agents::Job> = load_json(&data_dir.join("jobs.json"));
    let files: Vec<agents::FileMeta> = load_json(&data_dir.join("files.json"));
    let _ = std::fs::create_dir_all(data_dir.join("files"));
    println!(
        "Loaded {} message(s), {} account(s), {} session(s), {} API key(s), {} job(s), {} file(s) from {}",
        history.len(),
        users.len(),
        sessions.len(),
        api_keys.len(),
        jobs.len(),
        files.len(),
        data_dir.display()
    );

    // How long an agent stays "online" after its last heartbeat.
    let agent_ttl_ms = std::env::var("AGENT_TTL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(agents::DEFAULT_AGENT_TTL_SECS)
        * 1000;

    // How long a claimed job survives a silent claimer before it is reopened.
    let job_lease_ms = std::env::var("JOB_LEASE_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(agents::DEFAULT_JOB_LEASE_SECS)
        * 1000;
    let open_keys = std::env::var("OPEN_KEYS").map(|v| v == "1").unwrap_or(false);

    // WebAuthn relying-party id — the effective domain the browser is on.
    // Defaults to "localhost" (dev); set RP_ID when serving from a real domain.
    let rp_id = std::env::var("RP_ID").unwrap_or_else(|_| "localhost".to_string());

    let (tx, _rx) = broadcast::channel::<ChatMessage>(256);
    let state = Arc::new(AppState {
        tx,
        history: Mutex::new(history),
        api_keys: Mutex::new(api_keys),
        users: Mutex::new(users),
        sessions: Mutex::new(sessions),
        rp_id,
        reg_flows: Mutex::new(HashMap::new()),
        auth_flows: Mutex::new(HashMap::new()),
        agents: Mutex::new(HashMap::new()),
        agent_ttl_ms,
        jobs: Mutex::new(jobs),
        job_lease_ms,
        open_keys,
        files: Mutex::new(files),
        data_dir,
    });

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/ws", get(ws_handler))
        .route("/api/health", get(health))
        .route("/api/register", post(register))
        .route("/api/login", post(login))
        .route("/api/logout", post(logout))
        .route("/api/me", get(me))
        .route("/api/passkey/list", get(passkey_list))
        .route("/api/passkey/register/start", post(passkey_register_start))
        .route("/api/passkey/register/finish", post(passkey_register_finish))
        .route("/api/passkey/delete", post(passkey_delete))
        .route("/api/passkey/login/start", post(passkey_login_start))
        .route("/api/passkey/login/finish", post(passkey_login_finish))
        .route("/api/messages", get(get_messages).post(post_message))
        .route("/api/keys", post(create_key))
        // agent coordination
        .route("/api/agents", get(agent_list))
        .route("/api/agents/register", post(agent_register))
        .route("/api/agents/heartbeat", post(agent_heartbeat))
        .route("/api/jobs", get(job_list).post(job_post))
        .route("/api/jobs/:id", get(job_get))
        .route("/api/jobs/:id/claim", post(job_claim))
        .route("/api/jobs/:id/done", post(job_done))
        // file relay (fallback transport) — no body size limit on upload
        .route(
            "/api/files",
            post(file_upload).layer(DefaultBodyLimit::disable()),
        )
        .route("/api/files/:id", get(file_download))
        .route("/api/files/:id/meta", get(file_meta))
        .fallback_service(ServeDir::new("public"))
        .layer(cors)
        .with_state(state);

    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(4000);
    let addr = SocketAddr::from(([0, 0, 0, 0], port));

    println!("Techlab Communicator listening on http://localhost:{port}");
    println!("  web UI    : http://localhost:{port}/");
    println!("  websocket : ws://localhost:{port}/ws");
    println!("  auth api  : /api/register  /api/login  /api/logout  /api/me");
    println!("  passkeys  : /api/passkey/{{list,register/*,login/*,delete}}");
    println!("  agents    : /api/agents  /api/jobs  /api/files  (X-Api-Key)");
    println!("  http api  : /api/health  /api/messages  /api/keys (localhost only)");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .await
        .unwrap();
}
