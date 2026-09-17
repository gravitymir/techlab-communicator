//! Shared server state, persistence and small helpers used by every route module.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::{agents, passkey};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub author: String,
    pub text: String,
    /// Unix time in milliseconds.
    pub ts: u64,
    /// Where the message came in from: "web" or "api".
    pub source: String,
    /// A file shared with the message (photo, video, document), if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<Attachment>,
}

/// A file attached to a chat message; the bytes live in the file store.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Attachment {
    pub id: String,
    pub name: String,
    pub size: u64,
    /// MIME type guessed from the file name, so clients know how to show it.
    pub mime: String,
}

/// A registered account. The password is only ever stored as a bcrypt hash.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct User {
    pub username: String,
    pub password_hash: String,
    pub created_ms: u64,
    /// Passkeys (WebAuthn credentials) the user has added. May be empty.
    #[serde(default)]
    pub passkeys: Vec<passkey::StoredPasskey>,
}

const HISTORY_LIMIT: usize = 200;

pub struct AppState {
    /// Fan-out bus: every connected client subscribes to this.
    pub tx: broadcast::Sender<ChatMessage>,
    /// Recent messages, newest last. Sent to clients on connect.
    pub history: Mutex<Vec<ChatMessage>>,
    /// API keys allowed to post over HTTP (for bots / agents).
    pub api_keys: Mutex<Vec<String>>,
    /// Registered accounts.
    pub users: Mutex<Vec<User>>,
    /// Active sessions: token -> username.
    pub sessions: Mutex<HashMap<String, String>>,
    /// WebAuthn relying-party id (effective domain, e.g. "localhost").
    pub rp_id: String,
    /// In-flight passkey registrations: flow id -> (username, challenge).
    pub reg_flows: Mutex<HashMap<String, (String, Vec<u8>)>>,
    /// In-flight passkey logins: flow id -> (username, challenge).
    pub auth_flows: Mutex<HashMap<String, (String, Vec<u8>)>>,
    /// Known agents (machines / bots): agent id -> Agent. Presence is live,
    /// so this is in-memory only — agents re-register after a restart.
    pub agents: Mutex<HashMap<String, agents::Agent>>,
    /// How long since last heartbeat an agent still counts as online (ms).
    pub agent_ttl_ms: u64,
    /// Job board.
    pub jobs: Mutex<Vec<agents::Job>>,
    /// How long a claimed job may go without a heartbeat from its claimer (ms).
    pub job_lease_ms: u64,
    /// Allow issuing API keys to any client, not just the server machine itself.
    pub open_keys: bool,
    /// Relayed file metadata (bytes live under data_dir/files/<id>).
    pub files: Mutex<Vec<agents::FileMeta>>,
    /// Where everything is persisted as JSON.
    pub data_dir: PathBuf,
}

impl AppState {
    pub fn messages_path(&self) -> PathBuf {
        self.data_dir.join("messages.json")
    }

    pub fn keys_path(&self) -> PathBuf {
        self.data_dir.join("keys.json")
    }

    pub fn users_path(&self) -> PathBuf {
        self.data_dir.join("users.json")
    }

    pub fn sessions_path(&self) -> PathBuf {
        self.data_dir.join("sessions.json")
    }

    pub fn jobs_path(&self) -> PathBuf {
        self.data_dir.join("jobs.json")
    }

    pub fn files_meta_path(&self) -> PathBuf {
        self.data_dir.join("files.json")
    }

    pub fn files_dir(&self) -> PathBuf {
        self.data_dir.join("files")
    }

    /// Put claimed jobs back on the board when their claimer stopped
    /// heartbeating (crashed, asleep, unplugged). Checked lazily whenever the
    /// board is read or claimed, so no background task is needed.
    pub fn requeue_expired_jobs(&self) {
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

    pub fn save_jobs(&self) {
        let jobs = self.jobs.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*jobs) {
            persist(&self.jobs_path(), &json);
        }
    }

    pub fn save_files(&self) {
        let files = self.files.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*files) {
            persist(&self.files_meta_path(), &json);
        }
    }

    /// Find a user by name (case-insensitive).
    pub fn find_user(&self, username: &str) -> Option<User> {
        let needle = username.to_lowercase();
        self.users
            .lock()
            .unwrap()
            .iter()
            .find(|u| u.username.to_lowercase() == needle)
            .cloned()
    }

    pub fn add_user(&self, user: User) {
        let mut users = self.users.lock().unwrap();
        users.push(user);
        if let Ok(json) = serde_json::to_string(&*users) {
            persist(&self.users_path(), &json);
        }
    }

    /// Create a fresh session token for `username` and persist it.
    pub fn new_session(&self, username: &str) -> String {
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
    pub fn username_for_token(&self, token: &str) -> Option<String> {
        self.sessions.lock().unwrap().get(token).cloned()
    }

    pub fn end_session(&self, token: &str) {
        let mut sessions = self.sessions.lock().unwrap();
        if sessions.remove(token).is_some() {
            if let Ok(json) = serde_json::to_string(&*sessions) {
                persist(&self.sessions_path(), &json);
            }
        }
    }

    pub fn save_users(&self) {
        let users = self.users.lock().unwrap();
        if let Ok(json) = serde_json::to_string(&*users) {
            persist(&self.users_path(), &json);
        }
    }

    /// Attach a new passkey to an account (no-op if the account vanished).
    pub fn add_passkey(&self, username: &str, pk: passkey::StoredPasskey) {
        {
            let mut users = self.users.lock().unwrap();
            if let Some(u) = users.iter_mut().find(|u| u.username == username) {
                u.passkeys.push(pk);
            }
        }
        self.save_users();
    }

    /// Remove a passkey by credential id. Returns true if one was removed.
    pub fn remove_passkey(&self, username: &str, cred_id: &str) -> bool {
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
    pub fn update_passkey_count(&self, username: &str, cred_id: &str, new_count: u32) {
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

    pub fn record(&self, msg: ChatMessage) {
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

    pub fn add_key(&self, key: String) {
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
pub fn persist(path: &Path, data: &str) {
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
pub fn load_json<T: serde::de::DeserializeOwned + Default>(path: &Path) -> T {
    match std::fs::read_to_string(path) {
        Ok(raw) => serde_json::from_str(&raw).unwrap_or_else(|e| {
            eprintln!("warn: {} is not valid JSON ({e}); starting empty", path.display());
            T::default()
        }),
        Err(_) => T::default(),
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn make_message(author: &str, text: &str, source: &str) -> ChatMessage {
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
        file: None,
    }
}

/// Pull a session token out of an `Authorization: Bearer <token>` header.
pub fn bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|t| t.trim().to_string())
}

pub fn json_error(status: StatusCode, msg: &str) -> Response {
    (status, Json(serde_json::json!({ "error": msg }))).into_response()
}

/// Resolve the caller to a username via their bearer session token.
pub fn require_user(state: &AppState, headers: &HeaderMap) -> Option<String> {
    bearer_token(headers).and_then(|t| state.username_for_token(&t))
}

/// All agent endpoints are gated by a valid API key (same keys bots already use).
pub fn api_key_ok(state: &AppState, headers: &HeaderMap) -> bool {
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !key.is_empty() && state.api_keys.lock().unwrap().iter().any(|k| k == key)
}
