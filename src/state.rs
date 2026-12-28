//! Shared server state, persistence and small helpers used by every route module.

use std::collections::{HashMap, HashSet};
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
    /// Channel the message belongs to; messages from before channels existed
    /// land in the default one.
    #[serde(default = "default_channel")]
    pub channel: String,
    /// Addressee: only they and the sender see the message. None = everyone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Verified sender of an addressed message: the account name or the key's
    /// owner (`author` is free-form for bots, so it proves nothing).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// The message carries a read-once secret: "waiting" or "read". The secret
    /// itself is never part of the message, see `Secret`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
}

impl ChatMessage {
    /// May this viewer (account name or key owner; None = unnamed key) see it?
    pub fn visible_to(&self, viewer: Option<&str>) -> bool {
        let Some(to) = &self.to else { return true };
        let Some(viewer) = viewer else { return false };
        same_name(to, viewer) || self.from.as_deref().is_some_and(|f| same_name(f, viewer))
    }

    /// An addressed message with no person on either side.
    fn between_bots(&self, is_person: impl Fn(&str) -> bool) -> bool {
        self.to.is_some() && ![&self.to, &self.from].into_iter().flatten().any(|name| is_person(name))
    }
}

/// A read-once secret waiting for its addressee. Kept apart from the history so
/// that no history or broadcast path can leak it; removed when it is read.
#[derive(Clone, Serialize, Deserialize)]
pub struct Secret {
    pub message_id: String,
    pub text: String,
}

/// Names are compared case-insensitively, like logins.
pub fn same_name(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

/// Where messages go when no channel is given (and all pre-channel history).
pub const DEFAULT_CHANNEL: &str = "общий";
/// Render farm reports.
pub const FARM_CHANNEL: &str = "ферма";

fn default_channel() -> String {
    DEFAULT_CHANNEL.to_string()
}

/// Normalise a user-supplied channel name: optional leading '#', lowercase,
/// 1-32 letters/digits/'-'/'_'. None if it doesn't fit.
pub fn channel_name(raw: &str) -> Option<String> {
    let name = raw.trim().trim_start_matches('#').to_lowercase();
    let len = name.chars().count();
    let valid = (1..=32).contains(&len) && name.chars().all(|c| c.is_alphanumeric() || c == '-' || c == '_');
    valid.then_some(name)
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

/// Messages kept per channel.
const HISTORY_LIMIT: usize = 200;

pub struct AppState {
    /// Fan-out bus: every connected client subscribes to this.
    pub tx: broadcast::Sender<ChatMessage>,
    /// Recent messages of all channels, newest last. Sent to clients on connect.
    pub history: Mutex<Vec<ChatMessage>>,
    /// Known channel names, in creation order.
    pub channels: Mutex<Vec<String>>,
    /// API keys allowed to post over HTTP (for bots / agents).
    pub api_keys: Mutex<Vec<String>>,
    /// Who an API key belongs to: key -> name. Keys without a name still work
    /// but can't receive addressed messages.
    pub key_owners: Mutex<HashMap<String, String>>,
    /// Read-once secrets nobody has read yet.
    pub secrets: Mutex<Vec<Secret>>,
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
    /// When this server started (unix ms).
    pub started_ms: u64,
    /// Allow issuing API keys to any client, not just the server machine itself.
    pub open_keys: bool,
    /// Allow creating accounts from any machine, not just the server itself.
    pub open_registration: bool,
    /// Relayed file metadata (bytes live under data_dir/files/<id>).
    pub files: Mutex<Vec<agents::FileMeta>>,
    /// Where everything is persisted as JSON.
    pub data_dir: PathBuf,
    /// Folder on the server machine that gets a copy of every file people share
    /// (their Downloads by default), so a phone screenshot just appears there.
    pub inbox_dir: Option<PathBuf>,
    /// Presence updates (JSON) for every connected browser.
    pub presence_tx: broadcast::Sender<String>,
    /// People connected right now: username -> one device label per open connection.
    pub online: Mutex<HashMap<String, Vec<String>>>,
    /// Agent names paused from the farm panel: online, but taking no jobs. Kept
    /// by name so a pause survives the agent re-registering or a server restart.
    pub paused_agents: Mutex<Vec<String>>,
}

impl AppState {
    pub fn messages_path(&self) -> PathBuf {
        self.data_dir.join("messages.json")
    }

    pub fn keys_path(&self) -> PathBuf {
        self.data_dir.join("keys.json")
    }

    pub fn channels_path(&self) -> PathBuf {
        self.data_dir.join("channels.json")
    }

    // ---------- presence ----------

    /// Who is online, as sent to browsers: `{type: "presence", people: [{name, devices}]}`.
    pub fn presence_json(&self) -> String {
        let online = self.online.lock().unwrap();
        let mut people: Vec<serde_json::Value> = online
            .iter()
            .map(|(name, devices)| {
                let mut devices = devices.clone();
                devices.sort();
                devices.dedup();
                serde_json::json!({ "name": name, "devices": devices })
            })
            .collect();
        people.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        serde_json::json!({ "type": "presence", "people": people }).to_string()
    }

    pub fn join(&self, username: &str, device: &str) {
        self.online.lock().unwrap().entry(username.to_string()).or_default().push(device.to_string());
        let _ = self.presence_tx.send(self.presence_json());
    }

    pub fn leave(&self, username: &str, device: &str) {
        {
            let mut online = self.online.lock().unwrap();
            if let Some(devices) = online.get_mut(username) {
                if let Some(i) = devices.iter().position(|d| d == device) {
                    devices.remove(i);
                }
                if devices.is_empty() {
                    online.remove(username);
                }
            }
        }
        let _ = self.presence_tx.send(self.presence_json());
    }

    // ---------- paused agents ----------

    pub fn is_paused(&self, agent_name: &str) -> bool {
        self.paused_agents.lock().unwrap().iter().any(|n| n == agent_name)
    }

    pub fn set_paused(&self, agent_name: &str, paused: bool) {
        let mut names = self.paused_agents.lock().unwrap();
        names.retain(|n| n != agent_name);
        if paused {
            names.push(agent_name.to_string());
        }
        if let Ok(json) = serde_json::to_string(&*names) {
            persist(&self.data_dir.join("paused.json"), &json);
        }
    }

    /// Register a channel if it's new. Returns true when it was created.
    pub fn ensure_channel(&self, name: &str) -> bool {
        let mut channels = self.channels.lock().unwrap();
        if channels.iter().any(|c| c == name) {
            return false;
        }
        channels.push(name.to_string());
        if let Ok(json) = serde_json::to_string(&*channels) {
            persist(&self.channels_path(), &json);
        }
        true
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
            // Right after a restart no agent is registered yet: count from the
            // start, so they get a full lease to come back and keep their jobs.
            let claimer_seen = job
                .claimed_by
                .as_ref()
                .and_then(|id| seen.get(id).copied())
                .or_else(|| (job.updated_ms < self.started_ms).then_some(self.started_ms));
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

    /// Delete relayed files nobody needs any more, see `agents::expired_files`.
    pub fn sweep_files(&self, ttl_ms: u64) {
        let mut in_use: HashSet<String> =
            self.history.lock().unwrap().iter().filter_map(|m| m.file.as_ref()).map(|f| f.id.clone()).collect();
        in_use.extend(
            self.jobs
                .lock()
                .unwrap()
                .iter()
                .filter(|j| agents::is_unfinished(j))
                .filter_map(|j| j.file_id.clone()),
        );
        let mut gone = agents::expired_files(&self.files.lock().unwrap(), &in_use, now_ms(), ttl_ms);
        // Forget a file only once it is off the disk; a file being downloaded
        // right now may be locked and gets another try next time.
        gone.retain(|f| match std::fs::remove_file(self.files_dir().join(&f.id)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                eprintln!("warn: could not delete file {}: {e}", f.id);
                false
            }
            _ => true,
        });
        if gone.is_empty() {
            return;
        }
        self.files.lock().unwrap().retain(|f| !gone.iter().any(|g| g.id == f.id));
        self.save_files();
        let bytes: u64 = gone.iter().map(|f| f.size).sum();
        println!("removed {} old file(s), {:.1} MB", gone.len(), bytes as f64 / 1e6);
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
        self.record_with_secret(msg, None);
    }

    /// Record a message together with its read-once secret, if it has one.
    pub fn record_with_secret(&self, msg: ChatMessage, secret: Option<String>) {
        self.ensure_channel(&msg.channel);
        let mut history = self.history.lock().unwrap();
        history.push(msg.clone());
        trim_channel(&mut history, &msg.channel, HISTORY_LIMIT);
        if let Ok(json) = serde_json::to_string(&*history) {
            persist(&self.messages_path(), &json);
        }
        {
            let mut secrets = self.secrets.lock().unwrap();
            let before = secrets.len();
            // A secret goes away with its message when the history is trimmed.
            secrets.retain(|s| history.iter().any(|m| m.id == s.message_id));
            let changed = before != secrets.len() || secret.is_some();
            if let Some(text) = secret {
                secrets.push(Secret { message_id: msg.id.clone(), text });
            }
            if changed {
                self.save_secrets(&secrets);
            }
        }
        drop(history);
        // A send error just means nobody is currently listening — fine.
        let _ = self.tx.send(msg);
    }

    fn save_secrets(&self, secrets: &[Secret]) {
        if let Ok(json) = serde_json::to_string(secrets) {
            persist(&self.data_dir.join("secrets.json"), &json);
        }
    }

    /// Hand out a secret and destroy it. Taking it under the lock means two
    /// simultaneous readers can't both get it. None if it was already read.
    pub fn take_secret(&self, message_id: &str) -> Option<String> {
        let taken = {
            let mut secrets = self.secrets.lock().unwrap();
            let i = secrets.iter().position(|s| s.message_id == message_id)?;
            let taken = secrets.remove(i);
            self.save_secrets(&secrets);
            taken
        };
        // Mark the message as read and show that to the sender and addressee.
        let updated = {
            let mut history = self.history.lock().unwrap();
            let updated = history.iter_mut().find(|m| m.id == message_id).map(|m| {
                m.secret = Some("read".to_string());
                m.clone()
            });
            if let Ok(json) = serde_json::to_string(&*history) {
                persist(&self.messages_path(), &json);
            }
            updated
        };
        if let Some(msg) = updated {
            let _ = self.tx.send(msg);
        }
        Some(taken.text)
    }

    /// Everyone a message can be addressed to: accounts and named API keys.
    pub fn recipients(&self) -> Vec<String> {
        let mut names: Vec<String> = self.users.lock().unwrap().iter().map(|u| u.username.clone()).collect();
        names.extend(self.key_owners.lock().unwrap().values().cloned());
        names.sort_by_key(|n| n.to_lowercase());
        names.dedup_by(|a, b| same_name(a, b));
        names
    }

    /// A personal message where neither side is a person (an account), only
    /// key owners: a logged-in person may read those along in the browser.
    pub fn between_bots(&self, msg: &ChatMessage) -> bool {
        let users = self.users.lock().unwrap();
        msg.between_bots(|name| users.iter().any(|u| same_name(&u.username, name)))
    }

    pub fn is_key_owner(&self, name: &str) -> bool {
        self.key_owners.lock().unwrap().values().any(|n| same_name(n, name))
    }

    /// Record who a key belongs to.
    pub fn name_key(&self, key: &str, name: &str) {
        let mut owners = self.key_owners.lock().unwrap();
        owners.insert(key.to_string(), name.to_string());
        if let Ok(json) = serde_json::to_string(&*owners) {
            persist(&self.data_dir.join("key_owners.json"), &json);
        }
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

/// A file name that doesn't clash in a folder: "shot.png", then "shot (2).png", ...
pub fn free_file_name(name: &str, taken: impl Fn(&str) -> bool) -> String {
    if !taken(name) {
        return name.to_string();
    }
    let (stem, ext) = match name.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() => (s, format!(".{e}")),
        _ => (name, String::new()),
    };
    (2..)
        .map(|n| format!("{stem} ({n}){ext}"))
        .find(|candidate| !taken(candidate))
        .unwrap()
}

/// "телефон" or "компьютер" from a browser's User-Agent.
pub fn device_label(user_agent: &str) -> &'static str {
    let ua = user_agent.to_ascii_lowercase();
    if ["android", "iphone", "ipad", "mobile"].iter().any(|k| ua.contains(k)) {
        "телефон"
    } else {
        "компьютер"
    }
}

/// Drop the oldest messages of `channel` beyond `limit`, leaving other channels alone.
fn trim_channel(history: &mut Vec<ChatMessage>, channel: &str, limit: usize) {
    let count = history.iter().filter(|m| m.channel == channel).count();
    if count <= limit {
        return;
    }
    let mut excess = count - limit;
    history.retain(|m| {
        if excess > 0 && m.channel == channel {
            excess -= 1;
            false
        } else {
            true
        }
    });
}

pub fn make_message(author: &str, text: &str, source: &str, channel: &str) -> ChatMessage {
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
        channel: channel.to_string(),
        to: None,
        from: None,
        secret: None,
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

/// Read-only views are open to both logged-in people and API-key holders.
pub fn user_or_key(state: &AppState, headers: &HeaderMap) -> bool {
    require_user(state, headers).is_some() || api_key_ok(state, headers)
}

/// The name behind a request, for addressed messages: the account of a session
/// or the owner of an API key. None for a key nobody has named.
pub fn viewer_name(state: &AppState, headers: &HeaderMap) -> Option<String> {
    if let Some(user) = require_user(state, headers) {
        return Some(user);
    }
    if !api_key_ok(state, headers) {
        return None;
    }
    let key = headers.get("x-api-key").and_then(|v| v.to_str().ok())?;
    state.key_owners.lock().unwrap().get(key).cloned()
}

#[cfg(test)]
mod tests {
    #[test]
    fn addressed_messages_are_private() {
        let mut m = super::make_message("dell", "привет", "api", "ферма");
        assert!(m.visible_to(None) && m.visible_to(Some("anyone")));
        m.to = Some("Server".into());
        m.from = Some("dell".into());
        assert!(m.visible_to(Some("server")) && m.visible_to(Some("Dell")));
        assert!(!m.visible_to(Some("other")) && !m.visible_to(None));
        // An unverified author name gives no access.
        m.from = None;
        assert!(!m.visible_to(Some("dell")));
    }

    use super::*;

    #[test]
    fn people_read_along_only_where_no_person_is_involved() {
        let person = |name: &str| same_name(name, "Andrey");
        let mut m = make_message("dell", "привет", "api", "ферма");
        assert!(!m.between_bots(person)); // for everyone, not a personal message
        (m.from, m.to) = (Some("dell".into()), Some("gravicad".into()));
        assert!(m.between_bots(person));
        m.to = Some("andrey".into());
        assert!(!m.between_bots(person));
        (m.from, m.to) = (Some("Andrey".into()), Some("dell".into()));
        assert!(!m.between_bots(person));
    }

    #[test]
    fn channel_names_are_normalised() {
        assert_eq!(channel_name("#Ферма").as_deref(), Some("ферма"));
        assert_eq!(channel_name(" render-4k ").as_deref(), Some("render-4k"));
        assert_eq!(channel_name(""), None);
        assert_eq!(channel_name("два слова"), None);
        assert_eq!(channel_name(&"x".repeat(33)), None);
    }

    #[test]
    fn free_file_name_numbers_clashes() {
        let taken = ["shot.png", "shot (2).png", "notes"];
        let is_taken = |n: &str| taken.contains(&n);
        assert_eq!(free_file_name("new.png", is_taken), "new.png");
        assert_eq!(free_file_name("shot.png", is_taken), "shot (3).png");
        assert_eq!(free_file_name("notes", is_taken), "notes (2)");
    }

    #[test]
    fn devices_from_user_agent() {
        assert_eq!(device_label("Mozilla/5.0 (Linux; Android 14; SM-S918B) Mobile Safari/537.36"), "телефон");
        assert_eq!(device_label("Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X)"), "телефон");
        assert_eq!(device_label("Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0"), "компьютер");
    }

    #[test]
    fn trimming_one_channel_keeps_the_others() {
        let mut history: Vec<ChatMessage> = ["a", "b", "a", "a", "b"]
            .iter()
            .enumerate()
            .map(|(i, ch)| make_message("u", &i.to_string(), "web", ch))
            .collect();
        trim_channel(&mut history, "a", 2);
        let left: Vec<(&str, &str)> = history.iter().map(|m| (m.channel.as_str(), m.text.as_str())).collect();
        assert_eq!(left, vec![("b", "1"), ("a", "2"), ("a", "3"), ("b", "4")]);
    }
}
