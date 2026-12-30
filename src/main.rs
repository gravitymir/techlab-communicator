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
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::Router;
use tokio::sync::broadcast;
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::ServeDir;

mod agents;
mod agents_api;
mod auth;
mod chat;
mod files;
mod passkey;
mod passkey_routes;
mod releases;
mod state;

use state::{load_json, AppState, ChatMessage, User};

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
    let mut history: Vec<ChatMessage> = load_json(&data_dir.join("messages.json"));
    // First start with channels: bot/agent reports (source "api") so far were all
    // render farm chatter, so move them out of the default channel.
    if !data_dir.join("channels.json").exists() {
        let mut moved = 0;
        for m in history.iter_mut().filter(|m| m.source == "api" && m.channel == state::DEFAULT_CHANNEL) {
            m.channel = state::FARM_CHANNEL.to_string();
            moved += 1;
        }
        if moved > 0 {
            if let Ok(json) = serde_json::to_string(&history) {
                state::persist(&data_dir.join("messages.json"), &json);
            }
            println!("Moved {moved} bot message(s) to #{}", state::FARM_CHANNEL);
        }
    }
    // Default channels first, then any saved ones, then any only seen in history.
    let mut channels: Vec<String> = vec![state::DEFAULT_CHANNEL.to_string(), state::FARM_CHANNEL.to_string()];
    let saved: Vec<String> = load_json(&data_dir.join("channels.json"));
    for name in saved.into_iter().chain(history.iter().map(|m| m.channel.clone())) {
        if !channels.contains(&name) {
            channels.push(name);
        }
    }
    if let Ok(json) = serde_json::to_string(&channels) {
        state::persist(&data_dir.join("channels.json"), &json);
    }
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
    let open_registration = std::env::var("OPEN_REGISTRATION").map(|v| v == "1").unwrap_or(false);

    // Copies of files people share land here: INBOX_DIR, else the user's Downloads.
    // INBOX_DIR set to an empty value turns the copies off.
    let inbox_dir = match std::env::var("INBOX_DIR") {
        Ok(dir) if dir.trim().is_empty() => None,
        Ok(dir) => Some(PathBuf::from(dir)),
        Err(_) => std::env::var("USERPROFILE")
            .or_else(|_| std::env::var("HOME"))
            .ok()
            .map(|home| PathBuf::from(home).join("Downloads")),
    }
    .filter(|dir| dir.is_dir());
    match &inbox_dir {
        Some(dir) => println!("Shared files are also copied to {}", dir.display()),
        None => println!("Shared files are not copied anywhere (no inbox folder)"),
    }
    let paused_agents: Vec<String> = load_json(&data_dir.join("paused.json"));

    // WebAuthn relying-party id — the effective domain the browser is on.
    // Defaults to "localhost" (dev); set RP_ID when serving from a real domain.
    let rp_id = std::env::var("RP_ID").unwrap_or_else(|_| "localhost".to_string());

    let (tx, _rx) = broadcast::channel::<ChatMessage>(256);
    let (presence_tx, _presence_rx) = broadcast::channel::<String>(64);
    let state = Arc::new(AppState {
        tx,
        history: Mutex::new(history),
        channels: Mutex::new(channels),
        api_keys: Mutex::new(api_keys),
        key_owners: Mutex::new(load_json(&data_dir.join("key_owners.json"))),
        secrets: Mutex::new(load_json(&data_dir.join("secrets.json"))),
        users: Mutex::new(users),
        sessions: Mutex::new(sessions),
        rp_id,
        reg_flows: Mutex::new(HashMap::new()),
        auth_flows: Mutex::new(HashMap::new()),
        agents: Mutex::new(HashMap::new()),
        agent_ttl_ms,
        jobs: Mutex::new(jobs),
        job_lease_ms,
        started_ms: state::now_ms(),
        open_keys,
        open_registration,
        files: Mutex::new(files),
        data_dir,
        inbox_dir,
        presence_tx,
        online: Mutex::new(HashMap::new()),
        paused_agents: Mutex::new(paused_agents),
    });

    // Relayed files pile up otherwise. FILE_TTL_DAYS=0 keeps them forever.
    let file_ttl_days = std::env::var("FILE_TTL_DAYS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(agents::DEFAULT_FILE_TTL_DAYS);
    if file_ttl_days > 0 {
        let state = state.clone();
        tokio::spawn(async move {
            let mut hourly = tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                hourly.tick().await;
                state.sweep_files(file_ttl_days.saturating_mul(24 * 3600 * 1000));
            }
        });
    }

    // Announce new versions of the repositories in repos.json.
    let repo_poll_secs = std::env::var("REPO_POLL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(releases::DEFAULT_POLL_SECS);
    if repo_poll_secs > 0 {
        tokio::spawn(releases::run(state.clone(), std::time::Duration::from_secs(repo_poll_secs)));
    }

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/ws", get(chat::ws_handler))
        .route("/api/health", get(chat::health))
        .route("/api/register", post(auth::register))
        .route("/api/login", post(auth::login))
        .route("/api/logout", post(auth::logout))
        .route("/api/me", get(auth::me))
        .route("/api/passkey/list", get(passkey_routes::passkey_list))
        .route("/api/passkey/register/start", post(passkey_routes::passkey_register_start))
        .route("/api/passkey/register/finish", post(passkey_routes::passkey_register_finish))
        .route("/api/passkey/delete", post(passkey_routes::passkey_delete))
        .route("/api/passkey/login/start", post(passkey_routes::passkey_login_start))
        .route("/api/passkey/login/finish", post(passkey_routes::passkey_login_finish))
        .route("/api/messages", get(chat::get_messages).post(chat::post_message))
        .route("/api/messages/:id/secret", post(chat::read_secret))
        .route("/api/recipients", get(chat::recipients))
        .route("/api/keys", post(chat::create_key))
        .route("/api/channels", get(chat::channels_list).post(chat::channels_create))
        .route("/api/board", get(agents_api::board))
        .route("/api/agents/pause", post(agents_api::agent_pause))
        // agent coordination
        .route("/api/agents", get(agents_api::agent_list))
        .route("/api/agents/register", post(agents_api::agent_register))
        .route("/api/agents/heartbeat", post(agents_api::agent_heartbeat))
        .route("/api/jobs", get(agents_api::job_list).post(agents_api::job_post))
        .route("/api/jobs/:id", get(agents_api::job_get))
        .route("/api/jobs/:id/claim", post(agents_api::job_claim))
        .route("/api/jobs/:id/done", post(agents_api::job_done))
        .route("/api/jobs/:id/cancel", post(agents_api::job_cancel))
        // file relay (fallback transport) — no body size limit on upload
        .route(
            "/api/files",
            post(files::file_upload).layer(DefaultBodyLimit::disable()).get(files::file_list),
        )
        // sharing files in the chat (logged-in people, e.g. phone <-> computer)
        .route(
            "/api/chat/upload",
            post(files::chat_upload).layer(DefaultBodyLimit::disable()),
        )
        .route("/api/chat/files/:id", get(files::chat_file))
        .route("/api/files/:id", get(files::file_download).delete(files::file_delete))
        .route("/api/files/:id/meta", get(files::file_meta))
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
