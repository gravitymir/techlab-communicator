//! Agent coordination routes: presence registry and the job board.
//! Data shapes and pure logic live in `agents.rs`.

use std::sync::Arc;

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;

use crate::agents;
use crate::state::{api_key_ok, json_error, now_ms, require_user, user_or_key, viewer_name, AppState};

#[derive(Debug, Deserialize)]
pub struct AgentRegister {
    name: String,
    #[serde(default)]
    role: String,
    #[serde(default)]
    address: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    meta: Option<serde_json::Value>,
    /// The id this agent had before the server forgot it: its jobs move over.
    #[serde(default)]
    previous_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AgentHeartbeat {
    agent_id: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    address: Option<String>,
    /// Fresh machine vitals (CPU, memory, GPU, disk, what it is doing).
    #[serde(default)]
    meta: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct AgentPause {
    name: String,
    paused: bool,
}

/// Register (or re-register) an agent; returns its server-assigned id.
pub async fn agent_register(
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
    let paused = state.is_paused(&agent.name);
    {
        // A restarted agent registers again under the same name: replace its old
        // entry instead of leaving a stale offline twin on the panel. A chunk the
        // old entry had claimed goes back on the board once its lease runs out.
        let mut agents = state.agents.lock().unwrap();
        agents.retain(|_, a| a.name != agent.name);
        agents.insert(id.clone(), agent);
    }
    if let Some(old) = body.previous_id.filter(|old| !old.is_empty()) {
        for job in state.jobs.lock().unwrap().iter_mut() {
            if job.claimed_by.as_ref() == Some(&old) {
                job.claimed_by = Some(id.clone());
            }
        }
        state.save_jobs();
    }
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "agent_id": id, "paused": paused })),
    )
        .into_response()
}

/// Keep an agent marked online; optionally update its status/address.
pub async fn agent_heartbeat(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<AgentHeartbeat>,
) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    let name = {
        let mut agents = state.agents.lock().unwrap();
        let Some(a) = agents.get_mut(&body.agent_id) else {
            return json_error(StatusCode::NOT_FOUND, "агент не найден — зарегистрируйся заново");
        };
        a.last_seen = now_ms();
        if let Some(s) = body.status {
            a.status = s;
        }
        if let Some(addr) = body.address {
            a.address = addr;
        }
        if let Some(meta) = body.meta {
            a.meta = meta;
        }
        a.name.clone()
    };
    // The reply tells the agent whether it is paused, so a pause set in the
    // panel takes effect within one heartbeat; the same goes for cancelled jobs.
    let cancelled: Vec<String> = state
        .jobs
        .lock()
        .unwrap()
        .iter()
        .filter(|j| j.status == "cancelled" && j.claimed_by.as_deref() == Some(body.agent_id.as_str()))
        .map(|j| j.id.clone())
        .collect();
    Json(serde_json::json!({ "paused": state.is_paused(&name), "cancelled": cancelled })).into_response()
}

/// Pause or resume an agent by name: from the farm panel (logged-in people) or
/// from the farm CLI (API key). A paused agent stays online but cannot claim jobs.
pub async fn agent_pause(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<AgentPause>,
) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    state.set_paused(body.name.trim(), body.paused);
    Json(serde_json::json!({ "name": body.name.trim(), "paused": body.paused })).into_response()
}

/// List agents, marking each online/offline by its heartbeat age. Agents not
/// seen for a while are pruned so the registry stays fresh.
pub async fn agent_list(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен X-Api-Key");
    }
    Json(agents_view(&state)).into_response()
}

/// Agents with an `online` flag, pruning those silent for 5 minutes.
fn agents_view(state: &AppState) -> Vec<serde_json::Value> {
    let now = now_ms();
    const PRUNE_MS: u64 = 300_000;
    let mut agents = state.agents.lock().unwrap();
    agents.retain(|_, a| now.saturating_sub(a.last_seen) <= PRUNE_MS);
    let mut list: Vec<&agents::Agent> = agents.values().collect();
    list.sort_by(|a, b| a.name.cmp(&b.name));
    list.into_iter()
        .map(|a| {
            let online = now.saturating_sub(a.last_seen) <= state.agent_ttl_ms;
            serde_json::json!({
                "id": a.id,
                "name": a.name,
                "role": a.role,
                "address": a.address,
                "status": a.status,
                "online": online,
                "paused": state.is_paused(&a.name),
                "last_seen": a.last_seen,
                "meta": a.meta,
            })
        })
        .collect()
}

/// Everything the farm panel needs in one read: agents and the whole job board.
/// Open to logged-in people (the web UI) as well as API-key holders.
pub async fn board(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !user_or_key(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    state.requeue_expired_jobs();
    let agents = agents_view(&state);
    let jobs = state.jobs.lock().unwrap().clone();
    let people: serde_json::Value = serde_json::from_str(&state.presence_json()).unwrap_or_default();
    Json(serde_json::json!({ "now": now_ms(), "agents": agents, "jobs": jobs, "people": people["people"] }))
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct JobPost {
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
    #[serde(default)]
    retries: u32,
}

#[derive(Debug, Deserialize)]
pub struct JobFilter {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    role: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct JobClaim {
    agent_id: String,
}

#[derive(Debug, Deserialize)]
pub struct JobDone {
    agent_id: String,
    #[serde(default)]
    result: serde_json::Value,
    #[serde(default)]
    status: Option<String>,
}

/// Post a job to the board.
pub async fn job_post(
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
        posted_by: viewer_name(&state, &headers),
        retries: body.retries.min(10),
        status: "open".to_string(),
        claimed_by: None,
        result: serde_json::Value::Null,
        file_id: body.file_id,
        created_ms: now,
        updated_ms: now,
    };

    if !agents::post(&mut state.jobs.lock().unwrap(), job.clone()) {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            &format!("на доске уже {} незаконченных заданий: дождись их или отмени лишние", agents::UNFINISHED_LIMIT),
        );
    }
    state.save_jobs();
    (StatusCode::CREATED, Json(job)).into_response()
}

/// List jobs, optionally filtered by status and/or target role.
pub async fn job_list(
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
                .map(|r| j.target_role.as_deref().map_or(true, |t| agents::has_role(r, t)))
                .unwrap_or(true)
        })
        .collect();
    Json(list).into_response()
}

/// Fetch a single job (e.g. the poster polling for the result).
pub async fn job_get(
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
pub async fn job_claim(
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
    let (agent_role, agent_name) = match state.agents.lock().unwrap().get(&body.agent_id) {
        Some(a) => (a.role.clone(), a.name.clone()),
        None => {
            return json_error(StatusCode::BAD_REQUEST, "неизвестный агент — сначала register")
        }
    };
    if state.is_paused(&agent_name) {
        return json_error(StatusCode::LOCKED, "агент на паузе");
    }

    let claimed = {
        let mut jobs = state.jobs.lock().unwrap();
        match jobs.iter_mut().find(|j| j.id == id) {
            None => return json_error(StatusCode::NOT_FOUND, "задача не найдена"),
            Some(j) if j.status != "open" => {
                return json_error(StatusCode::CONFLICT, "задача уже занята или закрыта")
            }
            Some(j) => {
                if let Some(role) = &j.target_role {
                    if !agents::has_role(&agent_role, role) {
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
pub async fn job_done(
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
                    || (!j.from_agent.is_empty() && j.from_agent == body.agent_id);
                if !owner {
                    return json_error(StatusCode::FORBIDDEN, "не твоя задача");
                }
                agents::finish(j, body.status.as_deref().unwrap_or("done"), body.result, now_ms());
                j.clone()
            }
        }
    };
    // Free the agent again, unless it has more jobs running.
    let busy = state
        .jobs
        .lock()
        .unwrap()
        .iter()
        .any(|j| j.status == "claimed" && j.claimed_by.as_deref() == Some(body.agent_id.as_str()));
    if let Some(a) = state.agents.lock().unwrap().get_mut(&body.agent_id) {
        a.status = if busy { "busy" } else { "free" }.to_string();
    }
    state.save_jobs();
    Json(updated).into_response()
}

/// Call a job off: by a logged-in person, or by the key owner who posted it. A
/// machine working on it is told with its next heartbeat and stops.
pub async fn job_cancel(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let person = require_user(&state, &headers).is_some();
    if !person && !api_key_ok(&state, &headers) {
        return json_error(StatusCode::UNAUTHORIZED, "нужен вход или X-Api-Key");
    }
    let who = viewer_name(&state, &headers);
    let cancelled = {
        let mut jobs = state.jobs.lock().unwrap();
        match jobs.iter_mut().find(|j| j.id == id) {
            None => return json_error(StatusCode::NOT_FOUND, "задача не найдена"),
            Some(j) if !person && j.posted_by.is_some() && j.posted_by != who => {
                return json_error(StatusCode::FORBIDDEN, "не твоя задача")
            }
            Some(j) if !agents::is_unfinished(j) => {
                return json_error(StatusCode::CONFLICT, "задача уже закрыта")
            }
            Some(j) => {
                j.status = "cancelled".to_string();
                j.updated_ms = now_ms();
                j.clone()
            }
        }
    };
    state.save_jobs();
    Json(cancelled).into_response()
}
