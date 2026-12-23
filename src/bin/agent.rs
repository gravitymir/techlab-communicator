//! techlab-agent — the worker client for the coordination server.
//!
//! Run this on a machine (the laptop) that should join the farm. It:
//!   1. registers with the server and keeps itself online with a heartbeat,
//!   2. polls the job board for open jobs matching its role,
//!   3. claims one at a time, optionally downloads the job's input file,
//!   4. runs a command you give it (ON_JOB) for each job,
//!   5. reports the job done/failed with the command's exit code.
//!
//! Everything is configured through environment variables, so no flags to learn:
//!
//!   SERVER=http://192.168.1.50:4000   (required) the coordination server
//!   API_KEY=...                        (required) mint one on the server machine:
//!                                       curl -X POST http://localhost:4000/api/keys
//!   AGENT_NAME=laptop                  default: this machine's name
//!   AGENT_ROLE=worker                  default: worker (empty = take any role)
//!   AGENT_ADDRESS=192.168.1.77:22      how peers reach this box directly (SSH, …)
//!   ON_JOB="blender -b ..."            command run per claimed job. If unset, the
//!                                       agent only watches (stays online, no claim).
//!   DOWNLOAD_DIR=./inbox               where to save a job's relayed input file
//!   POLL_SECS=5   HEARTBEAT_SECS=10    loop timings
//!
//! The command sees the job through env vars: JOB_ID, JOB_TITLE, JOB_PAYLOAD (JSON),
//! JOB_FROM_ADDRESS (the poster's direct address — use it to pull big files
//! yourself via scp/ssh), JOB_FILE_ID, and JOB_FILE_PATH if a file was downloaded.

use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

const USAGE: &str = "\
techlab-agent — worker client for the coordination server

Required:
  SERVER     e.g. http://192.168.1.50:4000
  API_KEY    mint on the server machine: curl -X POST http://localhost:4000/api/keys

Optional:
  AGENT_NAME (default: machine name)   AGENT_ROLE (default: worker; empty = any)
  AGENT_ADDRESS (direct address, e.g. 192.168.1.77:22)
  ON_JOB (command per job; unset = watch only)   DOWNLOAD_DIR (save input files)
  POLL_SECS (5)   HEARTBEAT_SECS (10)

Example:
  SERVER=http://192.168.1.50:4000 API_KEY=abc AGENT_ROLE=worker \\
  ON_JOB=\"echo got $JOB_TITLE\" techlab-agent
";

#[derive(Clone)]
struct Config {
    server: String,
    key: String,
    name: String,
    role: String,
    address: String,
    poll: Duration,
    heartbeat: Duration,
    on_job: Option<String>,
    download_dir: Option<PathBuf>,
}

/// The parts of a job this client needs. Extra server fields are ignored.
#[derive(Debug, Deserialize)]
struct Job {
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    from_address: String,
    #[serde(default)]
    file_id: Option<String>,
    #[serde(default)]
    status: String,
}

enum Claim {
    Got(Box<Job>),
    Taken,
    Paused,
    Skip(String),
}

fn main() {
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Ошибка конфигурации: {e}\n");
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    };
    let http = ureq::agent();

    let id = match register(&http, &cfg) {
        Ok(id) => id,
        Err(e) => {
            eprintln!("Не удалось зарегистрироваться на {}: {e}", cfg.server);
            std::process::exit(1);
        }
    };
    println!("✓ зарегистрирован: name={} role={} id={}", cfg.name, cfg.role_label(), id);
    match &cfg.on_job {
        None => println!("режим наблюдения (ON_JOB не задан): показываю открытые задачи, но не беру."),
        Some(cmd) => println!("на каждую задачу запускаю: {cmd}"),
    }

    let id_shared = Arc::new(Mutex::new(id));
    let paused = Arc::new(AtomicBool::new(false));

    // Heartbeat in the background so a long-running job doesn't let the server's
    // lease expire and hand our job to someone else. Re-registers if the server
    // forgot us (e.g. it restarted).
    {
        let http = http.clone();
        let cfg = cfg.clone();
        let id_shared = id_shared.clone();
        let paused = paused.clone();
        thread::spawn(move || loop {
            thread::sleep(cfg.heartbeat);
            let current = id_shared.lock().unwrap().clone();
            match heartbeat(&http, &cfg, &current) {
                Ok(p) => paused.store(p, Ordering::Relaxed),
                Err((Some(404), _)) => {
                    eprintln!("heartbeat: сервер не знает агента (рестарт?), регистрируюсь заново");
                    match register(&http, &cfg) {
                        Ok(new_id) => {
                            println!("✓ повторная регистрация, id={new_id}");
                            *id_shared.lock().unwrap() = new_id;
                        }
                        Err(e) => eprintln!("повторная регистрация не удалась: {e}"),
                    }
                }
                Err((_, m)) => eprintln!("heartbeat: {m}"),
            }
        });
    }

    loop {
        thread::sleep(cfg.poll);
        if paused.load(Ordering::Relaxed) {
            continue;
        }
        let id = id_shared.lock().unwrap().clone();
        match &cfg.on_job {
            None => match open_jobs(&http, &cfg) {
                Ok(jobs) if !jobs.is_empty() => {
                    let shown: Vec<String> = jobs
                        .iter()
                        .map(|j| format!("{} [{}]", j.title, short(&j.id)))
                        .collect();
                    println!("открытые задачи ({}): {}", cfg.role_label(), shown.join(", "));
                }
                Ok(_) => {}
                Err(e) => eprintln!("список задач: {e}"),
            },
            Some(cmd) => {
                if let Some(job) = next_claimed(&http, &cfg, &id) {
                    run_job(&http, &cfg, &id, &job, cmd);
                }
            }
        }
    }
}

/// List open jobs and claim the first one we can; None if nothing to do.
fn next_claimed(http: &ureq::Agent, cfg: &Config, id: &str) -> Option<Job> {
    let jobs = match open_jobs(http, cfg) {
        Ok(j) => j,
        Err(e) => {
            eprintln!("список задач: {e}");
            return None;
        }
    };
    for j in jobs {
        if j.status != "open" {
            continue;
        }
        match try_claim(http, cfg, id, &j.id) {
            Claim::Got(job) => return Some(*job),
            Claim::Taken => continue,
            Claim::Paused => return None,
            Claim::Skip(m) => {
                eprintln!("claim {}: {m}", short(&j.id));
                continue;
            }
        }
    }
    None
}

/// Download the input file (if any), run ON_JOB, report the outcome.
fn run_job(http: &ureq::Agent, cfg: &Config, id: &str, job: &Job, cmd: &str) {
    println!("▶ взял задачу {} \"{}\" (от {})", short(&job.id), job.title,
        if job.from_address.is_empty() { "—" } else { &job.from_address });

    let mut file_path: Option<PathBuf> = None;
    if let (Some(file_id), Some(dir)) = (&job.file_id, &cfg.download_dir) {
        match download_file(http, cfg, file_id, dir) {
            Ok(p) => {
                println!("  ↓ входной файл: {}", p.display());
                file_path = Some(p);
            }
            Err(e) => eprintln!("  не удалось скачать файл {}: {e}", short(file_id)),
        }
    }

    let (ok, code) = run_command(cmd, job, file_path.as_deref());
    let status = if ok { "done" } else { "failed" };
    let result = json!({ "exit_code": code, "agent": cfg.name, "by": "techlab-agent" });
    match job_done(http, cfg, id, &job.id, status, &result) {
        Ok(()) => println!("■ задача {} → {status} (код {code})", short(&job.id)),
        Err(e) => eprintln!("не удалось закрыть задачу {}: {e}", short(&job.id)),
    }
}

/// Run ON_JOB through the platform shell with the job exposed via env vars.
fn run_command(cmd: &str, job: &Job, file_path: Option<&std::path::Path>) -> (bool, i32) {
    let mut c = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.arg("/C").arg(cmd);
        c
    } else {
        let mut c = Command::new("sh");
        c.arg("-c").arg(cmd);
        c
    };
    c.env("JOB_ID", &job.id)
        .env("JOB_TITLE", &job.title)
        .env("JOB_PAYLOAD", job.payload.to_string())
        .env("JOB_FROM_ADDRESS", &job.from_address)
        .env("JOB_FILE_ID", job.file_id.clone().unwrap_or_default());
    if let Some(p) = file_path {
        c.env("JOB_FILE_PATH", p);
    }
    match c.status() {
        Ok(s) => (s.success(), s.code().unwrap_or(-1)),
        Err(e) => {
            eprintln!("  не удалось запустить команду: {e}");
            (false, -1)
        }
    }
}

// ---------- server calls ----------

fn register(http: &ureq::Agent, cfg: &Config) -> Result<String, String> {
    let url = format!("{}/api/agents/register", cfg.server);
    let body = json!({
        "name": cfg.name, "role": cfg.role, "address": cfg.address, "status": "free"
    });
    let s = post(http, &url, &cfg.key, &body).map_err(|(_, m)| m)?;
    let v: Value = serde_json::from_str(&s).map_err(|e| e.to_string())?;
    v.get("agent_id")
        .and_then(|x| x.as_str())
        .map(|x| x.to_string())
        .ok_or_else(|| "в ответе нет agent_id".to_string())
}

fn heartbeat(http: &ureq::Agent, cfg: &Config, id: &str) -> Result<bool, (Option<u16>, String)> {
    let url = format!("{}/api/agents/heartbeat", cfg.server);
    let s = post(http, &url, &cfg.key, &json!({ "agent_id": id }))?;
    let v: Value = serde_json::from_str(&s).unwrap_or(Value::Null);
    Ok(v.get("paused").and_then(|x| x.as_bool()).unwrap_or(false))
}

fn open_jobs(http: &ureq::Agent, cfg: &Config) -> Result<Vec<Job>, String> {
    let url = if cfg.role.is_empty() {
        format!("{}/api/jobs?status=open", cfg.server)
    } else {
        format!("{}/api/jobs?status=open&role={}", cfg.server, enc(&cfg.role))
    };
    let s = get(http, &url, &cfg.key).map_err(|(_, m)| m)?;
    serde_json::from_str::<Vec<Job>>(&s).map_err(|e| format!("разбор задач: {e}"))
}

fn try_claim(http: &ureq::Agent, cfg: &Config, id: &str, job_id: &str) -> Claim {
    let url = format!("{}/api/jobs/{}/claim", cfg.server, job_id);
    match post(http, &url, &cfg.key, &json!({ "agent_id": id })) {
        Ok(s) => match serde_json::from_str::<Job>(&s) {
            Ok(job) => Claim::Got(Box::new(job)),
            Err(e) => Claim::Skip(format!("плохой ответ claim: {e}")),
        },
        Err((Some(409), _)) => Claim::Taken,  // someone else grabbed it
        Err((Some(423), _)) => Claim::Paused, // we're paused
        Err((Some(code), b)) => Claim::Skip(format!("HTTP {code}: {b}")),
        Err((None, m)) => Claim::Skip(m),
    }
}

fn job_done(
    http: &ureq::Agent,
    cfg: &Config,
    id: &str,
    job_id: &str,
    status: &str,
    result: &Value,
) -> Result<(), String> {
    let url = format!("{}/api/jobs/{}/done", cfg.server, job_id);
    let body = json!({ "agent_id": id, "status": status, "result": result });
    post(http, &url, &cfg.key, &body).map(|_| ()).map_err(|(_, m)| m)
}

fn download_file(http: &ureq::Agent, cfg: &Config, file_id: &str, dir: &PathBuf) -> Result<PathBuf, String> {
    let name = get(http, &format!("{}/api/files/{}/meta", cfg.server, file_id), &cfg.key)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(|x| x.to_string()))
        .unwrap_or_else(|| file_id.to_string());

    let resp = http
        .get(&format!("{}/api/files/{}", cfg.server, file_id))
        .set("X-Api-Key", &cfg.key)
        .call()
        .map_err(|e| e.to_string())?;

    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let path = dir.join(sanitize_name(&name));
    let mut reader = resp.into_reader();
    let mut file = std::fs::File::create(&path).map_err(|e| e.to_string())?;
    std::io::copy(&mut reader, &mut file).map_err(|e| e.to_string())?;
    Ok(path)
}

// ---------- tiny HTTP helpers (ureq) ----------

/// POST JSON; Ok(body) on 2xx, Err((status, body)) otherwise.
fn post(http: &ureq::Agent, url: &str, key: &str, body: &Value) -> Result<String, (Option<u16>, String)> {
    match http
        .post(url)
        .set("X-Api-Key", key)
        .set("Content-Type", "application/json")
        .send_string(&body.to_string())
    {
        Ok(r) => r.into_string().map_err(|e| (None, e.to_string())),
        Err(ureq::Error::Status(code, r)) => Err((Some(code), r.into_string().unwrap_or_default())),
        Err(e) => Err((None, e.to_string())),
    }
}

fn get(http: &ureq::Agent, url: &str, key: &str) -> Result<String, (Option<u16>, String)> {
    match http.get(url).set("X-Api-Key", key).call() {
        Ok(r) => r.into_string().map_err(|e| (None, e.to_string())),
        Err(ureq::Error::Status(code, r)) => Err((Some(code), r.into_string().unwrap_or_default())),
        Err(e) => Err((None, e.to_string())),
    }
}

// ---------- helpers ----------

impl Config {
    fn from_env() -> Result<Config, String> {
        let server = std::env::var("SERVER")
            .map_err(|_| "SERVER не задан (напр. http://192.168.1.50:4000)".to_string())?;
        let key = std::env::var("API_KEY").map_err(|_| "API_KEY не задан".to_string())?;
        if key.trim().is_empty() {
            return Err("API_KEY пустой".into());
        }
        Ok(Config {
            server: normalize_url(&server),
            key,
            name: env_or("AGENT_NAME", &default_name()),
            role: env_or("AGENT_ROLE", "worker"),
            address: env_or("AGENT_ADDRESS", ""),
            poll: Duration::from_secs(env_u64("POLL_SECS", 5).max(1)),
            heartbeat: Duration::from_secs(env_u64("HEARTBEAT_SECS", 10).max(1)),
            on_job: std::env::var("ON_JOB").ok().filter(|s| !s.trim().is_empty()),
            download_dir: std::env::var("DOWNLOAD_DIR").ok().filter(|s| !s.is_empty()).map(PathBuf::from),
        })
    }

    fn role_label(&self) -> &str {
        if self.role.is_empty() {
            "любая роль"
        } else {
            &self.role
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string())
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn default_name() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "agent".to_string())
}

fn normalize_url(s: &str) -> String {
    let s = s.trim().trim_end_matches('/');
    if s.starts_with("http://") || s.starts_with("https://") {
        s.to_string()
    } else {
        format!("http://{s}")
    }
}

/// Short id for logs.
fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

/// Minimal percent-encoding for a query value (roles are usually plain words).
fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Keep a downloaded file to a safe base name (no path parts, no illegal chars).
fn sanitize_name(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or(name).trim();
    let s: String = base
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        .collect();
    if s.is_empty() {
        "file".to_string()
    } else {
        s
    }
}
