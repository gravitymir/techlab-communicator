//! The worker: runs on a machine that takes jobs from the communicator's board.
//!
//! It registers, keeps itself online with a heartbeat (with CPU, memory and GPU
//! load for the farm panel), claims the jobs whose kind is listed in its
//! `agent.json`, runs the command written there and sends back the exit code, the
//! end of the output and the files left in the result folder.
//!
//! ```json
//! {
//!   "server": "http://192.168.137.1:4000",
//!   "key_file": "key.txt",
//!   "name": "dell",
//!   "kinds": {
//!     "gravicad": {
//!       "run": ["C:/apps/stress.exe", "--seeds", "{first}-{last}", "--out", "{result}"],
//!       "from": ["gravicad"],
//!       "limit_min": 60,
//!       "parallel": 5
//!     }
//!   }
//! }
//! ```

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Value};

mod kinds;
mod programs;
mod pulse;
#[path = "../../relay.rs"]
mod relay;
mod service;
mod update;
mod vitals;

use kinds::{Kind, Kinds, Places};

const USAGE: &str = "\
Агент: берёт задания с доски коммуникатора и выполняет их на этой машине.

  agent run        работать, пока не остановят
  agent check      проверить настройки, программы и связь с сервером
  agent install    запускать при входе в Windows и запустить сейчас
  agent uninstall  остановить и убрать автозапуск

Настройки: agent.json рядом с программой или --config <путь>. Пример в README.
";

const POLL: Duration = Duration::from_secs(5);
const HEARTBEAT: Duration = Duration::from_secs(10);
const LOG_NAME: &str = "job.log";
const RESULT_NAME: &str = "result";
/// How much of the log travels inside the job result itself.
const LOG_TAIL: u64 = 4000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    server: String,
    /// File with the API key, relative to agent.json.
    key_file: PathBuf,
    /// Name on the farm panel (default: the machine's name).
    #[serde(default = "machine_name")]
    name: String,
    kinds: Kinds,
    /// Build and install new versions of this program (default: don't).
    #[serde(default)]
    update: Option<update::Settings>,
    /// Minutes between notes in the chat about what this machine is doing; 0: none.
    #[serde(default = "pulse::default_every")]
    pulse_min: u64,
}

/// The parts of a job this program needs.
#[derive(Debug, Deserialize)]
struct Job {
    id: String,
    title: String,
    #[serde(default)]
    payload: Value,
    #[serde(default)]
    posted_by: Option<String>,
    #[serde(default)]
    file_id: Option<String>,
}

struct Agent {
    http: ureq::Agent,
    server: String,
    key: String,
    name: String,
    kinds: Kinds,
    /// Folders of the programs the agent builds itself.
    programs: BTreeMap<String, PathBuf>,
    updater: Mutex<Option<update::Updater>>,
    /// Our id on the server; changes when it forgets us and we register again.
    id: Mutex<String>,
    paused: AtomicBool,
    link: Mutex<Link>,
    /// Our jobs that were called off.
    cancelled: Mutex<HashSet<String>>,
    /// Titles of the jobs running now.
    running: Mutex<Vec<String>>,
    /// Jobs taken so far, and the title of the last one.
    taken: Mutex<(u32, String)>,
    /// Jobs finished so far: all right, with errors.
    finished: Mutex<(u32, u32)>,
    pulse_min: u64,
}

/// Whether the server can be reached. An outage gets one line in the log when it
/// starts and one when it ends: repeating the error until it stops leaves a log
/// that looks like a hung agent once the connection is back.
#[derive(Default)]
struct Link {
    lost: Option<Instant>,
}

impl Link {
    /// Note how a request went; returns the line to log if that changed anything.
    fn note(&mut self, error: Option<&str>, now: Instant) -> Option<String> {
        match (error, self.lost) {
            (Some(e), None) => {
                self.lost = Some(now);
                Some(format!("нет связи с сервером, пробую дальше: {e}"))
            }
            (None, Some(since)) => {
                self.lost = None;
                let secs = now.saturating_duration_since(since).as_secs();
                let time = if secs < 60 { format!("{secs} с") } else { format!("{} мин", secs / 60) };
                Some(format!("связь восстановлена, не было {time}"))
            }
            _ => None,
        }
    }
}

enum Failure {
    Status(u16, String),
    Net(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Failure::Status(code, body) => write!(f, "ошибка {code}: {body}"),
            Failure::Net(e) => write!(f, "{e}"),
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    let (command, config) = match words.as_slice() {
        [command] => (*command, None),
        [command, "--config", path] => (*command, Some(PathBuf::from(path))),
        _ => ("", None),
    };
    let config = config.map(Ok).unwrap_or_else(|| {
        std::env::current_exe().map(|exe| exe.with_file_name("agent.json")).map_err(|e| e.to_string())
    });
    let done = match command {
        "run" => config.and_then(|c| load(&c)).and_then(run),
        "check" => config.and_then(|c| load(&c)).and_then(|agent| check(&agent)),
        // Don't install something that can't start.
        "install" => config.and_then(|c| load(&c).and_then(|agent| check(&agent)).and_then(|_| service::install(&c))),
        "uninstall" => service::uninstall(),
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    };
    if let Err(e) = done {
        eprintln!("ошибка: {e}");
        std::process::exit(1);
    }
}

fn load(path: &Path) -> Result<Agent, String> {
    let read = |p: &Path| std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()));
    let raw = read(path)?;
    let settings: Settings =
        serde_json::from_str(raw.trim_start_matches('\u{feff}')).map_err(|e| format!("{}: {e}", path.display()))?;
    kinds::check(&settings.kinds)?;
    let mut programs = BTreeMap::new();
    for name in settings.update.iter().flat_map(|u| u.programs.keys()) {
        programs.insert(name.clone(), programs::dir(name)?);
    }
    for (name, kind) in &settings.kinds {
        if let Some(app) = kind.app.as_ref().filter(|app| !programs.contains_key(*app)) {
            return Err(format!("вид «{name}»: в update.programs нет программы {app}"));
        }
    }
    let updater = settings.update.map(|u| update::Updater::new(u, path)).transpose()?;
    let key = read(&path.parent().unwrap_or(Path::new(".")).join(&settings.key_file))?;
    Ok(Agent {
        http: ureq::AgentBuilder::new().timeout(Duration::from_secs(30)).build(),
        server: settings.server.trim().trim_end_matches('/').to_string(),
        key: key.trim_start_matches('\u{feff}').trim().to_string(),
        name: settings.name.trim().to_string(),
        kinds: settings.kinds,
        programs,
        updater: Mutex::new(updater),
        id: Mutex::new(String::new()),
        paused: AtomicBool::new(false),
        link: Mutex::new(Link::default()),
        cancelled: Mutex::new(HashSet::new()),
        running: Mutex::new(Vec::new()),
        taken: Mutex::new((0, String::new())),
        finished: Mutex::new((0, 0)),
        pulse_min: settings.pulse_min,
    })
}

fn check(agent: &Agent) -> Result<(), String> {
    for (name, kind) in &agent.kinds {
        let built = kind.app.as_ref().map(|app| (app, programs::current(&agent.programs[app])));
        let kind = match &built {
            Some((_, Some(version))) => &kind.with_app(&version.dir),
            _ => kind,
        };
        let waiting = matches!(built, Some((_, None)));
        let program = Path::new(&kind.run[0]);
        // A bare name is looked up in PATH when the job starts.
        if !waiting && program.components().count() > 1 && !program.is_file() {
            return Err(format!("вид «{name}»: нет программы {}", program.display()));
        }
        if let Some(dir) = kind.dir.as_ref().filter(|d| !d.is_dir()) {
            return Err(format!("вид «{name}»: нет папки {}", dir.display()));
        }
        let version = match &built {
            Some((app, Some(version))) => format!(", {app} {}", update::short(&version.commit)),
            Some((app, None)) => format!(", {app} ещё не собрана: соберётся после запуска"),
            None => String::new(),
        };
        println!("{name}: от {}, до {} сразу, не дольше {} мин{version}", kind.from.join(", "), kind.parallel, kind.limit_min);
    }
    match agent.updater.lock().unwrap().as_ref() {
        Some(updater) => {
            updater.check()?;
            println!("автообновление включено, версия {}", update::version());
        }
        None => println!("автообновление выключено, версия {}", update::version()),
    }
    agent.call("GET", "/api/agents", None).map_err(|e| format!("{}: {e}", agent.server))?;
    println!("сервер {} отвечает, ключ подходит, имя машины: {}", agent.server, agent.name);
    Ok(())
}

fn run(agent: Agent) -> Result<(), String> {
    let agent = Arc::new(agent);
    // The server may start later than this machine: keep trying.
    while let Err(e) = agent.register() {
        eprintln!("не удалось зарегистрироваться: {e}");
        thread::sleep(HEARTBEAT);
    }
    println!("на связи: {}, беру {}, версия {}", agent.name, agent.roles(), update::version());
    update::confirm();
    let mut updater = agent.updater.lock().unwrap().take();
    if updater.is_some() && std::env::var_os(update::LOOP_VAR).is_none() {
        println!("автообновление работает только после agent install");
        updater = None;
    }
    {
        let agent = agent.clone();
        let mut vitals = vitals::Vitals::new();
        thread::spawn(move || loop {
            agent.heartbeat(&mut vitals);
            thread::sleep(HEARTBEAT);
        });
    }

    let mut pulse = pulse::Pulse::new(agent.pulse_min, Instant::now());
    if pulse.is_some() {
        agent.tell(&format!("🟢 на связи, версия {}, беру {}", update::version(), agent.roles()));
    }

    let mut workers: Vec<(String, thread::JoinHandle<()>)> = Vec::new();
    loop {
        let mut nothing = false;
        workers.retain(|(_, worker)| !worker.is_finished());
        // Different kinds never run side by side: each limit assumes the whole machine.
        let current = workers.first().map(|(kind, _)| kind.clone());
        let full = current.as_ref().is_some_and(|k| workers.len() >= agent.kinds[k].parallel);
        if !full && !agent.paused.load(Ordering::Relaxed) {
            if let Some((kind, job)) = agent.claim_next(current.as_deref()) {
                {
                    let mut taken = agent.taken.lock().unwrap();
                    *taken = (taken.0 + 1, job.title.clone());
                }
                let worker = {
                    let (agent, kind) = (agent.clone(), kind.clone());
                    thread::spawn(move || agent.work(&agent.kinds[&kind], &job))
                };
                workers.push((kind, worker));
                continue; // there may be room for another one
            }
            nothing = agent.link.lock().unwrap().lost.is_none();
        }
        if let Some(pulse) = pulse.as_mut() {
            let taken = agent.taken.lock().unwrap().clone();
            let note = pulse.look(&pulse::Look {
                now: Instant::now(),
                running: workers.len(),
                taken: (taken.0, &taken.1),
                finished: *agent.finished.lock().unwrap(),
                paused: agent.paused.load(Ordering::Relaxed),
                nothing,
            });
            if let Some(text) = note {
                agent.tell(&text);
            }
        }
        // Building takes the whole machine too, so only between jobs.
        if workers.is_empty() && !agent.paused.load(Ordering::Relaxed) && updater.as_mut().is_some_and(|u| u.due(&agent.running)) {
            std::process::exit(update::EXIT_UPDATED);
        }
        thread::sleep(POLL);
    }
}

impl Agent {
    fn roles(&self) -> String {
        self.kinds.keys().cloned().collect::<Vec<_>>().join(",")
    }

    fn id(&self) -> String {
        self.id.lock().unwrap().clone()
    }

    fn register(&self) -> Result<(), String> {
        let body = json!({
            "name": self.name, "role": self.roles(), "address": machine_name(), "status": "free",
            "previous_id": self.id(),
        });
        let reply = self.call("POST", "/api/agents/register", Some(&body)).map_err(|e| e.to_string())?;
        *self.id.lock().unwrap() = reply["agent_id"].as_str().ok_or("в ответе нет agent_id")?.to_string();
        Ok(())
    }

    /// Post a note in the chat. Work never depends on it, so a failure is only logged.
    fn tell(&self, text: &str) {
        let body = json!({ "author": self.name, "channel": pulse::CHANNEL, "text": text });
        match self.call("POST", "/api/messages", Some(&body)) {
            Ok(_) | Err(Failure::Net(_)) => {} // the latter is logged by `call`
            Err(e) => eprintln!("отметка в чате: {e}"),
        }
    }

    /// Without this the server gives our jobs to someone else.
    fn heartbeat(&self, vitals: &mut vitals::Vitals) {
        let running = self.running.lock().unwrap().join("; ");
        let activity = if running.is_empty() { "свободна" } else { &running };
        let mut meta = vitals.sample(&std::env::temp_dir(), activity);
        let versions = self.programs.iter().filter_map(|(name, dir)| {
            programs::current(dir).map(|v| (name.clone(), json!(update::short(&v.commit))))
        });
        meta["programs"] = Value::Object(versions.collect());
        match self.call("POST", "/api/agents/heartbeat", Some(&json!({ "agent_id": self.id(), "meta": meta }))) {
            Ok(reply) => {
                self.paused.store(reply["paused"] == true, Ordering::Relaxed);
                let ids = reply["cancelled"].as_array().into_iter().flatten().filter_map(|v| v.as_str());
                *self.cancelled.lock().unwrap() = ids.map(String::from).collect();
            }
            // The server restarted and forgot us.
            Err(Failure::Status(404, _)) => match self.register() {
                Ok(()) => println!("сервер перезапускался, зарегистрировался заново"),
                Err(e) => eprintln!("повторная регистрация: {e}"),
            },
            Err(Failure::Net(_)) => {} // logged by `call`
            Err(e) => eprintln!("heartbeat: {e}"),
        }
    }

    /// Claim the oldest open job we agree to do: of any kind, or only of `current`.
    fn claim_next(&self, current: Option<&str>) -> Option<(String, Job)> {
        let board = match self.call("GET", "/api/jobs?status=open", None) {
            Ok(board) => board,
            Err(Failure::Net(_)) => return None, // logged by `call`
            Err(e) => {
                eprintln!("доска не читается: {e}");
                return None;
            }
        };
        for job in board.as_array()? {
            let Some(name) = job["target_role"].as_str().filter(|r| current.map_or(true, |c| c == *r)) else { continue };
            let Some(kind) = self.kinds.get(name).filter(|k| k.accepts(job["posted_by"].as_str())) else { continue };
            // Its program is still being built for the first time.
            if kind.app.as_ref().is_some_and(|app| programs::current(&self.programs[app]).is_none()) {
                continue;
            }
            let path = format!("/api/jobs/{}/claim", relay::enc(job["id"].as_str().unwrap_or_default()));
            match self.call("POST", &path, Some(&json!({ "agent_id": self.id() }))) {
                Ok(job) => match serde_json::from_value::<Job>(job) {
                    Ok(job) => return Some((name.to_string(), job)),
                    Err(e) => eprintln!("непонятное задание: {e}"),
                },
                Err(Failure::Status(409, _)) => {} // someone else was faster
                Err(Failure::Status(423, _)) => return None, // paused
                Err(e) => eprintln!("не удалось взять задание: {e}"),
            }
        }
        None
    }

    fn work(&self, kind: &Kind, job: &Job) {
        println!("▶ {} [{}] от {}", job.title, short(&job.id), job.posted_by.as_deref().unwrap_or("?"));
        self.running.lock().unwrap().push(job.title.clone());
        let started = Instant::now();
        let mut outcome = self.attempt(kind, job);
        outcome["seconds"] = json!(started.elapsed().as_secs());
        let status = match outcome["error"].as_str() {
            Some(CANCELLED) => "cancelled",
            None if outcome["exit_code"] == 0 => "done",
            _ => "failed",
        };
        self.report(job, status, &outcome);
        {
            let mut finished = self.finished.lock().unwrap();
            match status {
                "done" => finished.0 += 1,
                "failed" => finished.1 += 1,
                _ => {}
            }
        }
        let mut running = self.running.lock().unwrap();
        if let Some(i) = running.iter().position(|t| *t == job.title) {
            running.remove(i);
        }
        println!("■ {} [{}] {status}, код {}{}", job.title, short(&job.id), outcome["exit_code"],
            outcome["error"].as_str().map(|e| format!(", {e}")).unwrap_or_default());
    }

    /// The job's `result`: `{agent, host, exit_code, log, files, program?, error?}`. `log` is
    /// the end of the output; `files` are what the command left in the result folder.
    fn attempt(&self, kind: &Kind, job: &Job) -> Value {
        let mut out = json!({ "agent": self.name, "host": machine_name(), "exit_code": null });
        let relay = relay::http();
        let work = match work_dir(&job.id) {
            Ok(work) => work,
            Err(e) => {
                out["error"] = json!(e);
                return out;
            }
        };
        let mut program = None;
        match self.execute(&relay, kind, job, &work, &mut program) {
            Ok(code) => out["exit_code"] = json!(code),
            Err(e) => out["error"] = json!(e),
        }
        // Which version did it: parts of one task may straddle an update.
        if let Some(program) = program {
            out["program"] = json!(program);
        }
        // Also after a failure: the log says why, and partial results may be useful.
        let (tail, whole) = log_tail(&work.join(LOG_NAME));
        out["log"] = json!(tail);
        match self.send_files(&relay, &work, !whole) {
            Ok(files) => {
                out["files"] = json!(files);
                // Everything is on the server now. A process the command left
                // behind may still hold the log, so this is best effort.
                let _ = std::fs::remove_dir_all(&work);
            }
            Err(e) if out["error"].is_null() => {
                out["error"] = json!(format!("отчёт не отправлен: {e}; он остался в {}", work.display()));
            }
            Err(e) => eprintln!("отчёт не отправлен: {e}; он остался в {}", work.display()),
        }
        out
    }

    fn execute(
        &self,
        relay: &ureq::Agent,
        kind: &Kind,
        job: &Job,
        work: &Path,
        program: &mut Option<String>,
    ) -> Result<i32, String> {
        let input = match &job.file_id {
            // Running without its input would only produce a confusing failure.
            Some(id) => Some(self.fetch_input(relay, id, work).map_err(|e| format!("входной файл: {e}"))?),
            None => None,
        };
        let kind = &match kind.app.as_ref() {
            Some(app) => {
                let version = programs::current(&self.programs[app]).ok_or_else(|| format!("{app} ещё не собрана"))?;
                *program = Some(format!("{app} {}", update::short(&version.commit)));
                kind.with_app(&version.dir)
            }
            None => kind.clone(),
        };
        let result = work.join(RESULT_NAME);
        let args = kind.args(&job.payload, &Places { input: input.as_deref(), result: &result, work })?;
        // To a file, not a pipe: a program left running in the background would
        // keep a pipe open and hang the agent.
        let log = File::create(work.join(LOG_NAME)).map_err(|e| e.to_string())?;
        let log_too = log.try_clone().map_err(|e| e.to_string())?;
        let mut command = Command::new(&kind.run[0]);
        command.args(args).current_dir(kind.dir.as_deref().unwrap_or(work));
        command.stdin(Stdio::null()).stdout(log).stderr(log_too);
        lower_priority(&mut command);
        let mut child = command.spawn().map_err(|e| format!("{} не запустилась: {e}", kind.run[0]))?;
        let limit = Duration::from_secs(kind.limit_min.saturating_mul(60));
        let started = Instant::now();
        loop {
            if let Some(status) = child.try_wait().map_err(|e| e.to_string())? {
                return Ok(status.code().unwrap_or(-1));
            }
            if self.cancelled.lock().unwrap().contains(&job.id) {
                kill_tree(&mut child);
                return Err(CANCELLED.into());
            }
            if started.elapsed() > limit {
                kill_tree(&mut child);
                return Err(format!("остановлено: дольше {} мин", kind.limit_min));
            }
            thread::sleep(Duration::from_millis(300));
        }
    }

    fn fetch_input(&self, relay: &ureq::Agent, file_id: &str, work: &Path) -> Result<PathBuf, String> {
        let meta = relay::meta(relay, &self.server, &self.key, file_id)?;
        let dir = work.join("input");
        std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let path = dir.join(relay::sanitize_name(meta["name"].as_str().unwrap_or(file_id)));
        relay::download(relay, &self.server, &self.key, file_id, &path)?;
        Ok(path)
    }

    /// Upload the files from the result folder (not its subfolders), plus the log
    /// when its end alone doesn't tell everything.
    fn send_files(&self, relay: &ureq::Agent, work: &Path, with_log: bool) -> Result<Vec<Value>, String> {
        let entries = std::fs::read_dir(work.join(RESULT_NAME)).map_err(|e| e.to_string())?;
        let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).filter(|p| p.is_file()).collect();
        paths.sort();
        if with_log {
            paths.push(work.join(LOG_NAME));
        }
        paths.iter().map(|p| relay::upload(relay, &self.server, &self.key, p)).collect()
    }

    /// Hours of work may be behind this, so outlast a server restart.
    fn report(&self, job: &Job, status: &str, result: &Value) {
        let path = format!("/api/jobs/{}/done", job.id);
        let mut refused = 0;
        for _ in 0..60 {
            let body = json!({ "agent_id": self.id(), "status": status, "result": result });
            match self.call("POST", &path, Some(&body)) {
                Ok(_) => return,
                Err(e) => {
                    eprintln!("не удалось закрыть задание {}: {e}", short(&job.id));
                    // Refused can also mean "in the middle of registering again".
                    refused += u32::from(matches!(e, Failure::Status(400..=499, _)));
                    if refused >= 4 {
                        return;
                    }
                }
            }
            thread::sleep(POLL);
        }
    }

    fn call(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value, Failure> {
        let req = self.http.request(method, &format!("{}{path}", self.server)).set("X-Api-Key", &self.key);
        let res = match body {
            Some(body) => req.set("Content-Type", "application/json").send_string(&body.to_string()),
            None => req.call(),
        };
        let done = match res {
            Ok(r) => serde_json::from_reader(r.into_reader()).map_err(|e| Failure::Net(e.to_string())),
            Err(ureq::Error::Status(code, r)) => Err(Failure::Status(code, r.into_string().unwrap_or_default())),
            Err(e) => Err(Failure::Net(e.to_string())),
        };
        // Before the first registration `run` and `check` report errors themselves.
        if !self.id().is_empty() {
            let error = match &done {
                Err(Failure::Net(e)) => Some(e.as_str()),
                _ => None,
            };
            if let Some(line) = self.link.lock().unwrap().note(error, Instant::now()) {
                println!("{line}");
            }
        }
        done
    }
}

const CANCELLED: &str = "отменено";

/// Below normal priority: people may be using this machine.
fn lower_priority(command: &mut Command) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(0x0000_4000);
    }
    #[cfg(not(windows))]
    let _ = command;
}

/// Stop the command together with everything it started.
fn kill_tree(child: &mut Child) {
    if cfg!(windows) {
        let _ = Command::new("taskkill")
            .args(["/T", "/F", "/PID", &child.id().to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// A fresh folder for one job: its input, its log and, in `result`, what it hands back.
fn work_dir(job_id: &str) -> Result<PathBuf, String> {
    // The id becomes a path that gets deleted, so accept nothing but an id.
    if job_id.is_empty() || !job_id.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(format!("плохой id задания: {job_id}"));
    }
    let dir = std::env::temp_dir().join("techlab-agent").join(job_id);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    std::fs::create_dir_all(dir.join(RESULT_NAME)).map_err(|e| format!("{}: {e}", dir.display()))?;
    Ok(dir)
}

/// The last LOG_TAIL bytes of the log, and whether that is all of it.
fn log_tail(path: &Path) -> (String, bool) {
    let read = || -> std::io::Result<(String, bool)> {
        let mut file = File::open(path)?;
        let len = file.metadata()?.len();
        file.seek(SeekFrom::Start(len.saturating_sub(LOG_TAIL)))?;
        let mut bytes = Vec::new();
        file.take(LOG_TAIL).read_to_end(&mut bytes)?;
        Ok((String::from_utf8_lossy(&bytes).trim_start_matches('\u{fffd}').to_string(), len <= LOG_TAIL))
    };
    // No log at all: the command never started.
    read().unwrap_or_else(|_| (String::new(), true))
}

fn machine_name() -> String {
    std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_else(|_| "agent".to_string())
}

/// Short id for logs.
fn short(id: &str) -> &str {
    id.get(..8).unwrap_or(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_dir_takes_only_ids() {
        for bad in ["", "..", "a/b", "a\\b", "C:"] {
            assert!(work_dir(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn an_outage_is_logged_once_and_so_is_its_end() {
        let (mut link, start) = (Link::default(), Instant::now());
        let after = |secs| start + Duration::from_secs(secs);
        assert_eq!(link.note(None, start), None);
        assert!(link.note(Some("timeout"), start).unwrap().ends_with("timeout"));
        assert_eq!(link.note(Some("timeout"), after(5)), None);
        assert_eq!(link.note(None, after(185)).unwrap(), "связь восстановлена, не было 3 мин");
        assert_eq!(link.note(None, after(190)), None);
        link.note(Some("timeout"), after(200));
        assert_eq!(link.note(None, after(210)).unwrap(), "связь восстановлена, не было 10 с");
    }

    #[test]
    fn long_logs_are_cut_from_the_start() {
        let path = std::env::temp_dir().join(format!("techlab-agent-test-{}.log", std::process::id()));
        std::fs::write(&path, "короткий").unwrap();
        assert_eq!(log_tail(&path), ("короткий".to_string(), true));
        std::fs::write(&path, format!("{}конец", "я".repeat(3000))).unwrap();
        let (tail, whole) = log_tail(&path);
        assert!(!whole && tail.ends_with("конец") && !tail.contains('\u{fffd}'));
        std::fs::remove_file(&path).unwrap();
    }
}
