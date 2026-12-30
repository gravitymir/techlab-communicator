//! The communicator from the command line, for Claude sessions and scripts:
//! personal messages, one-time secrets, files, and jobs for the farm.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use serde_json::{json, Map, Value};

#[path = "../relay.rs"]
mod relay;

const USAGE: &str = "\
Коммуникатор из командной строки.

  chat --as <имя> watch [--channel <канал>]... [--all]    ждать сообщения, по строке JSON на каждое
                                                          без параметров — только личные; --channel добавляет канал,
                                                          --all — все каналы. Свои сообщения в каналах не показываются
  chat --as <имя> send [--to <кому>] [--channel <канал>] [--secret] [--file <путь>]
                                                          отправить текст из stdin (без --to увидят все)
  chat --as <имя> secret <id>                             прочитать одноразовый секрет (второй раз не выйдет)

  chat --as <имя> put <путь>                              загрузить файл на сервер, напечатать его file_id
  chat --as <имя> get <file_id> [<куда>]                  скачать файл (существующий не перезапишет)
  chat --as <имя> files                                   файлы, которые можно стереть: свои и результаты своих
                                                          заданий, по строке JSON (от какого задания, чьего)
  chat --as <имя> delete <file_id>...                     стереть с сервера свои файлы и результаты своих
                                                          заданий, не дожидаясь срока; вернуть нельзя

  chat --as <имя> job --title <название> --role <вид работы> [--file <путь>]
       [--payload <файл.json или ->] [--split <от>-<до> --by <сколько>] [--retries <n>]
                                                          поставить задание, напечатать его id. С --split
                                                          по заданию на каждую часть: параметры first и last;
                                                          --retries: сколько раз повторить упавшее
  chat --as <имя> wait <id>...                            дождаться заданий, по строке JSON на каждое;
                                                          код 1, если хоть одно не удалось
  chat --as <имя> cancel <id>...                          отменить свои задания, начатые тоже
  chat --as <имя> fetch <папка> <id>... [--flat]          скачать файлы готовых заданий: каждое в свою
                                                          подпапку, с --flat все вместе (кадры ролика)
  chat --as <имя> jobs                                    задания на доске, по строке JSON

  chat --as <имя> export <файл.json>                      сохранить состояние сервера (аккаунты, ключи,
                                                          история, каналы, задания…) в один файл
  chat --as <имя> import <файл.json> [--force]            восстановить состояние из файла на этой машине
                                                          (--force — перезаписать то, что уже есть)

Ключ берётся из <имя>-key.txt в папке data сервера: DATA_DIR, иначе ./data, иначе data
рядом с программой или выше. Адрес сервера: SERVER (по умолчанию http://127.0.0.1:4000).
Показанные сообщения запоминаются в <имя>-seen.json, поэтому перезапуск watch ничего
не теряет и не повторяет.
";

const POLL: Duration = Duration::from_secs(2);
/// Failed polls in a row before watch reports it: longer than a quick restart.
const FAILURES_TO_REPORT: u32 = 5;
/// Failed polls in a row before `wait` gives up: about five minutes.
const WAIT_ERRORS: u32 = 150;
/// A typo in --split or --by must not flood the board.
const MAX_PARTS: u32 = 200;

#[derive(Debug, PartialEq)]
enum Cmd {
    Watch { channels: Vec<String>, all: bool },
    Send { to: Option<String>, channel: Option<String>, secret: bool, file: Option<String> },
    Secret { id: String },
    Put { path: String },
    Get { id: String, to: Option<String> },
    Delete { ids: Vec<String> },
    Files,
    Job {
        title: String,
        role: String,
        file: Option<String>,
        payload: Option<String>,
        /// Inclusive ranges, one job each; empty = one job without a range.
        parts: Vec<(u32, u32)>,
        retries: u32,
    },
    Cancel { ids: Vec<String> },
    Fetch { dir: String, ids: Vec<String>, flat: bool },
    Wait { ids: Vec<String> },
    Jobs,
    Export { path: String },
    Import { path: String, force: bool },
}

struct Client {
    http: ureq::Agent,
    server: String,
    key: String,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (name, cmd) = match parse_args(&args) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!("{e}\n\n{USAGE}");
            std::process::exit(2);
        }
    };
    if let Err(e) = run(&name, cmd) {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn parse_args(args: &[String]) -> Result<(String, Cmd), String> {
    let (mut name, mut to, mut secret) = (None, None, false);
    let mut channels: Vec<String> = Vec::new();
    let (mut file, mut title, mut role, mut payload) = (None, None, None, None);
    let (mut split, mut by, mut retries) = (None, None, 0);
    let (mut force, mut flat, mut all) = (false, false, false);
    let mut flags: Vec<&str> = Vec::new();
    let mut words: Vec<&str> = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().cloned().ok_or_else(|| format!("после {arg} нужно значение"));
        match arg.as_str() {
            "--as" => name = Some(value()?),
            "--to" => to = Some(value()?),
            "--channel" => channels.push(value()?),
            "--secret" => secret = true,
            "--file" => file = Some(value()?),
            "--title" => title = Some(value()?),
            "--role" => role = Some(value()?),
            "--payload" => payload = Some(value()?),
            "--split" => split = Some(value()?),
            "--by" => by = Some(number(&value()?)?),
            "--retries" => retries = number(&value()?)?,
            "--force" => force = true,
            "--flat" => flat = true,
            "--all" => all = true,
            flag if flag.starts_with("--") => return Err(format!("неизвестный параметр {flag}")),
            word => words.push(word),
        }
        if arg.starts_with("--") && arg != "--as" {
            flags.push(arg);
        }
    }
    let name = name.ok_or("нужно имя владельца ключа: --as <имя>")?;
    // The name becomes part of file names.
    if name.is_empty() || name.contains(['/', '\\', ':']) || name.contains("..") {
        return Err(format!("плохое имя: {name}"));
    }
    // Don't silently drop a misplaced flag.
    let allowed: &[&str] = match words.first() {
        Some(&"send") => &["--to", "--channel", "--secret", "--file"],
        Some(&"watch") => &["--channel", "--all"],
        Some(&"job") => &["--title", "--role", "--file", "--payload", "--split", "--by", "--retries"],
        Some(&"fetch") => &["--flat"],
        Some(&"import") => &["--force"],
        _ => &[],
    };
    if let Some(flag) = flags.iter().find(|f| !allowed.contains(f)) {
        return Err(format!("{flag} не подходит к этой команде"));
    }
    let owned = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let cmd = match words.as_slice() {
        ["send"] if secret && to.is_none() => return Err("секрету нужен получатель: --to <кому>".into()),
        ["send"] if channels.len() > 1 => return Err("у сообщения один канал: --channel указан несколько раз".into()),
        ["send"] => Cmd::Send { to, channel: channels.into_iter().next(), secret, file },
        ["watch"] if all && !channels.is_empty() => return Err("--all и --channel вместе не нужны: --all уже берёт все каналы".into()),
        ["watch"] => Cmd::Watch { channels, all },
        ["secret", id] => Cmd::Secret { id: id.to_string() },
        ["put", path] => Cmd::Put { path: path.to_string() },
        ["delete", ids @ ..] if !ids.is_empty() => Cmd::Delete { ids: owned(ids) },
        ["files"] => Cmd::Files,
        ["get", id] => Cmd::Get { id: id.to_string(), to: None },
        ["get", id, path] => Cmd::Get { id: id.to_string(), to: Some(path.to_string()) },
        ["job"] => Cmd::Job {
            title: title.ok_or("заданию нужно название: --title")?,
            // Without a role any machine could take it, even one that can't do it.
            role: role.ok_or("заданию нужен вид работы: --role")?,
            file,
            payload,
            parts: match (split, by) {
                (None, None) => Vec::new(),
                (Some(range), Some(by)) => parts(&range, by)?,
                _ => return Err("--split и --by нужны вместе".into()),
            },
            retries,
        },
        ["cancel", ids @ ..] if !ids.is_empty() => Cmd::Cancel { ids: owned(ids) },
        ["fetch", dir, ids @ ..] if !ids.is_empty() => Cmd::Fetch { dir: dir.to_string(), ids: owned(ids), flat },
        ["wait", ids @ ..] if !ids.is_empty() => Cmd::Wait { ids: owned(ids) },
        ["jobs"] => Cmd::Jobs,
        ["export", path] => Cmd::Export { path: path.to_string() },
        ["import", path] => Cmd::Import { path: path.to_string(), force },
        [] => return Err("нужна команда, например watch или send".into()),
        other => return Err(format!("непонятная команда: {}", other.join(" "))),
    };
    Ok((name, cmd))
}

fn number(s: &str) -> Result<u32, String> {
    s.parse().map_err(|_| format!("нужно число, а не {s}"))
}

/// "21-100" by 30 -> 21-50, 51-80, 81-100.
fn parts(range: &str, by: u32) -> Result<Vec<(u32, u32)>, String> {
    let (first, last) = range.split_once('-').ok_or("--split пишется так: 21-100")?;
    let (first, last) = (number(first)?, number(last)?);
    if by == 0 || first > last {
        return Err(format!("нельзя разбить {range} по {by}"));
    }
    if (last - first) / by >= MAX_PARTS {
        return Err(format!("больше {MAX_PARTS} частей, увеличь --by"));
    }
    Ok((first..=last).step_by(by as usize).map(|f| (f, f.saturating_add(by - 1).min(last))).collect())
}

fn run(name: &str, cmd: Cmd) -> Result<(), String> {
    // Export/import touch the data folder on disk, not the server, so they don't
    // need a key or even a reachable server — import also runs on a fresh machine.
    match &cmd {
        Cmd::Export { path } => return export_state(name, path),
        Cmd::Import { path, force } => return import_state(name, path, *force),
        _ => {}
    }

    let data = find_data_dir(name)?;
    let key_path = data.join(format!("{name}-key.txt"));
    let key = std::fs::read_to_string(&key_path).map_err(|e| format!("{}: {e}", key_path.display()))?;
    let server = std::env::var("SERVER").unwrap_or_else(|_| "http://127.0.0.1:4000".to_string()); // "localhost" costs 2 s a call on Windows
    let client = Client {
        http: ureq::AgentBuilder::new().timeout(Duration::from_secs(10)).build(),
        server: server.trim().trim_end_matches('/').to_string(),
        key: key.trim().to_string(),
    };
    match cmd {
        Cmd::Watch { channels, all } => watch(&client, name, &data.join(format!("{name}-seen.json")), &channels, all),
        Cmd::Send { to, channel, secret, file } => {
            let text = read_stdin()?;
            let part = if secret { "secret" } else { "text" };
            let file_id = file.map(|path| client.upload(&path)).transpose()?;
            let body = json!({ "author": name, "to": to, "channel": channel, part: text, "file_id": file_id });
            let sent = client.call("POST", "/api/messages", Some(&body))?;
            println!("отправлено {}", sent["id"].as_str().unwrap_or("?"));
            Ok(())
        }
        Cmd::Secret { id } => {
            let valid = !id.is_empty() && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
            if !valid {
                return Err(format!("плохой id: {id}"));
            }
            let res = client.call("POST", &format!("/api/messages/{id}/secret"), None)?;
            println!("{}", res["secret"].as_str().unwrap_or_default());
            Ok(())
        }
        Cmd::Put { path } => {
            println!("{}", client.upload(&path)?);
            Ok(())
        }
        Cmd::Delete { ids } => {
            let mut failed = 0;
            for id in &ids {
                match client.call("DELETE", &format!("/api/files/{}", relay::enc(id)), None) {
                    Ok(res) => println!("{id}: удалён, {} ({} байт)", res["name"].as_str().unwrap_or_default(), res["size"]),
                    Err(e) => {
                        eprintln!("{id}: {e}");
                        failed += 1;
                    }
                }
            }
            if failed > 0 { Err(format!("не удалено: {failed} из {}", ids.len())) } else { Ok(()) }
        }
        Cmd::Get { id, to } => {
            let http = relay::http();
            let path = match to {
                Some(path) => PathBuf::from(path),
                None => {
                    let meta = relay::meta(&http, &client.server, &client.key, &id)?;
                    PathBuf::from(relay::sanitize_name(meta["name"].as_str().unwrap_or(&id)))
                }
            };
            if path.exists() {
                return Err(format!("{} уже есть, укажи другое имя: get <file_id> <куда>", path.display()));
            }
            let size = relay::download(&http, &client.server, &client.key, &id, &path)?;
            println!("{} ({size} байт)", path.display());
            Ok(())
        }
        Cmd::Job { title, role, file, payload, parts, retries } => {
            let mut payload: Value = match payload.as_deref() {
                None => Value::Null,
                Some("-") => serde_json::from_str(&read_stdin()?).map_err(|e| format!("payload: {e}"))?,
                Some(path) => {
                    let raw = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
                    serde_json::from_str(raw.trim_start_matches('\u{feff}')).map_err(|e| format!("{path}: {e}"))?
                }
            };
            let file_id = file.map(|path| client.upload(&path)).transpose()?;
            let post = |title: &str, payload: &Value| -> Result<(), String> {
                let body = json!({ "title": title, "target_role": role, "payload": payload,
                    "file_id": file_id, "retries": retries });
                let job = client.call("POST", "/api/jobs", Some(&body))?;
                println!("{}", id_of(&job));
                Ok(())
            };
            if parts.is_empty() {
                post(&title, &payload)?;
            } else if !(payload.is_null() || payload.is_object()) {
                return Err("для --split параметры должны быть объектом JSON".into());
            }
            for (first, last) in parts {
                payload["first"] = json!(first);
                payload["last"] = json!(last);
                post(&format!("{title} {first}-{last}"), &payload)?;
            }
            let agents = client.call("GET", "/api/agents", None).unwrap_or_default();
            if !has_worker(&agents, &role) {
                eprintln!("внимание: сейчас нет машины на связи с ролью «{role}», задание будет ждать");
            }
            Ok(())
        }
        Cmd::Wait { ids } => wait(&client, ids),
        Cmd::Cancel { ids } => {
            let mut failed = 0;
            for id in ids {
                match client.call("POST", &format!("/api/jobs/{}/cancel", relay::enc(&id)), None) {
                    Ok(_) => println!("отменено {id}"),
                    Err(e) => {
                        eprintln!("{id}: {e}");
                        failed += 1;
                    }
                }
            }
            if failed > 0 { Err(format!("не отменено: {failed}")) } else { Ok(()) }
        }
        Cmd::Fetch { dir, ids, flat } => fetch(&client, Path::new(&dir), &ids, flat),
        Cmd::Files => {
            for file in client.call("GET", "/api/files", None)?.as_array().into_iter().flatten() {
                emit(file)?;
            }
            Ok(())
        }
        Cmd::Jobs => {
            for job in client.call("GET", "/api/jobs", None)?.as_array().into_iter().flatten() {
                emit(&job_line(job))?;
            }
            Ok(())
        }
        // Handled before the client is built.
        Cmd::Export { .. } | Cmd::Import { .. } => unreachable!(),
    }
}

/// Largest single file pulled into an export bundle (keys/JSON are tiny; this is
/// only a guard against someone having dropped a huge file into the data root).
const MAX_EXPORT_FILE: u64 = 32 * 1024 * 1024;

/// The data folder to export from / import into: DATA_DIR or the one holding this
/// name's key, else ./data (so import works before any key exists).
fn io_data_dir(name: &str) -> PathBuf {
    find_data_dir(name).unwrap_or_else(|_| {
        std::env::var("DATA_DIR").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("data"))
    })
}

/// Bundle every top-level file of the data folder (accounts, keys, sessions,
/// history, channels, jobs, secrets…) into one JSON file. The `data/files/`
/// bodies are a subdirectory, so they are skipped — they are transient (TTL) and
/// can be large; copy that folder by hand if you need the bodies too.
fn export_state(name: &str, out: &str) -> Result<(), String> {
    let dir = io_data_dir(name);
    if !dir.is_dir() {
        return Err(format!("папки данных нет: {} (укажи её через DATA_DIR)", dir.display()));
    }
    let mut bundle_files = Map::new();
    let mut skipped_big = 0u32;
    for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let meta = entry.metadata().map_err(|e| e.to_string())?;
        if !meta.is_file() {
            continue; // skip the files/ bodies subdir and anything else nested
        }
        if meta.len() > MAX_EXPORT_FILE {
            eprintln!("пропускаю большой файл: {} ({} байт)", entry.file_name().to_string_lossy(), meta.len());
            skipped_big += 1;
            continue;
        }
        let fname = entry.file_name().to_string_lossy().to_string();
        let bytes = std::fs::read(entry.path()).map_err(|e| format!("{fname}: {e}"))?;
        bundle_files.insert(fname, Value::String(B64.encode(bytes)));
    }
    let count = bundle_files.len();
    let bundle = json!({
        "techlab_export": 1,
        "created_ms": now_ms(),
        "source_dir": dir.display().to_string(),
        "files": bundle_files,
    });
    let pretty = serde_json::to_vec_pretty(&bundle).map_err(|e| e.to_string())?;
    std::fs::write(out, pretty).map_err(|e| format!("{out}: {e}"))?;
    eprintln!("экспортировано {count} файл(ов) из {} в {out}", dir.display());
    if skipped_big > 0 {
        eprintln!("(пропущено больших файлов: {skipped_big})");
    }
    eprintln!("примечание: тела файлов из data/files/ в бэкап не входят (временные); копируй папку руками при нужде");
    Ok(())
}

/// Restore files from an export bundle into the data folder. Existing files are
/// kept unless --force, so this never silently clobbers a running server.
fn import_state(name: &str, inp: &str, force: bool) -> Result<(), String> {
    let raw = std::fs::read_to_string(inp).map_err(|e| format!("{inp}: {e}"))?;
    let bundle: Value = serde_json::from_str(&raw).map_err(|e| format!("{inp}: не читается как бэкап: {e}"))?;
    if bundle.get("techlab_export").is_none() {
        return Err(format!("{inp} не похож на бэкап techlab (нет поля techlab_export)"));
    }
    let files = bundle
        .get("files")
        .and_then(|f| f.as_object())
        .ok_or("в бэкапе нет раздела files")?;

    let dir = io_data_dir(name);
    std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let (mut wrote, mut skipped) = (0u32, 0u32);
    for (fname, val) in files {
        // The names come from our own export, but never trust them blindly.
        if fname.is_empty() || fname.contains(['/', '\\', ':']) || fname.contains("..") {
            eprintln!("пропускаю подозрительное имя: {fname}");
            continue;
        }
        let target = dir.join(fname);
        if target.exists() && !force {
            eprintln!("уже есть, пропускаю: {fname}");
            skipped += 1;
            continue;
        }
        let encoded = val.as_str().ok_or_else(|| format!("файл {fname} в бэкапе не строкой"))?;
        let bytes = B64.decode(encoded).map_err(|e| format!("{fname}: {e}"))?;
        std::fs::write(&target, bytes).map_err(|e| format!("{}: {e}", target.display()))?;
        eprintln!("восстановлен: {fname}");
        wrote += 1;
    }
    eprintln!("импорт в {}: записано {wrote}, пропущено {skipped}", dir.display());
    if skipped > 0 {
        eprintln!("часть файлов уже была на месте; чтобы перезаписать, повтори с --force");
    }
    Ok(())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn read_stdin() -> Result<String, String> {
    let mut bytes = Vec::new();
    std::io::stdin().read_to_end(&mut bytes).map_err(|e| e.to_string())?;
    let text = String::from_utf8(bytes).map_err(|_| "текст в stdin должен быть в UTF-8".to_string())?;
    Ok(text.trim_start_matches('\u{feff}').to_string())
}

/// Print each job as it finishes; an error at the end if any did not succeed.
fn wait(client: &Client, mut ids: Vec<String>) -> Result<(), String> {
    let (mut failed, mut errors) = (0, 0);
    loop {
        // One read of the board, however many jobs there are.
        match client.call("GET", "/api/jobs", None) {
            Err(e) => {
                errors += 1;
                // Long enough to outlive a server update.
                if errors >= WAIT_ERRORS {
                    return Err(format!("не получается прочитать доску: {e}"));
                }
            }
            Ok(board) => {
                errors = 0;
                let mut left = Vec::new();
                for id in ids {
                    let job = board.as_array().into_iter().flatten().find(|j| id_of(j) == id);
                    match job {
                        None => {
                            failed += 1;
                            emit(&json!({ "id": id, "status": "missing", "error": "такого задания на доске нет" }))?;
                        }
                        Some(j) if matches!(j["status"].as_str(), Some("open" | "claimed")) => left.push(id),
                        Some(j) => {
                            failed += u32::from(j["status"] != "done");
                            emit(&job_line(j))?;
                        }
                    }
                }
                ids = left;
                if ids.is_empty() {
                    break;
                }
            }
        }
        thread::sleep(POLL);
    }
    if failed > 0 { Err(format!("не удалось заданий: {failed}")) } else { Ok(()) }
}

/// Download what the finished jobs left on the server. Files already here are
/// skipped, so an interrupted run can simply be repeated.
fn fetch(client: &Client, dir: &Path, ids: &[String], flat: bool) -> Result<(), String> {
    let board = client.call("GET", "/api/jobs", None)?;
    let http = relay::http();
    let mut taken = BTreeSet::new();
    let (mut got, mut unfinished) = (0, 0);
    for id in ids {
        let job = board.as_array().into_iter().flatten().find(|j| id_of(j) == id);
        let job = job.ok_or_else(|| format!("{id}: такого задания на доске нет"))?;
        if job["status"] != "done" {
            eprintln!("{id}: ещё не готово или не удалось ({})", job["status"].as_str().unwrap_or("?"));
            unfinished += 1;
            continue;
        }
        let title = relay::sanitize_name(job["title"].as_str().unwrap_or(id));
        let short = id.get(..8).unwrap_or(id);
        let into = if flat { dir.to_path_buf() } else { dir.join(format!("{title} [{short}]")) };
        std::fs::create_dir_all(&into).map_err(|e| format!("{}: {e}", into.display()))?;
        for file in job["result"]["files"].as_array().into_iter().flatten() {
            let path = into.join(local_name(file["name"].as_str().unwrap_or("file"), short, flat));
            if !taken.insert(path.clone()) {
                return Err(format!("{}: файл с таким именем есть в двух заданиях, убери --flat", path.display()));
            }
            if path.exists() {
                continue;
            }
            relay::download(&http, &client.server, &client.key, file["file_id"].as_str().unwrap_or_default(), &path)?;
            got += 1;
        }
    }
    println!("скачано файлов: {got}, папка {}", dir.display());
    if unfinished > 0 { Err(format!("заданий без результата: {unfinished}")) } else { Ok(()) }
}

/// Every long job leaves a `job.log`, so in one shared folder it carries the job's id.
fn local_name(name: &str, short_id: &str, flat: bool) -> String {
    if flat && name == "job.log" { format!("job-{short_id}.log") } else { relay::sanitize_name(name) }
}

fn job_line(job: &Value) -> Value {
    pick(job, &["id", "title", "status", "target_role", "file_id", "result"])
}

fn has_worker(agents: &Value, role: &str) -> bool {
    agents.as_array().into_iter().flatten().any(|a| {
        a["online"] == true && a["role"].as_str().is_some_and(|roles| roles.split(',').any(|r| r.trim() == role))
    })
}

/// Print every new message addressed to `name`, one JSON object per line.
/// Only returns when nobody reads the output any more.
fn watch(client: &Client, name: &str, seen_path: &Path, channels: &[String], all: bool) -> Result<(), String> {
    let mut seen: BTreeSet<String> = match std::fs::read_to_string(seen_path) {
        Ok(raw) => serde_json::from_str(&raw).map_err(|e| format!("{}: {e}", seen_path.display()))?,
        Err(_) => BTreeSet::new(),
    };
    let mut failures = 0;
    loop {
        match client.call("GET", "/api/messages", None) {
            Err(e) => {
                failures += 1;
                if failures == FAILURES_TO_REPORT {
                    emit(&json!({ "error": format!("не получается прочитать чат: {e}") }))?;
                }
            }
            Ok(messages) => {
                if failures >= FAILURES_TO_REPORT {
                    emit(&json!({ "info": "чат снова читается" }))?;
                }
                failures = 0;
                let mine = for_me(&messages, name, channels, all);
                let fresh: Vec<&&Value> = mine.iter().filter(|m| !seen.contains(id_of(m))).collect();
                if !fresh.is_empty() {
                    for m in fresh {
                        emit(&event(m))?;
                    }
                    seen = remember(&seen, &messages, &mine);
                    let json = serde_json::to_string(&seen).map_err(|e| e.to_string())?;
                    if let Err(e) = std::fs::write(seen_path, json) {
                        eprintln!("warn: {}: {e}", seen_path.display());
                    }
                }
            }
        }
        thread::sleep(POLL);
    }
}

fn emit(line: &Value) -> Result<(), String> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}").and_then(|_| out.flush()).map_err(|e| e.to_string())
}

fn id_of(message: &Value) -> &str {
    message["id"].as_str().unwrap_or_default()
}

/// Messages this watcher should print: personal ones, plus the channels it was
/// asked for. Own posts in a channel are left out: a watcher that echoed itself
/// would report its own notes as news.
fn for_me<'a>(messages: &'a Value, name: &str, channels: &[String], all: bool) -> Vec<&'a Value> {
    let name = name.to_lowercase();
    messages
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| match m["to"].as_str() {
            // Addressed to somebody: personal, and the channel it sits in does not matter.
            Some(to) => to.to_lowercase() == name,
            // Nobody in particular: a channel post. Show it if this watcher asked for
            // that channel, but never its own — its notes would come back as news.
            None => m["channel"].as_str().is_some_and(|c| all || channels.iter().any(|w| w.to_lowercase() == c.to_lowercase()))
                && !m["from"].as_str().or(m["author"].as_str()).is_some_and(|f| f.to_lowercase() == name),
        })
        .collect()
}

/// What has been shown, as long as the server still has it. Includes what an earlier
/// run with other channels showed, so that changing them doesn't bring it all back.
fn remember(seen: &BTreeSet<String>, messages: &Value, shown: &[&Value]) -> BTreeSet<String> {
    let still_there = messages.as_array().into_iter().flatten().map(id_of).filter(|id| seen.contains(*id));
    still_there.chain(shown.iter().map(|m| id_of(m))).map(String::from).collect()
}

/// What a watcher needs to know. `from` is verified by the server, but only personal
/// messages have it. In a channel post there is just `author`, where a bot can write
/// anything, so it is passed on under its own name and never for a personal message.
fn event(message: &Value) -> Value {
    let sender = if message["to"].is_null() { "author" } else { "from" };
    pick(message, &["id", sender, "channel", "text", "secret", "file"])
}

/// The listed fields that are there and not null.
fn pick(from: &Value, fields: &[&str]) -> Value {
    let mut out = Map::new();
    for &field in fields {
        if let Some(value) = from.get(field).filter(|v| !v.is_null()) {
            out.insert(field.to_string(), value.clone());
        }
    }
    Value::Object(out)
}

/// The server's data folder: the one that holds this name's key.
fn find_data_dir(name: &str) -> Result<PathBuf, String> {
    let key_file = format!("{name}-key.txt");
    if let Ok(dir) = std::env::var("DATA_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let exe = std::env::current_exe().unwrap_or_default();
    std::iter::once(PathBuf::from("data"))
        .chain(exe.ancestors().skip(1).map(|dir| dir.join("data")))
        .find(|dir| dir.join(&key_file).is_file())
        .ok_or_else(|| format!("не нашёл {key_file} в папке data; укажи её через DATA_DIR"))
}

impl Client {
    fn upload(&self, path: &str) -> Result<String, String> {
        let sent = relay::upload(&relay::http(), &self.server, &self.key, Path::new(path))?;
        sent["file_id"].as_str().map(String::from).ok_or_else(|| "в ответе нет file_id".to_string())
    }

    fn call(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value, String> {
        let req = self.http.request(method, &format!("{}{path}", self.server)).set("X-Api-Key", &self.key);
        let res = match body {
            Some(body) => req.set("Content-Type", "application/json").send_string(&body.to_string()),
            None => req.call(),
        };
        // Not into_string(): it refuses bodies over 10 MB.
        match res {
            Ok(r) => serde_json::from_reader(r.into_reader()).map_err(|e| e.to_string()),
            Err(ureq::Error::Status(code, r)) => {
                Err(format!("ошибка {code}: {}", r.into_string().unwrap_or_default()))
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> Result<(String, Cmd), String> {
        parse_args(&line.split_whitespace().map(String::from).collect::<Vec<_>>())
    }

    #[test]
    fn logs_of_split_parts_do_not_collide() {
        assert_eq!(local_name("job.log", "68744ee6", true), "job-68744ee6.log");
        assert_eq!(local_name("job.log", "68744ee6", false), "job.log");
        assert_eq!(local_name("frame_0001.png", "68744ee6", true), "frame_0001.png");
    }

    #[test]
    fn commands_are_parsed() {
        assert_eq!(parse("--as server watch"), Ok(("server".into(), Cmd::Watch { channels: vec![], all: false })));
        let seen = Cmd::Watch { channels: vec!["ферма".into(), "пульс".into()], all: false };
        assert_eq!(parse("--as server watch --channel ферма --channel пульс"), Ok(("server".into(), seen)));
        assert_eq!(parse("--as server watch --all"), Ok(("server".into(), Cmd::Watch { channels: vec![], all: true })));
        assert!(parse("--as server watch --all --channel ферма").is_err());
        assert!(parse("--as server send --channel a --channel b").is_err());
        let send = Cmd::Send { to: Some("dell".into()), channel: None, secret: true, file: None };
        assert_eq!(parse("--as server send --to dell --secret"), Ok(("server".into(), send)));
        assert_eq!(parse("--as server secret ab-1"), Ok(("server".into(), Cmd::Secret { id: "ab-1".into() })));
        let job = Cmd::Job { title: "t".into(), role: "r".into(), file: Some("a.zip".into()), payload: None, parts: vec![], retries: 0 };
        assert_eq!(parse("--as x job --title t --role r --file a.zip"), Ok(("x".into(), job)));
        let split = Cmd::Job { title: "t".into(), role: "r".into(), file: None, payload: None, parts: vec![(21, 50), (51, 60)], retries: 2 };
        assert_eq!(parse("--as x job --title t --role r --split 21-60 --by 30 --retries 2"), Ok(("x".into(), split)));
        assert_eq!(parse("--as x cancel a"), Ok(("x".into(), Cmd::Cancel { ids: vec!["a".into()] })));
        let fetch = Cmd::Fetch { dir: "out".into(), ids: vec!["a".into()], flat: true };
        assert_eq!(parse("--as x fetch out a --flat"), Ok(("x".into(), fetch)));
        assert_eq!(parse("--as x wait a b"), Ok(("x".into(), Cmd::Wait { ids: vec!["a".into(), "b".into()] })));
        assert_eq!(parse("--as x delete f g"), Ok(("x".into(), Cmd::Delete { ids: vec!["f".into(), "g".into()] })));
        assert!(parse("--as x delete").is_err());
        assert_eq!(parse("--as x get f"), Ok(("x".into(), Cmd::Get { id: "f".into(), to: None })));
        assert_eq!(parse("--as x export b.json"), Ok(("x".into(), Cmd::Export { path: "b.json".into() })));
        assert_eq!(parse("--as x import b.json"), Ok(("x".into(), Cmd::Import { path: "b.json".into(), force: false })));
        assert_eq!(parse("--as x import b.json --force"), Ok(("x".into(), Cmd::Import { path: "b.json".into(), force: true })));
    }

    #[test]
    fn mistakes_are_refused() {
        // A secret or a flag in the wrong place must not turn into a public message.
        for line in ["watch", "--as server", "--as server send --secret", "--as server send --too dell",
            "--as server send --to", "--as ../x watch", "--as server watch --to dell", "--as server send hello",
            "--as x put a --to dell", "--as x cancel", "--as x fetch out",
            "--as x job --title t --role r --split 1-10", "--as x job --title t --role r --split 5-1 --by 2",
            "--as x job --title t --role r --split 1-1000 --by 1", "--as x job --title t --role r --split 1-5 --by 0", "--as x job --title t", "--as x job --role r", "--as x wait", "--as x get",
            "--as x export", "--as x import", "--as x export a --force", "--as x watch --force"]
        {
            assert!(parse(line).is_err(), "{line}");
        }
    }

    #[test]
    fn a_worker_must_be_online_and_have_the_role() {
        let agents = json!([{ "online": false, "role": "calc" }, { "online": true, "role": "blender" }]);
        assert!(has_worker(&agents, "blender"));
        assert!(!has_worker(&agents, "calc"));
        let many = json!([{ "online": true, "role": "blender,calc" }]);
        assert!(has_worker(&many, "calc") && !has_worker(&many, "cal"));
    }

    #[test]
    fn only_personal_messages_without_author() {
        let all = json!([
            { "id": "1", "author": "dell", "text": "всем" },
            { "id": "2", "author": "fake", "from": "dell", "to": "Server", "text": "лично", "channel": "общий" },
            { "id": "3", "author": "dell", "to": "Andrey", "text": "не нам" },
        ]);
        let mine = for_me(&all, "server", &[], false);
        assert_eq!(mine.len(), 1);
        assert_eq!(event(mine[0]), json!({ "id": "2", "from": "dell", "text": "лично", "channel": "общий" }));
    }

    #[test]
    fn shown_messages_are_remembered_across_channel_choices() {
        let all = json!([{ "id": "1", "channel": "ферма" }, { "id": "2", "to": "dell" }, { "id": "3", "channel": "пульс" }]);
        let seen: BTreeSet<String> = ["1", "gone"].map(String::from).into();
        // "1" was shown when "ферма" was watched; "3" never was; "gone" left the server.
        let now = remember(&seen, &all, &for_me(&all, "dell", &[], false));
        assert_eq!(now, ["1", "2"].map(String::from).into());
    }

    #[test]
    fn channels_come_only_when_asked() {
        let all = json!([
            // The server gives channel posts an author, but no verified `from`.
            { "id": "1", "author": "gravicad", "text": "в ферму", "channel": "ферма" },
            { "id": "2", "author": "dell", "text": "своя запись", "channel": "ферма" },
            { "id": "3", "author": "dell", "text": "сердцебиение", "channel": "пульс" },
            { "id": "4", "from": "gravicad", "to": "Dell", "text": "лично", "channel": "общий" },
        ]);
        assert_eq!(event(&all[0]), json!({ "id": "1", "author": "gravicad", "text": "в ферму", "channel": "ферма" }));
        // Without --channel only the personal one, exactly as before.
        let ids = |v: Vec<&Value>| v.iter().map(|m| id_of(m).to_string()).collect::<Vec<_>>();
        assert_eq!(ids(for_me(&all, "dell", &[], false)), ["4"]);
        // A named channel adds its posts, but not the watchers own.
        assert_eq!(ids(for_me(&all, "dell", &["ферма".to_string()], false)), ["1", "4"]);
        // Channel names ignore case, Cyrillic included.
        assert_eq!(ids(for_me(&all, "dell", &["Ферма".to_string()], false)), ["1", "4"]);
        // --all takes every channel; own posts stay out.
        assert_eq!(ids(for_me(&all, "dell", &[], true)), ["1", "4"]);
        // Somebody elses watcher sees its own personal mail and its own posts are theirs to skip.
        assert_eq!(ids(for_me(&all, "gravicad", &["ферма".to_string()], false)), ["2"]);
    }
}
