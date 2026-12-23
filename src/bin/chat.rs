//! The communicator from the command line, for Claude sessions and scripts:
//! wait for personal messages, send messages, read one-time secrets.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use serde_json::{json, Map, Value};

const USAGE: &str = "\
Коммуникатор из командной строки.

  chat --as <имя> watch                                   ждать личные сообщения, по строке JSON на каждое
  chat --as <имя> send [--to <кому>] [--channel <канал>] [--secret]
                                                          отправить текст из stdin (без --to увидят все)
  chat --as <имя> secret <id>                             прочитать одноразовый секрет (второй раз не выйдет)

Ключ берётся из <имя>-key.txt в папке data сервера: DATA_DIR, иначе ./data, иначе data
рядом с программой или выше. Адрес сервера: SERVER (по умолчанию http://localhost:4000).
Показанные сообщения запоминаются в <имя>-seen.json, поэтому перезапуск watch ничего
не теряет и не повторяет.
";

const POLL: Duration = Duration::from_secs(2);
/// Failed polls in a row before watch reports it: longer than a quick restart.
const FAILURES_TO_REPORT: u32 = 5;

#[derive(Debug, PartialEq)]
enum Cmd {
    Watch,
    Send { to: Option<String>, channel: Option<String>, secret: bool },
    Secret { id: String },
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
    let (mut name, mut to, mut channel, mut secret) = (None, None, None, false);
    let mut words: Vec<&str> = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        let mut value = || it.next().cloned().ok_or_else(|| format!("после {arg} нужно значение"));
        match arg.as_str() {
            "--as" => name = Some(value()?),
            "--to" => to = Some(value()?),
            "--channel" => channel = Some(value()?),
            "--secret" => secret = true,
            flag if flag.starts_with("--") => return Err(format!("неизвестный параметр {flag}")),
            word => words.push(word),
        }
    }
    let name = name.ok_or("нужно имя владельца ключа: --as <имя>")?;
    // The name becomes part of file names.
    if name.is_empty() || name.contains(['/', '\\', ':']) || name.contains("..") {
        return Err(format!("плохое имя: {name}"));
    }
    let send_flags = to.is_some() || channel.is_some() || secret;
    let cmd = match words.as_slice() {
        ["send"] if secret && to.is_none() => return Err("секрету нужен получатель: --to <кому>".into()),
        ["send"] => Cmd::Send { to, channel, secret },
        // Don't silently drop a misplaced flag.
        ["watch"] | ["secret", _] if send_flags => return Err("--to, --channel и --secret только для send".into()),
        ["watch"] => Cmd::Watch,
        ["secret", id] => Cmd::Secret { id: id.to_string() },
        [] => return Err("нужна команда: watch, send или secret".into()),
        other => return Err(format!("непонятная команда: {}", other.join(" "))),
    };
    Ok((name, cmd))
}

fn run(name: &str, cmd: Cmd) -> Result<(), String> {
    let data = find_data_dir(name)?;
    let key_path = data.join(format!("{name}-key.txt"));
    let key = std::fs::read_to_string(&key_path).map_err(|e| format!("{}: {e}", key_path.display()))?;
    let server = std::env::var("SERVER").unwrap_or_else(|_| "http://localhost:4000".to_string());
    let client = Client {
        http: ureq::AgentBuilder::new().timeout(Duration::from_secs(10)).build(),
        server: server.trim().trim_end_matches('/').to_string(),
        key: key.trim().to_string(),
    };
    match cmd {
        Cmd::Watch => watch(&client, name, &data.join(format!("{name}-seen.json"))),
        Cmd::Send { to, channel, secret } => {
            let mut bytes = Vec::new();
            std::io::stdin().read_to_end(&mut bytes).map_err(|e| e.to_string())?;
            let text = String::from_utf8(bytes).map_err(|_| "текст в stdin должен быть в UTF-8".to_string())?;
            let text = text.trim_start_matches('\u{feff}');
            let part = if secret { "secret" } else { "text" };
            let body = json!({ "author": name, "to": to, "channel": channel, part: text });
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
    }
}

/// Print every new message addressed to `name`, one JSON object per line.
/// Only returns when nobody reads the output any more.
fn watch(client: &Client, name: &str, seen_path: &Path) -> Result<(), String> {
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
                let mine = addressed_to(&messages, name);
                let fresh: Vec<&&Value> = mine.iter().filter(|m| !seen.contains(id_of(m))).collect();
                if !fresh.is_empty() {
                    for m in fresh {
                        emit(&event(m))?;
                    }
                    seen = mine.iter().map(|m| id_of(m).to_string()).collect();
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

fn addressed_to<'a>(messages: &'a Value, name: &str) -> Vec<&'a Value> {
    let name = name.to_lowercase();
    messages
        .as_array()
        .into_iter()
        .flatten()
        .filter(|m| m["to"].as_str().is_some_and(|to| to.to_lowercase() == name))
        .collect()
}

/// What a watcher needs to know. `from` is verified by the server; `author` is
/// left out because a bot can write anything there.
fn event(message: &Value) -> Value {
    let mut out = Map::new();
    for field in ["id", "from", "channel", "text", "secret"] {
        if let Some(value) = message.get(field).filter(|v| !v.is_null()) {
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
    fn commands_are_parsed() {
        assert_eq!(parse("--as server watch"), Ok(("server".into(), Cmd::Watch)));
        let send = Cmd::Send { to: Some("dell".into()), channel: None, secret: true };
        assert_eq!(parse("--as server send --to dell --secret"), Ok(("server".into(), send)));
        assert_eq!(parse("--as server secret ab-1"), Ok(("server".into(), Cmd::Secret { id: "ab-1".into() })));
    }

    #[test]
    fn mistakes_are_refused() {
        // A secret or a flag in the wrong place must not turn into a public message.
        for line in ["watch", "--as server", "--as server send --secret", "--as server send --too dell",
            "--as server send --to", "--as ../x watch", "--as server watch --to dell", "--as server send hello"]
        {
            assert!(parse(line).is_err(), "{line}");
        }
    }

    #[test]
    fn only_personal_messages_without_author() {
        let all = json!([
            { "id": "1", "author": "dell", "text": "всем" },
            { "id": "2", "author": "fake", "from": "dell", "to": "Server", "text": "лично", "channel": "общий" },
            { "id": "3", "author": "dell", "to": "Andrey", "text": "не нам" },
        ]);
        let mine = addressed_to(&all, "server");
        assert_eq!(mine.len(), 1);
        assert_eq!(event(mine[0]), json!({ "id": "2", "from": "dell", "text": "лично", "channel": "общий" }));
    }
}
