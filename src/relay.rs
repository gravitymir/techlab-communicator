//! File transfer through the server's relay (`/api/files`), shared by the
//! command-line binaries (`chat`, `agent`). Not part of the server itself.

use std::fs::File;
use std::path::Path;
use std::time::Duration;

use serde_json::Value;

/// A client for file bodies: no limit on the whole transfer, only on silence.
pub fn http() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(10))
        .timeout_read(Duration::from_secs(60))
        .timeout_write(Duration::from_secs(60))
        .build()
}

/// Upload a file; returns `{file_id, name, size}`.
pub fn upload(http: &ureq::Agent, server: &str, key: &str, path: &Path) -> Result<Value, String> {
    let fail = |e: std::io::Error| format!("{}: {e}", path.display());
    let file = File::open(path).map_err(fail)?;
    let info = file.metadata().map_err(fail)?;
    if !info.is_file() {
        return Err(format!("{}: это не файл", path.display()));
    }
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let sent = http
        .post(&format!("{server}/api/files?name={}", enc(&name)))
        .set("X-Api-Key", key)
        .set("Content-Length", &info.len().to_string())
        .send(file);
    read_json(sent)
}

/// `{id, name, size, created_ms}` of a stored file.
pub fn meta(http: &ureq::Agent, server: &str, key: &str, file_id: &str) -> Result<Value, String> {
    read_json(http.get(&format!("{server}/api/files/{}/meta", enc(file_id))).set("X-Api-Key", key).call())
}

/// Download a stored file to `path`, which appears only once it is complete.
pub fn download(http: &ureq::Agent, server: &str, key: &str, file_id: &str, path: &Path) -> Result<u64, String> {
    let res = http
        .get(&format!("{server}/api/files/{}", enc(file_id)))
        .set("X-Api-Key", key)
        .call()
        .map_err(explain)?;
    let expected: Option<u64> = res.header("Content-Length").and_then(|v| v.parse().ok());
    let mut part = path.as_os_str().to_owned();
    part.push(".part");
    let part = Path::new(&part);
    let copied = File::create(part)
        .and_then(|mut out| std::io::copy(&mut res.into_reader(), &mut out))
        .map_err(|e| e.to_string())
        .and_then(|size| match expected {
            Some(want) if want != size => Err(format!("файл оборвался: {size} из {want} байт")),
            _ => std::fs::rename(part, path).map(|_| size).map_err(|e| e.to_string()),
        });
    if copied.is_err() {
        let _ = std::fs::remove_file(part);
    }
    copied.map_err(|e| format!("{}: {e}", path.display()))
}

fn read_json(res: Result<ureq::Response, ureq::Error>) -> Result<Value, String> {
    serde_json::from_reader(res.map_err(explain)?.into_reader()).map_err(|e| e.to_string())
}

fn explain(e: ureq::Error) -> String {
    match e {
        ureq::Error::Status(code, r) => format!("ошибка {code}: {}", r.into_string().unwrap_or_default()),
        e => e.to_string(),
    }
}

/// Percent-encode a query value or path segment.
pub fn enc(s: &str) -> String {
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

/// Keep a stored file's name to a safe base name (no path parts, no illegal chars).
pub fn sanitize_name(name: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let s: String = base
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        .collect();
    // "..", "." and names Windows would silently trim are not file names.
    let s = s.trim().trim_end_matches('.').trim_end();
    if s.is_empty() { "file".to_string() } else { s.to_string() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_stay_inside_the_folder() {
        assert_eq!(sanitize_name("../../отчёт 1.json"), "отчёт 1.json");
        assert_eq!(sanitize_name("C:\\x\\a:b?.zip"), "ab.zip");
        assert_eq!(sanitize_name(".."), "file");
        assert_eq!(enc("a b/ж"), "a%20b%2F%D0%B6");
    }
}
