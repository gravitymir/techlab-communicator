//! What this machine agrees to do. A job names a kind of work and gives
//! parameters; the command itself is written here, on the machine, so nobody can
//! make it run something else by posting a job.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kind {
    /// Program and arguments, no shell. `{name}` is the job's parameter `name`;
    /// `{input}`, `{result}` and `{work}` are the job's input file and folders.
    pub run: Vec<String>,
    /// Name from `update.programs`: `{app}` in `run` is the folder with the current
    /// version of that program.
    #[serde(default)]
    pub app: Option<String>,
    /// Whose jobs to take: key owners, or "*" for anyone with a key.
    pub from: Vec<String>,
    /// Where to run it (default: the job's own temporary folder).
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Stop the job after this many minutes.
    #[serde(default = "default_limit")]
    pub limit_min: u64,
    /// How many jobs of this kind may run at once.
    #[serde(default = "one")]
    pub parallel: usize,
}

fn default_limit() -> u64 {
    60
}

fn one() -> usize {
    1
}

pub type Kinds = BTreeMap<String, Kind>;

/// The folders and input file of one job.
pub struct Places<'a> {
    pub input: Option<&'a Path>,
    pub result: &'a Path,
    pub work: &'a Path,
}

pub fn check(kinds: &Kinds) -> Result<(), String> {
    if kinds.is_empty() {
        return Err("в kinds нет ни одного вида работы".into());
    }
    for (name, kind) in kinds {
        let bad = |why: &str| Err(format!("вид «{name}»: {why}"));
        if name.is_empty() || !name.chars().all(|c| c.is_alphanumeric() || c == '-' || c == '_') {
            return bad("в названии можно только буквы, цифры, - и _");
        }
        match kind.run.first() {
            None => return bad("пустой run"),
            Some(program) if program.strip_prefix("{app}/").filter(|_| kind.app.is_some()).unwrap_or(program).contains('{') => return bad("программу задание выбирать не может"),
            _ => {}
        }
        if kind.from.is_empty() {
            return bad("пустой from: укажи, от кого брать задания");
        }
        if kind.parallel == 0 || kind.limit_min == 0 {
            return bad("parallel и limit_min должны быть больше нуля");
        }
    }
    Ok(())
}

impl Kind {
    /// The same kind of work with `{app}` filled in.
    pub fn with_app(&self, dir: &Path) -> Kind {
        let dir = dir.display().to_string();
        Kind { run: self.run.iter().map(|arg| arg.replace("{app}", &dir)).collect(), ..self.clone() }
    }

    /// `posted_by` is verified by the server and missing for a nameless key.
    pub fn accepts(&self, posted_by: Option<&str>) -> bool {
        self.from.iter().any(|f| f == "*" || posted_by.is_some_and(|p| p.to_lowercase() == f.to_lowercase()))
    }

    /// The arguments after the program for one job.
    pub fn args(&self, payload: &Value, places: &Places) -> Result<Vec<String>, String> {
        let mut out = Vec::new();
        for template in self.run.iter().skip(1) {
            // A list parameter standing alone becomes several arguments.
            if let Some(list) = sole_name(template).and_then(|n| payload[n].as_array()) {
                for item in list {
                    out.push(scalar(item).ok_or_else(|| format!("в списке {template} можно только строки и числа"))?);
                }
                continue;
            }
            out.push(fill(template, payload, places)?);
        }
        Ok(out)
    }
}

fn is_name(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// `name` if the whole template is `{name}`.
fn sole_name(template: &str) -> Option<&str> {
    template.strip_prefix('{')?.strip_suffix('}').filter(|n| is_name(n))
}

fn scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.contains('\0') => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn fill(template: &str, payload: &Value, places: &Places) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        let Some(len) = rest[start..].find('}') else { break };
        let name = &rest[start + 1..start + len];
        out.push_str(&rest[..start]);
        if is_name(name) {
            out.push_str(&value(name, sole_name(template).is_some(), payload, places)?);
        } else {
            out.push_str(&rest[start..=start + len]);
        }
        rest = &rest[start + len + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn value(name: &str, alone: bool, payload: &Value, places: &Places) -> Result<String, String> {
    let path = |p: &Path| Ok(p.display().to_string());
    match name {
        "input" => return places.input.map_or(Err("заданию нужен входной файл".into()), path),
        "result" => return path(places.result),
        "work" => return path(places.work),
        _ => {}
    }
    let v = scalar(&payload[name]).ok_or_else(|| format!("в задании нет параметра {name}"))?;
    // A parameter must not turn into an option of the program, and one that is
    // part of a path must not lead somewhere else.
    if v.starts_with('-') && v.parse::<f64>().is_err() {
        return Err(format!("параметр {name} не может начинаться с «-»"));
    }
    if !alone && (v.contains(['/', '\\', ':']) || v.contains("..")) {
        return Err(format!("в параметре {name} недопустимые знаки"));
    }
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn args(run: &[&str], payload: Value) -> Result<Vec<String>, String> {
        let kind = Kind {
            run: std::iter::once("prog").chain(run.iter().copied()).map(String::from).collect(),
            app: None,
            from: vec!["gravicad".into()],
            dir: None,
            limit_min: 1,
            parallel: 1,
        };
        kind.args(&payload, &Places { input: None, result: Path::new("R"), work: Path::new("W") })
    }

    #[test]
    fn parameters_fill_the_command() {
        let p = json!({ "first": 1, "last": "10", "scene": "moon", "extra": ["--fps", 24], "neg": -3 });
        assert_eq!(args(&["--range", "{first}-{last}", "{result}"], p.clone()).unwrap(), ["--range", "1-10", "R"]);
        assert_eq!(args(&["scenes/{scene}.py", "--", "{extra}"], p.clone()).unwrap(), ["scenes/moon.py", "--", "--fps", "24"]);
        assert_eq!(args(&["{neg}", "{\"a\":1}"], p).unwrap(), ["-3", "{\"a\":1}"]);
    }

    #[test]
    fn parameters_cannot_escape() {
        for (template, payload) in [
            ("{x}", json!({ "x": "--delete" })),
            ("scenes/{x}.py", json!({ "x": "../../evil" })),
            ("scenes/{x}.py", json!({ "x": "C:\\evil" })),
            ("{x}", json!({ "x": { "a": 1 } })),
            ("{x}", Value::Null),
            ("{input}", json!({ "input": "C:\\secret" })),
        ] {
            assert!(args(&[template], payload.clone()).is_err(), "{template} {payload}");
        }
        // A value is inserted as is: placeholders inside it are not expanded.
        assert_eq!(args(&["{x}"], json!({ "x": "{result}" })).unwrap(), ["{result}"]);
    }

    #[test]
    fn app_is_filled_in_before_the_parameters() {
        let kinds = |app: &str| -> Kinds {
            serde_json::from_str(&format!(r#"{{"x":{{"run":["{{app}}/p.exe","{{app}}/q.exe","{{v}}"],{app}"from":["*"]}}}}"#)).unwrap()
        };
        assert!(check(&kinds("")).is_err());
        let kinds = kinds(r#""app":"prog","#);
        check(&kinds).unwrap();
        let kind = kinds["x"].with_app(Path::new("D"));
        assert_eq!(kind.run[0], "D/p.exe");
        let places = Places { input: None, result: Path::new("R"), work: Path::new("W") };
        assert_eq!(kind.args(&json!({ "v": "{app}" }), &places).unwrap(), ["D/q.exe", "{app}"]);
    }

    #[test]
    fn only_listed_posters_are_accepted() {
        let kind = |from: &str| Kind { run: vec!["p".into()], app: None, from: vec![from.into()], dir: None, limit_min: 1, parallel: 1 };
        assert!(kind("GraviCAD").accepts(Some("gravicad")));
        assert!(!kind("gravicad").accepts(Some("dell")));
        assert!(!kind("gravicad").accepts(None));
        assert!(kind("*").accepts(None));
    }
}
