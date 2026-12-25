//! Keeping the agent itself up to date. When `agent.json` has an `update`
//! section, the idle agent looks at the repository named there, builds the new
//! version on this machine and swaps the program file. Nothing is downloaded
//! ready-made, and nobody can trigger or redirect this from the job board.
//!
//! The restart is done by `run-agent.cmd` (see service.rs). It also goes back to
//! the previous program if the new one exits before it reaches the server.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde::Deserialize;

/// Exit code that tells `run-agent.cmd` "the program file was replaced".
pub const EXIT_UPDATED: i32 = 75;
/// Set by `run-agent.cmd`: someone will start us again.
pub const LOOP_VAR: &str = "TECHLAB_AGENT_LOOP";
/// The commit this program was built from; unknown for a build made by hand.
pub const COMMIT: Option<&str> = option_env!("TECHLAB_COMMIT");

const BRANCH: &str = "master";
/// What the agent is built from. Other changes in the repository don't matter here.
const SOURCES: [&str; 4] = ["src/bin/agent", "src/relay.rs", "Cargo.toml", "Cargo.lock"];
const AFTER_FAILURE: Duration = Duration::from_secs(60 * 60);
const GIT_LIMIT: Duration = Duration::from_secs(2 * 60);
const BUILD_LIMIT: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Git address to build from. Whoever can push there decides what runs here.
    pub repo: String,
    #[serde(default = "default_every")]
    pub every_min: u64,
    /// For git and cargo, which don't use the Windows proxy settings.
    #[serde(default)]
    pub proxy: Option<String>,
}

fn default_every() -> u64 {
    30
}

/// `0.1.0+e1d64cf`, shown on the farm panel.
pub fn version() -> String {
    let short = COMMIT.and_then(|c| c.get(..7)).map(|c| format!("+{c}")).unwrap_or_default();
    format!("{}{short}", env!("CARGO_PKG_VERSION"))
}

/// The files next to the program that take part in an update.
pub struct Files {
    pub exe: PathBuf,
    /// The previous program.
    pub old: PathBuf,
    /// The commit being tried; exists until the new program reaches the server.
    pub trial: PathBuf,
    /// The commit that didn't work here.
    pub bad: PathBuf,
}

impl Files {
    pub fn of(exe: &Path) -> Files {
        Files {
            exe: exe.to_path_buf(),
            old: exe.with_extension("old.exe"),
            trial: exe.with_extension("trial"),
            bad: exe.with_extension("bad"),
        }
    }
}

/// The program works: it started, read its settings and reached the server.
pub fn confirm() {
    let Ok(exe) = std::env::current_exe() else { return };
    let files = Files::of(&exe);
    if files.trial.exists() {
        let _ = std::fs::remove_file(&files.trial);
        let _ = std::fs::remove_file(&files.bad);
        println!("обновление прошло, версия {}", version());
    }
}

pub struct Updater {
    settings: Settings,
    config: PathBuf,
    files: Files,
    /// Our own clone and build folder.
    dir: PathBuf,
    next: Instant,
}

impl Updater {
    pub fn new(settings: Settings, config: &Path) -> Result<Updater, String> {
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let dir = exe.with_file_name("update");
        Ok(Updater { settings, config: config.to_path_buf(), files: Files::of(&exe), dir, next: Instant::now() })
    }

    /// Are the tools here?
    pub fn check(&self) -> Result<(), String> {
        if self.settings.repo.trim().is_empty() || self.settings.repo.starts_with('-') || self.settings.every_min == 0 {
            return Err("update: нужен адрес repo, а every_min больше нуля".into());
        }
        for tool in ["git", "cargo"] {
            let out = Command::new(tool).arg("--version").stdin(Stdio::null()).output();
            if !out.is_ok_and(|o| o.status.success()) {
                return Err(format!("update: не запускается {tool}"));
            }
        }
        Ok(())
    }

    /// Call when no job is running. True: the program file is new, exit with EXIT_UPDATED.
    pub fn due(&mut self) -> bool {
        if Instant::now() < self.next {
            return false;
        }
        let result = self.update();
        let pause = match &result {
            Ok(_) => Duration::from_secs(self.settings.every_min.saturating_mul(60)),
            Err(e) => {
                eprintln!("обновление не удалось: {e}");
                AFTER_FAILURE
            }
        };
        self.next = Instant::now() + pause;
        result.unwrap_or(false)
    }

    fn update(&self) -> Result<bool, String> {
        let repo = self.dir.join("repo");
        std::fs::create_dir_all(&self.dir).map_err(|e| format!("{}: {e}", self.dir.display()))?;
        if !repo.join(".git").exists() {
            self.git(&self.dir, &["clone", "--quiet", "--no-checkout", "--", &self.settings.repo, "repo"])?;
        }
        // The address may have been changed in agent.json.
        self.git(&repo, &["remote", "set-url", "origin", &self.settings.repo])?;
        self.git(&repo, &["fetch", "--quiet", "origin", &format!("+refs/heads/{BRANCH}:refs/remotes/origin/{BRANCH}")])?;
        let target = self.git(&repo, &["rev-parse", &format!("refs/remotes/origin/{BRANCH}")])?;
        if std::fs::read_to_string(&self.files.bad).is_ok_and(|bad| bad.trim() == target) {
            return Ok(false);
        }
        if let Some(current) = COMMIT {
            if current == target {
                return Ok(false);
            }
            // Only forward: a rewritten history needs a person to look at it.
            self.git(&repo, &["merge-base", "--is-ancestor", current, &target])
                .map_err(|_| format!("{} не продолжает {}: обнови вручную", short(&target), short(current)))?;
            let changed = self.git(&repo, &[&["diff", "--name-only", current, &target, "--"], &SOURCES[..]].concat())?;
            if changed.is_empty() {
                return Ok(false);
            }
        }
        println!("обновление: {} → {}, собираю", version(), short(&target));
        self.git(&repo, &["checkout", "--quiet", "--force", "--detach", &target])?;
        let mut build = Command::new("cargo");
        build.args(["build", "--release", "--locked", "--bin", "agent", "--target-dir"]).arg(self.dir.join("target"));
        build.current_dir(&repo).env("TECHLAB_COMMIT", &target);
        self.run(build, "cargo build", BUILD_LIMIT)?;

        let built = self.dir.join("target/release").join(format!("agent{}", std::env::consts::EXE_SUFFIX));
        // The new version must understand our settings and reach the server.
        let mut check = Command::new(&built);
        check.arg("check").arg("--config").arg(&self.config);
        self.run(check, "agent check новой версии", GIT_LIMIT)?;
        self.swap(&built, &target)?;
        println!("новая версия на месте, перезапускаюсь");
        Ok(true)
    }

    /// Put `built` in place of the running program, keeping the old one.
    fn swap(&self, built: &Path, commit: &str) -> Result<(), String> {
        let Files { exe, old, trial, .. } = &self.files;
        let fail = |what: &str, e: std::io::Error| format!("{what}: {e}");
        let new = exe.with_extension("new.exe");
        std::fs::copy(built, &new).map_err(|e| fail("копия новой версии", e))?;
        if old.exists() {
            std::fs::remove_file(old).map_err(|e| fail("прошлая версия", e))?;
        }
        std::fs::write(trial, commit).map_err(|e| fail("отметка о пробе", e))?;
        // A running program can't be overwritten on Windows, but can be renamed.
        let swapped = std::fs::rename(exe, old).and_then(|_| {
            std::fs::rename(&new, exe).inspect_err(|_| {
                let _ = std::fs::rename(old, exe);
            })
        });
        swapped.map_err(|e| {
            let _ = std::fs::remove_file(trial);
            fail("замена программы", e)
        })
    }

    fn git(&self, dir: &Path, args: &[&str]) -> Result<String, String> {
        let mut command = Command::new("git");
        command.args(args).current_dir(dir).env("GIT_TERMINAL_PROMPT", "0");
        self.run(command, &format!("git {}", args[0]), GIT_LIMIT)
    }

    /// Run to the end and return the output; the full log stays in update/last.log.
    fn run(&self, mut command: Command, what: &str, limit: Duration) -> Result<String, String> {
        if let Some(proxy) = &self.settings.proxy {
            command.env("HTTPS_PROXY", proxy).env("HTTP_PROXY", proxy);
            // The check of the new version talks to the server on the local network.
            command.env("NO_PROXY", "localhost,127.0.0.1,192.168.0.0/16");
        }
        let path = self.dir.join("last.log");
        let log = File::create(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let log_too = log.try_clone().map_err(|e| e.to_string())?;
        command.stdin(Stdio::null()).stdout(log).stderr(log_too);
        crate::lower_priority(&mut command);
        let mut child = command.spawn().map_err(|e| format!("{what}: {e}"))?;
        let started = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().map_err(|e| e.to_string())? {
                break status;
            }
            if started.elapsed() > limit {
                crate::kill_tree(&mut child);
                return Err(format!("{what}: дольше {} мин", limit.as_secs() / 60));
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        let (output, _) = crate::log_tail(&path);
        if status.success() {
            Ok(output.trim().to_string())
        } else {
            Err(format!("{what}: код {}\n{}", status.code().unwrap_or(-1), output.trim()))
        }
    }
}

fn short(commit: &str) -> &str {
    commit.get(..7).unwrap_or(commit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swap_keeps_the_old_program() {
        let dir = std::env::temp_dir().join(format!("techlab-update-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (exe, built) = (dir.join("agent.exe"), dir.join("built.exe"));
        std::fs::write(&exe, "one").unwrap();
        std::fs::write(&built, "two").unwrap();
        let updater = Updater {
            settings: Settings { repo: "r".into(), every_min: 1, proxy: None },
            config: dir.join("agent.json"),
            files: Files::of(&exe),
            dir: dir.clone(),
            next: Instant::now(),
        };
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
        updater.swap(&built, "abc").unwrap();
        assert_eq!((read("agent.exe"), read("agent.old.exe"), read("agent.trial")), ("two".into(), "one".into(), "abc".into()));
        // Again, over the leftovers of the first time.
        std::fs::write(&built, "three").unwrap();
        updater.swap(&built, "def").unwrap();
        assert_eq!((read("agent.exe"), read("agent.old.exe")), ("three".into(), "two".into()));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
