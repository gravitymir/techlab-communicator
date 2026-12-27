//! Programs that do the jobs, built on this machine from their repositories and
//! kept up to date (`update.programs` in `agent.json`):
//!
//! ```json
//! "gravicad": {
//!   "repo": "https://github.com/gravitymir/GraviCAD",
//!   "build": [["--release", "--manifest-path", "tests/stress/Cargo.toml"], ["--bin", "zerocad"]],
//!   "files": ["release/stress.exe", "debug/zerocad.exe"]
//! }
//! ```
//!
//! Every version gets a folder of its own, and the `current` file names the one in
//! use. It changes only when everything was built, so a job never sees half of an
//! update, and a version that doesn't build changes nothing.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

use crate::update::{self, Repo, short};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Git address to build from. Whoever can push there decides what runs here.
    pub repo: String,
    /// Arguments of `cargo build --locked`, one list per run.
    #[serde(default = "release")]
    pub build: Vec<Vec<String>>,
    /// What to take from the build folder.
    pub files: Vec<String>,
    /// Build only when these paths change (default: any change).
    #[serde(default)]
    pub sources: Vec<String>,
}

fn release() -> Vec<Vec<String>> {
    vec![vec!["--release".into()]]
}

pub struct Program {
    pub name: String,
    pub repo: Repo,
    settings: Settings,
}

/// A version that is ready to run.
pub struct Version {
    pub commit: String,
    pub dir: PathBuf,
}

/// Where everything of one program lives.
pub fn dir(name: &str) -> Result<PathBuf, String> {
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        return Err(format!("программа «{name}»: в названии можно только латинские буквы, цифры, - и _"));
    }
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    // Short, because Windows paths have a limit and cargo makes long ones.
    Ok(exe.with_file_name("programs").join(name))
}

/// The version in use, if there is one.
pub fn current(dir: &Path) -> Option<Version> {
    let commit = std::fs::read_to_string(dir.join("current")).ok()?.trim().to_string();
    let folder = dir.join(&commit);
    (is_commit(&commit) && folder.is_dir()).then_some(Version { commit, dir: folder })
}

fn is_commit(name: &str) -> bool {
    name.len() >= 40 && name.chars().all(|c| c.is_ascii_hexdigit())
}

impl Program {
    pub fn new(name: &str, settings: Settings, proxy: Option<String>) -> Result<Program, String> {
        if settings.files.is_empty() || settings.build.is_empty() {
            return Err(format!("программа «{name}»: нужны build и files"));
        }
        let repo = Repo { url: settings.repo.clone(), dir: dir(name)?, proxy };
        Ok(Program { name: name.to_string(), repo, settings })
    }

    /// Build the newest version if it isn't the one in use.
    pub fn update(&self) -> Result<(), String> {
        let target = self.repo.fetch()?;
        let old = current(&self.repo.dir);
        if let Some(old) = &old {
            let sources: Vec<&str> = self.settings.sources.iter().map(String::as_str).collect();
            if !self.repo.changed(&old.commit, &target, &sources)? {
                return Ok(());
            }
        }
        let from = old.as_ref().map_or("нет", |v| short(&v.commit));
        println!("{}: {from} → {}, собираю", self.name, short(&target));
        let built = self.build(&target).and_then(|_| self.keep(&target));
        if built.is_err() {
            // The program in use may read files from this checkout (test data).
            if let Some(old) = &old {
                self.repo.checkout(&old.commit)?;
            }
        }
        built?;
        println!("{}: готова версия {}", self.name, short(&target));
        self.clean(&target, old.map(|v| v.commit));
        Ok(())
    }

    fn build(&self, commit: &str) -> Result<(), String> {
        self.repo.checkout(commit)?;
        for args in &self.settings.build {
            let mut build = Command::new("cargo");
            build.args(["build", "--locked", "--target-dir"]).arg(self.repo.dir.join("target")).args(args);
            build.current_dir(self.repo.dir.join("repo"));
            self.repo.run(build, "cargo build", update::BUILD_LIMIT)?;
        }
        Ok(())
    }

    /// Copy the built files to the version's folder and make it the current one.
    fn keep(&self, commit: &str) -> Result<(), String> {
        let folder = self.repo.dir.join(commit);
        std::fs::create_dir_all(&folder).map_err(|e| format!("{}: {e}", folder.display()))?;
        for file in &self.settings.files {
            let from = self.repo.dir.join("target").join(file);
            let name = from.file_name().ok_or_else(|| format!("files: {file} — не файл"))?;
            std::fs::copy(&from, folder.join(name)).map_err(|e| format!("{}: {e}", from.display()))?;
        }
        let (new, current) = (self.repo.dir.join("current.new"), self.repo.dir.join("current"));
        std::fs::write(&new, commit)
            .and_then(|_| std::fs::rename(&new, &current))
            .map_err(|e| format!("{}: {e}", current.display()))
    }

    /// Keep the current and the previous version, best effort.
    fn clean(&self, new: &str, old: Option<String>) {
        for entry in std::fs::read_dir(&self.repo.dir).into_iter().flatten().flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if is_commit(&name) && name != new && Some(&name) != old.as_ref() {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_replace_each_other() {
        let dir = std::env::temp_dir().join(format!("techlab-programs-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("target/release")).unwrap();
        let settings: Settings = serde_json::from_str(r#"{"repo":"r","files":["release/p.exe"]}"#).unwrap();
        let program = Program {
            name: "p".into(),
            repo: Repo { url: "r".into(), dir: dir.clone(), proxy: None },
            settings,
        };
        assert!(current(&dir).is_none());
        // Nothing was built: no version appears.
        let commits = ["a", "b", "c"].map(|c| c.repeat(40));
        assert!(program.keep(&commits[0]).is_err() && current(&dir).is_none());
        let mut old = None;
        for commit in &commits {
            std::fs::write(dir.join("target/release/p.exe"), commit).unwrap();
            program.keep(commit).unwrap();
            program.clean(commit, old.replace(commit.clone()));
            let version = current(&dir).unwrap();
            assert_eq!(&version.commit, commit);
            assert_eq!(&std::fs::read_to_string(version.dir.join("p.exe")).unwrap(), commit);
        }
        let left = commits.map(|c| dir.join(c).exists());
        assert_eq!(left, [false, true, true]);
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(super::dir("../x").is_err());
    }
}
