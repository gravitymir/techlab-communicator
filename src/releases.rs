//! Announces new versions: watches the master branches of the repositories listed
//! in data/repos.json and posts to the farm channel when one of them moves, so
//! nobody has to remember to write about a push.
//!
//! `repos.json`: `[{"name": "GraviCAD", "url": "https://github.com/…"}]`, re-read on
//! every round. Each repository gets a bare, history-only copy in data/repos/<name>,
//! where the ref `ANNOUNCED` remembers what was already announced.

use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;

use crate::state::{load_json, make_message, AppState, FARM_CHANNEL};

/// Unless overridden by REPO_POLL_SECS (0 turns the announcements off).
pub const DEFAULT_POLL_SECS: u64 = 60;

/// Commit titles listed in one announcement.
const TITLES: usize = 5;

const HEAD: &str = "refs/remotes/origin/head";
const ANNOUNCED: &str = "refs/techlab/announced";

#[derive(Clone, Debug, Deserialize)]
struct Repo {
    name: String,
    url: String,
    #[serde(default = "master")]
    branch: String,
}

fn master() -> String {
    "master".to_string()
}

pub async fn run(state: Arc<AppState>, every: Duration) {
    // Repositories that failed last time: a long outage is one line in the log.
    let mut failing: Vec<String> = Vec::new();
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let repos: Vec<Repo> = load_json(&state.data_dir.join("repos.json"));
        for repo in repos {
            let was_failing = failing.contains(&repo.name);
            match check(&state, &repo).await {
                Ok(()) if was_failing => {
                    println!("releases: {} is reachable again", repo.name);
                    failing.retain(|n| *n != repo.name);
                }
                Err(e) if !was_failing => {
                    eprintln!("warn: releases: {}: {e}", repo.name);
                    failing.push(repo.name);
                }
                _ => {}
            }
        }
    }
}

async fn check(state: &AppState, repo: &Repo) -> Result<(), String> {
    // The name becomes a folder.
    if repo.name.is_empty() || repo.name.contains(['/', '\\', ':']) || repo.name.contains("..") {
        return Err("плохое имя".to_string());
    }
    let dir = state.data_dir.join("repos").join(&repo.name);
    if let Some(text) = news(&dir, repo).await? {
        state.record(make_message("github", &text, "api", FARM_CHANNEL));
        // Only now: a crash in between repeats the announcement rather than losing it.
        git(&dir, &["update-ref", ANNOUNCED, HEAD]).await?;
    }
    Ok(())
}

/// Fetch and describe what is new. The first look at a repository only remembers it.
async fn news(dir: &Path, repo: &Repo) -> Result<Option<String>, String> {
    if !dir.join("HEAD").exists() {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        git(dir, &["init", "--quiet", "--bare"]).await?;
    }
    let branch = format!("+refs/heads/{}:{HEAD}", repo.branch);
    git(dir, &["fetch", "--quiet", "--no-tags", "--filter=tree:0", "--", &repo.url, &branch]).await?;
    let head = git(dir, &["rev-parse", HEAD]).await?;
    let Ok(old) = git(dir, &["rev-parse", "--verify", "--quiet", ANNOUNCED]).await else {
        git(dir, &["update-ref", ANNOUNCED, HEAD]).await?;
        return Ok(None);
    };
    if head == old {
        return Ok(None);
    }
    let log = git(dir, &["log", "--format=%h %s", &format!("{ANNOUNCED}..{HEAD}")]).await?;
    let short = git(dir, &["log", "-1", "--format=%h", HEAD]).await?;
    Ok(Some(announcement(&repo.name, &short, &log)))
}

/// `log`: new commits as "<hash> <title>", newest first; empty if the branch went back.
fn announcement(name: &str, head: &str, log: &str) -> String {
    let commits: Vec<&str> = log.lines().collect();
    match commits.as_slice() {
        [] => format!("Ветка {name} возвращена на {head}"),
        [one] => format!("Новая версия {name} {one}"),
        many => {
            let mut text = format!("Новая версия {name} {head}, коммитов: {}", many.len());
            for line in many.iter().take(TITLES) {
                text += &format!("\n{line}");
            }
            if many.len() > TITLES {
                text += &format!("\n… и ещё {}", many.len() - TITLES);
            }
            text
        }
    }
}

async fn git(dir: &Path, args: &[&str]) -> Result<String, String> {
    let child = tokio::process::Command::new("git")
        // Public repositories only: never ask anyone for a password.
        .args(["-c", "credential.helper="])
        .args(args)
        .current_dir(dir)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(Duration::from_secs(60), child)
        .await
        .map_err(|_| format!("git {}: дольше минуты", args[0]))?
        .map_err(|e| format!("git: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(format!("git {}: {}", args[0], String::from_utf8_lossy(&out.stderr).trim()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announcement_names_the_version_and_lists_a_few_commits() {
        assert_eq!(announcement("engine", "b2", "b2 fix"), "Новая версия engine b2 fix");
        assert_eq!(announcement("engine", "a1", ""), "Ветка engine возвращена на a1");
        let log = (1..=7).rev().map(|i| format!("c{i} t{i}")).collect::<Vec<_>>().join("\n");
        assert_eq!(
            announcement("engine", "c7", &log),
            "Новая версия engine c7, коммитов: 7\nc7 t7\nc6 t6\nc5 t5\nc4 t4\nc3 t3\n… и ещё 2"
        );
    }
}
