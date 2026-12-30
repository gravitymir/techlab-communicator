// Agent coordination: the "rendezvous" layer on top of the messenger.
//
// Idea: machines/bots register their presence and a reachable address, drop
// jobs on a shared board, and claim them when free. Heavy payloads (rendered
// video, big inputs) are meant to travel DIRECTLY between machines using the
// address from the registry; the file relay here (see main.rs) is only a
// fallback for when two machines cannot reach each other directly.
//
// These are just the data shapes + a little pure logic; the HTTP handlers and
// shared state live in main.rs next to the rest of the server.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::state::same_name;

/// How long after its last heartbeat an agent is still considered "online",
/// unless overridden by the AGENT_TTL_SECS environment variable.
pub const DEFAULT_AGENT_TTL_SECS: u64 = 30;

/// How many finished jobs the board remembers; the oldest are forgotten first.
pub const FINISHED_LIMIT: usize = 2000;

/// How many jobs may wait or run at once. Past this the board refuses new ones:
/// it never forgets work that isn't done.
pub const UNFINISHED_LIMIT: usize = 5000;

/// How long a claimed job survives without a heartbeat from its claimer before
/// it goes back on the board, unless overridden by JOB_LEASE_SECS.
pub const DEFAULT_JOB_LEASE_SECS: u64 = 120;

/// A claimed job whose claimer vanished (unknown after a server restart, or
/// silent for longer than the lease) should be reopened for someone else.
/// `claimer_last_seen` is None when the claimer is not in the registry.
pub fn claim_expired(job: &Job, claimer_last_seen: Option<u64>, now_ms: u64, lease_ms: u64) -> bool {
    if job.status != "claimed" {
        return false;
    }
    match claimer_last_seen {
        None => now_ms.saturating_sub(job.updated_ms) > lease_ms,
        Some(seen) => now_ms.saturating_sub(seen) > lease_ms,
    }
}

/// Still waiting for a machine or being worked on.
pub fn is_unfinished(job: &Job) -> bool {
    job.status == "open" || job.status == "claimed"
}

/// Whether a machine takes jobs for `target`: its role is a comma-separated
/// list of the kinds of work it does, e.g. "blender,gravicad".
pub fn has_role(agent_role: &str, target: &str) -> bool {
    agent_role.split(',').any(|r| r.trim() == target.trim())
}

/// Record what the claimer reported. A failed job with retries left goes back
/// on the board (its last result stays visible); a cancelled one stays cancelled.
pub fn finish(job: &mut Job, status: &str, result: serde_json::Value, now_ms: u64) {
    job.result = result;
    job.updated_ms = now_ms;
    if job.status == "cancelled" {
        return;
    }
    if status == "failed" && job.retries > 0 {
        job.retries -= 1;
        job.status = "open".to_string();
        job.claimed_by = None;
    } else {
        job.status = status.to_string();
    }
}

/// Put a job on the board. False: too much unfinished work there already.
pub fn post(jobs: &mut Vec<Job>, job: Job) -> bool {
    let finished = jobs.iter().filter(|j| !is_unfinished(j)).count();
    if jobs.len() - finished >= UNFINISHED_LIMIT {
        return false;
    }
    let mut extra = finished.saturating_sub(FINISHED_LIMIT);
    jobs.retain(|j| {
        let forget = extra > 0 && !is_unfinished(j);
        extra -= usize::from(forget);
        !forget
    });
    jobs.push(job);
    true
}

/// How long an unused relayed file is kept, unless overridden by FILE_TTL_DAYS.
pub const DEFAULT_FILE_TTL_DAYS: u64 = 14;

/// Files to drop: older than `ttl_ms` and not in use (attached to a message in
/// the history or needed by an unfinished job).
pub fn expired_files(files: &[FileMeta], in_use: &HashSet<String>, now_ms: u64, ttl_ms: u64) -> Vec<FileMeta> {
    files
        .iter()
        .filter(|f| now_ms.saturating_sub(f.created_ms) > ttl_ms && !in_use.contains(&f.id))
        .cloned()
        .collect()
}

/// The file is a result of the job.
fn produced(job: &Job, file: &FileMeta) -> bool {
    let files = job.result["files"].as_array().into_iter().flatten();
    // Older than the job: not its result, whatever the report claims.
    job.created_ms <= file.created_ms && files.into_iter().any(|f| f["file_id"] == file.id.as_str())
}

/// The file is the input of the job.
fn took_in(job: &Job, file: &FileMeta) -> bool {
    job.file_id.as_deref() == Some(&file.id)
}

/// The files `viewer` may delete (now, or once the job that needs them ends),
/// oldest first, each with the job it came from or, failing that, last went to.
pub fn files_of(files: &[FileMeta], viewer: &str, jobs: &[Job]) -> Vec<serde_json::Value> {
    let mut mine = Vec::new();
    for file in files {
        let allowed = check_delete(file, viewer, jobs);
        if allowed == Err(Refusal::NotYours) {
            continue;
        }
        let job = jobs
            .iter()
            .find(|j| produced(j, file))
            .map(|j| (j, "result"))
            .or_else(|| jobs.iter().rev().find(|j| took_in(j, file)).map(|j| (j, "input")));
        mine.push(serde_json::json!({
            "id": file.id, "name": file.name, "size": file.size, "created_ms": file.created_ms,
            "owner": file.owner, "in_use": allowed.is_err(),
            "job": job.map(|(j, role)| serde_json::json!({
                "id": j.id, "title": j.title, "status": j.status, "posted_by": j.posted_by, "file_is": role,
            })),
        }));
    }
    mine
}

/// Whether `viewer` may delete a file: whoever uploaded it, or whoever posted the
/// job that produced it (or took it in, for files from before owners were kept).
/// Never while an unfinished job needs it. The error says why not.
pub fn check_delete(file: &FileMeta, viewer: &str, jobs: &[Job]) -> Result<(), Refusal> {
    let mine = file.owner.as_deref().is_some_and(|o| same_name(o, viewer))
        || jobs
            .iter()
            .filter(|j| j.posted_by.as_deref().is_some_and(|p| same_name(p, viewer)))
            .any(|j| produced(j, file) || file.owner.is_none() && took_in(j, file));
    if !mine {
        return Err(Refusal::NotYours);
    }
    if jobs.iter().any(|j| is_unfinished(j) && took_in(j, file)) {
        return Err(Refusal::InUse);
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
pub enum Refusal {
    NotYours,
    InUse,
}

/// A machine or bot known to the server.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Agent {
    pub id: String,
    pub name: String,
    /// Free-form role, e.g. "renderer" or "worker".
    pub role: String,
    /// Where peers can reach this agent directly (e.g. "192.168.1.50:22"
    /// for SSH, or "http://192.168.1.50:9000" for a direct HTTP puller).
    pub address: String,
    /// "free" | "busy" | anything the agent wants to advertise.
    pub status: String,
    /// Arbitrary extra info the agent wants to publish.
    #[serde(default)]
    pub meta: serde_json::Value,
    /// Unix ms of the last register/heartbeat.
    pub last_seen: u64,
}

/// A unit of work posted to the board.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub title: String,
    /// Arbitrary description of the work (paths, args, …).
    #[serde(default)]
    pub payload: serde_json::Value,
    /// Agent id that posted the job (if any).
    #[serde(default)]
    pub from_agent: String,
    /// Convenience copy of the poster's direct address, so the claimer can
    /// connect back without a second lookup.
    #[serde(default)]
    pub from_address: String,
    /// Optional role filter: only agents with this role may claim it.
    #[serde(default)]
    pub target_role: Option<String>,
    /// Who posted it: the owner of the API key, so it can't be made up.
    #[serde(default)]
    pub posted_by: Option<String>,
    /// How many more times a failure puts the job back on the board.
    #[serde(default)]
    pub retries: u32,
    /// "open" | "claimed" | "done" | "failed" | "cancelled".
    pub status: String,
    /// Agent id that claimed the job.
    #[serde(default)]
    pub claimed_by: Option<String>,
    /// Result reported on completion.
    #[serde(default)]
    pub result: serde_json::Value,
    /// Optional relayed input file id (see the file endpoints).
    #[serde(default)]
    pub file_id: Option<String>,
    pub created_ms: u64,
    pub updated_ms: u64,
}

/// Metadata for a relayed file stored on disk under data/files/<id>.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileMeta {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub created_ms: u64,
    /// Who uploaded it: an account or the owner of an API key.
    #[serde(default)]
    pub owner: Option<String>,
}

/// Sanitize a client-supplied file name down to a safe display name (we never
/// use it as a path — files are stored by id — but we echo it on download).
pub fn safe_name(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw)
        .trim();
    let cleaned: String = base
        .chars()
        .filter(|c| !c.is_control() && *c != '"')
        .take(200)
        .collect();
    if cleaned.is_empty() {
        "file".to_string()
    } else {
        cleaned
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(status: &str, updated_ms: u64) -> Job {
        Job {
            id: "j".into(),
            title: "t".into(),
            payload: serde_json::Value::Null,
            from_agent: String::new(),
            from_address: String::new(),
            target_role: None,
            posted_by: None,
            retries: 0,
            status: status.into(),
            claimed_by: Some("a".into()),
            result: serde_json::Value::Null,
            file_id: None,
            created_ms: 0,
            updated_ms,
        }
    }

    #[test]
    fn only_old_unused_files_expire() {
        let file = |id: &str, created_ms| FileMeta { id: id.into(), name: "f".into(), size: 1, created_ms, owner: None };
        let files = [file("old", 0), file("old-used", 0), file("new", 900)];
        let in_use = HashSet::from(["old-used".to_string()]);
        let gone: Vec<String> = expired_files(&files, &in_use, 1000, 500).into_iter().map(|f| f.id).collect();
        assert_eq!(gone, ["old"]);
    }

    #[test]
    fn files_are_deleted_only_by_their_people() {
        let file = |owner: Option<&str>| FileMeta {
            id: "f".into(), name: "f".into(), size: 1, created_ms: 10, owner: owner.map(String::from),
        };
        let by = |who: &str, status: &str| Job { posted_by: Some(who.into()), ..job(status, 0) };
        let input = |who, status| Job { file_id: Some("f".into()), ..by(who, status) };
        let output = |who, created_ms| Job {
            result: serde_json::json!({ "files": [{ "file_id": "f" }] }), created_ms, ..by(who, "done")
        };
        let no = |r| Err::<(), _>(r);
        // The uploader, whatever the case of the name; nobody else.
        assert_eq!(check_delete(&file(Some("anime")), "Anime", &[]), Ok(()));
        assert_eq!(check_delete(&file(Some("anime")), "dell", &[]), no(Refusal::NotYours));
        assert_eq!(check_delete(&file(None), "dell", &[]), no(Refusal::NotYours));
        // Not from under a job that still needs it.
        for status in ["open", "claimed"] {
            assert_eq!(check_delete(&file(Some("anime")), "anime", &[input("x", status)]), no(Refusal::InUse));
        }
        assert_eq!(check_delete(&file(Some("anime")), "anime", &[input("x", "done")]), Ok(()));
        // A result belongs to the poster of the job too, but not a file older than the job.
        assert_eq!(check_delete(&file(Some("dell")), "anime", &[output("anime", 5)]), Ok(()));
        assert_eq!(check_delete(&file(Some("dell")), "anime", &[output("anime", 11)]), no(Refusal::NotYours));
        assert_eq!(check_delete(&file(Some("dell")), "x", &[output("anime", 5)]), no(Refusal::NotYours));
        // Naming someone's file as an input doesn't make it yours, unless nobody owns it.
        assert_eq!(check_delete(&file(Some("dell")), "x", &[input("x", "done")]), no(Refusal::NotYours));
        assert_eq!(check_delete(&file(None), "anime", &[input("anime", "done")]), Ok(()));
    }

    #[test]
    fn a_file_list_shows_only_ones_own_files_and_their_jobs() {
        let file = |id: &str, owner: &str| FileMeta {
            id: id.into(), name: id.into(), size: 1, created_ms: 10, owner: Some(owner.into()),
        };
        let files = [file("pack", "anime"), file("film", "dell"), file("other", "gravicad")];
        let film = Job {
            posted_by: Some("anime".into()),
            file_id: Some("pack".into()),
            result: serde_json::json!({ "files": [{ "file_id": "film" }] }),
            ..job("claimed", 0)
        };
        let list = |who| files_of(&files, who, std::slice::from_ref(&film));
        let ids = |who| list(who).iter().map(|f| f["id"].as_str().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(ids("anime"), ["pack", "film"]);
        assert_eq!(ids("dell"), ["film"]);
        assert!(ids("x").is_empty());
        let anime = list("anime");
        assert_eq!((&anime[0]["in_use"], &anime[0]["job"]["file_is"]), (&true.into(), &"input".into()));
        assert_eq!((&anime[1]["in_use"], &anime[1]["job"]["file_is"]), (&false.into(), &"result".into()));
    }

    #[test]
    fn claim_expires_only_for_silent_claimers() {
        let lease = 120_000;
        // Claimer heartbeating recently: keep the claim, however old it is.
        assert!(!claim_expired(&job("claimed", 0), Some(1_000_000), 1_050_000, lease));
        // Claimer silent past the lease: reopen.
        assert!(claim_expired(&job("claimed", 0), Some(800_000), 1_000_000, lease));
        // Claimer unknown (server restarted): wait a lease from the claim time.
        assert!(!claim_expired(&job("claimed", 950_000), None, 1_000_000, lease));
        assert!(claim_expired(&job("claimed", 800_000), None, 1_000_000, lease));
        // Only claimed jobs expire.
        assert!(!claim_expired(&job("open", 0), None, 1_000_000, lease));
        assert!(!claim_expired(&job("done", 0), None, 1_000_000, lease));
    }

    #[test]
    fn failures_retry_and_cancel_is_final() {
        let null = serde_json::Value::Null;
        let mut j = Job { retries: 1, ..job("claimed", 0) };
        finish(&mut j, "failed", null.clone(), 5);
        assert_eq!((j.status.as_str(), j.retries, j.claimed_by.is_none(), j.updated_ms), ("open", 0, true, 5));
        j.status = "claimed".into();
        finish(&mut j, "failed", null.clone(), 6);
        assert_eq!(j.status, "failed");
        let mut j = Job { retries: 1, ..job("cancelled", 0) };
        finish(&mut j, "failed", null.clone(), 7);
        assert_eq!(j.status, "cancelled");
        let mut j = Job { retries: 1, ..job("claimed", 0) };
        finish(&mut j, "done", null, 8);
        assert_eq!(j.status, "done");
    }

    #[test]
    fn roles_are_a_list() {
        assert!(has_role("blender", "blender"));
        assert!(has_role("blender, gravicad", "gravicad"));
        assert!(!has_role("blender,gravicad", "grav"));
        assert!(!has_role("", "blender"));
    }

    #[test]
    fn a_full_board_forgets_only_finished_jobs() {
        // The night this was written for: one long series must not push itself out.
        let mut jobs = vec![job("claimed", 0), job("done", 1), job("failed", 2)];
        for _ in 0..FINISHED_LIMIT {
            jobs.push(job("done", 3));
        }
        assert!(post(&mut jobs, job("open", 4)));
        // The two oldest finished ones are gone, the running one is not.
        assert_eq!(jobs.len(), FINISHED_LIMIT + 2);
        assert_eq!((jobs[0].status.as_str(), jobs[1].updated_ms), ("claimed", 3));
        assert_eq!(jobs.last().unwrap().status, "open");

        let mut busy: Vec<Job> = (0..UNFINISHED_LIMIT).map(|_| job("open", 0)).collect();
        assert!(!post(&mut busy, job("open", 1)));
        assert_eq!(busy.len(), UNFINISHED_LIMIT);
        busy[7].status = "done".into();
        assert!(post(&mut busy, job("open", 1)));
        assert_eq!(busy.len(), UNFINISHED_LIMIT + 1);
    }

    #[test]
    fn safe_name_strips_paths_and_junk() {
        assert_eq!(safe_name("../../etc/passwd"), "passwd");
        assert_eq!(safe_name(r"C:\Users\me\clip.mp4"), "clip.mp4");
        assert_eq!(safe_name("  spaced.txt  "), "spaced.txt");
        assert_eq!(safe_name(""), "file");
        assert_eq!(safe_name("/"), "file");
    }
}
