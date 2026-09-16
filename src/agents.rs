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

use serde::{Deserialize, Serialize};

/// How long after its last heartbeat an agent is still considered "online",
/// unless overridden by the AGENT_TTL_SECS environment variable.
pub const DEFAULT_AGENT_TTL_SECS: u64 = 30;

/// Cap on remembered jobs so the board can't grow without bound.
pub const JOB_LIMIT: usize = 500;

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
    /// "open" | "claimed" | "done" | "failed".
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

    #[test]
    fn safe_name_strips_paths_and_junk() {
        assert_eq!(safe_name("../../etc/passwd"), "passwd");
        assert_eq!(safe_name(r"C:\Users\me\clip.mp4"), "clip.mp4");
        assert_eq!(safe_name("  spaced.txt  "), "spaced.txt");
        assert_eq!(safe_name(""), "file");
        assert_eq!(safe_name("/"), "file");
    }
}
