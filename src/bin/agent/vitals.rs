//! Machine vitals an agent reports with every heartbeat: CPU, memory, GPU,
//! free disk space and what it is doing, shown live on the farm panel.

use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};
use sysinfo::{Disks, System};

pub struct Vitals {
    sys: System,
}

impl Vitals {
    pub fn new() -> Self {
        let mut sys = System::new();
        // CPU usage is a difference between two samples; take the first one now.
        sys.refresh_cpu_usage();
        Vitals { sys }
    }

    /// A fresh sample. Call it at a steady pace (every heartbeat) so the CPU
    /// figure covers the time since the previous call.
    pub fn sample(&mut self, dir: &Path, activity: &str) -> Value {
        self.sys.refresh_cpu_usage();
        self.sys.refresh_memory();
        let gb = |bytes: u64| (bytes as f64 / 1024f64.powi(3) * 10.0).round() / 10.0;
        json!({
            "version": env!("CARGO_PKG_VERSION"),
            "activity": activity,
            "cpu": (f64::from(self.sys.global_cpu_usage()) * 10.0).round() / 10.0,
            "ram_used_gb": gb(self.sys.used_memory()),
            "ram_total_gb": gb(self.sys.total_memory()),
            "disk_free_gb": disk_free(dir).map(|b| gb(b).round()),
            "gpus": nvidia_gpus(),
        })
    }
}

/// Free space on the disk that holds `dir`.
fn disk_free(dir: &Path) -> Option<u64> {
    // canonicalize() on Windows adds a \\?\ prefix that mount points don't have.
    let dir = dir.canonicalize().ok()?;
    let dir = std::path::PathBuf::from(dir.to_string_lossy().trim_start_matches(r"\\?\").to_string());
    let disks = Disks::new_with_refreshed_list();
    disks
        .list()
        .iter()
        .filter(|d| dir.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())
        .map(|d| d.available_space())
}

/// NVIDIA GPUs via nvidia-smi (empty on machines without it, e.g. Intel Arc).
fn nvidia_gpus() -> Vec<Value> {
    let Ok(out) = Command::new("nvidia-smi")
        .args(["--query-gpu=name,utilization.gpu,memory.used,memory.total", "--format=csv,noheader,nounits"])
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout).lines().filter_map(parse_nvidia_line).collect()
}

fn parse_nvidia_line(line: &str) -> Option<Value> {
    let parts: Vec<&str> = line.split(',').map(str::trim).collect();
    let [name, util, used, total] = parts.as_slice() else { return None };
    Some(json!({
        "name": name,
        "util": util.parse::<f64>().ok()?,
        "mem_used_mb": used.parse::<f64>().ok()?,
        "mem_total_mb": total.parse::<f64>().ok()?,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nvidia_smi_csv() {
        let v = parse_nvidia_line("Quadro T2000, 97, 3712, 4096").unwrap();
        assert_eq!(v["name"], "Quadro T2000");
        assert_eq!(v["util"], 97.0);
        assert_eq!(v["mem_total_mb"], 4096.0);
        assert!(parse_nvidia_line("garbage").is_none());
    }
}
