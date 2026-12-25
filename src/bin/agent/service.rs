//! Keeping the agent running on a Windows machine: a per-user scheduled task
//! starts `run-agent.cmd` at logon, hidden, and that script restarts the agent
//! if it ever exits. No administrator rights needed.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::update::{EXIT_UPDATED, Files, LOOP_VAR};

const TASK_NAME: &str = "Techlab Agent";
const SCRIPT_NAME: &str = "run-agent.cmd";

/// Install (or reinstall) the autostart and start the agent now.
pub fn install(config: &Path) -> Result<(), String> {
    let exe = exe()?;
    let dir = exe.parent().ok_or("у программы нет папки")?;
    // The script finds its files next to itself, so it works for any folder name.
    if config.parent() != Some(dir) {
        return Err(format!("положи {} рядом с программой, в {}", config.display(), dir.display()));
    }
    stop(&exe)?;
    let script = script(&exe, config);
    let cmd = dir.join(SCRIPT_NAME);
    std::fs::write(&cmd, script).map_err(|e| format!("{}: {e}", cmd.display()))?;
    powershell(&format!(
        r#"$ErrorActionPreference = 'Stop';
$action = New-ScheduledTaskAction -Execute 'conhost.exe' -Argument '--headless cmd.exe /c "{cmd}"' -WorkingDirectory '{dir}';
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME;
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew;
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited;
Register-ScheduledTask -TaskName '{TASK_NAME}' -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Description 'Techlab Communicator agent' -Force | Out-Null;
Start-ScheduledTask -TaskName '{TASK_NAME}'"#,
        cmd = quoted(&cmd),
        dir = quoted(dir),
    ))?;
    println!("автозапуск включён, агент работает; журнал: {}", dir.join("agent.log").display());
    Ok(())
}

/// `run-agent.cmd`: runs the agent forever. After an update that exits before it
/// reaches the server (it leaves the .trial file), brings the old program back.
fn script(exe: &Path, config: &Path) -> String {
    let name = |p: &Path| p.file_name().unwrap_or_default().to_string_lossy().to_string();
    let Files { exe, old, trial, bad } = Files::of(exe);
    format!(
        r#"@echo off
rem Keeps the agent running; restarts it 10 s after any exit.
rem Started at logon by the "{TASK_NAME}" scheduled task (agent install).
cd /d "%~dp0"
set {LOOP_VAR}=1
:loop
if not exist "{exe}" if exist "{old}" copy /y "{old}" "{exe}" > nul
echo [%date% %time%] starting>> agent.log
"%~dp0{exe}" run --config "%~dp0{config}" >> agent.log 2>&1
set code=%errorlevel%
if "%code%"=="{EXIT_UPDATED}" goto updated
if exist "{trial}" goto rollback
echo [%date% %time%] exited with code %code%, restarting in 10 s>> agent.log
:wait
ping -n 11 127.0.0.1 > nul
goto loop
:updated
echo [%date% %time%] updated, starting the new version>> agent.log
ping -n 3 127.0.0.1 > nul
goto loop
:rollback
echo [%date% %time%] the new version exited with code %code%, going back to the old one>> agent.log
move /y "{trial}" "{bad}" > nul
if exist "{old}" move /y "{old}" "{exe}" > nul
goto wait
"#,
        exe = name(&exe),
        old = name(&old),
        trial = name(&trial),
        bad = name(&bad),
        config = name(config),
    )
    .replace("\r\n", "\n")
    .replace('\n', "\r\n")
}

/// Stop the agent with whatever it is running and remove the autostart.
pub fn uninstall() -> Result<(), String> {
    let exe = exe()?;
    stop(&exe)?;
    powershell(&format!("Unregister-ScheduledTask -TaskName '{TASK_NAME}' -Confirm:$false -ErrorAction SilentlyContinue; exit 0"))?;
    let _ = std::fs::remove_file(exe.with_file_name(SCRIPT_NAME));
    println!("агент остановлен, автозапуск убран");
    Ok(())
}

/// End the restart loop first (or it brings the agent back), then this folder's
/// agent, each with its children. Never the process running this.
fn stop(exe: &Path) -> Result<(), String> {
    powershell(&format!(
        r#"Stop-ScheduledTask -TaskName '{TASK_NAME}' -ErrorAction SilentlyContinue;
$all = Get-CimInstance Win32_Process;
$loops = $all | Where-Object {{ $_.Name -eq 'cmd.exe' -and $_.CommandLine -and $_.CommandLine.Contains('{script}') }};
$agents = $all | Where-Object {{ $_.ExecutablePath -eq '{exe}' -and $_.ProcessId -ne {me} }};
foreach ($p in @($loops) + @($agents)) {{ if ($p) {{ & taskkill.exe /T /F /PID $p.ProcessId 2>$null | Out-Null }} }};
exit 0"#,
        script = quoted(&exe.with_file_name(SCRIPT_NAME)),
        exe = quoted(exe),
        me = std::process::id(),
    ))
}

fn exe() -> Result<PathBuf, String> {
    if !cfg!(windows) {
        return Err("автозапуск сделан только для Windows".into());
    }
    std::env::current_exe().map_err(|e| e.to_string())
}

/// For a single-quoted PowerShell string.
fn quoted(path: &Path) -> String {
    path.display().to_string().replace('\'', "''")
}

fn powershell(script: &str) -> Result<(), String> {
    let out = Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .output()
        .map_err(|e| format!("powershell: {e}"))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_can_go_back() {
        let s = script(Path::new("C:/a b/agent.exe"), Path::new("C:/a b/agent.json"));
        assert!(s.contains("\"%~dp0agent.exe\" run --config \"%~dp0agent.json\""));
        assert!(s.contains("move /y \"agent.old.exe\" \"agent.exe\"") && s.contains("==\"75\""));
        assert_eq!(s.matches('\n').count(), s.matches("\r\n").count());
        // For trying the script without installing anything.
        if let Some(path) = std::env::var_os("WRITE_AGENT_SCRIPT") {
            std::fs::write(path, s).unwrap();
        }
    }
}
