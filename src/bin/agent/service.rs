//! Keeping the agent running on a Windows machine: a per-user scheduled task
//! starts `run-agent.cmd` at logon, hidden, and that script restarts the agent
//! if it ever exits. No administrator rights needed.

use std::path::{Path, PathBuf};
use std::process::Command;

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
    let name = |p: &Path| p.file_name().unwrap_or_default().to_string_lossy().to_string();
    stop(&exe)?;
    let script = format!(
        "@echo off\r\n\
         rem Keeps the agent running; restarts it 10 s after any exit.\r\n\
         rem Started at logon by the \"{TASK_NAME}\" scheduled task (agent install).\r\n\
         cd /d \"%~dp0\"\r\n\
         :loop\r\n\
         echo [%date% %time%] starting>> agent.log\r\n\
         \"%~dp0{}\" run --config \"%~dp0{}\" >> agent.log 2>&1\r\n\
         echo [%date% %time%] exited with code %errorlevel%, restarting in 10 s>> agent.log\r\n\
         ping -n 11 127.0.0.1 > nul\r\n\
         goto loop\r\n",
        name(&exe),
        name(config),
    );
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
