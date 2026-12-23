# Registers (or removes) a per-user scheduled task that starts the communicator
# at logon, hidden, via run-server.cmd. No admin rights needed.
#
#   .\install-autostart.ps1            install and start now
#   .\install-autostart.ps1 -AtBoot    same, but start with the computer, before anyone logs on
#                                      (asks for administrator rights, and so do -Stop, -Start
#                                      and -Remove afterwards; the server itself stays unelevated)
#   .\install-autostart.ps1 -Stop      stop the server (e.g. before cargo build --release)
#   .\install-autostart.ps1 -Start     start it again
#   .\install-autostart.ps1 -Remove    stop and remove the task
param([switch]$AtBoot, [switch]$Remove, [switch]$Stop, [switch]$Start)

$name = "Techlab Communicator"
$root = $PSScriptRoot

# A server started at boot runs outside the user's logon session, so managing it
# takes administrator rights: run this script again elevated, with the same switch.
$me = [Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
$isAdmin = $me.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
$task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if (-not $isAdmin -and ($AtBoot -or ($task -and "$($task.Principal.LogonType)" -eq "S4U"))) {
    $switches = @($PSBoundParameters.Keys | ForEach-Object { "-$_" })
    $psArgs = @("-NoProfile", "-ExecutionPolicy", "Bypass", "-File", "`"$PSCommandPath`"") + $switches
    $p = Start-Process powershell.exe -Verb RunAs -WindowStyle Hidden -Wait -PassThru -ArgumentList $psArgs -ErrorAction Stop
    if ($p.ExitCode -ne 0) { throw "failed with administrator rights (exit code $($p.ExitCode))" }
    "done with administrator rights: '$name' $switches"
    return
}

function Stop-Server {
    # Stopping the task does not end the detached restart loop, so end it
    # first (otherwise it brings the server straight back), then the server.
    Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
    Get-CimInstance Win32_Process |
        Where-Object { $_.Name -eq "cmd.exe" -and $_.CommandLine -match "run-server\.cmd" } |
        ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
    Get-Process techlab-communicator -ErrorAction SilentlyContinue | Stop-Process -Force
    Start-Sleep -Milliseconds 500
    if (Get-Process techlab-communicator -ErrorAction SilentlyContinue) { throw "the server is still running" }
}

if ($Stop) {
    Stop-Server
    "stopped '$name'"
    return
}

if ($Start) {
    Start-ScheduledTask -TaskName $name
    "started '$name'"
    return
}

if ($Remove) {
    Stop-Server
    Unregister-ScheduledTask -TaskName $name -Confirm:$false -ErrorAction SilentlyContinue
    "removed '$name'"
    return
}

if (-not (Test-Path "$root\target\release\techlab-communicator.exe")) {
    throw "build first: cargo build --release"
}

Stop-Server

# conhost --headless runs the console script without a visible window.
$action = New-ScheduledTaskAction -Execute "conhost.exe" `
    -Argument "--headless cmd.exe /c `"$root\run-server.cmd`"" -WorkingDirectory $root
if ($AtBoot) {
    # S4U: runs as this user without a logon session and without a stored password.
    $trigger = New-ScheduledTaskTrigger -AtStartup
    $logon = "S4U"
} else {
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    $logon = "Interactive"
}
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew `
    -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType $logon -RunLevel Limited

Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings `
    -Principal $principal -Description "Techlab Communicator server (render farm board, chat, file sharing)" -Force | Out-Null
Start-ScheduledTask -TaskName $name
"installed and started '$name'"
