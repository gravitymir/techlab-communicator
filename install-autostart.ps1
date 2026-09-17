# Registers (or removes) a per-user scheduled task that starts the communicator
# at logon, hidden, via run-server.cmd. No admin rights needed.
#
#   .\install-autostart.ps1            install and start now
#   .\install-autostart.ps1 -Remove    stop and remove
param([switch]$Remove)

$name = "Techlab Communicator"
$root = $PSScriptRoot

if ($Remove) {
    Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
    Get-Process techlab-communicator -ErrorAction SilentlyContinue | Stop-Process -Force
    Unregister-ScheduledTask -TaskName $name -Confirm:$false -ErrorAction SilentlyContinue
    "removed '$name'"
    return
}

if (-not (Test-Path "$root\target\release\techlab-communicator.exe")) {
    throw "build first: cargo build --release"
}

# conhost --headless runs the console script without a visible window.
$action = New-ScheduledTaskAction -Execute "conhost.exe" `
    -Argument "--headless cmd.exe /c `"$root\run-server.cmd`"" -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew `
    -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
$principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited

Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings `
    -Principal $principal -Description "Techlab Communicator server (render farm board, chat, file sharing)" -Force | Out-Null
Start-ScheduledTask -TaskName $name
"installed and started '$name'"
