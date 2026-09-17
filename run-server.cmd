@echo off
rem Keeps the communicator server running: restarts it 5 s after any exit.
rem Started at logon by the "Techlab Communicator" scheduled task (see install-autostart.ps1).
cd /d "%~dp0"
if not exist data mkdir data
:loop
echo [%date% %time%] starting server>> data\server.log
target\release\techlab-communicator.exe >> data\server.log 2>&1
echo [%date% %time%] server exited with code %errorlevel%, restarting in 5 s>> data\server.log
timeout /t 5 /nobreak > nul
goto loop
