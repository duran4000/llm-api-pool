# LLM API Pool tray watchdog.
# Started by Task Scheduler (svchost host), fully detached from WorkBuddy process tree.
# Runs every minute: if no tray process, start one. Never starts a duplicate.
$ErrorActionPreference = 'SilentlyContinue'
$trayScript = 'E:\Opengpt\llm-api-pool\tray.py'
$pythonw = 'C:\Python314\pythonw.exe'
$workDir = 'E:\Opengpt\llm-api-pool'

$tray = Get-CimInstance Win32_Process -Filter "Name = 'pythonw.exe'" |
    Where-Object { $_.CommandLine -like '*tray.py*' } | Select-Object -First 1
if ($tray) { exit 0 }

if (-not (Test-Path -LiteralPath $pythonw)) { exit 1 }
Start-Process -FilePath $pythonw -ArgumentList ('"{0}"' -f $trayScript) `
    -WorkingDirectory $workDir -WindowStyle Hidden
