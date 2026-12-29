@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

rem ============================================================
rem  llm-api-pool launcher (0.0.0.0:8090, IP allowlist from config.json)
rem  - pid dedup via .run\pool.pid
rem  - app logs to user config dir: %APPDATA%\llm-api-pool\logs\pool.err.log (access log disabled)
rem ============================================================

if exist ".run\pool.pid" (
  for /f %%p in (.run\pool.pid) do (
    tasklist /fi "PID eq %%p" 2>nul | findstr /i "python" >nul && (
      echo [WARN] llm-api-pool already running, PID %%p, stop it first.
      exit /b 0
    )
  )
)

echo [INFO] starting llm-api-pool @ http://0.0.0.0:8090 ...
start "llm-api-pool" /min pythonw -m uvicorn app:app --host 0.0.0.0 --port 8090 --app-dir app --no-access-log --no-proxy-headers --loop win_loop:accept_retry_loop
echo [INFO] started in background, app log: %APPDATA%\llm-api-pool\logs\pool.err.log

timeout /t 2 /nobreak >nul
powershell -Command "try { $r = Invoke-WebRequest -UseBasicParsing -Uri 'http://127.0.0.1:8090/healthz' -TimeoutSec 3; Write-Host ('healthz: ' + $r.StatusCode) } catch { Write-Host ('healthz not ready: ' + $_.Exception.Message) }"
endlocal
