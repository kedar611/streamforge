@echo off
setlocal
cd /d "%~dp0"
echo StreamForge opens at http://127.0.0.1:8080 once the coordinator is ready.
echo Press Ctrl+C to stop the local cluster.
if exist "bin\StreamForge.exe" (
  "bin\StreamForge.exe" %*
) else (
  go run ./cmd/demo %*
)
if errorlevel 1 pause
