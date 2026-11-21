@echo off
rem Double-click to run the V2 dashboard (calls run_app.ps1; first run creates .venv and installs requirements).
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0run_app.ps1" %*
pause
