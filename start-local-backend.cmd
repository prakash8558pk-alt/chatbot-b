@echo off
cd /d "%~dp0"
set LOCAL_SQLITE_PATH=%~dp0.local\trainingai.dev.sqlite3
call "%~dp0whatsapp-gateway\start-local-whatsapp-gateway.cmd"
".venv\Scripts\python.exe" -m uvicorn main:app --host 127.0.0.1 --port 8000
