@echo off
cd /d "%~dp0"

netstat -ano | findstr ":3011" >nul
if %errorlevel%==0 exit /b 0

if not exist "node_modules" exit /b 1

start "" cmd /c "cd /d ""%~dp0"" && npm run start 1>> "".gateway.out.log"" 2>> "".gateway.err.log"""
exit /b 0
