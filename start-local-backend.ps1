Set-Location $PSScriptRoot
$env:LOCAL_SQLITE_PATH = (Join-Path $PSScriptRoot ".local\trainingai.dev.sqlite3")
$logPath = Join-Path $PSScriptRoot ".local-backend-launch.log"
"[$(Get-Date -Format s)] Starting local backend" | Out-File -FilePath $logPath -Encoding utf8 -Append
try {
  & ".\.venv\Scripts\python.exe" -m uvicorn main:app --host 127.0.0.1 --port 8000 2>&1 | Tee-Object -FilePath $logPath -Append
}
catch {
  $_ | Out-File -FilePath $logPath -Encoding utf8 -Append
  throw
}
