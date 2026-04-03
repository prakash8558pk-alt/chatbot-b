@echo off
cd /d "C:\Users\prakash\Desktop\New folder\.cursor\backend"
"C:\Users\prakash\Desktop\New folder\.cursor\backend\.venv\Scripts\python.exe" -m uvicorn main:app --host 127.0.0.1 --port 8000
