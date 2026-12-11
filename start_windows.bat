@echo off
echo ======================================================
echo   HIT Attendance and Marks System - Starting...
echo ======================================================
if "%DATABASE_URL%"=="" (
  echo   Database    : Local SQLite (local_data.db)
) else (
  echo   Database    : PostgreSQL (DATABASE_URL)
)
echo.
echo   Open browser and go to: http://localhost:5000
echo   For other computers use your WiFi IP:5000
echo   Admin login : admin / admin123
echo   Staff login : staff1 / staff123
echo.
echo ======================================================
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" (
  .venv\Scripts\python.exe server.py
) else (
  python server.py
)
pause
