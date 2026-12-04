@echo off
echo ======================================================
echo   HIT Attendance and Marks System - Starting...
echo ======================================================
if "%DATABASE_URL%"=="" (
  echo   ERROR: DATABASE_URL is not set.
  echo   This app stores all data in PostgreSQL.
  echo   Run:  set DATABASE_URL=postgresql://user:pass@host:port/dbname
  echo   then re-run this script. See INSTALL.md for details.
  echo ======================================================
  pause
  exit /b 1
)
echo.
echo   Open browser and go to: http://localhost:5000
echo   For other computers use your WiFi IP:5000
echo   Admin login : admin / admin123
echo   Staff login : staff1 / staff123
echo.
echo ======================================================
cd /d "%~dp0"
python server.py
pause
