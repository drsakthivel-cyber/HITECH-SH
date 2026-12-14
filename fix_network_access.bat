@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0"

set "AUTO_MODE=0"
set "APP_PORT=5000"
for %%A in (%*) do (
    if /i "%%~A"=="--auto" (
        set "AUTO_MODE=1"
    ) else (
        echo %%~A| findstr /r "^[0-9][0-9]*$" >nul 2>&1
        if !errorlevel! equ 0 set "APP_PORT=%%~A"
    )
)

:: Check for Administrator privileges; auto-elevate if needed
net session >nul 2>&1
if %errorlevel% neq 0 (
    echo Requesting Administrator permission to configure Windows Firewall...
    if "%~1"=="" (
        powershell -NoProfile -ExecutionPolicy Bypass -Command "Start-Process -FilePath '%~f0' -WorkingDirectory '%~dp0' -Verb RunAs -Wait"
    ) else (
        powershell -NoProfile -ExecutionPolicy Bypass -Command "Start-Process -FilePath '%~f0' -ArgumentList '%*' -WorkingDirectory '%~dp0' -Verb RunAs -Wait"
    )
    exit /b %errorlevel%
)

echo ==============================================================
echo   HIT Attendance System - LAN / Network Access Fixer
echo ==============================================================
echo.

:: 1. Remove any accidental BLOCK rules on python.exe, pythonw.exe, or the app port
::    (In Windows Firewall, an explicit Block rule overrides Allow rules!)
echo [1/6] Clearing any blocked Python or Port %APP_PORT% rules in Windows Firewall...
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "Get-NetFirewallRule -ErrorAction SilentlyContinue | Where-Object { $_.Action -eq 'Block' -and ($_.DisplayName -match 'python|HIT|%APP_PORT%') } | Remove-NetFirewallRule -ErrorAction SilentlyContinue; " ^
  "Get-NetFirewallApplicationFilter -ErrorAction SilentlyContinue | Where-Object { $_.Program -like '*python*' } | Get-NetFirewallRule -ErrorAction SilentlyContinue | Where-Object { $_.Action -eq 'Block' } | Remove-NetFirewallRule -ErrorAction SilentlyContinue; " ^
  "Get-NetFirewallPortFilter -ErrorAction SilentlyContinue | Where-Object { $_.LocalPort -eq '%APP_PORT%' } | Get-NetFirewallRule -ErrorAction SilentlyContinue | Where-Object { $_.Action -eq 'Block' } | Remove-NetFirewallRule -ErrorAction SilentlyContinue"

:: 2. Open TCP Port for ALL network profiles (Domain, Private, Public)
echo [2/6] Opening TCP Port %APP_PORT% in Windows Firewall (Domain, Private, Public)...
netsh advfirewall firewall delete rule name="HIT Attendance Server (TCP-In %APP_PORT%)" >nul 2>&1
netsh advfirewall firewall delete rule name="HIT Attendance Server (TCP-Out %APP_PORT%)" >nul 2>&1
netsh advfirewall firewall delete rule name="Allow Port %APP_PORT%" >nul 2>&1

netsh advfirewall firewall add rule name="HIT Attendance Server (TCP-In %APP_PORT%)" dir=in action=allow protocol=TCP localport=%APP_PORT% profile=any >nul
netsh advfirewall firewall add rule name="HIT Attendance Server (TCP-Out %APP_PORT%)" dir=out action=allow protocol=TCP localport=%APP_PORT% profile=any >nul

:: 3. Allow ALL Python executables (system, base interpreter, .venv, pythonw) on all profiles
echo [3/6] Allowing Python executables in Windows Firewall...
netsh advfirewall firewall delete rule name="HIT Attendance Python" >nul 2>&1

for /f "delims=" %%P in ('where python 2^>nul') do (
    echo %%P | findstr /i "WindowsApps" >nul 2>&1
    if !errorlevel! neq 0 (
        netsh advfirewall firewall add rule name="HIT Attendance Python" dir=in action=allow program="%%P" profile=any >nul 2>&1
    )
)
for /f "delims=" %%P in ('where pythonw 2^>nul') do (
    echo %%P | findstr /i "WindowsApps" >nul 2>&1
    if !errorlevel! neq 0 (
        netsh advfirewall firewall add rule name="HIT Attendance Python" dir=in action=allow program="%%P" profile=any >nul 2>&1
    )
)

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$exes = New-Object System.Collections.Generic.HashSet[string]([StringComparer]::OrdinalIgnoreCase);" ^
  "foreach ($c in @('%~dp0.venv\Scripts\python.exe','python','python3','py')) {" ^
  "  try { $o = & $c -c 'import sys; print(sys.executable); print(sys.base_prefix)' 2>$null; if ($o) { foreach ($l in $o) { if ($l -and (Test-Path $l -PathType Leaf)) { [void]$exes.Add($l) } elseif ($l -and (Test-Path (Join-Path $l 'python.exe'))) { [void]$exes.Add((Join-Path $l 'python.exe')) } } } } catch {}" ^
  "};" ^
  "foreach ($p in $exes) { if ($p -notmatch 'WindowsApps') { New-NetFirewallRule -DisplayName 'HIT Attendance Python' -Direction Inbound -Action Allow -Program $p -Profile Any -ErrorAction SilentlyContinue | Out-Null } }"

:: 4. Check if .venv was copied from a different computer
echo [4/6] Checking Python environment...
if exist ".venv\Scripts\python.exe" (
    ".venv\Scripts\python.exe" -c "import flask" >nul 2>&1
    if !errorlevel! neq 0 (
        echo       [Note] .venv cannot import Flask on this PC ^(e.g. copied from another PC or missing packages^).
        echo              start_windows.bat will automatically fall back to system Python if Flask is installed there.
    ) else (
        echo       .venv is valid and ready.
    )
) else (
    echo       Using system Python.
)

:: 5. Check whether the server is currently listening & test local loopback
echo [5/6] Checking if HIT Server is running on Port %APP_PORT%...
netstat -ano | findstr /r ":%APP_PORT% .*LISTENING" >nul 2>&1
if %errorlevel% equ 0 (
    echo       Server IS listening on Port %APP_PORT%:
    for /f "tokens=2,5" %%A in ('netstat -ano ^| findstr /r ":%APP_PORT% .*LISTENING"') do (
        echo         Bind: %%A  ^(PID %%B^)
    )
) else (
    echo       [NOTE] Server is NOT currently running on Port %APP_PORT%. Start it with start_windows.bat.
)

:: 6. Show network & third-party firewall diagnostics
echo [6/6] Verifying firewall rule, network adapters, and 3rd-party security software...
netsh advfirewall firewall show rule name="HIT Attendance Server (TCP-In %APP_PORT%)" >nul 2>&1
if %errorlevel% equ 0 (
    echo       Windows Firewall rule "HIT Attendance Server (TCP-In %APP_PORT%)" is ACTIVE ^(Domain, Private, Public^).
) else (
    echo       [WARNING] Could not verify Windows Firewall rule! Check Windows Defender Firewall service.
)

powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$av = Get-CimInstance -Namespace root/SecurityCenter2 -ClassName FirewallProduct -ErrorAction SilentlyContinue; " ^
  "if ($av) { foreach ($p in $av) { Write-Host ('      [3rd-Party Firewall Detected] ' + $p.displayName + ' (state=' + $p.productState + ')') } }"

echo.
echo ==============================================================
echo   Windows Firewall is configured for Port %APP_PORT%.
echo ==============================================================
echo.
echo   Active Network Profiles:
powershell -NoProfile -ExecutionPolicy Bypass -Command "Get-NetConnectionProfile -ErrorAction SilentlyContinue | ForEach-Object { Write-Host ('      ' + $_.InterfaceAlias + ' (' + $_.Name + '): ' + $_.NetworkCategory) }"
echo.
echo   Connect from OTHER computers on the same network using:
powershell -NoProfile -ExecutionPolicy Bypass -Command "Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue | Where-Object { $_.IPAddress -notlike '127.*' -and $_.IPAddress -notlike '169.254.*' -and $_.InterfaceAlias -notmatch 'vEthernet|WSL|Docker|VMware|VirtualBox|Loopback' } | ForEach-Object { Write-Host ('      http://' + $_.IPAddress + ':%APP_PORT%  [' + $_.InterfaceAlias + ']') }"
echo.
echo   If another PC STILL cannot connect:
echo     1. Make sure start_windows.bat ^(or server.py^) is running on THIS PC.
echo     2. If a 3rd-Party Firewall/Antivirus ^(Quick Heal, Kaspersky, McAfee,
echo        Norton, ESET, Bitdefender, Sophos^) was detected above, open its
echo        Firewall settings and allow TCP Port %APP_PORT% and python.exe.
echo     3. Check that your college router/Wi-Fi does not block Port %APP_PORT%
echo        between Wi-Fi and Wired LAN ^(try connecting both PCs to same switch/Wi-Fi^).
echo ==============================================================
if "%AUTO_MODE%"=="1" (
    timeout /t 2 >nul
    exit /b 0
)
pause
