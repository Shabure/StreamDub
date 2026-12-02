@echo off
setlocal EnableExtensions EnableDelayedExpansion
chcp 65001 >nul

set "APP_DIR=%~dp0"
cd /d "%APP_DIR%"

set "PY_EXE="

REM 1. Local .venv
call :try_python "%APP_DIR%.venv\Scripts\python.exe"
if defined PY_EXE goto :found_python

REM 2. Bundled portable Python
call :try_python "%APP_DIR%python\python.exe"
if defined PY_EXE goto :found_python

REM 3. Python from PATH (skipping Microsoft Store alias)
for /f "usebackq delims=" %%P in (`where python 2^>nul`) do (
    call :try_python "%%~fP"
    if defined PY_EXE goto :found_python
)

REM 4. Python Launcher py -3
where py >nul 2>&1
if not errorlevel 1 (
    for /f "usebackq delims=" %%P in (`py -3 -c "import sys; print(sys.executable)" 2^>nul`) do (
        call :try_python "%%~fP"
        if defined PY_EXE goto :found_python
    )
)

REM 5. Common Windows Python directories
for /d %%D in ("%LOCALAPPDATA%\Programs\Python\Python3*" "C:\Python3*" "%ProgramFiles%\Python3*") do (
    call :try_python "%%~fD\python.exe"
    if defined PY_EXE goto :found_python
)

echo [ERROR] Python 3.9 or newer was not found.
echo.
echo Install Python 3.12 from https://www.python.org/downloads/ (check "Add python.exe to PATH")
echo or run in terminal:
echo   winget install -e --id Python.Python.3.12
echo.
pause
exit /b 1

:found_python
set "LAUNCH_FILE=%TEMP%\streamdub_pyw_%RANDOM%_%RANDOM%.txt"
if exist "%LAUNCH_FILE%" del /f /q "%LAUNCH_FILE%" >nul 2>&1

"%PY_EXE%" "%APP_DIR%bootstrap.py" --ensure --write-launcher "%LAUNCH_FILE%"
set "BOOT_RC=%ERRORLEVEL%"

set "PYW_EXE=%PY_EXE%"
if exist "%LAUNCH_FILE%" (
    set /p PYW_EXE=<"%LAUNCH_FILE%"
    del /f /q "%LAUNCH_FILE%" >nul 2>&1
)
if not exist "%PYW_EXE%" set "PYW_EXE=%PY_EXE%"

if "%BOOT_RC%"=="1" (
    echo.
    echo [ERROR] Dependency check failed. Launch aborted.
    pause
    exit /b 1
)
if not "%BOOT_RC%"=="0" if not "%BOOT_RC%"=="2" (
    echo.
    echo [ERROR] Unexpected bootstrap.py exit code: %BOOT_RC%.
    pause
    exit /b %BOOT_RC%
)
if "%BOOT_RC%"=="2" (
    echo.
    echo [WARN] Some external tools are missing. Press any key to open GUI anyway.
    pause
)

if "%STREAMDUB_DRY_RUN%"=="1" (
    echo [DRY_RUN] "%PYW_EXE%" "%APP_DIR%app_gui.py"
    exit /b 0
)

start "" /D "%APP_DIR%" "%PYW_EXE%" "%APP_DIR%app_gui.py"
exit /b 0

:try_python
set "CAND=%~1"
if not exist "%CAND%" exit /b 1
echo "%CAND%" | findstr /I /C:"\WindowsApps\python.exe" >nul 2>&1
if not errorlevel 1 exit /b 1
"%CAND%" -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 9) else 1)" >nul 2>&1
if errorlevel 1 exit /b 1
set "PY_EXE=%CAND%"
exit /b 0
