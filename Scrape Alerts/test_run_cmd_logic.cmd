@echo off
REM ==========================================================================
REM  test_run_cmd_logic.cmd - checks the four run.cmd edits on your own PC.
REM  Double-click it (or run it from Command Prompt). Nothing is scraped or
REM  emailed; it uses fake brands and a temp folder. Prints PASS or FAIL.
REM ==========================================================================
setlocal EnableExtensions
if "%~1"=="__inner" goto :Inner

set "T=%TEMP%\scrape_alert_selftest"
if not exist "%T%" mkdir "%T%"
set "PASS=1"

echo Running the patched control flow with ABrand=ok, Staud=fail, Edyson=fail...
call "%~f0" __inner > "%T%\out.txt" 2>&1
set "RC=%ERRORLEVEL%"
type "%T%\out.txt"
echo.

if "%RC%"=="1" (echo PASS: run exits with code 1 when a brand fails, so Azure shows Failed) else (echo FAIL: exit code was %RC%, expected 1& set "PASS=0")

findstr /c:"RunScraper called with no arguments" "%T%\out.txt" >nul
if errorlevel 1 (echo PASS: no fall-through into :RunScraper at the end) else (echo FAIL: script still falls through into :RunScraper& set "PASS=0")

findstr /x /c:"OldBrandFromLastRun" "%T%\failed_brands_this_run.txt" >nul
if errorlevel 1 (echo PASS: last run's list was cleared) else (echo FAIL: old list not cleared& set "PASS=0")

set "LIST="
for /f "usebackq delims=" %%L in ("%T%\failed_brands_this_run.txt") do call set "LIST=%%LIST%%[%%L]"
if "%LIST%"=="[Staud][Edyson]" (echo PASS: failed list = %LIST%) else (echo FAIL: failed list = "%LIST%", expected [Staud][Edyson]& set "PASS=0")

echo.
if "%PASS%"=="1" (echo ALL CHECKS PASSED) else (echo SOME CHECKS FAILED)
pause
endlocal & exit /b 0


REM ----- below mirrors the patched run.cmd structure -----
:Inner
set "LOGS=%TEMP%\scrape_alert_selftest"
set "FINAL_EXIT=0"

REM pretend last run left a list behind
echo OldBrandFromLastRun>"%LOGS%\failed_brands_this_run.txt"

REM ---------- Failed-brand list for the email alert (cleared every run) ----------
set "FAILED_LIST=%LOGS%\failed_brands_this_run.txt"
if exist "%FAILED_LIST%" del /f /q "%FAILED_LIST%"

call :RunScraper "ABrand" 0
call :UpdateFinalExit %ERRORLEVEL%
call :RunScraper "Staud" 1
call :UpdateFinalExit %ERRORLEVEL%
call :RunScraper "Edyson" 3
call :UpdateFinalExit %ERRORLEVEL%

if "%FINAL_EXIT%"=="0" (
    echo [INFO] Overall status: SUCCESS
) else (
    echo [INFO] Overall status: HARD FAILURE code %FINAL_EXIT%
)

REM --- (real run.cmd calls scrape_alert.py here) ---
echo [INFO] would run: scrape_alert.py failures --list "%FAILED_LIST%"

goto :ReturnFinalExit

:RunScraper
if "%~1"=="" (
    echo [WARN] RunScraper called with no arguments. Skipping.
    exit /b 0
)
setlocal EnableExtensions EnableDelayedExpansion
set "SCRAPER_NAME=%~1"
set "SCRAPER_EXIT=%~2"
if !SCRAPER_EXIT! equ 0 (
    echo([OK] !SCRAPER_NAME! generated CSVs.
) else (
    echo([ERROR] !SCRAPER_NAME! failed: Python exited with code !SCRAPER_EXIT!.
    >>"!FAILED_LIST!" echo(!SCRAPER_NAME!
)
endlocal & exit /b %SCRAPER_EXIT%

:UpdateFinalExit
if not "%~1"=="0" if "%FINAL_EXIT%"=="0" set "FINAL_EXIT=%~1"
exit /b 0

:ReturnFinalExit
endlocal & exit /b %FINAL_EXIT%
