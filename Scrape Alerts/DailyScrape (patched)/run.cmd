@echo off
setlocal EnableExtensions

REM ---------- Python from Site Extension ----------
set "PY=D:\home\python3111x64\python.exe"
if not exist "%PY%" (
    echo([ERROR] Python not found at "%PY%". Ensure App Service is 64-bit and Python 3.11 x64 Site Extension is installed.
    exit /b 9009
)
for %%D in ("%PY%") do set "PY_DIR=%%~dpD"
set "PATH=%PY_DIR%;%PY_DIR%Scripts;%PATH%"
set "PYTHONUNBUFFERED=1"
set "PYTHONIOENCODING=utf-8"

REM ---------- Persistent folders ----------
set "ROOT=%~dp0"
set "OUT=%HOME%\data\outputs"
set "LOGS=%HOME%\data\logs"
if not exist "%OUT%"  mkdir "%OUT%"
if not exist "%LOGS%" mkdir "%LOGS%"

REM ---------- Playwright browser cache (persistent across runs) ----------
set "PLAYWRIGHT_BROWSERS_PATH=%HOME%\playwright-browsers"
if not exist "%PLAYWRIGHT_BROWSERS_PATH%" mkdir "%PLAYWRIGHT_BROWSERS_PATH%"

set "FINAL_EXIT=0"
set "BRANDS=ABrand AGJeans AMO DL1961 Edyson Fidelity Frame GoodAmerican Haikure IconDenim LAgence MotherDenim Neuw Paige Pistola RamyBrook ReDone Rollas Rudes Selfcontrast Staud Triarchy Warpweft"
set "SIZE_THRESHOLD=25600"

REM ---------- Failed-brand list for the email alert (cleared every run) ----------
set "FAILED_LIST=%LOGS%\failed_brands_this_run.txt"
if exist "%FAILED_LIST%" del /f /q "%FAILED_LIST%"

echo Ensuring required Python packages...
"%PY%" -m pip cache purge >nul 2>&1
"%PY%" -m pip install --disable-pip-version-check -q requests openpyxl beautifulsoup4 lxml html5lib
if errorlevel 1 (
    echo([WARN] Package installation reported an error; scrapers may fail if dependencies are missing.
) else (
    echo Packages verified.
)
echo Installing Playwright for browser-based scrapers...
REM Pin to the same version you have locally (run "python -m playwright --version" on your machine).
REM Pinning prevents pip from silently upgrading to a new version, which would require
REM downloading a different Chromium build and force a re-download on every run.
"%PY%" -m pip install --disable-pip-version-check -q "playwright==1.56.0"
if errorlevel 1 (
    echo([WARN] Playwright package install failed; browser-based scraping will be skipped.
) else (
    REM Always call playwright install — it exits in ~2 s when the right browser is already
    REM present, and downloads only when something is missing.  A folder-name check is
    REM unreliable because Playwright has used both "chromium-XXXX" and
    REM "chromium_headless_shell-XXXX" naming schemes across versions.
    "%PY%" -m playwright install chromium
    if errorlevel 1 (
        echo([WARN] Playwright Chromium browser install failed; browser-based scraping will be skipped.
    ) else (
        echo Playwright Chromium ready.
    )
)
"%PY%" -V


REM ---------- Run each scraper ----------
call :RunScraper "ABrand"      "%ROOT%ABrand\abrand_inventory.py"                   "%OUT%\ABrand\Output"           "%LOGS%\ABrand\abrand_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "AGJeans"     "%ROOT%AGJeans\agjeans_inventory.py"                 "%OUT%\AGJeans\Output"          "%LOGS%\AGJeans\agjeans_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "AMO"         "%ROOT%AMO\amo_inventory.py"                         "%OUT%\AMO\Output"              "%LOGS%\AMO\amo_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "AnineBing"         "%ROOT%AnineBing\aninebing_inventory.py"                         "%OUT%\AnineBing\Output"              "%LOGS%\AnineBing\aninebing_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "AYR"         "%ROOT%AYR\ayr_inventory.py"                         "%OUT%\AYR\Output"              "%LOGS%\AMO\ayr_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "BetroSimone"      "%ROOT%BetroSimone\betrosimone_inventory.py"                   "%OUT%\BetroSimone\Output"           "%LOGS%\BetroSimone\betrosimone_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "CitizensofHumanity"      "%ROOT%CitizensofHumanity\citizensofhumanity_inventory.py"                   "%OUT%\CitizensofHumanity\Output"           "%LOGS%\CitizensofHumanity\citizensofhumanity_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "DL1961"      "%ROOT%DL1961\dl1961_inventory.py"                   "%OUT%\DL1961\Output"           "%LOGS%\DL1961\dl1961_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "EBdenim" "%ROOT%EBdenim\EBdenim_inventory.py" "%OUT%\EBdenim\Output" "%LOGS%\EBdenim\ebdenim_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Edyson" "%ROOT%Edyson\edyson_inventory.py" "%OUT%\Edyson\Output" "%LOGS%\Edyson\edyson_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "FavoriteDaughter" "%ROOT%FavoriteDaughter\favoritedaughter_inventory.py" "%OUT%\FavoriteDaughter\Output" "%LOGS%\FavoriteDaughter\favoritedaughter_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Fidelity"    "%ROOT%Fidelity\fidelity_inventory.py"               "%OUT%\Fidelity\Output"         "%LOGS%\Fidelity\fidelity_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Frame"       "%ROOT%Frame\frame_inventory.py"                     "%OUT%\Frame\Output"            "%LOGS%\Frame\frame_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "GoodAmerican" "%ROOT%GoodAmerican\Goodamerican_inventory.py"      "%OUT%\GoodAmerican\Output"     "%LOGS%\GoodAmerican\ga_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Haikure"     "%ROOT%Haikure\haikure_inventory.py"                 "%OUT%\Haikure\Output"          "%LOGS%\Haikure\haikure_inventory.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Hudson"     "%ROOT%Hudson\hudson_inventory.py"                 "%OUT%\Hudson\Output"          "%LOGS%\Hudson\hudson_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "IconDenim"   "%ROOT%Icon\icon_inventory.py"                       "%OUT%\IconDenim\Output"        "%LOGS%\IconDenim\icon_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Ksubi"   "%ROOT%Ksubi\ksubi_inventory.py"                       "%OUT%\Ksubi\Output"        "%LOGS%\Ksubi\ksubi_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "LAgence"     "%ROOT%LAgence\lagence_inventory.py"                 "%OUT%\LAgence\Output"          "%LOGS%\LAgence\lagence_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "MotherDenim" "%ROOT%MotherDenim\motherdenim_inventory.py"         "%OUT%\MotherDenim\Output"      "%LOGS%\MotherDenim\motherdenim_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Neuw"        "%ROOT%Neuw\neuw_inventory.py"                       "%OUT%\Neuw\Output"             "%LOGS%\Neuw\neuw_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Paige"       "%ROOT%Paige\paige_inventory.py"                     "%OUT%\Paige\Output"            "%LOGS%\Paige\paige_inventory.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Pistola"     "%ROOT%Pistola\pistola_inventory.py"                 "%OUT%\Pistola\Output"          "%LOGS%\Pistola\pistola_inventory.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "RamyBrook"   "%ROOT%RamyBrook\ramybrook_pants_inventory.py"       "%OUT%\RamyBrook\Output"        "%LOGS%\RamyBrook\ramybrook_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "ReDone"      "%ROOT%ReDone\redone_inventory.py"                   "%OUT%\ReDone\Output"           "%LOGS%\ReDone\redone_inventory.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Rollas"      "%ROOT%Rollas\rollas_inventory.py"                   "%OUT%\Rollas\Output"           "%LOGS%\Rollas\rollas_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Rudes"       "%ROOT%Rudes\rudes_inventory.py"                     "%OUT%\Rudes\Output"            "%LOGS%\Rudes\rudes_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Selfcontrast" "%ROOT%Selfcontrast\selfcontrast_inventory.py"      "%OUT%\Selfcontrast\Output"     "%LOGS%\Selfcontrast\selfcontrast_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Staud"       "%ROOT%Staud\staud_inventory.py"                     "%OUT%\Staud\Output"            "%LOGS%\Staud\staud_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Triarchy" "%ROOT%Triarchy\triarchy_inventory.py" "%OUT%\Triarchy\Output" "%LOGS%\Triarchy\triarchy_run.log"
call :UpdateFinalExit %ERRORLEVEL%

call :RunScraper "Warpweft"    "%ROOT%Warpweft\warpweft_inventory.py"               "%OUT%\Warpweft\Output"         "%LOGS%\Warpweft\warpweft_run.log"
call :UpdateFinalExit %ERRORLEVEL%


REM ===== Upload outputs to Blob Storage via Managed Identity (AzCopy MSI auto-login) =====
call :DoAzCopy
goto :AfterAzCopy

:DoAzCopy
  echo Copying files to Azure Storage (Managed Identity)...

  REM ---- AzCopy cache/plan/log folders under HOME (safe on App Service) ----
  set "LOCALAPPDATA=%HOME%\data\azcopy"
  if not exist "%LOCALAPPDATA%" mkdir "%LOCALAPPDATA%"
  set "AZCOPY_LOG_LOCATION=%LOCALAPPDATA%\logs"
  if not exist "%AZCOPY_LOG_LOCATION%" mkdir "%AZCOPY_LOG_LOCATION%"
  set "AZCOPY_JOB_PLAN_LOCATION=%LOCALAPPDATA%\plans"
  if not exist "%AZCOPY_JOB_PLAN_LOCATION%" mkdir "%AZCOPY_JOB_PLAN_LOCATION%"

  REM ---- Use MSI at run-time (no azcopy login, no token saved) ----
  set "AZCOPY_AUTO_LOGIN_TYPE=MSI"
  REM Optional: if your subscription uses multiple tenants, set the tenant ID too:
  REM set "AZCOPY_TENANT_ID=<your-tenant-guid>"

  REM ---- Diagnostics (safe) ----
  azcopy --version
  azcopy --version >nul 2>&1
  if errorlevel 1 (
    echo([WARN] AzCopy is not available in PATH. Ensure the App Service image includes AzCopy or add it via Site Extensions.
    exit /b 0
  )
  echo(AZCOPY_LOG_LOCATION=%AZCOPY_LOG_LOCATION%
  echo(AZCOPY_JOB_PLAN_LOCATION=%AZCOPY_JOB_PLAN_LOCATION%
  echo(AZCOPY_AUTO_LOGIN_TYPE=%AZCOPY_AUTO_LOGIN_TYPE%
  if defined AZCOPY_TENANT_ID echo(AZCOPY_TENANT_ID=%AZCOPY_TENANT_ID%

  REM ---- Confirm there are files to upload (recursive) ----
  dir /b /s "%OUT%\*.csv" >nul 2>&1
  if errorlevel 1 (
    echo([INFO] No CSV files found to upload.
    exit /b 0
  )

  REM ---- Copy: MSI auth happens automatically at command time ----
  azcopy copy "%OUT%" "https://lengthwisescraperstorage.blob.core.windows.net/scraperoutput" --recursive --from-to=LocalBlob --include-pattern="*.csv" --overwrite=ifSourceNewer
  if errorlevel 1 (
    echo([WARN] azcopy copy failed ^(non-fatal^). See logs in "%AZCOPY_LOG_LOCATION%".
    if defined AZCOPY_SAS_URL (
      echo([INFO] Trying SAS fallback...
      REM Replace <SAS_URL> with your container URL + SAS from the portal.
      REM Example shape:
      REM   https://lengthwisescraperstorage.blob.core.windows.net/scraperoutput?<SAS>
      azcopy copy "%OUT%" "%AZCOPY_SAS_URL%" --recursive --from-to=LocalBlob --include-pattern="*.csv" --overwrite=ifSourceNewer
      if errorlevel 1 (
        echo([WARN] azcopy SAS copy failed ^(non-fatal^). Check "%AZCOPY_LOG_LOCATION%".
      ) else (
        echo(AzCopy SAS fallback completed.
      )
    ) else (
      echo([INFO] SAS fallback not attempted; set AZCOPY_SAS_URL to enable it.
    )
  ) else (
    echo(AzCopy completed.
  )

  exit /b 0
:AfterAzCopy

echo [INFO] Removing CSV files older than 30 days...
set "_CLEANUP_OUT=%OUT%"
powershell -NoProfile -Command "Get-ChildItem $env:_CLEANUP_OUT -Recurse -File -Filter *.csv | Where-Object { $_.LastWriteTime -lt (Get-Date).AddDays(-30) } | ForEach-Object { Remove-Item $_.FullName -Force; Write-Output ('[INFO] Deleted: ' + $_.Name) }"
echo [INFO] Old CSV cleanup complete.

echo [INFO] Output directory snapshot:
for %%B in (%BRANDS%) do (
  if exist "%OUT%\%%B\Output" (
    echo(   %OUT%\%%B
    for /f "usebackq delims=" %%F in (`dir /a:-d /b "%OUT%\%%B\Output\*.csv" 2^>nul`) do echo(      %%F
  ) else (
    echo(   [INFO] No output folder for %%B
  )
)

rem --- Final summary and exit code visibility ---
if "%FINAL_EXIT%"=="0" (
    echo [INFO] Overall status: SUCCESS (soft per-brand issues, if any, do not fail job)
) else (
    echo [INFO] Overall status: HARD FAILURE code %FINAL_EXIT%
)

REM --- Email "[Brand] [Brand2] Failed" if any scraper failed this run ---
if exist "%ROOT%scrape_alert.py" (
    "%PY%" "%ROOT%scrape_alert.py" failures --list "%FAILED_LIST%"
) else (
    echo([WARN] scrape_alert.py not found next to run.cmd; failure email skipped.
)

REM goto, not call: "call" came back here and fell through into :RunScraper,
REM which exited 0 and made every run show "Success" in Azure.
goto :ReturnFinalExit

REM ---------------------------------------------------------------------------
REM  Subroutine that runs one scraper, harvests CSVs, and logs the outcome
REM    %1 - friendly name
REM    %2 - Python script (full path)
REM    %3 - destination output directory under %OUT%
REM    %4 - log file path under %LOGS%
REM ---------------------------------------------------------------------------
:RunScraper
if "%~1"=="" (
    echo [WARN] RunScraper called with no arguments. Skipping.
    exit /b 0
)
setlocal EnableExtensions EnableDelayedExpansion
set "SCRAPER_NAME=%~1"
set "SCRIPT=%~2"
set "OUTDIR=%~3"
set "LOGFILE=%~4"

set "SCRAPER_START=%DATE% %TIME%"
set "PYTHON_EXIT=0"
set "SCRAPER_EXIT=0"
set "FAIL_REASON="
set "CSV_COUNT=0"
set "CSV_OVER_THRESHOLD=0"
set "MAX_CSV_SIZE=0"
set "MIN_CSV_SIZE="
set "FIRST_CSV="
set "ROBO_EXIT=0"

if not exist "!OUTDIR!" mkdir "!OUTDIR!"
for %%L in ("!LOGFILE!") do if not exist "%%~dpL" mkdir "%%~dpL"

for %%S in ("!SCRIPT!") do set "SCRIPT_DIR=%%~dpS"
set "LEGACY_SOURCE=!SCRIPT_DIR!Output"
set "LEGACY_DEST=!OUTDIR!"

echo ===== !SCRAPER_START! START - !SCRAPER_NAME! =====>>"!LOGFILE!"
echo([INFO] !SCRAPER_START! - Starting !SCRAPER_NAME!...
set "_RUN_PY=!PY!"
set "_RUN_SCRIPT=!SCRIPT!"
set "_RUN_LOG=!LOGFILE!"
powershell -NoProfile -NonInteractive -Command "& { $p=Start-Process -FilePath $env:_RUN_PY -ArgumentList @($env:_RUN_SCRIPT) -NoNewWindow -PassThru -RedirectStandardOutput ($env:_RUN_LOG+'.out') -RedirectStandardError ($env:_RUN_LOG+'.err'); $ok=$p.WaitForExit(1500000); if(-not $ok){Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue; Add-Content -Encoding UTF8 $env:_RUN_LOG '[WARN] Scraper killed after 25-minute timeout.'; exit 124}; exit $p.ExitCode }"
set "PYTHON_EXIT=%ERRORLEVEL%"
if exist "!LOGFILE!.out" (type "!LOGFILE!.out" >> "!LOGFILE!" 2>nul & del /f /q "!LOGFILE!.out" 2>nul)
if exist "!LOGFILE!.err" (type "!LOGFILE!.err" >> "!LOGFILE!" 2>nul & del /f /q "!LOGFILE!.err" 2>nul)
set "SCRAPER_EXIT=!PYTHON_EXIT!"
if not "!PYTHON_EXIT!"=="0" (
    if "!PYTHON_EXIT!"=="124" (
        set "FAIL_REASON=Scraper killed after 25-minute timeout."
    ) else (
        set "FAIL_REASON=Python exited with code !PYTHON_EXIT!."
    )
)

if defined LEGACY_SOURCE if defined LEGACY_DEST if exist "!LEGACY_SOURCE!" (
    robocopy "!LEGACY_SOURCE!" "!LEGACY_DEST!" *.csv /E /XO /NFL /NDL >>"!LOGFILE!" 2>&1
    set "ROBO_EXIT=%ERRORLEVEL%"
    if !ROBO_EXIT! geq 8 (
        echo([WARN] Robocopy reported an error ^(exit !ROBO_EXIT!^) while harvesting !SCRAPER_NAME! CSVs from "!LEGACY_SOURCE!".
    ) else if !ROBO_EXIT! gtr 0 (
        echo([INFO] Harvested CSV updates for !SCRAPER_NAME! from "!LEGACY_SOURCE!" ^(exit !ROBO_EXIT!^).
    )
) else (
    echo([INFO] Skipping legacy CSV harvest ^(no configured LEGACY_SOURCE/DEST^).
)

for /f "delims=" %%C in ('dir /b "!OUTDIR!\*.csv" 2^>nul') do (
    set /a CSV_COUNT+=1
    if not defined FIRST_CSV set "FIRST_CSV=%%C"
    for %%S in ("!OUTDIR!\%%C") do (
        set "CURRENT_SIZE=%%~zS"
    )
    if defined CURRENT_SIZE (
        if !CURRENT_SIZE! gtr !MAX_CSV_SIZE! set "MAX_CSV_SIZE=!CURRENT_SIZE!"
        if not defined MIN_CSV_SIZE (
            set "MIN_CSV_SIZE=!CURRENT_SIZE!"
        ) else if !CURRENT_SIZE! lss !MIN_CSV_SIZE! set "MIN_CSV_SIZE=!CURRENT_SIZE!"
        if !CURRENT_SIZE! geq !SIZE_THRESHOLD! set /a CSV_OVER_THRESHOLD+=1
    )
)

if defined FIRST_CSV (
    set "CSV_SAMPLE_DESC=sample !FIRST_CSV!"
) else (
    set "CSV_SAMPLE_DESC="
)

if defined CSV_SAMPLE_DESC (
    set "CSV_SAMPLE_SNIPPET=; !CSV_SAMPLE_DESC!"
) else (
    set "CSV_SAMPLE_SNIPPET="
)

if !CSV_COUNT! gtr 0 (
    if !CSV_OVER_THRESHOLD! gtr 0 (
        if !SCRAPER_EXIT! equ 0 (
            rem success path handled later
        ) else (
            if defined FAIL_REASON (
                set "FAIL_REASON=!FAIL_REASON! CSVs were generated; largest !MAX_CSV_SIZE! bytes!CSV_SAMPLE_SNIPPET!; process exit !SCRAPER_EXIT!."
            ) else (
                set "FAIL_REASON=CSVs were generated; largest !MAX_CSV_SIZE! bytes!CSV_SAMPLE_SNIPPET!; process exit !SCRAPER_EXIT!."
            )
        )
    ) else (
        if !SCRAPER_EXIT! equ 0 set "SCRAPER_EXIT=3"
        if defined FAIL_REASON (
            set "FAIL_REASON=!FAIL_REASON! Largest CSV is !MAX_CSV_SIZE! bytes!CSV_SAMPLE_SNIPPET!; below the 100KB threshold."
        ) else (
            set "FAIL_REASON=Largest CSV under !OUTDIR! is !MAX_CSV_SIZE! bytes!CSV_SAMPLE_SNIPPET!; below the 100KB threshold !SIZE_THRESHOLD! bytes."
        )
    )
) else (
    if !SCRAPER_EXIT! equ 0 (
        set "SCRAPER_EXIT=2"
        set "FAIL_REASON=No CSV files were copied into !OUTDIR! despite a zero exit code."
    ) else if not defined FAIL_REASON (
        set "FAIL_REASON=Python exited with code !SCRAPER_EXIT! and no CSV files were copied into !OUTDIR!."
    )
)

set "SCRAPER_END=%DATE% %TIME%"

if !SCRAPER_EXIT! equ 0 (
    echo(===== !SCRAPER_END! DONE - !SCRAPER_NAME! =====>>"!LOGFILE!"
    if defined CSV_SAMPLE_DESC (
        echo([OK] !SCRAPER_NAME! generated !CSV_COUNT! CSVs under !OUTDIR!; largest !MAX_CSV_SIZE! bytes; !CSV_SAMPLE_DESC!.
    ) else (
        echo([OK] !SCRAPER_NAME! generated !CSV_COUNT! CSVs under !OUTDIR!; largest !MAX_CSV_SIZE! bytes.
    )
) else (
    echo(===== !SCRAPER_END! FAIL - !SCRAPER_NAME! exit !SCRAPER_EXIT! =====>>"!LOGFILE!"
    if not defined FAIL_REASON set "FAIL_REASON=Unknown failure; review the brand log for details."
    echo([ERROR] !SCRAPER_NAME! failed: !FAIL_REASON!
    >>"!FAILED_LIST!" echo(!SCRAPER_NAME!
    if exist "!LOGFILE!" (
        echo([INFO] Review log for details: !LOGFILE!
        call :TailLog "!SCRAPER_NAME!" "!LOGFILE!"
    ) else (
        echo([WARN] Log file could not be created at !LOGFILE!.
    )
)

echo End: !SCRAPER_END! exit !SCRAPER_EXIT!>>"!LOGFILE!"
echo(>>"!LOGFILE!"

endlocal & exit /b %SCRAPER_EXIT%

REM ---------------------------------------------------------------------------
REM  Capture the first non-zero exit code so Task Scheduler can retry
REM ---------------------------------------------------------------------------
:UpdateFinalExit
if not "%~1"=="0" if "%FINAL_EXIT%"=="0" set "FINAL_EXIT=%~1"
exit /b 0

:TailLog
setlocal EnableExtensions EnableDelayedExpansion
set "BRAND=%~1"
set "FILE=%~2"
if exist "!FILE!" (
  powershell -NoProfile -Command "Write-Output '----- Last 20 log lines for ' + $env:BRAND + ' -----'; Get-Content -LiteralPath $env:FILE -Tail 20" 2>nul
)
endlocal & exit /b 0

:ReturnFinalExit
REM Read FINAL_EXIT on the same line, before endlocal discards it.
endlocal & exit /b %FINAL_EXIT%
