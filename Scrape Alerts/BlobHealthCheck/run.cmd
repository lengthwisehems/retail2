@echo off
setlocal EnableExtensions
REM ==========================================================================
REM  BlobHealthCheck WebJob - once a day, looks at every brand's CSVs in blob
REM  storage and emails "[Brand] [Brand2] Need to Be Reviewed" when a brand
REM  missed a run, sent a near-empty file, or shrank a lot vs. the same run
REM  the day before. Schedule is in settings.job (next to this file).
REM  Needs scrape_alert.py in this same folder.
REM ==========================================================================
set "PY=D:\home\python3111x64\python.exe"
if not exist "%PY%" (
    echo([ERROR] Python not found at "%PY%".
    exit /b 9009
)
set "PYTHONUNBUFFERED=1"
set "PYTHONIOENCODING=utf-8"

echo Ensuring azure-storage-blob is installed...
"%PY%" -m pip install --disable-pip-version-check -q azure-storage-blob
if errorlevel 1 echo([WARN] pip reported an error; the check may fail.

"%PY%" "%~dp0scrape_alert.py" blobcheck
set "RC=%ERRORLEVEL%"
endlocal & exit /b %RC%
