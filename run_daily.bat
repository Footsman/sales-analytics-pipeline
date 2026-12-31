@echo off
REM ---------------------------------------------------------------------
REM run_daily.bat -- the laptop half of the schedule.
REM
REM Snowflake cannot reach this machine, so the export and upload run
REM here and the Snowflake DAG picks up from the stage afterwards.
REM
REM Scheduled for 6:30am local. Windows Task Scheduler fires on local
REM time and follows daylight saving, so this lands at 13:30 UTC in
REM summer and 14:30 in winter. Both clear the source's 12:30 UTC SLA,
REM and both are well before the DAG at 16:00 UTC. Do not move it
REM earlier: 5:30am local is 12:00 UTC in summer, before the source is
REM ready, and the export would silently capture the previous day.
REM ---------------------------------------------------------------------

setlocal
cd /d "%~dp0"

if not exist out mkdir out

echo.>> out\daily.log
echo ===== %DATE% %TIME% =====>> out\daily.log

call .venv\Scripts\activate.bat

python export.py >> out\daily.log 2>&1
if errorlevel 1 (
  echo EXPORT FAILED - upload skipped>> out\daily.log
  exit /b 1
)

python upload.py >> out\daily.log 2>&1
if errorlevel 1 (
  echo UPLOAD FAILED>> out\daily.log
  exit /b 1
)

echo OK>> out\daily.log
exit /b 0
