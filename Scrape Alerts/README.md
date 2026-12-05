# Scrape Alerts — setup

Three emails:

| Email subject | When | Sent by |
|---|---|---|
| `[Staud] [Edyson] Failed` | At the end of a scrape run, for any brand whose scraper failed | the scraper WebJob's `run.cmd` |
| `[Staud] Used a Fallback` | At the end of a scrape run, for any brand that finished but printed an `[ALERT]` line (it worked around a problem, e.g. Staud's GraphQL was blocked, so its file still looks normal) | the scraper WebJob's `run.cmd` |
| `[Edyson] [RamyBrook] Need to Be Reviewed` | Every morning at 8:00 for any brand that missed a run, sent a near-empty file (< 25 KB), or shrank 40%+ vs. the same run the day before | the new `BlobHealthCheck` WebJob |

Each email body lists the reason for each brand. Set `ALERT_INCLUDE_DETAILS` to `0` if you want subject-only emails.

## What's in this folder

- `scrape_alert.py`: the alert script, used by both WebJobs
- `DailyScrape (patched)\run.cmd`: your run.cmd with 4 small edits (see below)
- `BlobHealthCheck\`: a new WebJob (`run.cmd`, `settings.job`, `scrape_alert.py`)
- `test_run_cmd_logic.cmd`: double-click it to check the run.cmd edits on your PC
- `test_scrape_alert.py`: automated tests for the Python script (`python test_scrape_alert.py`; needs `pip install aiosmtpd` for the email test)

## Step 1: Make the email sender (Logic App, about 10 minutes)

The script posts the subject and body to a Logic App, and the Logic App sends the email from your Outlook (or Gmail) account. No passwords are stored in the code.

1. Azure portal → **Create a resource** → **Logic App** → pick the **Consumption** plan (you pay per run, so a couple of emails a day costs pennies). Use the same resource group as the scrapers.
2. Open it → **Logic app designer** → trigger: **When an HTTP request is received**.
   Request Body JSON Schema:
   ```json
   {"type":"object","properties":{"subject":{"type":"string"},"body":{"type":"string"},"body_html":{"type":"string"}}}
   ```
3. **+ New step** → **Office 365 Outlook → Send an email (V2)**, signed in with your Length Wise account (or **Gmail → Send email**).
   - To: your address
   - Subject: pick `subject` from Dynamic content
   - Body: click in the box, then the lightning-bolt icon (or type `/` → Insert dynamic content),
     and pick `body_html`. Use `body_html` rather than `body`: Outlook's body box is HTML, which
     ignores plain line breaks, so `body` would run all the brands together on one line.
     (Gmail's Send email has the same HTML body; use `body_html` there too.)
4. **Save** → open the trigger again and copy the **HTTP URL**.
5. App Service (the one running the scrapers) → **Settings → Environment variables** → **+ Add**:
   - `ALERT_WEBHOOK_URL` = the URL from step 4
   → **Apply**.

Treat that URL like a password: anyone who has it can send you an email.

## Step 2: Patch the scraper WebJob

Copy `scrape_alert.py` into the DailyScrape WebJob, **next to run.cmd**, and replace run.cmd with the patched one.
If you have separate noon and midnight jobs, make the same 4 edits in each job's run.cmd:

1. After `set "SIZE_THRESHOLD=25600"`:
   ```bat
   set "FAILED_LIST=%LOGS%\failed_brands_this_run.txt"
   if exist "%FAILED_LIST%" del /f /q "%FAILED_LIST%"
   ```
2. In `:RunScraper`, right under `echo([ERROR] !SCRAPER_NAME! failed: !FAIL_REASON!`:
   ```bat
       >>"!FAILED_LIST!" echo(!SCRAPER_NAME!
   ```
3. Replace `call :ReturnFinalExit` with:
   ```bat
   if exist "%ROOT%scrape_alert.py" (
       "%PY%" "%ROOT%scrape_alert.py" failures --list "%FAILED_LIST%"
   ) else (
       echo([WARN] scrape_alert.py not found next to run.cmd; failure email skipped.
   )
   goto :ReturnFinalExit
   ```
4. Make the last lines of the file:
   ```bat
   :ReturnFinalExit
   endlocal & exit /b %FINAL_EXIT%
   ```

Then 3 more lines for the **Used a Fallback** email (already in `DailyScrape (fixed 11-23)\run.cmd`):

5. Right under the two `FAILED_LIST` lines from edit 1:
   ```bat
   set "RAN_LIST=%LOGS%\ran_brands_this_run.txt"
   set "RAN_SEP=|"
   if exist "%RAN_LIST%" del /f /q "%RAN_LIST%"
   ```
6. In `:RunScraper`, right under the line that starts `if exist "!LOGFILE!.err"`:
   ```bat
   >>"!RAN_LIST!" echo(!SCRAPER_NAME!!RAN_SEP!!LOGFILE!
   ```
7. Under the `failures` line from edit 3:
   ```bat
       "%PY%" "%ROOT%scrape_alert.py" fallbacks --ran "%RAN_LIST%"
   ```

Edits 3 and 4 also fix why the job always said **Success**. `call :ReturnFinalExit` returned and then
ran into `:RunScraper` with no arguments (the `[WARN] RunScraper called with no arguments` line at the
end of your log), which exited with 0. Runs with a failed brand will now show **Failed** in Azure.

## Step 3: Add the daily blob check WebJob

App Service → **WebJobs** → **+ Add**:
- Name: `BlobHealthCheck`
- File: a zip of the three files in `BlobHealthCheck\` (put the files at the top level of the zip, not inside a folder)
- Type: **Triggered**; Triggers: **Scheduled**; CRON: `0 0 8 * * *` (8:00 every day, in your App Service's time zone)

It reads storage through `BLOB_CONNECTION_STRING`, which `daily_denim_import.py` already uses. If the
import runs in a different App Service, add that setting to this one too.

## Optional settings (App Service → Environment variables)

| Setting | Default | What it does |
|---|---|---|
| `ALERT_IGNORE_BRANDS` | (none) | Comma-separated folder names to skip, e.g. a retired brand: `Selfcontrast` |
| `ALERT_SIZE_DROP_PCT` | `40` | How much smaller than the same run yesterday counts as "review" |
| `ALERT_TINY_FILE_BYTES` | `25600` | Files under this size are treated as empty |
| `ALERT_STALE_GRACE_HOURS` | `4` | Extra hours past a brand's normal gap before "missed run" |
| `ALERT_INCLUDE_DETAILS` | `1` | `0` = subject-only emails |

## Testing from your PC (Command Prompt)

```bat
cd "C:\Users\carri\OneDrive - Length Wise\data scraping\1. All\Scrape Alerts"
pip install azure-storage-blob

REM print today's review email without sending it
python scrape_alert.py blobcheck --sas-file "..\..\2. Database Build\claude_blob_sas.txt" --dry-run

REM actually send a test email through the Logic App
set ALERT_WEBHOOK_URL=<paste the Logic App URL>
python scrape_alert.py blobcheck --sas-file "..\..\2. Database Build\claude_blob_sas.txt"
```

## How "Used a Fallback" decides

- A scraper prints a line containing `[ALERT] <what happened>` when it hits a problem it can work
  around. The run still succeeds and the CSV is uploaded, so neither "Failed" nor the 8:00 blob
  check would notice.
- `run.cmd` writes one `Brand|log path` line per scraper it ran. The script reads each brand log only
  from that brand's last `===== ... START - <Brand> =====` line (written by `run.cmd` before each run), so
  an old run's alerts are never sent again.
- The email lists each brand with its `[ALERT]` messages (up to 10 per brand).
- Staud prints `[ALERT]` when: GraphQL fails and products/Quantity Available come from the site's `.json`;
  the store inventory query fails or is refused (Instore/Online Inventory and Daily Purchase blank);
  the store token sees none of the jeans; the online warehouse location is missing; or GraphQL returns
  no Quantity Available, so it is read from the site's backup sources. A run with `--no-graphql` (testing) does not alert.
- Any other scraper can use it the same way: print a line containing `[ALERT]`.

## How "Need to Be Reviewed" decides

- **Missed run:** the script learns each brand's normal gap from its last 10 files (about 12 h for twice-a-day
  brands, 24 h for Haikure, Icon, Hudson, Ksubi and AnineBing). A brand is flagged when its newest file is older than
  that gap + 4 h. Arrival time comes from blob storage, so time zones in file names don't matter.
- **Near-empty:** any file from the last 24 h under 25 KB. It keeps flagging every day until the scraper is fixed.
- **Shrank:** any file from the last 24 h that is 40%+ smaller than the file from the same run the day before.
  It compares noon to noon and midnight to midnight, because some brands (e.g. EBdenim) are normally smaller at noon.
  A permanent drop is flagged once, then the new size becomes normal.
- Measurement files and `Output\Archive` are skipped.
