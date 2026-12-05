"""
scrape_alert.py - email alerts for the Lengthwise scrapers.

Two checks, two separate emails:

  1. FAILURES  (run at the end of the scraper WebJob's run.cmd)
     Reads the list of brands whose scraper failed in this run and sends
         Subject: [Staud] [Selfcontrast] Failed

         python scrape_alert.py failures --list  "D:\\home\\data\\logs\\failed_brands_this_run.txt"
         python scrape_alert.py failures --log   "path\\to\\webjob_output_log.txt"   (scans for "[ERROR] <Brand> failed")

  1b. FALLBACKS  (run at the end of the scraper WebJob's run.cmd, after FAILURES)
     A scraper that hits a problem it can work around (e.g. Staud: GraphQL blocked, so
     Quantity Available comes from the site's .json and the store inventory columns are
     blank) still writes a normal-looking CSV, so FAILURES and BLOB CHECK never see it.
     Such scrapers print a line containing "[ALERT] <what happened>". run.cmd writes one
     "<Brand>|<log path>" line per scraper it ran; this reads each brand log from that
     brand's last "START - <Brand>" marker (= this run only) and sends
         Subject: [Staud] Used a Fallback

         python scrape_alert.py fallbacks --ran "D:\\home\\data\\logs\\ran_brands_this_run.txt"

  2. BLOB CHECK  (run once a day as its own WebJob)
     Lists every CSV in the scraperoutput container and flags a brand when
       - no new file has arrived for longer than its normal gap + grace hours
         (normal gap is learned per brand: ~12 h for twice-a-day brands, ~24 h for once-a-day)
       - a file that arrived in the last 24 h is tiny (under ALERT_TINY_FILE_BYTES, default 25 KB,
         i.e. basically a header row)
       - a file that arrived in the last 24 h is ALERT_SIZE_DROP_PCT % (default 40 %) smaller than
         the same run the day before
     and sends
         Subject: [Edyson] [RamyBrook] [Staud] Need to Be Reviewed

         python scrape_alert.py blobcheck
         python scrape_alert.py blobcheck --sas-file "claude_blob_sas.txt" --dry-run   (local test)

Add --dry-run to any command to print the email instead of sending it.

Settings (Azure App Service > Configuration > Application settings, or environment variables):

  How to send (set ONE of these two):
    ALERT_WEBHOOK_URL      Logic App "When an HTTP request is received" URL (recommended)
    ALERT_SMTP_HOST        e.g. smtp.gmail.com  (plus the four below)
      ALERT_SMTP_PORT      default 587 (STARTTLS); 465 = SSL
      ALERT_SMTP_USER
      ALERT_SMTP_PASSWORD  (Gmail: an App Password, not your normal password)
      ALERT_EMAIL_TO       comma-separated
      ALERT_EMAIL_FROM     defaults to ALERT_SMTP_USER

  Where the blobs are (blobcheck only, set ONE):
    BLOB_CONNECTION_STRING  (already used by daily_denim_import.py)
    BLOB_SAS_URL            container URL + SAS token with read + list

  Optional tuning:
    ALERT_IGNORE_BRANDS       comma-separated folder names to skip (e.g. a retired brand)
    ALERT_SIZE_DROP_PCT       default 40
    ALERT_TINY_FILE_BYTES     default 25600
    ALERT_STALE_GRACE_HOURS   default 4
    ALERT_INCLUDE_DETAILS     1 (default) = one line per brand in the email body; 0 = subject only

Only the Python standard library is needed, except blobcheck, which needs azure-storage-blob.
"""

import argparse
import json
import os
import re
import smtplib
import statistics
import sys
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage

BLOB_CONTAINER = "scraperoutput"
BLOB_BASE_PATH = "outputs/"

FILENAME_RE = re.compile(r"_(\d{4}-\d{2}-\d{2})_(\d{2}-\d{2}-\d{2})\.csv$", re.IGNORECASE)
LOG_FAILED_RE = re.compile(r"\[ERROR\]\s+(\S+)\s+failed", re.IGNORECASE)
ALERT_LINE_RE = re.compile(r"\[ALERT\]\s*(.*\S)")
MAX_ALERTS_PER_BRAND = 10    # keep the email short if a scraper repeats itself

LOOKBACK_HOURS = 24          # size checks look at files that arrived in this window
SAME_RUN_TOLERANCE_H = 4     # "same run yesterday" = filename time 24 h earlier, +/- this
GAP_SAMPLE = 10              # how many recent gaps to learn the normal cadence from
DEFAULT_GAP_H = 24.0         # used when a brand has fewer than 3 files


# --------------------------------------------------------------------------- settings

def env_float(name, default):
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        print(f"[WARN] {name}={raw!r} is not a number; using {default}")
        return default


def env_list(name):
    return [x.strip() for x in os.environ.get(name, "").split(",") if x.strip()]


# --------------------------------------------------------------------------- email

def make_subject(brands, suffix):
    return " ".join(f"[{b}]" for b in brands) + f" {suffix}"


def send_alert(subject, body, dry_run=False):
    """Send one email. Returns True on success (or dry run)."""
    if os.environ.get("ALERT_INCLUDE_DETAILS", "1").strip() == "0":
        body = ""

    if dry_run:
        print("----- DRY RUN: email not sent -----")
        print(f"Subject: {subject}")
        if body:
            print(body)
        print("-----------------------------------")
        return True

    webhook = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    smtp_host = os.environ.get("ALERT_SMTP_HOST", "").strip()

    try:
        if webhook:
            data = json.dumps({"subject": subject, "body": body}).encode("utf-8")
            req = urllib.request.Request(webhook, data=data, method="POST",
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                if resp.status >= 300:
                    raise RuntimeError(f"webhook returned HTTP {resp.status}")
        elif smtp_host:
            port = int(os.environ.get("ALERT_SMTP_PORT", "587"))
            user = os.environ.get("ALERT_SMTP_USER", "")
            password = os.environ.get("ALERT_SMTP_PASSWORD", "")
            to = env_list("ALERT_EMAIL_TO")
            sender = os.environ.get("ALERT_EMAIL_FROM", "").strip() or user
            if not to or not sender:
                raise RuntimeError("ALERT_EMAIL_TO and ALERT_EMAIL_FROM/ALERT_SMTP_USER must be set")
            msg = EmailMessage()
            msg["Subject"] = subject
            msg["From"] = sender
            msg["To"] = ", ".join(to)
            msg.set_content(body or " ")
            if port == 465:
                server = smtplib.SMTP_SSL(smtp_host, port, timeout=30)
            else:
                server = smtplib.SMTP(smtp_host, port, timeout=30)
                server.ehlo()
                if server.has_extn("starttls"):
                    server.starttls()
                    server.ehlo()
            with server:
                if user:
                    server.login(user, password)
                server.send_message(msg)
        else:
            print("[WARN] No email method configured (set ALERT_WEBHOOK_URL or ALERT_SMTP_HOST). "
                  f"Alert not sent: {subject}")
            return False
    except Exception as exc:  # report, never crash the scraper job over an email
        print(f"[WARN] Could not send alert '{subject}': {exc}")
        return False

    print(f"[INFO] Alert sent: {subject}")
    return True


# --------------------------------------------------------------------------- check 1: failures

def read_failed_list(path):
    """One brand per line. Missing file = no failures."""
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as fh:
        names = [ln.strip() for ln in fh if ln.strip()]
    return list(dict.fromkeys(names))  # de-duplicate, keep order


def read_failed_from_log(path):
    """Scan a log for lines like '[ERROR] Staud failed: ...'."""
    if not path or not os.path.exists(path):
        print(f"[WARN] Log not found: {path}")
        return []
    with open(path, encoding="utf-8", errors="replace") as fh:
        names = [m.group(1) for m in (LOG_FAILED_RE.search(ln) for ln in fh) if m]
    return list(dict.fromkeys(names))


def cmd_failures(args):
    brands = read_failed_list(args.list) if args.list else read_failed_from_log(args.log)
    if not brands:
        print("[INFO] No failed scrapers this run; no alert sent.")
        return 0
    body = "These scrapers failed in this run:\n" + "\n".join(f"  {b}" for b in brands)
    if args.list:
        body += "\n\nSee each brand's log under D:\\home\\data\\logs\\<Brand>\\."
    ok = send_alert(make_subject(brands, "Failed"), body, args.dry_run)
    return 0 if ok else 1


# --------------------------------------------------------------------------- check 1b: fallbacks

def read_ran_list(path):
    """One '<Brand>|<log path>' per line (written by run.cmd). Missing file = nothing ran."""
    if not path or not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8", errors="replace") as fh:
        for ln in fh:
            brand, sep, log = ln.strip().partition("|")
            if sep and brand.strip() and log.strip():
                out.append((brand.strip(), log.strip().strip('"')))
    return list(dict.fromkeys(out))


def read_run_alerts(log_path, brand):
    """The '[ALERT] ...' messages from this run only: the part of the brand log after its
    last '===== ... START - <Brand> =====' marker (run.cmd writes one before each run)."""
    if not os.path.exists(log_path):
        return []
    with open(log_path, encoding="utf-8", errors="replace") as fh:
        lines = fh.read().splitlines()
    start_re = re.compile(r"=+\s.*\bSTART - " + re.escape(brand) + r"\s*=+", re.IGNORECASE)
    starts = [i for i, ln in enumerate(lines) if start_re.search(ln)]
    run_lines = lines[starts[-1] + 1:] if starts else lines
    alerts = [m.group(1) for m in (ALERT_LINE_RE.search(ln) for ln in run_lines) if m]
    return list(dict.fromkeys(alerts))


def cmd_fallbacks(args):
    problems = {}
    for brand, log in read_ran_list(args.ran):
        alerts = read_run_alerts(log, brand)
        for a in alerts:
            if a not in problems.setdefault(brand, []):
                problems[brand].append(a)
    if not problems:
        print("[INFO] No scraper used a fallback this run; no alert sent.")
        return 0
    body_lines = ["These scrapers finished, but had to work around a problem.",
                  "Their files were uploaded; the columns named below may be blank or less accurate.", ""]
    for brand, alerts in problems.items():
        body_lines.append(brand)
        body_lines.extend(f"  - {a}" for a in alerts[:MAX_ALERTS_PER_BRAND])
        if len(alerts) > MAX_ALERTS_PER_BRAND:
            body_lines.append(f"  - ... and {len(alerts) - MAX_ALERTS_PER_BRAND} more; see the brand log")
    body = "\n".join(body_lines)
    print(body)
    ok = send_alert(make_subject(list(problems), "Used a Fallback"), body, args.dry_run)
    return 0 if ok else 1


# --------------------------------------------------------------------------- check 2: blobs

@dataclass
class BlobFile:
    brand: str
    name: str        # file name only
    ts: datetime     # time in the file name (naive)
    size: int
    arrived: datetime  # when the blob first appeared in storage (UTC, aware)


def to_blobfile(path, size, arrived):
    """Turn 'outputs/<Brand>/Output/BRAND_YYYY-MM-DD_HH-MM-SS.csv' into a BlobFile.
    Returns None for anything that is not a regular scrape CSV."""
    if not path.startswith(BLOB_BASE_PATH):
        return None
    parts = path.split("/")
    if len(parts) < 3:
        return None
    fname = parts[-1]
    if not fname.lower().endswith(".csv"):
        return None
    if "measurement" in fname.lower():          # weekly measurement files run on their own schedule
        return None
    if any(p.lower() == "archive" for p in parts[2:-1]):
        return None
    m = FILENAME_RE.search(fname)
    if not m:
        return None
    ts = datetime.strptime(m.group(1) + " " + m.group(2), "%Y-%m-%d %H-%M-%S")
    if arrived.tzinfo is None:
        arrived = arrived.replace(tzinfo=timezone.utc)
    return BlobFile(parts[1], fname, ts, int(size or 0), arrived)


def fmt_bytes(n):
    return f"{n / 1024:,.0f} KB" if n >= 1024 else f"{n} bytes"


def fmt_age(hours):
    return f"{hours / 24:.1f} days" if hours >= 48 else f"{hours:.0f} h"


def expected_gap_hours(files):
    ts = sorted(f.ts for f in files)[-(GAP_SAMPLE + 1):]
    gaps = [(b - a).total_seconds() / 3600 for a, b in zip(ts, ts[1:])]
    gaps = [g for g in gaps if g > 0.5]   # ignore near-duplicate runs
    if len(gaps) < 2:
        return DEFAULT_GAP_H
    return statistics.median(gaps)


def same_run_yesterday(f, files):
    """The file from ~24 h earlier (same scheduled run). Falls back to the previous file."""
    target = f.ts - timedelta(hours=24)
    earlier = [x for x in files if x.ts < f.ts]
    if not earlier:
        return None
    best = min(earlier, key=lambda x: abs((x.ts - target).total_seconds()))
    if abs((best.ts - target).total_seconds()) <= SAME_RUN_TOLERANCE_H * 3600:
        return best
    return max(earlier, key=lambda x: x.ts)


def evaluate(files, now, ignore=(), size_drop_pct=40.0, tiny_bytes=25600, grace_h=4.0):
    """Return {brand: [reason, ...]} for every brand that needs review."""
    ignore_l = {b.lower() for b in ignore}
    by_brand = {}
    for f in files:
        if f.brand.lower() in ignore_l:
            continue
        by_brand.setdefault(f.brand, []).append(f)

    problems = {}
    for brand in sorted(by_brand, key=str.lower):
        bf = sorted(by_brand[brand], key=lambda x: x.ts)
        reasons = []

        # --- missed runs: nothing new for longer than usual
        gap = expected_gap_hours(bf)
        newest = max(bf, key=lambda x: x.arrived)
        age_h = (now - newest.arrived).total_seconds() / 3600
        if age_h > gap + grace_h:
            reasons.append(f"no new file for {fmt_age(age_h)} (usually every {gap:.0f} h); "
                           f"newest is {newest.name}")

        # --- files that arrived in the last 24 h: tiny, or much smaller than yesterday
        recent = [f for f in bf if (now - f.arrived) <= timedelta(hours=LOOKBACK_HOURS)]
        for f in sorted(recent, key=lambda x: x.ts):
            if f.size < tiny_bytes:
                reasons.append(f"{f.name} is only {fmt_bytes(f.size)} (likely empty)")
                continue
            ref = same_run_yesterday(f, bf)
            if ref and ref.size > 0 and f.size < ref.size * (1 - size_drop_pct / 100):
                pct = (1 - f.size / ref.size) * 100
                reasons.append(f"{f.name} is {pct:.0f}% smaller than {ref.name} "
                               f"({fmt_bytes(f.size)} vs {fmt_bytes(ref.size)})")
        if reasons:
            problems[brand] = reasons
    return problems


def list_blobs(sas_url=None):
    """Yield BlobFile objects from Azure Blob Storage."""
    from azure.storage.blob import BlobServiceClient, ContainerClient  # only needed here
    conn = os.environ.get("BLOB_CONNECTION_STRING", "").strip()
    sas_url = sas_url or os.environ.get("BLOB_SAS_URL", "").strip()
    if conn:
        container = BlobServiceClient.from_connection_string(conn).get_container_client(BLOB_CONTAINER)
    elif sas_url:
        container = ContainerClient.from_container_url(sas_url)
    else:
        raise RuntimeError("Set BLOB_CONNECTION_STRING or BLOB_SAS_URL (or pass --sas-file).")
    for b in container.list_blobs(name_starts_with=BLOB_BASE_PATH):
        arrived = b.creation_time or b.last_modified
        bf = to_blobfile(b.name, b.size, arrived)
        if bf:
            yield bf


def read_listing_csv(path):
    """Testing aid: read a saved listing (columns name,created,last_modified,size;
    times in RFC 1123 format, as the Blob REST API returns them)."""
    import csv
    from email.utils import parsedate_to_datetime
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            arrived = parsedate_to_datetime(row["created"] or row["last_modified"])
            bf = to_blobfile(row["name"], row["size"], arrived)
            if bf:
                yield bf


def cmd_blobcheck(args):
    now = datetime.now(timezone.utc)
    if args.now:
        now = datetime.fromisoformat(args.now)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)

    try:
        if args.from_csv:
            files = list(read_listing_csv(args.from_csv))
        else:
            sas = None
            if args.sas_file:
                with open(args.sas_file, encoding="utf-8") as fh:
                    sas = fh.read().strip()
            files = list(list_blobs(sas))
        files = [f for f in files if f.arrived <= now]   # lets --now replay a past day
    except Exception as exc:
        print(f"[ERROR] Could not list blob storage: {exc}")
        send_alert("[Blob Health Check] Failed",
                   f"The daily blob check could not read storage:\n  {exc}", args.dry_run)
        return 1

    if not files:
        print("[ERROR] No scrape CSVs found in storage.")
        send_alert("[Blob Health Check] Failed",
                   "The daily blob check found no scrape CSV files in storage.", args.dry_run)
        return 1

    ignore = env_list("ALERT_IGNORE_BRANDS")
    problems = evaluate(
        files, now, ignore=ignore,
        size_drop_pct=env_float("ALERT_SIZE_DROP_PCT", 40.0),
        tiny_bytes=env_float("ALERT_TINY_FILE_BYTES", 25600),
        grace_h=env_float("ALERT_STALE_GRACE_HOURS", 4.0),
    )

    brands = sorted({f.brand for f in files}, key=str.lower)
    print(f"[INFO] Checked {len(files)} files across {len(brands)} brands"
          + (f" (ignoring: {', '.join(ignore)})" if ignore else "") + ".")
    if not problems:
        print("[INFO] All brands look normal; no alert sent.")
        return 0

    body_lines = []
    for brand, reasons in problems.items():
        body_lines.append(brand)
        body_lines.extend(f"  - {r}" for r in reasons)
    body = "\n".join(body_lines)
    print(body)
    ok = send_alert(make_subject(list(problems), "Need to Be Reviewed"), body, args.dry_run)
    return 0 if ok else 1


# --------------------------------------------------------------------------- main

def main(argv=None):
    p = argparse.ArgumentParser(description="Email alerts for the Lengthwise scrapers.")
    sub = p.add_subparsers(dest="command", required=True)

    f = sub.add_parser("failures", help="email the brands that failed in this run")
    src = f.add_mutually_exclusive_group(required=True)
    src.add_argument("--list", help="file with one failed brand per line (written by run.cmd)")
    src.add_argument("--log", help="log file to scan for '[ERROR] <Brand> failed'")
    f.add_argument("--dry-run", action="store_true", help="print the email instead of sending")

    fb = sub.add_parser("fallbacks", help="email the brands that printed [ALERT] lines in this run")
    fb.add_argument("--ran", required=True, help="file with one '<Brand>|<log path>' per line (written by run.cmd)")
    fb.add_argument("--dry-run", action="store_true", help="print the email instead of sending")

    b = sub.add_parser("blobcheck", help="check blob storage for missed or shrunken files")
    b.add_argument("--sas-file", help="text file holding a container SAS URL (for local runs)")
    b.add_argument("--from-csv", help=argparse.SUPPRESS)   # testing: saved listing
    b.add_argument("--now", help=argparse.SUPPRESS)        # testing: pretend it is this UTC time
    b.add_argument("--dry-run", action="store_true", help="print the email instead of sending")

    args = p.parse_args(argv)
    commands = {"failures": cmd_failures, "fallbacks": cmd_fallbacks, "blobcheck": cmd_blobcheck}
    return commands[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
