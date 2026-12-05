"""
cleanup_uploaded_csvs.py - frees disk space on the scraper App Service by deleting
local CSV copies that are already safely in blob storage.

A local CSV is deleted only when blob storage has a file with the SAME name and
the SAME size. Anything not in blob storage, or a different size there, is kept
and listed so you can see it. Nothing in blob storage is ever changed (the script
only reads the blob list).

Where it looks (on the App Service, %HOME% is C:\\home):
  1. %HOME%\\data\\outputs\\<Brand>\\Output\\*.csv
       matched to blob  outputs/<Brand>/Output/<file>.csv  (exact path)
  2. %HOME%\\site\\wwwroot\\App_Data\\jobs\\triggered\\<job>\\<Brand>\\Output\\*.csv
       (the copies the scrapers write before run.cmd copies them to data\\outputs)
       matched by file name, since some job folder names differ from the blob
       folder names (e.g. Icon vs IconDenim)

It only needs read + list access to the container: a container SAS URL.
Uses only the Python standard library, so nothing has to be installed.

Run in Kudu (Debug console -> CMD or PowerShell), from the folder holding this file:

  Preview only (deletes nothing; this is the default):
    D:\\home\\python3111x64\\python.exe cleanup_uploaded_csvs.py --sas "<container SAS URL>"

  Actually delete:
    D:\\home\\python3111x64\\python.exe cleanup_uploaded_csvs.py --sas "<container SAS URL>" --delete

The SAS URL can also come from a text file (--sas-file) or the BLOB_SAS_URL setting.
Don't run it while a scraper WebJob is running.
"""
import argparse
import os
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict

BLOB_PREFIX = "outputs/"


# --------------------------------------------------------------------------- blob list
def list_blobs(sas_url, prefix=BLOB_PREFIX):
    """Yield (name, size) for every blob under prefix, via the Blob REST API."""
    base, _, sas = sas_url.partition("?")
    if not sas:
        raise ValueError("The SAS URL has no '?<token>' part.")
    marker = ""
    while True:
        params = {"restype": "container", "comp": "list", "prefix": prefix, "maxresults": "5000"}
        if marker:
            params["marker"] = marker
        url = f"{base}?{urllib.parse.urlencode(params)}&{sas}"
        with urllib.request.urlopen(url, timeout=120) as resp:
            root = ET.fromstring(resp.read())
        for b in root.iter("Blob"):
            name = b.findtext("Name")
            size = b.findtext("Properties/Content-Length")
            if name is not None and size is not None:
                yield name, int(size)
        marker = root.findtext("NextMarker") or ""
        if not marker:
            break


# --------------------------------------------------------------------------- local scan
def local_csvs(outputs_dir, jobs_dir):
    """Yield (kind, full_path, blob_path_or_None, file_name, size)."""
    if outputs_dir and os.path.isdir(outputs_dir):
        for dirpath, _, files in os.walk(outputs_dir):
            for f in files:
                if f.lower().endswith(".csv"):
                    full = os.path.join(dirpath, f)
                    rel = os.path.relpath(full, outputs_dir).replace(os.sep, "/")
                    yield "outputs", full, BLOB_PREFIX + rel, f, os.path.getsize(full)
    if jobs_dir and os.path.isdir(jobs_dir):
        for dirpath, _, files in os.walk(jobs_dir):
            # only scraper output folders, never code or reference files
            if os.path.basename(dirpath).lower() != "output":
                continue
            for f in files:
                if f.lower().endswith(".csv"):
                    full = os.path.join(dirpath, f)
                    yield "jobs", full, None, f, os.path.getsize(full)


# --------------------------------------------------------------------------- decide
def plan(local_files, blobs):
    """Split local files into delete / missing / size_mismatch."""
    by_path = {}
    by_name = defaultdict(set)
    for name, size in blobs:
        by_path[name.lower()] = size
        by_name[name.rsplit("/", 1)[-1].lower()].add(size)

    delete, missing, mismatch = [], [], []
    for kind, full, blob_path, fname, size in local_files:
        if blob_path is not None and blob_path.lower() in by_path:
            sizes = {by_path[blob_path.lower()]}
        else:
            sizes = by_name.get(fname.lower(), set())
        item = (kind, full, size)
        if not sizes:
            missing.append(item)
        elif size in sizes:
            delete.append(item)
        else:
            mismatch.append(item + (sorted(sizes),))
    return delete, missing, mismatch


def mb(n):
    return f"{n / 1024 / 1024:,.1f} MB"


def main(argv=None):
    home = os.environ.get("HOME", r"C:\home")
    ap = argparse.ArgumentParser(description="Delete local CSVs that are already in blob storage.")
    ap.add_argument("--sas", help="container SAS URL (read + list)")
    ap.add_argument("--sas-file", help="text file holding the container SAS URL")
    ap.add_argument("--outputs-dir", default=os.path.join(home, "data", "outputs"))
    ap.add_argument("--jobs-dir", default=os.path.join(home, "site", "wwwroot", "App_Data", "jobs", "triggered"))
    ap.add_argument("--delete", action="store_true", help="actually delete (default is preview only)")
    a = ap.parse_args(argv)

    sas = a.sas or os.environ.get("BLOB_SAS_URL", "")
    if a.sas_file:
        with open(a.sas_file, encoding="utf-8-sig") as fh:
            sas = fh.read().strip()
    sas = sas.strip().strip('"')
    if not sas:
        print("[ERROR] Give the container SAS URL with --sas, --sas-file or the BLOB_SAS_URL setting.")
        return 2

    print("Reading the blob list...")
    try:
        blobs = list(list_blobs(sas))
    except Exception as e:  # never delete anything if the blob list can't be read
        print(f"[ERROR] Could not read blob storage, nothing deleted: {e}")
        return 2
    print(f"  {len(blobs):,} blobs under '{BLOB_PREFIX}'")
    if not blobs:
        print("[ERROR] Blob list is empty, so nothing can be confirmed. Nothing deleted.")
        return 2

    print("Scanning local CSVs...")
    for label, d in (("outputs", a.outputs_dir), ("job folders", a.jobs_dir)):
        print(f"  {label}: {d}" + ("" if os.path.isdir(d) else "  (not found, skipped)"))
    local = list(local_csvs(a.outputs_dir, a.jobs_dir))
    delete, missing, mismatch = plan(local, blobs)

    print()
    print(f"Local CSVs found:                     {len(local):>7,}  ({mb(sum(x[4] for x in local))})")
    print(f"Already in blob, same size (delete):  {len(delete):>7,}  ({mb(sum(x[2] for x in delete))})")
    print(f"NOT in blob (kept):                   {len(missing):>7,}  ({mb(sum(x[2] for x in missing))})")
    print(f"In blob but different size (kept):    {len(mismatch):>7,}  ({mb(sum(x[2] for x in mismatch))})")

    if missing:
        print("\nKept - not in blob storage yet:")
        for kind, full, size in sorted(missing, key=lambda x: x[1]):
            print(f"  {size:>12,}  {full}")
    if mismatch:
        print("\nKept - in blob with a different size (local file changed after upload?):")
        for kind, full, size, bsizes in sorted(mismatch, key=lambda x: x[1]):
            print(f"  local {size:,} vs blob {', '.join(f'{s:,}' for s in bsizes)}  {full}")

    if not a.delete:
        print(f"\nPREVIEW ONLY - nothing deleted. Add --delete to remove the {len(delete):,} files above.")
        return 0

    print("\nDeleting...")
    freed, errors = 0, 0
    for kind, full, size in delete:
        try:
            os.remove(full)
            freed += size
        except OSError as e:
            errors += 1
            print(f"  [WARN] could not delete {full}: {e}")
    print(f"Deleted {len(delete) - errors:,} files, freed {mb(freed)}." + (f" {errors} could not be deleted." if errors else ""))
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
