"""
test_run_cmd_timeout.py - checks the new run.cmd's per-scraper time limit on your PC.

Put this file next to the new run.cmd and run (Command Prompt):
    python test_run_cmd_timeout.py

It copies the real :RunScraper section out of run.cmd, then runs it against four
fake scrapers in a temp folder (nothing real is scraped, uploaded or emailed):
    OkBrand    writes a normal-size CSV and exits 0       -> expect exit 0
    FailBrand  exits with code 1                          -> expect exit 1
    HangBrand  sleeps 10 minutes                          -> expect stopped at 8 s, exit 124
    HangChild  starts a child process, then sleeps        -> expect both stopped, exit 124
The fake scripts sit in a folder with a space in its name, to test path quoting.
Takes about 30 seconds. Prints PASS/FAIL for each check.

    python test_run_cmd_timeout.py --dry    (writes the test .cmd and prints it, runs nothing)
"""
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
RUNCMD = HERE / "run.cmd"
T = pathlib.Path(tempfile.gettempdir()) / "runcmd_timeout_test"
TIMEOUT_SEC = 8

FAKES = {
    "OkBrand": (
        "import os\n"
        "d = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Output')\n"
        "os.makedirs(d, exist_ok=True)\n"
        "with open(os.path.join(d, 'OKBRAND_test.csv'), 'w') as f:\n"
        "    f.write('a,b\\n' + 'x,y\\n' * 10000)\n"
        "print('ok scraper ran')\n"
    ),
    "FailBrand": (
        "import sys\n"
        "print('about to fail')\n"
        "sys.exit(1)\n"
    ),
    "HangBrand": (
        "import time\n"
        "print('hanging', flush=True)\n"
        "time.sleep(600)\n"
    ),
    "HangChild": (
        "import os, subprocess, sys, time\n"
        "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(600)'])\n"
        "with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'child.pid'), 'w') as f:\n"
        "    f.write(str(c.pid))\n"
        "time.sleep(600)\n"
    ),
}


def build():
    if not RUNCMD.exists():
        sys.exit(f"run.cmd not found next to this script: {RUNCMD}")
    lines = RUNCMD.read_text(encoding="utf-8", errors="replace").splitlines()
    try:
        start = next(i for i, l in enumerate(lines) if l.strip() == ":RunScraper")
    except StopIteration:
        sys.exit("Could not find the ':RunScraper' line in run.cmd")

    shutil.rmtree(T, ignore_errors=True)
    jobs = T / "fake jobs"
    for brand, code in FAKES.items():
        (jobs / brand).mkdir(parents=True)
        (jobs / brand / f"{brand.lower()}.py").write_text(code, encoding="utf-8")

    head = [
        "@echo off",
        "setlocal EnableExtensions",
        f'set "PY={sys.executable}"',
        f'set "OUT={T}\\out"',
        f'set "LOGS={T}\\logs"',
        'set "SIZE_THRESHOLD=25600"',
        f'set "SCRAPER_TIMEOUT_SEC={TIMEOUT_SEC}"',
        'set "FAILED_LIST=%LOGS%\\failed_brands_this_run.txt"',
        'if not exist "%OUT%" mkdir "%OUT%"',
        'if not exist "%LOGS%" mkdir "%LOGS%"',
    ]
    for brand in FAKES:
        script = jobs / brand / f"{brand.lower()}.py"
        head.append(
            f'call :RunScraper "{brand}" "{script}" "%OUT%\\{brand}\\Output" "%LOGS%\\{brand}\\run.log"'
        )
        head.append(f"echo RC {brand} %ERRORLEVEL%")
    head.append("exit /b 0")
    head.append("")

    test_cmd = T / "test_runscraper.cmd"
    with open(test_cmd, "w", encoding="ascii", errors="replace", newline="\r\n") as f:
        f.write("\n".join(head + lines[start:]) + "\n")
    return test_cmd, jobs


def main():
    test_cmd, jobs = build()
    if "--dry" in sys.argv:
        print(test_cmd.read_text())
        return 0

    print(f"Running the real :RunScraper from {RUNCMD} with a {TIMEOUT_SEC}-second limit...\n")
    t0 = time.time()
    r = subprocess.run(["cmd", "/c", str(test_cmd)], capture_output=True, text=True, timeout=300)
    elapsed = time.time() - t0
    out = r.stdout + r.stderr
    print(out)

    ok = True

    def check(cond, msg):
        nonlocal ok
        print(("PASS: " if cond else "FAIL: ") + msg)
        ok = ok and cond

    for brand, want in [("OkBrand", 0), ("FailBrand", 1), ("HangBrand", 124), ("HangChild", 124)]:
        check(f"RC {brand} {want}" in out, f"{brand} exit code {want}")

    check(elapsed < 90, f"whole test finished in {elapsed:.0f} s (hung scrapers were stopped, not waited on)")

    failed = T / "logs" / "failed_brands_this_run.txt"
    names = failed.read_text().split() if failed.exists() else []
    check(names == ["FailBrand", "HangBrand", "HangChild"],
          f"failed-brands list for the email = {names}")

    def log(brand):
        p = T / "logs" / brand / "run.log"
        return p.read_text(errors="replace") if p.exists() else ""

    check("ok scraper ran" in log("OkBrand"), "OkBrand's printed output was saved to its log")
    check("about to fail" in log("FailBrand"), "FailBrand's printed output was saved to its log")
    check("time limit" in log("HangBrand"), "HangBrand's log says it hit the time limit")
    check((T / "out" / "OkBrand" / "Output" / "OKBRAND_test.csv").exists(),
          "OkBrand's CSV was copied into the outputs folder")

    pid_file = jobs / "HangChild" / "child.pid"
    if pid_file.exists():
        pid = pid_file.read_text().strip()
        tl = subprocess.run(["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True).stdout
        check(pid not in tl, f"HangChild's child process ({pid}) was stopped too")
    else:
        check(False, "HangChild never started its child process")

    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
