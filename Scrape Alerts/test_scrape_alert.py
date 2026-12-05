"""Tests for scrape_alert.py using fake in-memory data, a local fake SMTP server and a local
fake webhook. Run: python test_scrape_alert.py"""
import io
import json
import os
import socket
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scrape_alert as sa

UTC = timezone.utc
NOW = datetime(2026, 11, 21, 14, 0, tzinfo=UTC)   # 8:00 CST daily check


def series(brand, prefix, days, hours=(0, 12), size=500_000, end=NOW, upload_lag_min=40,
           overrides=None):
    """Fake files: one per run hour per day for `days` days before `end`.
    overrides: {(day_offset, hour): size or None(=missing)} with day_offset 0 = most recent day."""
    overrides = overrides or {}
    files = []
    start_day = (end - timedelta(days=days)).date()
    for d in range(days + 1):
        day = start_day + timedelta(days=d)
        for h in hours:
            # file name uses local time (CST = UTC-6); upload ~40 min after
            local = datetime(day.year, day.month, day.day, h, 15)
            arrived = (local + timedelta(hours=6, minutes=upload_lag_min)).replace(tzinfo=UTC)
            if arrived > end:
                continue
            off = (end.date() - day).days
            s = overrides.get((off, h), size)
            if s is None:
                continue
            name = f"{prefix}_{local:%Y-%m-%d_%H-%M-%S}.csv"
            files.append(sa.BlobFile(brand, name, local, s, arrived))
    return files


class EvaluateTests(unittest.TestCase):
    def test_healthy_brands_not_flagged(self):
        files = series("ABrand", "ABRAND", 14) + series("Haikure", "HAIKURE", 14, hours=(0,))
        files += series("Hudson", "HUDSON", 14, hours=(12,))
        self.assertEqual(sa.evaluate(files, NOW), {})

    def test_missed_midnight_run_flagged_next_morning(self):
        # twice-a-day brand, the 00:15 run on the check day is missing
        files = series("Paige", "PAIGE", 14, overrides={(0, 0): None})
        p = sa.evaluate(files, NOW)
        self.assertIn("Paige", p)
        self.assertIn("no new file", p["Paige"][0])

    def test_once_a_day_brand_missed_run_flagged(self):
        files = series("Haikure", "HAIKURE", 14, hours=(0,), overrides={(0, 0): None})
        self.assertIn("Haikure", sa.evaluate(files, NOW))

    def test_noon_only_brand_not_flagged_in_morning(self):
        # AnineBing/Hudson/Ksubi only run at noon; at 8am the newest file is ~19h old: normal
        files = series("Hudson", "HUDSON", 14, hours=(12,))
        self.assertEqual(sa.evaluate(files, NOW), {})

    def test_long_dead_brand_flagged(self):
        files = series("Staud", "STAUD", 20, end=NOW - timedelta(days=37))
        p = sa.evaluate(files, NOW)
        self.assertIn("Staud", p)
        self.assertIn("days", p["Staud"][0])

    def test_tiny_file_flagged_every_day_it_continues(self):
        # RamyBrook: header-only 550-byte files for the last 3 days
        ov = {(d, h): 550 for d in range(3) for h in (0, 12)}
        files = series("RamyBrook", "RAMYBROOK", 14, size=1_480_000, overrides=ov)
        p = sa.evaluate(files, NOW)
        self.assertIn("RamyBrook", p)
        self.assertTrue(all("likely empty" in r for r in p["RamyBrook"]))

    def test_size_drop_vs_same_run_yesterday(self):
        files = series("Edyson", "EDYSON", 14, size=730_000, overrides={(0, 0): 300_000})
        p = sa.evaluate(files, NOW)
        self.assertIn("Edyson", p)
        self.assertIn("59% smaller", p["Edyson"][0])

    def test_small_drop_not_flagged(self):
        files = series("Frame", "FRAME", 14, size=3_600_000, overrides={(0, 0): 3_000_000})  # -17%
        self.assertEqual(sa.evaluate(files, NOW), {})

    def test_alternating_noon_midnight_sizes_not_flagged(self):
        # EBdenim: noon files are ~66% of midnight files every day. Comparing to the previous
        # file would flag daily; comparing to the same run yesterday must not.
        files = series("EBdenim", "EBdenim", 14, hours=(0,), size=360_000)
        files += series("EBdenim", "EBdenim", 14, hours=(12,), size=238_000)
        self.assertEqual(sa.evaluate(files, NOW), {})

    def test_step_change_flags_once_then_settles(self):
        files = series("AMO", "AMO", 14, size=680_000,
                       overrides={(d, h): 300_000 for d in range(0, 3) for h in (0, 12)})
        # drop happened 2+ days ago: the files from the last 24h compare to already-small ones
        self.assertEqual(sa.evaluate(files, NOW), {})
        # replay the morning after the drop started: flagged
        p = sa.evaluate([f for f in files if f.arrived <= NOW - timedelta(days=2)],
                        NOW - timedelta(days=2))
        self.assertIn("AMO", p)

    def test_ignore_list(self):
        files = series("Selfcontrast", "SELFCONTRAST", 10, end=NOW - timedelta(days=78))
        self.assertIn("Selfcontrast", sa.evaluate(files, NOW))
        self.assertEqual(sa.evaluate(files, NOW, ignore=["selfcontrast"]), {})

    def test_brand_with_few_files_uses_default_gap(self):
        files = [sa.BlobFile("NewBrand", "NEW_2026-11-20_12-15-00.csv",
                             datetime(2026, 11, 20, 12, 15), 100_000,
                             datetime(2026, 11, 20, 18, 55, tzinfo=UTC))]
        self.assertEqual(sa.evaluate(files, NOW), {})                       # 19 h < 24+4
        self.assertIn("NewBrand", sa.evaluate(files, NOW + timedelta(hours=10)))  # 29 h

    def test_weekly_extra_run_does_not_confuse_cadence(self):
        files = series("Rudes", "RUDES", 14, size=1_170_000)
        extra = datetime(2026, 11, 16, 15, 20)
        files.append(sa.BlobFile("Rudes", f"RUDES_{extra:%Y-%m-%d_%H-%M-%S}.csv", extra, 1_160_000,
                                 (extra + timedelta(hours=6, minutes=5)).replace(tzinfo=UTC)))
        self.assertAlmostEqual(sa.expected_gap_hours(files), 12, delta=0.5)
        self.assertEqual(sa.evaluate(files, NOW), {})


class ParsingTests(unittest.TestCase):
    T = datetime(2026, 11, 20, 18, 40, tzinfo=UTC)

    def test_regular_file(self):
        bf = sa.to_blobfile("outputs/Staud/Output/STAUD_2026-10-14_12-43-48.csv", "381333", self.T)
        self.assertEqual((bf.brand, bf.size, bf.ts), ("Staud", 381333, datetime(2026, 10, 14, 12, 43, 48)))

    def test_skips(self):
        for p in ["outputs/ABrand/Output/ABRAND_Measurements_2026-11-16_15-03-42.csv",
                  "outputs/Rudes/Output/Archive/RUDES_2026-05-01_12-00-00.csv",
                  "outputs/ABrand/Output/notes.txt",
                  "outputs/ABrand/Output/ABRAND_latest.csv",
                  "other/ABrand/Output/ABRAND_2026-11-16_15-03-42.csv"]:
            self.assertIsNone(sa.to_blobfile(p, 1, self.T), p)

    def test_naive_arrival_treated_as_utc(self):
        bf = sa.to_blobfile("outputs/AMO/Output/AMO_2026-11-08_00-00-04.csv", 1,
                            datetime(2026, 11, 8, 6, 40))
        self.assertEqual(bf.arrived.tzinfo, UTC)

    def test_subject(self):
        self.assertEqual(sa.make_subject(["Staud", "Edyson"], "Failed"), "[Staud] [Edyson] Failed")


class FailuresTests(unittest.TestCase):
    def test_list_file_dedupes(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False) as fh:
            fh.write("Staud\r\nEdyson\r\n\r\nStaud\r\n")
        self.assertEqual(sa.read_failed_list(fh.name), ["Staud", "Edyson"])
        os.unlink(fh.name)

    def test_missing_list_means_no_failures(self):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = sa.main(["failures", "--list", "C:/nope/failed.txt", "--dry-run"])
        self.assertEqual(rc, 0)
        self.assertIn("No failed scrapers", out.getvalue())

    # Lines copied from the real 11/20/2026 WebJob log (one OK brand, the Staud failure,
    # the tail-log noise after it, and the next OK brand).
    WEBJOB_LOG = (
        "[11/20/2026 18:38:24 > bf52f8: INFO] [OK] Rudes generated 65 CSVs under "
        "C:\\home\\data\\outputs\\Rudes\\Output; largest 1174058 bytes; sample RUDES_2026-10-21_12-45-11.csv.\n"
        "[11/20/2026 18:38:28 > bf52f8: INFO] [ERROR] Staud failed: Python exited with code 1.\n"
        "[11/20/2026 18:38:28 > bf52f8: INFO] [INFO] Review log for details: "
        "C:\\home\\data\\logs\\Staud\\staud_run.log\n"
        "[11/20/2026 18:38:31 > bf52f8: INFO] ----- Last 20 log lines for \n"
        "[11/20/2026 18:38:31 > bf52f8: INFO] Staud\n"
        "[11/20/2026 18:38:31 > bf52f8: INFO]    Times :   0:00:00   0:00:00                       0:00:00   0:00:00\n"
        "[11/20/2026 18:38:31 > bf52f8: INFO] ===== Fri 11/20/2026 12:38:28.62 FAIL - Staud exit 1 =====\n"
        "[11/20/2026 18:38:55 > bf52f8: INFO] [OK] Triarchy generated 61 CSVs under "
        "C:\\home\\data\\outputs\\Triarchy\\Output; largest 272263 bytes; sample TRIARCHY_2026-10-21_12-45-54.csv.\n"
        "[11/20/2026 18:39:32 > bf52f8: INFO] [INFO] Overall status: HARD FAILURE code 1\n"
    )

    def test_real_webjob_log(self):
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as fh:
            fh.write(self.WEBJOB_LOG)
        try:
            self.assertEqual(sa.read_failed_from_log(fh.name), ["Staud"])
            out = io.StringIO()
            with redirect_stdout(out):
                sa.main(["failures", "--log", fh.name, "--dry-run"])
            self.assertIn("Subject: [Staud] Failed", out.getvalue())
        finally:
            os.unlink(fh.name)


# ----------------------------------------------------------------- sending, against local fakes

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


class SendTests(unittest.TestCase):
    def setUp(self):
        self._env = dict(os.environ)
        for k in list(os.environ):
            if k.startswith("ALERT_"):
                del os.environ[k]

    def tearDown(self):
        os.environ.clear(); os.environ.update(self._env)

    def test_webhook(self):
        got = {}

        class H(BaseHTTPRequestHandler):
            def do_POST(self):
                got["ctype"] = self.headers["Content-Type"]
                got["json"] = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(202); self.end_headers()
            def log_message(self, *a): pass

        port = free_port()
        srv = HTTPServer(("127.0.0.1", port), H)
        threading.Thread(target=srv.handle_request, daemon=True).start()
        os.environ["ALERT_WEBHOOK_URL"] = f"http://127.0.0.1:{port}/trigger?sig=x"
        with redirect_stdout(io.StringIO()):
            ok = sa.send_alert("[Staud] Failed", "body text")
        srv.server_close()
        self.assertTrue(ok)
        self.assertEqual(got["json"], {"subject": "[Staud] Failed", "body": "body text"})
        self.assertEqual(got["ctype"], "application/json")

    def test_webhook_error_does_not_raise(self):
        os.environ["ALERT_WEBHOOK_URL"] = f"http://127.0.0.1:{free_port()}/nothing-listening"
        out = io.StringIO()
        with redirect_stdout(out):
            ok = sa.send_alert("[X] Failed", "")
        self.assertFalse(ok)
        self.assertIn("[WARN] Could not send", out.getvalue())

    def test_smtp(self):
        # Only needed if you send through SMTP instead of the Logic App.
        try:
            from aiosmtpd.controller import Controller
        except ImportError:
            self.skipTest("optional: 'pip install aiosmtpd' to test SMTP sending")

        class Handler:
            def __init__(self): self.msgs = []
            async def handle_DATA(self, server, session, envelope):
                self.msgs.append(envelope); return "250 OK"

        h = Handler(); port = free_port()
        c = Controller(h, hostname="127.0.0.1", port=port); c.start()
        try:
            os.environ.update({"ALERT_SMTP_HOST": "127.0.0.1", "ALERT_SMTP_PORT": str(port),
                               "ALERT_EMAIL_TO": "a@example.com, b@example.com",
                               "ALERT_EMAIL_FROM": "alerts@example.com"})
            with redirect_stdout(io.StringIO()):
                ok = sa.send_alert("[Edyson] [Staud] Need to Be Reviewed", "Edyson\n  - tiny")
            time.sleep(0.3)
        finally:
            c.stop()
        self.assertTrue(ok)
        self.assertEqual(len(h.msgs), 1)
        raw = h.msgs[0].content.decode()
        self.assertIn("Subject: [Edyson] [Staud] Need to Be Reviewed", raw)
        self.assertEqual(sorted(h.msgs[0].rcpt_tos), ["a@example.com", "b@example.com"])

    def test_subject_only_setting(self):
        os.environ["ALERT_INCLUDE_DETAILS"] = "0"
        out = io.StringIO()
        with redirect_stdout(out):
            sa.send_alert("[X] Failed", "details here", dry_run=True)
        self.assertNotIn("details here", out.getvalue())

    def test_no_method_configured_warns(self):
        out = io.StringIO()
        with redirect_stdout(out):
            ok = sa.send_alert("[X] Failed", "")
        self.assertFalse(ok)
        self.assertIn("No email method configured", out.getvalue())


if __name__ == "__main__":
    unittest.main(verbosity=2)
