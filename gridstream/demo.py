"""One-command demo: produce, process, crash the processor, restart, verify.

  python -m gridstream.demo
"""

from __future__ import annotations

import argparse
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

from .verify import verify


def banner(msg: str) -> None:
    print(f"\n==> {msg}", flush=True)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data")
    ap.add_argument("--duration", type=float, default=30)
    ap.add_argument("--crash-after", type=float, default=12)
    ap.add_argument("--dashboard", action="store_true", help="also launch the Streamlit dashboard")
    a = ap.parse_args(argv)

    data = Path(a.data)
    shutil.rmtree(data, ignore_errors=True)
    log, db = data / "log", data / "grid.db"
    py = [sys.executable, "-m"]
    dash = None

    banner(f"starting producer ({a.duration:.0f}s) and stream processor")
    producer = subprocess.Popen(py + ["gridstream.producer", "--log", str(log),
                                      "--duration", str(a.duration)])
    while not (log / "PARTITIONS").exists():
        time.sleep(0.05)
    proc = subprocess.Popen(py + ["gridstream.processor", "--log", str(log), "--db", str(db)])
    if a.dashboard:
        dash = subprocess.Popen(py + ["streamlit", "run", "dashboard/app.py", "--server.headless", "true",
                                      "--", "--db", str(db)])
        print("    dashboard: http://localhost:8501", flush=True)

    time.sleep(a.crash_after)
    banner(f"kill -9 the processor mid-stream (pid {proc.pid}): no shutdown, no final commit")
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    time.sleep(2)

    banner("restarting the processor: it resumes from its last checkpoint")
    proc = subprocess.Popen(py + ["gridstream.processor", "--log", str(log), "--db", str(db), "--drain"])
    producer.wait()
    proc.wait()

    banner("verifying streaming output against a batch recount of the raw log")
    ok = verify(str(log), str(db))
    if dash:
        print("\n    dashboard still running at http://localhost:8501 (Ctrl+C to stop)")
        try:
            dash.wait()
        except KeyboardInterrupt:
            dash.terminate()
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
