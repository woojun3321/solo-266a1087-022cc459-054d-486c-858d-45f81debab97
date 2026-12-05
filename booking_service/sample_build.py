"""Stand-in for the real synthesis/timing sample build.

The booking service runs this as a separate process only after it holds every
required license seat, and it waits for this process to exit before releasing
the seats.  ``BUILD_SECONDS`` controls its duration; ``SAMPLE_BUILD_EXIT_CODE``
lets tests simulate a failing build.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sample chip CI build")
    parser.add_argument("--job-id", required=True)
    parser.add_argument("--features", default="synthesis")
    parser.add_argument(
        "--seconds", type=float, default=None, help="override BUILD_SECONDS"
    )
    args = parser.parse_args(argv)

    duration = args.seconds
    if duration is None:
        duration = float(os.getenv("BUILD_SECONDS", "1.5"))
    exit_code = int(os.getenv("SAMPLE_BUILD_EXIT_CODE", "0"))
    features = [part for part in args.features.split(",") if part]

    print(f"[{_stamp()}] build {args.job_id} starting", flush=True)
    print(f"[{_stamp()}] licensed features: {', '.join(features)}", flush=True)
    if "synthesis" in features:
        print(f"[{_stamp()}] synthesizing netlist ...", flush=True)
    if "timing" in features:
        print(f"[{_stamp()}] running static timing analysis ...", flush=True)

    steps = 4
    step_seconds = duration / steps
    for step in range(1, steps + 1):
        time.sleep(step_seconds)
        print(
            f"[{_stamp()}] step {step}/{steps} ({step / steps:.0%})",
            flush=True,
        )

    if exit_code == 0:
        print(f"[{_stamp()}] build {args.job_id} succeeded", flush=True)
    else:
        print(
            f"[{_stamp()}] build {args.job_id} FAILED with exit code {exit_code}",
            file=sys.stderr,
            flush=True,
        )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
