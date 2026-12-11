#!/usr/bin/env python3
"""Drain the job queue on one public pull-runner worker (DC-PUBLIC-003).

Each matrix worker runs THREADS loops side by side. A loop takes one sealed job (GET /jobs/next), runs the generic
fetcher on it (fetch.py), returns the sealed result parts (POST /results), and repeats. The queue hands out jobs of
different sites only (one job per site per hour) and keeps the per-group limits across every loop of every worker, so
the loops never need to know which site or group a job is. A loop stops when the queue answers 204 (nothing may go
out now), or when this worker's budget is spent (no new job is taken after BUDGET_S seconds). With IDLE_S above zero,
loop 0 keeps asking every POLL_S seconds until IDLE_S seconds have passed without a job, so a job queued a little
later is taken by the run that is already open; the other loops stop at the first 204.

The queue keeps the limits, not this script: one job per site per hour, the daily page cap, holds and blocked rungs,
5 MB a part, 200 results kept, a 30-minute lease per job. A job's own run stops at its `minutes` inside fetch.py;
FETCH_CAP_S is only a safety net, so a job always finishes and uploads inside its lease.

Prints status codes and counts only. Never prints a job id, a site, a URL, a token or a body.
"""

import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

BUDGET_S = int(os.environ.get("DRAIN_BUDGET_S", "600"))  # no new job is taken after this many seconds on this worker
THREADS = max(1, min(8, int(os.environ.get("DRAIN_THREADS", "1"))))  # jobs run side by side on this worker
IDLE_S = max(0, int(os.environ.get("DRAIN_IDLE_S", "0")))  # loop 0 keeps asking this long after the last job (0 = stop at the first 204)
POLL_S = max(1, int(os.environ.get("DRAIN_POLL_S", "60")))  # seconds between two asks while waiting
FETCH_CAP_S = 1500  # 25 minutes: the fetcher's own stop per job; the queue's lease is 30 minutes
TAKE_TIMEOUT_S = 30  # the queue's own answer is quick (the old curl step used 30 seconds)
RESULT_TIMEOUT_S = 120  # one sealed part (the old curl step used 120 seconds)
HERE = os.path.dirname(os.path.abspath(__file__))


def call(base, token, method, path, body=None, headers=None, timeout=TAKE_TIMEOUT_S):
    """One request to the queue. Returns (status, body bytes). A refusal returns its status; errors never carry the token."""
    all_headers = {"Authorization": f"Bearer {token}", "User-Agent": "pull-runner/1"}
    all_headers.update(headers or {})
    request = urllib.request.Request(base + path, data=body, method=method, headers=all_headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, b""


def post_part(base, token, job_id, part, total, final, data):
    """Upload one sealed part. True when the queue answers 201."""
    status, _ = call(base, token, "POST", "/results", body=data, timeout=RESULT_TIMEOUT_S, headers={
        "X-Job-Id": job_id, "X-Part": str(part), "X-Final": str(final), "Content-Type": "application/octet-stream",
    })
    print(f"part={part} of {total} upload_status={status}", flush=True)
    return status == 201


def run_job(base, token, job, workdir):
    """Run the generic fetcher on one sealed job and return its sealed parts. True when every part was accepted."""
    job_id = job["job_id"]
    sealed = job["sealed"]
    job_dir = tempfile.mkdtemp(dir=workdir)
    out_dir = os.path.join(job_dir, "out")
    os.makedirs(out_dir)
    event_path = os.path.join(job_dir, "event.json")
    with open(event_path, "w", encoding="utf-8") as handle:
        json.dump({"inputs": {"job": sealed}}, handle)
    # The fetcher gets the opening key and the event path, not the queue token or the queue address.
    env = {key: value for key, value in os.environ.items() if key not in ("GH_RUNNER_TOKEN", "QUEUE_URL")}
    env["GITHUB_EVENT_PATH"] = event_path
    try:
        try:
            done = subprocess.run([sys.executable, os.path.join(HERE, "fetch.py"), out_dir], env=env,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                  timeout=FETCH_CAP_S, check=False)
            print(f"fetcher={'ok' if done.returncode == 0 else 'stopped'}", flush=True)
        except subprocess.TimeoutExpired:
            print("fetcher=stopped", flush=True)
        parts = sorted(glob.glob(os.path.join(out_dir, "*.bin")))
        if not parts:
            return post_part(base, token, job_id, 0, 0, 1, b"")  # nothing written: one empty final part, as before
        accepted = True
        for number, path in enumerate(parts, start=1):
            with open(path, "rb") as handle:
                data = handle.read()
            final = 1 if number == len(parts) else 0
            if not post_part(base, token, job_id, number, len(parts), final, data):
                accepted = False
                break
        return accepted
    finally:
        shutil.rmtree(job_dir, ignore_errors=True)


def loop(index, base, token, workdir, started, stats, stop):
    """One loop of this worker. stats is shared (guarded by its lock); stop is set by any loop that must end the whole worker."""
    last_job = time.monotonic()
    while not stop.is_set() and time.monotonic() - started < BUDGET_S:
        status, body = call(base, token, "GET", "/jobs/next")
        print(f"queue_status={status}", flush=True)
        if status == 204:  # nothing may go out now (empty, or every waiting site is inside its hour)
            if index == 0 and IDLE_S and time.monotonic() - last_job < IDLE_S:
                stop.wait(POLL_S)
                continue
            break
        if status != 200:
            with stats["lock"]:
                stats["failed"] = True
            stop.set()
            break
        job = json.loads(body)
        with stats["lock"]:
            stats["taken"] += 1
        ok = run_job(base, token, job, workdir)
        last_job = time.monotonic()
        with stats["lock"]:
            if ok:
                stats["uploaded"] += 1
            else:
                stats["failed"] = True  # the job expires on its lease and is tried again by the queue


def drain(base, token):
    started = time.monotonic()
    stats = {"taken": 0, "uploaded": 0, "failed": False, "lock": threading.Lock()}
    stop = threading.Event()
    workdir = tempfile.mkdtemp(prefix="drain-", dir=os.environ.get("RUNNER_TEMP") or None)
    errors = []

    def guarded(index):
        try:
            loop(index, base, token, workdir, started, stats, stop)
        except (OSError, ValueError, KeyError) as error:  # network, JSON or a job without its fields; names only
            errors.append(type(error).__name__)
            stop.set()

    try:
        threads = [threading.Thread(target=guarded, args=(n,), daemon=True) for n in range(THREADS)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    elapsed = int(time.monotonic() - started)
    print(f"jobs_taken={stats['taken']} jobs_uploaded={stats['uploaded']} elapsed_s={elapsed} budget_s={BUDGET_S} threads={THREADS}", flush=True)
    if errors:
        print(f"drain stopped: {errors[0]}")
    output = os.environ.get("GITHUB_OUTPUT")
    if output:  # tells the workflow whether this worker took any job (the next run is chained only then)
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"worked={'true' if stats['taken'] else 'false'}\n")
    return 1 if (stats["failed"] or errors) else 0


def main():
    base = os.environ.get("QUEUE_URL", "").strip().rstrip("/")
    token = os.environ.get("GH_RUNNER_TOKEN", "").strip()
    missing = [name for name, value in (("QUEUE_URL", base), ("GH_RUNNER_TOKEN", token)) if not value]
    if missing:
        print(f"missing variables (names only): {', '.join(missing)}")
        return 1
    try:
        return drain(base, token)
    except (OSError, ValueError, KeyError) as error:  # network, JSON or a job without its fields; names only
        print(f"drain stopped: {type(error).__name__}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
