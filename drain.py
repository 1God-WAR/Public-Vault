#!/usr/bin/env python3
"""Drain the job queue on one public pull-runner worker (DC-PUBLIC-003).

Each matrix worker loops: take one sealed job (GET /jobs/next), run the unchanged generic fetcher on it (fetch.py),
return the sealed result parts (POST /results), and repeat. It stops when the queue answers 204 (nothing may go out
now), or when this worker's budget is spent (no new job is taken after BUDGET_S seconds).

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
import time
import urllib.error
import urllib.request

BUDGET_S = int(os.environ.get("DRAIN_BUDGET_S", "600"))  # no new job is taken after this many seconds on this worker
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


def drain(base, token):
    started = time.monotonic()
    taken = uploaded = 0
    failed = False
    workdir = tempfile.mkdtemp(prefix="drain-", dir=os.environ.get("RUNNER_TEMP") or None)
    try:
        while time.monotonic() - started < BUDGET_S:
            status, body = call(base, token, "GET", "/jobs/next")
            print(f"queue_status={status}", flush=True)
            if status == 204:  # nothing may go out now (empty, or every waiting site is inside its hour)
                break
            if status != 200:
                failed = True
                break
            job = json.loads(body)
            taken += 1
            if run_job(base, token, job, workdir):
                uploaded += 1
            else:
                failed = True  # the job expires on its lease and is tried again by the queue
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    elapsed = int(time.monotonic() - started)
    print(f"jobs_taken={taken} jobs_uploaded={uploaded} elapsed_s={elapsed} budget_s={BUDGET_S}", flush=True)
    return 1 if failed else 0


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
