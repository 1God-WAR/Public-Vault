# Pull runner

A passive runner for a generic, sealed page fetcher. Each scheduled run starts five parallel workers. Each worker
takes one sealed job from a private queue, runs the fetcher on it, returns the sealed result, and repeats until the
queue has nothing to send or the worker's ten-minute start budget is spent. The jobs and results are encrypted both
ways; this repository holds no targets, no lists and no keys.

Files: `fetch.yml` (the workflow, five matrix workers), `drain.py` (one worker's loop), `fetch.py` (the fetcher, unchanged).

Repository secrets: `OPEN_KEY`, `GH_RUNNER_TOKEN`. Repository variable: `RUNNER_QUEUE_URL`.
Logs show status codes and counts only.
