# Pull runner

A passive runner for a generic, sealed page fetcher. It reads one sealed job from a private queue, runs the fetcher
on it, and returns the sealed result. The jobs and results are encrypted both ways; this repository holds no
targets, no lists and no keys.

Repository secrets: `OPEN_KEY`, `GH_RUNNER_TOKEN`. Repository variable: `RUNNER_QUEUE_URL`.
Logs show status codes and counts only.
