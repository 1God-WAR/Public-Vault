# Pull runner

A passive runner for a generic, sealed page fetcher. Each run starts twenty parallel workers (thirteen for brand work, three for stores, four for browser pages), and each runs
several jobs side by side (`DRAIN_THREADS`; at most two of them browser pages). A job is one sealed unit taken from a private queue, run by the fetcher, and returned sealed. A worker
repeats until the queue has nothing to send or its forty-minute start budget is spent, and it waits up to fifteen
minutes after its last job for a late one. A run that took jobs starts the next run itself (at most six in a row). The jobs and results are encrypted both
ways; this repository holds no targets, no lists and no keys.

Files: `fetch.yml` (the workflow, twenty matrix workers), `drain.py` (one worker's loop), `fetch.py` (the fetcher, unchanged).

A job may ask for a page to be loaded in headless Chromium. The browser uses the job's own agent name through no proxy and with no
disguise. A refusal or a challenge stops the site at the response, before any script of that page runs. Images, media, fonts,
analytics and challenge scripts are never requested, and only tabs and accordions are opened.

Repository secrets: `OPEN_KEY`, `GH_RUNNER_TOKEN`. Repository variable: `RUNNER_QUEUE_URL`.
Logs show status codes and counts only.
