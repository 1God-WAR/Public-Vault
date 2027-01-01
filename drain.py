#!/usr/bin/env python3
"""Drain the job queue on one public pull-runner worker (DC-PUBLIC-003).

Each matrix worker runs THREADS loops side by side. A loop takes one sealed job (GET /jobs/next), runs the generic
fetcher on it (fetch.py), returns the sealed result parts (POST /results), and repeats. The queue hands out jobs of
different sites only (one job per site per hour) and keeps the per-group limits across every loop of every worker, so
the loops never need to know which site or group a job is. A loop stops when the queue answers 204 (nothing may go
out now), or when this worker's budget is spent (no new job is taken after BUDGET_S seconds). With IDLE_S above zero,
every loop keeps asking every POLL_S seconds until IDLE_S seconds have passed without a job of its own, so jobs queued
later are taken side by side by the run that is already open.

The queue keeps the limits, not this script: one job per site per hour, the daily page cap, holds and blocked rungs,
5 MB a part, 200 results kept, a 30-minute lease per job. A job's own run stops at its `minutes` inside fetch.py;
FETCH_CAP_S is only a safety net, so a job always finishes and uploads inside its lease.

Render mode (21 Dec 2026): render_page() loads one page in headless Chromium for a site whose job asks for it (the fetcher
calls it for those pages only). It is off unless RENDER_ENABLED is 1, it is imported only when it runs, it opens only tabs
and accordions, and it never fills or submits anything. A plain job never reaches it.

Prints status codes and counts only. Never prints a job id, a site, a URL, a token or a body.
"""

import http.client
import base64
import glob
import json
import os
import re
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
LANE = os.environ.get("DRAIN_LANE", "")  # which kind of job this worker takes first: brand, store or pw; empty takes any
ANY_WHEN_EMPTY = os.environ.get("DRAIN_ANY", "0") == "1"  # with a lane: when it has nothing to hand out, take any waiting job
IDLE_S = max(0, int(os.environ.get("DRAIN_IDLE_S", "0")))  # a loop keeps asking this long after its last job (0 = stop at the first 204)
IDLE_AFTER_JOB = os.environ.get("DRAIN_IDLE_AFTER_JOB", "0") == "1"  # wait only once this worker has taken a job
POLL_S = max(1, int(os.environ.get("DRAIN_POLL_S", "60")))  # seconds between two asks while waiting
PW_SLOTS = max(1, int(os.environ.get("DRAIN_PW_SLOTS", "2")))  # browser jobs held at once: one page renders at a time on a worker
FETCH_CAP_S = 1500  # 25 minutes: the fetcher's own stop per job; the queue's lease is 30 minutes
TAKE_TIMEOUT_S = 30  # the queue's own answer is quick (the old curl step used 30 seconds)
RESULT_TIMEOUT_S = 120  # one sealed part (the old curl step used 120 seconds)
HERE = os.path.dirname(os.path.abspath(__file__))

# Render mode (21 Dec 2026; hardened 28 Dec 2026). Off unless the workflow sets RENDER_ENABLED to 1; the install step of fetch.yml
# follows the same flag. The browser keeps its own network stack and says who it is with the job's agent: no disguise, no
# fingerprint change, no proxy. A refusal or a challenge is stopped at the response, before the page is parsed or a script runs,
# so nothing is ever solved or waited out.
RENDER_ON = os.environ.get("RENDER_ENABLED", "0").strip() == "1"
RENDER_WAIT_S = 20  # hard cap on one page: the load and the wait for the network to go idle
RENDER_BODY_CAP = 4_000_000  # the fetcher's own body cap (MAX_BYTES): a longer page is cut here, as a plain fetch is
RENDER_MAX_REQUESTS = 200  # requests one page may make
RENDER_MAX_CLICKS = 20  # tabs and accordions opened on one page
SMALL_PAGE = 15_000  # the marks below count only on a page this short: an ordinary page may carry the same words
RENDER_VIEWPORT = {"width": 1280, "height": 800}  # fixed, so every page is laid out the same way
RENDER_BLOCKED = frozenset({"Image", "Font", "Media", "Stylesheet", "Ping", "TextTrack", "WebSocket"})  # never requested
BLOCKED_URL = re.compile(  # analytics, adverts and known challenge or captcha scripts: never requested
    r"google-analytics\.|googletagmanager\.|googlesyndication\.|doubleclick\.|facebook\.net/|hotjar\.|clarity\.ms|mixpanel\.|"
    r"nr-data\.|newrelic\.|adobedtm\.|omtrdc\.|demdex\.|scorecardresearch\.|insights\.min\.js|/gtag/js|/analytics\.js|"
    r"/cdn-cgi/challenge|//challenges\.|/recaptcha/|hcaptcha\.|captcha-delivery\.|datadome|perimeterx|px-cdn|px-cloud|"
    r"arkoselabs\.|funcaptcha|awswaf\.|_Incapsula_Resource|sgcaptcha|/kpsdk/|prophaze", re.I)
REFUSED_STATUS = {401, 403, 429, 430, 503}  # the statuses the fetcher stops a host on (fetch.py: the same set)
REDIRECT_STATUS = {301, 302, 303, 307, 308}
CHALLENGE_HEADERS = ("cf-mitigated", "x-amzn-waf-action")  # the challenge headers the fetcher already reads
CHALLENGE_PAGE = re.compile(rb"<title[^>]*>\s*request rejected\b", re.I)  # the refusal page the fetcher already reads
CHALLENGE_MARK = re.compile(rb"_cf_chl_opt|<title[^>]*>\s*just a moment", re.I)  # an interstitial, whatever its size
SMALL_MARK = re.compile(
    rb"<title[^>]*>\s*(?:attention required|access denied|checking your browser|human verification|are you a robot)|"
    rb"prophaze-botmodule|probot_session=|_Incapsula_Resource|captcha-delivery\.com|sgcaptcha|awsWafCookieDomainList|gokuProps|"
    rb"sec-if-cpt|px-captcha", re.I)
RENDER_LOCK = threading.Lock()  # one page at a time on this worker
LEAVES_PAGE = """e => !!e.closest('form') || e.disabled === true || (e.getAttribute('type') || '').toLowerCase() === 'submit'
  || (e.tagName === 'A' && !/^(#|javascript:|$)/i.test(e.getAttribute('href') || ''))"""
PANEL = "e => { const p = document.getElementById(e.getAttribute('aria-controls') || ''); return p ? [p.id, p.outerHTML] : null; }"


class RenderStop(Exception):
    """A page render mode does not read. reason is the fetcher's stop word (http_403, challenge, request_rejected,
    render_timeout, render_error, render_off); status is the HTTP status when there was one."""

    def __init__(self, reason, status=0):
        super().__init__(reason)
        self.reason = reason
        self.status = status


def challenge_reason(body):
    """The stop word of a refusal or challenge page, or None."""
    if CHALLENGE_PAGE.search(body):
        return "request_rejected"
    if CHALLENGE_MARK.search(body) or (len(body) < SMALL_PAGE and SMALL_MARK.search(body)):
        return "challenge"
    return None


class _Gate:
    """Every request of one page passes here (the browser's Fetch domain). state: loaded and clicking say which phase the
    page is in; stop holds the RenderStop of the main document; raw holds an answer that is returned without rendering."""

    def __init__(self, session, frame):
        self.session, self.frame = session, frame
        self.count, self.document, self.stop, self.raw = 0, None, None, None
        self.loaded = self.clicking = False

    def paused(self, event):
        number = event["requestId"]
        try:
            if "responseStatusCode" in event or "responseErrorReason" in event:
                allow = self.answer(event)
            else:
                allow = self.request(event)
        except Exception:  # anything unexpected: the request does not go on
            self.stop = self.stop or RenderStop("render_error")
            allow = False
        try:
            if allow:
                self.session.send("Fetch.continueRequest", {"requestId": number})
            elif event.get("resourceType") == "Document" and self.document != (event.get("networkId") or number):
                # A further page or a frame gets "204 No Content", so the page already open stays as it is.
                self.session.send("Fetch.fulfillRequest", {"requestId": number, "responseCode": 204})
            else:
                self.session.send("Fetch.failRequest", {"requestId": number, "errorReason": "BlockedByClient"})
        except Exception:  # the page is already closing
            pass

    def request(self, event):
        kind, request = event["resourceType"], event["request"]
        if kind in RENDER_BLOCKED:
            return False
        if kind == "Document":
            # One document: no frame, no reload and no second page, whether a script or a click asked for it.
            if event.get("frameId") != self.frame or self.document is not None:
                return False
            self.document = event.get("networkId") or event["requestId"]
            return True
        if BLOCKED_URL.search(request["url"]):
            return False
        if self.clicking and request["method"] not in ("GET", "HEAD"):
            return False
        self.count += 1
        return self.count <= RENDER_MAX_REQUESTS

    def answer(self, event):
        """The main document's answer, seen before the browser reads it."""
        if "responseErrorReason" in event:
            return False
        status = event["responseStatusCode"]
        headers = {item["name"].lower(): item["value"] for item in event.get("responseHeaders", [])}
        if status in REFUSED_STATUS:
            self.stop = RenderStop(f"http_{status}", status)
            return False
        if any(name in headers for name in CHALLENGE_HEADERS):
            self.stop = RenderStop("challenge", status)
            return False
        if status in REDIRECT_STATUS:  # never followed here: the fetcher follows it, with its host rule and its delay
            self.raw = {"status": status, "headers": headers, "body": b""}
            return False
        got = self.session.send("Fetch.getResponseBody", {"requestId": event["requestId"]})
        body = base64.b64decode(got["body"]) if got.get("base64Encoded") else got["body"].encode("utf-8")
        reason = challenge_reason(body)
        if reason:
            self.stop = RenderStop(reason, status)
            return False
        if "html" not in headers.get("content-type", "").lower():  # JSON, XML, a feed: the answer's own bytes
            self.raw = {"status": status, "headers": headers, "body": body[:RENDER_BODY_CAP]}
            return False
        self.status, self.headers = status, headers
        return True


def _open_panels(page, errors):
    """Open the page's ordinary accordions and tabs. Returns the HTML of panels the page removed again (one tab at a time)."""
    kept = {}
    controls = [page.locator("summary"), page.get_by_role("tab", selected=False, include_hidden=True),
                page.get_by_role("button", expanded=False, include_hidden=True)]
    found = []
    for group in controls:
        for element in group.all()[:RENDER_MAX_CLICKS * 3]:
            try:
                if not element.evaluate(LEAVES_PAGE, timeout=500):
                    found.append((bool(re.search("spec|technical|feature|detail", element.text_content(timeout=500) or "", re.I)), len(found), element))
            except errors:
                pass
    # Specification tabs last, so their panel is the one left open. When there are more controls than clicks, they are kept.
    for _, _, element in sorted(found, key=lambda item: item[:2])[-RENDER_MAX_CLICKS:]:
        try:
            element.dispatch_event("click", timeout=500)
            page.wait_for_timeout(150)
            panel = element.evaluate(PANEL, timeout=500)
            if panel:
                kept[panel[0]] = panel[1]
        except errors:
            pass
    now = page.content()
    return "".join(html for name, html in kept.items() if f'id="{name}"' not in now)


def render_page(url, agent):
    """Load one page in headless Chromium. Returns {"status", "headers", "body", "rendered": True, "ms"}.

    body is the rendered HTML as bytes, cut at RENDER_BODY_CAP; an answer that is not HTML is returned as it came, and a
    redirect is returned unfollowed. A refusal (401, 403, 429, 430, 503, a challenge header or a challenge page) raises
    RenderStop with its exact status before any script of that page runs, and a page that does not load raises RenderStop
    too. Only tabs and accordions are opened; nothing is filled or submitted, and dialogs are dismissed.
    """
    if not RENDER_ON:
        raise RenderStop("render_off")
    from playwright.sync_api import Error as PlaywrightError
    from playwright.sync_api import TimeoutError as PlaywrightTimeout
    from playwright.sync_api import sync_playwright

    with RENDER_LOCK:
        began = time.monotonic()
        cap_ms = RENDER_WAIT_S * 1000
        with sync_playwright() as playwright:
            # Frames stay in the page's own process, so their requests pass the gate too.
            browser = playwright.chromium.launch(headless=True, args=["--no-proxy-server", "--disable-features=IsolateOrigins,site-per-process"])
            try:
                context = browser.new_context(user_agent=agent, viewport=RENDER_VIEWPORT, accept_downloads=False, service_workers="block")
                page = context.new_page()
                page.on("dialog", lambda dialog: dialog.dismiss())
                page.on("popup", lambda popup: popup.close())
                session = context.new_cdp_session(page)
                gate = _Gate(session, session.send("Page.getFrameTree")["frameTree"]["frame"]["id"])
                session.on("Fetch.requestPaused", gate.paused)
                session.send("Fetch.enable", {"patterns": [{"urlPattern": "*", "requestStage": "Request"},
                                                           {"urlPattern": "*", "resourceType": "Document", "requestStage": "Response"}]})
                extra = ""
                try:
                    page.goto(url, wait_until="commit", timeout=cap_ms)
                    # A page that asks for a second document may never report that it loaded: it is taken as it stands at the cap.
                    for state in ("domcontentloaded", "networkidle"):
                        try:
                            page.wait_for_load_state(state, timeout=max(1, cap_ms - int((time.monotonic() - began) * 1000)))
                        except PlaywrightTimeout:
                            pass
                    gate.loaded = True
                    reason = challenge_reason(page.content().encode("utf-8"))
                    if reason:
                        raise RenderStop(reason, gate.status)
                    if not gate.stop:
                        gate.clicking = True
                        extra = _open_panels(page, PlaywrightError)
                    content = page.content()
                except PlaywrightTimeout:
                    raise gate.stop or RenderStop("render_timeout")
                except PlaywrightError:
                    if gate.raw is None:
                        raise gate.stop or RenderStop("render_error")
                if gate.stop:
                    raise gate.stop
                if gate.raw is not None:
                    return {**gate.raw, "rendered": True, "ms": int((time.monotonic() - began) * 1000)}
                if extra:
                    head, mark, tail = content.rpartition("</body>")
                    content = head + extra + mark + tail if mark else content + extra
                return {"status": gate.status, "headers": gate.headers, "body": content.encode("utf-8")[:RENDER_BODY_CAP],
                        "rendered": True, "ms": int((time.monotonic() - began) * 1000)}
            finally:
                browser.close()


RETRY_WAITS_S = (5, 20)
RETRY_403_S = max(0, int(os.environ.get("DRAIN_403_WAIT_S", "60")))  # one wait when the queue host answers 403 on an ask
RETRY_520_S = max(0, int(os.environ.get("DRAIN_520_WAIT_S", "10")))  # one wait when a result upload is answered 520


def call(base, token, method, path, body=None, headers=None, timeout=TAKE_TIMEOUT_S, retried=None):
    """One request to the queue. Returns (status, body bytes). A refusal returns its status; errors never carry the token."""
    all_headers = {"Authorization": f"Bearer {token}", "User-Agent": "pull-runner/1"}
    all_headers.update(headers or {})
    request = urllib.request.Request(base + path, data=body, method=method, headers=all_headers)
    for wait in (*RETRY_WAITS_S, None):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            return error.code, b""
        except (OSError, http.client.HTTPException):  # one dropped connection must not end the worker
            if wait is None:
                raise
            if retried is not None:
                retried.append(wait)
            print("queue_retry=1", flush=True)
            time.sleep(wait)


def post_part(base, token, job_id, part, total, final, data):
    """Upload one sealed part. True when the queue answers 201."""
    retried = []
    headers = {"X-Job-Id": job_id, "X-Part": str(part), "X-Final": str(final), "Content-Type": "application/octet-stream"}
    status, _ = call(base, token, "POST", "/results", body=data, timeout=RESULT_TIMEOUT_S, retried=retried, headers=headers)
    # 1 Jan 2027: one upload answered 520 (no usable answer at the edge) failed a whole machine; send the part once more.
    if status == 520:
        print("queue_retry=1", flush=True)
        retried.append(RETRY_520_S)
        time.sleep(RETRY_520_S)
        status, _ = call(base, token, "POST", "/results", body=data, timeout=RESULT_TIMEOUT_S, retried=retried, headers=headers)
    print(f"part={part} of {total} upload_status={status}", flush=True)
    # 409 after a retry: the first try was stored and only its answer was lost (duplicate_part).
    return status == 201 or (status == 409 and bool(retried))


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


def take(base, token, pw_free):
    """One ask: this worker's own lane first, then any waiting job. With no browser slot free, browser jobs are left for another worker."""
    lanes = []
    if LANE in ("brand", "store") or (LANE == "pw" and pw_free):
        lanes.append(LANE)
    if not lanes or (ANY_WHEN_EMPTY and LANE):
        if pw_free:
            lanes.append("")
        else:
            lanes += [lane for lane in ("brand", "store") if lane not in lanes]
    status, body = 204, b""
    for lane in lanes:
        status, body = call(base, token, "GET", "/jobs/next" + (f"?lane={lane}" if lane else ""))
        if status != 204:
            break
    return status, body


def loop(index, base, token, workdir, started, stats, stop):
    """One loop of this worker. stats is shared (guarded by its lock); stop is set by any loop that must end the whole worker."""
    last_job = time.monotonic()
    asked_again = False
    while not stop.is_set() and time.monotonic() - started < BUDGET_S:
        with stats["lock"]:  # a browser slot is held while asking, so eight loops cannot all be handed browser jobs at once
            pw_free = stats["pw"] < PW_SLOTS
            if pw_free:
                stats["pw"] += 1
        status, body = take(base, token, pw_free)  # the same pacing and limits apply: the queue keeps them
        job = json.loads(body) if status == 200 else None
        renders = bool(job) and re.match(r"(bulk-)?pw-", str(job.get("job_id", ""))) is not None
        if pw_free and not renders:
            with stats["lock"]:
                stats["pw"] -= 1
        print(f"queue_status={status}", flush=True)
        # 1 Jan 2027: the queue's web server refused some runner machines for a moment; ask once more before giving the machine up.
        if status == 403 and not asked_again:
            asked_again = True
            stop.wait(RETRY_403_S)
            continue
        # A machine refused twice is refused for its whole life: it leaves quietly and the next run brings a new address.
        if status == 403:
            print("queue_refused=1", flush=True)
            stop.set()
            break
        asked_again = False
        if status == 204:  # nothing may go out now (empty, or every waiting site is inside its hour)
            if IDLE_S and (not IDLE_AFTER_JOB or stats["taken"]) and time.monotonic() - last_job < IDLE_S:
                stop.wait(POLL_S)
                continue
            break
        if status != 200:
            with stats["lock"]:
                stats["failed"] = True
            stop.set()
            break
        with stats["lock"]:
            stats["taken"] += 1
        ok = run_job(base, token, job, workdir)
        if renders:
            with stats["lock"]:
                stats["pw"] -= 1
        last_job = time.monotonic()
        with stats["lock"]:
            if ok:
                stats["uploaded"] += 1
            else:
                stats["failed"] = True  # the job expires on its lease and is tried again by the queue


def drain(base, token):
    started = time.monotonic()
    stats = {"pw": 0, "taken": 0, "uploaded": 0, "failed": False, "lock": threading.Lock()}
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
    print(f"jobs_taken={stats['taken']} jobs_uploaded={stats['uploaded']} elapsed_s={elapsed} budget_s={BUDGET_S} threads={THREADS} lane={LANE or 'any'}", flush=True)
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
