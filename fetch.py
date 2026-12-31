"""A polite, generic page fetcher that runs from a sealed job and returns a sealed result.

Every site is asked for robots.txt first, one request at a time with a pause, and is left alone for the rest of the
run after a refusal (401, 403, 429, 430, a challenge, a robots.txt server error). A "graphql" site is the exception: it
is a Storefront POST with cursor paging, it skips robots.txt, and a refusal there is a retry reason, never a hold.
Nothing is printed and nothing is kept in the clear: the job is opened in memory, and each batch of pages is encrypted
before it is written.
"""

import base64
import hashlib
import json
import os
import re
import sys
import subprocess
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from html import unescape
from pathlib import Path
from urllib.parse import quote, unquote, urljoin, urlsplit

from email.utils import parsedate_to_datetime

import httpx
from nacl.bindings import crypto_box_SEALBYTES
from nacl.public import PrivateKey, PublicKey, SealedBox

from feed_compact import compact_body

BATCH = 100
MAX_SEALED_BYTES = 10 * 1024 * 1024
MAX_BYTES = 4_000_000
SITEMAP_MAX_BYTES = 32_000_000  # a sitemap longer than MAX_BYTES is read on in Range windows, up to this much in all
MAX_FEED_RAW = 80_000_000  # ceiling for a feed that is streamed and compacted
GRAPHQL_MAX_BYTES = 8_000_000  # one Storefront graphql.json answer (a page of products); a longer answer ends the job
# What a reader of the page accepts (26 Dec 2026). The name in User-Agent stays our bot's.
ACCEPT_HEADERS = {"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,application/json;q=0.8,*/*;q=0.5", "Accept-Language": "en-IN,en;q=0.9"}
KEEP_HEADERS = ("content-type", "location", "last-modified", "x-wp-total", "x-wp-totalpages", "retry-after")
MIN_DELAY = 1.5
REDIRECTS = {301, 302, 303, 307, 308}


class Stopped(Exception):
    """The site refused, so nothing else is asked of it."""


def _normalise(path):
    return quote(unquote(path), safe="/*$?&=%:@!,;+~'()-._[]{}|")


class Robots:
    """RFC 9309: the longest matching rule wins, Allow wins a tie."""

    def __init__(self, text=""):
        self.groups, agents, rules, collecting = [], [], [], False
        for raw in text.lstrip("﻿").splitlines():
            name, colon, value = raw.split("#", 1)[0].partition(":")
            name, value = name.strip().lower(), value.strip()
            if not colon:
                continue
            if name == "user-agent":
                if not collecting:
                    agents, rules = [], []
                    self.groups.append((agents, rules))
                    collecting = True
                agents.append(value.lower())
            elif name in {"allow", "disallow", "crawl-delay", "request-rate"}:
                collecting = False
                if agents and value and name in {"allow", "disallow"}:
                    rules.append((name == "allow", _normalise(value)))

    def allows(self, agent, url):
        parts = urlsplit(url)
        path = _normalise((parts.path or "/") + (f"?{parts.query}" if parts.query else ""))
        if path == "/robots.txt":
            return True
        named_bot = re.search(r"(?:catalogue|offer)researchbot", agent, re.I)  # the name may sit inside "Mozilla/5.0 (compatible; ...)"
        short = (named_bot[0] if named_bot else re.split(r"[/\s]", agent.strip(), maxsplit=1)[0]).lower()
        named = [group for group in self.groups if short in group[0]] or [group for group in self.groups if "*" in group[0]]
        best = (-1, True)
        for _, rules in named:
            for allow, pattern in rules:
                end = pattern.endswith("$")
                expression = ".*".join(map(re.escape, pattern.removesuffix("$").split("*")))
                if re.match(expression + ("$" if end else ""), path, re.S):
                    best = max(best, (len(pattern), allow))
        return best[1]


class Result:
    """Collects records and writes them encrypted, so a cut-off run keeps what it has."""

    def __init__(self, folder, key):
        self.folder, self.box, self.rows, self.count = Path(folder), SealedBox(PublicKey(base64.b64decode(key))), [], 0
        self.folder.mkdir(parents=True, exist_ok=True)

    def add(self, row):
        self.rows.append(row)
        if len(self.rows) >= BATCH:
            self.flush()

    def flush(self):
        rows, self.rows = self.rows, []
        if rows:
            self._write(rows)

    def _write(self, rows):
        # Each part must open independently. Split at record boundaries, never inside ciphertext.
        packed = zlib.compress(json.dumps(rows).encode())
        if len(packed) + crypto_box_SEALBYTES > MAX_SEALED_BYTES:  # sealed box overhead
            if len(rows) == 1:
                raise ValueError("record exceeds part limit")
            middle = len(rows) // 2
            self._write(rows[:middle])
            self._write(rows[middle:])
            return
        self.count += 1
        path = self.folder / f"{id(self)}-{self.count:06d}.bin"
        temporary = path.with_suffix(".tmp")
        temporary.write_bytes(self.box.encrypt(packed))
        temporary.replace(path)


POST_HEADERS = {"store"}  # the only header a reviewed POST route may name (Magento's Store view code)
# The reviewed POST listings (config/reviewed-store-routes.json post_routes, 15 Dec 2026). A POST is sent to one of these addresses and no other.
REVIEWED_POST_URLS = frozenset({
    "https://store.acer.com/en-in/graphql",
    "https://store.in.panasonic.com/graphql",
})


def retry_seconds(value):
    """Retry-After as seconds from now: a number or an HTTP date. An unreadable value counts as long."""
    if value.strip().isdigit():
        return int(value)
    try:
        return max(0, int(parsedate_to_datetime(value).timestamp() - time.time()))
    except (TypeError, ValueError):
        return 3600


def failure_kind(error):
    """The stop word of a request that got no answer. A kind only: the message can hold an address and is never kept."""
    if isinstance(error, httpx.ConnectTimeout):
        return "net_connect_timeout"
    if isinstance(error, httpx.TimeoutException):
        return "net_timeout"
    text = str(error)
    if re.search(r"getaddrinfo|name or service not known|name resolution|nodename nor servname|no address associated", text, re.I):
        return "net_dns"
    if re.search(r"\bssl\b|\btls\b|certificate|handshake", text, re.I):
        return "net_tls"
    if re.search(r"refused", text, re.I):
        return "net_refused"
    if re.search(r"reset|disconnected|closed|broken pipe", text, re.I):
        return "net_reset"
    return type(error).__name__


def rapid_main():
    """`fetch.py --rapid`: the words in the image on stdin, read by RapidOCR (PP-OCRv6 small, Apache-2.0), one line a text box, top to bottom.
    It runs as its own process so it gets no token or key in its environment."""
    import logging
    logging.disable(logging.CRITICAL)
    from rapidocr import RapidOCR
    result = RapidOCR()(sys.stdin.buffer.read())
    sys.stdout.buffer.write("\n".join(result.txts or ()).encode("utf-8"))


def image_words(data, engine):
    """The text one reader finds in an image and the milliseconds it took; b"" when it cannot."""
    command = ["tesseract", "stdin", "stdout", "-l", "eng", "--psm", "3"] if engine == "tesseract" else [sys.executable, str(Path(__file__).resolve()), "--rapid"]
    # The image is untrusted: the reader gets no token and no key, only what it needs to be found and to run.
    bare = {"PATH": os.environ.get("PATH", ""), "OMP_THREAD_LIMIT": "1"}
    if os.environ.get("LD_LIBRARY_PATH"):  # where the runner's own Python keeps its library; not a secret
        bare["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    started = time.monotonic()
    try:
        done = subprocess.run(command, input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=90, check=False, env=bare)
        text = done.stdout[:100_000] if done.returncode == 0 else b""
    except (OSError, subprocess.TimeoutExpired):
        text = b""
    return text, int((time.monotonic() - started) * 1000)


def both_readings(data):
    """Each reader's text and time, as one JSON body (the comparison run)."""
    out = {}
    for engine in ("tesseract", "rapid"):
        text, ms = image_words(data, engine)
        out[engine] = {"ms": ms, "text": text.decode("utf-8", "replace")}
    return json.dumps(out).encode()


def image_text(data):
    """The text Tesseract reads in one image, or b"" when it cannot (not installed, unreadable, too slow). The image is never kept."""
    return image_words(data, "tesseract")[0]


def render_post(post, number):
    """The reviewed body: the template text with each {slot} replaced by an integer inside its range; None when a value is missing or out of range or the text is not JSON."""
    values = dict(post.get("values", {}))
    values[post["page_slot"]] = number
    text = post["body_template"]
    for name, (low, high) in post["ints"].items():
        value = values.get(name)
        if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high:
            return None
        text = text.replace("{" + name + "}", str(value))
    if set(values) - set(post["ints"]):
        return None
    try:
        json.loads(text)
    except ValueError:
        return None
    return text.encode()


def to_webp(data, sides):
    """WebP copies from one download, as (side, width, height, bytes), longest side at most `side`; empty when it cannot be read.
    A small original is never enlarged: a side that would only repeat the one before is left out. Only these copies leave the runner."""
    import io

    try:
        from PIL import Image, ImageOps  # a missing Pillow only fails picture jobs

        image = Image.open(io.BytesIO(data))
        if image.width * image.height > 40_000_000:
            return []
        # Embedded copyright (EXIF, XMP) and the colour profile stay with the copy (the upload rule in media.php).
        keep = {"xmp": image.info["xmp"]} if image.info.get("xmp") else {}
        if image.info.get("icc_profile") and image.mode in ("RGB", "RGBA"):
            keep["icc_profile"] = image.info["icc_profile"]
        image = ImageOps.exif_transpose(image)  # turned before resizing; the orientation tag is removed with it
        if image.info.get("exif"):
            keep["exif"] = image.info["exif"]
        image = image.convert("RGBA" if image.mode in ("RGBA", "LA", "P") else "RGB")
        copies, last = [], 0
        for side in sorted(sides):
            target = min(side, max(image.size))
            if target == last:
                break
            last = target
            small = image.copy()
            small.thumbnail((target, target), Image.LANCZOS)
            out = io.BytesIO()
            small.save(out, "WEBP", quality=80, method=6, **keep)
            copies.append((side, small.width, small.height, out.getvalue()))
        return copies
    except Exception:  # a broken or unsupported picture is reported as empty, never sent as it came
        return []


class Site:
    def __init__(self, spec, agent, result, deadline, client, refused=None):
        self.spec, self.agent, self.result, self.deadline, self.client = spec, agent, result, deadline, client
        # Hosts refused earlier in this job (shared by every spec of the job): nothing more is asked of them.
        self.refused = set() if refused is None else refused
        self.delay, self.last, self.rules, self.maps, self.seen = max(MIN_DELAY, spec.get("delay", MIN_DELAY)), 0.0, {}, [], set()
        self.hosts = {host.removeprefix("www.") for host in spec["hosts"]}
        # 14 Dec 2026 (owner): brand rows skip robots.txt and terms; store rows keep robots.txt. Hosts stay limited to the row.
        self.brand = spec.get("brand") == 1
        # 15 Dec 2026 (owner): a configured store whose host has a recorded robots verdict is not read for robots.txt (same as the Cloudflare set).
        self.recorded = spec.get("robots_recorded") == 1
        # DC-BRAND-HTTP-001 (owner, 26 Dec 2026): a listed brand with a broken certificate is read without certificate checks, on its own
        # client, with no cookies kept. Stores never.
        self.insecure = self.brand and spec.get("insecure_tls") == 1
        if self.insecure:
            self.client = httpx.Client(timeout=30, trust_env=False, verify=False)
        skip = base64.b64decode(spec.get("skip", ""))
        self.skip = {skip[n:n + 5] for n in range(0, len(skip), 5)}

    def refuse(self, url, reason):
        self.refused.add(urlsplit(url).netloc.removeprefix("www."))
        raise Stopped(reason)

    def blocked(self, url):
        return urlsplit(url).netloc.removeprefix("www.") in self.refused

    def known(self, url):
        return hashlib.sha256(url.encode()).digest()[:5] in self.skip

    def rendered_url(self, url):
        """A render spec is asked through the browser, feeds too (an answer that is not HTML comes back as it is). robots.txt stays plain."""
        path = urlsplit(url).path
        return self.spec.get("render") is True and path != "/robots.txt"

    def send_rendered(self, url):
        """One page of a render spec: drain.render_page loads it in headless Chromium. The row has the plain shape plus rendered and ms.
        The refusals are the plain ones: a challenge header, a refusal status (401, 403, 429, 430, 503) or a refusal page stops the host.
        A page that does not load (timeout, error, render off) gives no row, as a plain transport error does, and does not stop the host."""
        from drain import RenderStop, render_page  # drain.py sits beside this file; imported here so a plain job never loads it
        time.sleep(max(0.0, self.delay - (time.monotonic() - self.last)))
        try:
            page = render_page(url, self.agent)
        except RenderStop as stop:
            self.last = time.monotonic()
            if stop.reason.startswith("http_") or stop.reason in ("challenge", "request_rejected"):
                self.result.add({"u": url, "s": stop.status, "h": {}, "b": base64.b64encode(zlib.compress(b"")).decode(), "rendered": True})
                self.refuse(url, stop.reason)
            return 0, {}, b""
        self.last = time.monotonic()
        headers = {name: page["headers"][name] for name in KEEP_HEADERS if name in page["headers"]}
        self.result.add({"u": url, "s": page["status"], "h": headers, "b": base64.b64encode(zlib.compress(page["body"])).decode(),
                         "rendered": True, "ms": page["ms"]})
        return page["status"], headers, page["body"]

    def send(self, url):
        if self.blocked(url):
            raise Stopped("refused_earlier")
        if self.rendered_url(url):
            return self.send_rendered(url)
        time.sleep(max(0.0, self.delay - (time.monotonic() - self.last)))
        body = b""
        if self.insecure:
            self.client.cookies.clear()
        try:
            with self.client.stream("GET", url, headers={"User-Agent": self.agent, **ACCEPT_HEADERS}) as response:
                if self.spec.get("compact") == 1 and response.status_code == 200 and urlsplit(url).path != "/robots.txt":
                    head = bytearray()

                    def chunks():
                        for chunk in response.iter_bytes():
                            if len(head) < 4096:
                                head.extend(chunk[: 4096 - len(head)])
                            yield chunk

                    try:
                        body = compact_body(chunks(), max_raw=MAX_FEED_RAW)
                    except ValueError:
                        raise Stopped("response_cap")
                    raw_head = bytes(head)
                else:
                    for chunk in response.iter_bytes():
                        body += chunk
                        if len(body) > MAX_BYTES:
                            break
                    raw_head = body[:4096]
        finally:
            self.last = time.monotonic()
        headers = {name: response.headers[name] for name in KEEP_HEADERS if name in response.headers}
        kept = body
        if self.spec.get("ocr") in (1, "both") and response.status_code == 200 and response.headers.get("content-type", "").startswith("image/"):
            # Only the words go back: a cut or oversized image gives none.
            read = both_readings if self.spec["ocr"] == "both" else image_text
            kept = read(body) if len(body) <= MAX_BYTES else b""
            headers["content-type"] = "text/plain; source=ocr"
        elif self.spec.get("webp") and response.status_code == 200 and response.headers.get("content-type", "").startswith("image/"):
            # One row a size, same address: the headers name the size. The download itself is never returned.
            sides = self.spec["webp"] if isinstance(self.spec["webp"], list) else [self.spec["webp"]]
            copies = to_webp(body, [int(side) for side in sides]) if len(body) <= MAX_BYTES else []
            headers["x-original-bytes"] = str(len(body))
            for side, width, height, data in copies:
                sized = {**headers, "content-type": "image/webp", "x-side": str(side), "x-width": str(width), "x-height": str(height)}
                self.result.add({"u": url, "s": 200, "h": sized, "b": base64.b64encode(zlib.compress(data)).decode()})
            if copies:
                kept = None
            else:
                kept, headers["content-type"] = b"", "text/plain; source=webp-failed"
        if kept is not None:
            self.result.add({"u": url, "s": response.status_code, "h": headers, "b": base64.b64encode(zlib.compress(kept)).decode()})
        if response.headers.get("cf-mitigated") or response.headers.get("x-amzn-waf-action"):
            self.refuse(url, "challenge")
        if response.status_code == 503 and "retry-after" in headers:
            # 26 Dec 2026: the site says when to come back. A short wait is kept here; a longer one ends this site's job.
            wait = retry_seconds(headers["retry-after"])
            if wait > 60:
                raise Stopped("retry_after")
            self.last = time.monotonic() + wait
        if response.status_code in {401, 403, 429, 430}:
            self.refuse(url, f"http_{response.status_code}")
        if re.search(rb"<title[^>]*>\s*request rejected\b", raw_head, re.I):
            self.refuse(url, "request_rejected")
        return response.status_code, headers, body

    def allowed(self, url):
        try:
            parts = urlsplit(url)
            return parts.scheme in (("https", "http") if self.brand else ("https",)) and not parts.username and not parts.port and parts.netloc.removeprefix("www.") in self.hosts
        except ValueError:
            return False

    def read_robots(self, base):
        self.rules[base] = Robots()
        url = base + "/robots.txt"
        status, headers, body = self.send(url)
        for _ in range(3):
            target = urljoin(url, headers.get("location", ""))
            if status not in REDIRECTS or not self.allowed(target):
                break
            url = target
            status, headers, body = self.send(url)
        if status >= 500:
            raise Stopped("robots_unavailable")
        text = body.decode("utf-8", "replace") if status == 200 else ""
        text = "" if "<html" in text[:500].lower() else text
        self.rules[base] = Robots(text)
        self.maps += re.findall(r"(?im)^\s*sitemap:\s*(\S+)", text)

    def get(self, url):
        """(address, body) or None. Redirects stay on the site, and every host's robots.txt is read first."""
        again = set()
        for _ in range(5):
            if time.monotonic() > self.deadline:
                raise Stopped("time")
            if not self.allowed(url):
                return None
            base = f"{urlsplit(url).scheme}://{urlsplit(url).netloc}"
            if base not in self.rules:
                if self.brand or self.recorded:
                    self.rules[base] = Robots()  # brand or recorded host: no robots.txt read, nothing disallowed by it
                else:
                    self.read_robots(base)
            if url in self.seen or not self.rules[base].allows(self.agent, url):
                return None
            self.seen.add(url)
            try:
                status, headers, body = self.send(url)
            except httpx.TransportError:
                time.sleep(self.delay * 3)
                status, headers, body = self.send(url)
            if status in REDIRECTS and headers.get("location"):
                target = urljoin(url, headers["location"]).split("#")[0]
                if self.brand and target == url and url not in again:  # a brand page that redirects to itself to set a cookie (rode): once more
                    again.add(url)
                    self.seen.discard(url)
                url = target
                continue
            return (url, body) if status in {200, 206} else None
        return None

    def window(self, url, start):
        """The bytes of url from start (at most MAX_BYTES), or None: the server ignored Range, the file has ended or the answer does not fit.
        Paced and refused like any request. Nothing is added to the result."""
        time.sleep(max(0.0, self.delay - (time.monotonic() - self.last)))
        head = {"User-Agent": self.agent, **ACCEPT_HEADERS, "Accept-Encoding": "identity", "Range": f"bytes={start}-{start + MAX_BYTES - 1}"}
        part = b""
        try:
            with self.client.stream("GET", url, headers=head) as response:
                status, headers = response.status_code, response.headers
                if status in {401, 403, 429, 430}:
                    self.refuse(url, f"http_{status}")
                if headers.get("cf-mitigated") or headers.get("x-amzn-waf-action"):
                    self.refuse(url, "challenge")
                if status != 206 or not headers.get("content-range", "").startswith(f"bytes {start}-") or headers.get("content-encoding", "identity") != "identity":
                    return None  # a 200 is the whole file again: the stream is closed unread
                for chunk in response.iter_bytes():
                    part += chunk
                    if len(part) >= MAX_BYTES:
                        break
        finally:
            self.last = time.monotonic()
        return part[:MAX_BYTES] or None

    def rest_of(self, url, body):
        """A sitemap that was cut at MAX_BYTES, continued. Whatever was read is kept if a window fails."""
        while MAX_BYTES < len(body) < SITEMAP_MAX_BYTES:
            if time.monotonic() > self.deadline:
                break
            try:
                part = self.window(url, len(body))
            except httpx.TransportError:
                break
            if not part:
                break
            body += part
            if len(part) < MAX_BYTES:
                break
        return body

    def wanted(self, url):
        spec, path = self.spec, urlsplit(url).path
        return (self.allowed(url) and bool(re.search(spec["include"], url, re.I)) and not any(re.search(rule, path if n == 0 else url, re.I) for n, rule in enumerate(spec.get("exclude", [])))
                and (not spec.get("depth") or len(path.strip("/").split("/")) >= spec["depth"]))

    def from_maps(self, queue):
        seen, found = set(), []
        cap = max(25, min(len(self.spec["starts"]), 50))  # a job that lists its pages reads up to 50 of them; a sitemap walk stays at 25 files
        while queue and len(seen) < cap and len(found) < 6000:
            url = queue.pop(0)
            if url in seen:
                continue
            seen.add(url)
            got = self.get(url)
            body = self.rest_of(got[0], got[1]) if got else b""
            # A gzip file that is still cut gives what it holds.
            body = zlib.decompressobj(31).decompress(body, SITEMAP_MAX_BYTES) if body[:2] == b"\x1f\x8b" else body
            for item in re.findall(r"<loc>\s*(?:<!\[CDATA\[)?\s*([^<\]\s]+)", body.decode("utf-8", "replace")):
                item = unescape(item)
                if re.search(r"\.xml(?:\.gz)?(?:$|\?)", item):
                    if not self.spec.get("maps") or re.search(self.spec["maps"], item):
                        queue.insert(0 if re.search(r"product|en[-_]in|/in/|in[-_]en", item, re.I) else len(queue), item)
                elif self.wanted(item):
                    found.append(item)
        return found

    def from_pages(self, queue):
        done, found = set(), []
        deeper = self.spec.get("categories")
        while queue and len(done) < 60:
            url = queue.pop(0)
            if url in done:
                continue
            done.add(url)
            got = self.get(url)
            if not got:
                continue
            text = got[1].decode("utf-8", "replace").replace("\\/", "/").replace('\\"', '"')
            for href in re.findall(r"""(?:href|"url"|"link"|"slug"|"pdpUrl"|"canonicalUrl")\s*[=:]\s*["']([^"'#\s]+)""", text):
                link = urljoin(got[0], unescape(href)).split("#")[0]
                if self.wanted(link):
                    found.append(link)
                elif deeper and self.allowed(link) and re.search(deeper, link, re.I) and link not in done:
                    queue.append(link)
        return found

    def from_list(self, rule):
        if rule.get("post"):
            return self.from_post(rule)
        found = []
        for index in range(rule["max"]):
            number = rule["first"] + index * rule.get("step", 1)  # step: the offset of one page (fastrack: start = 24 n)
            got = self.get(rule["url"].replace("{N}", str(number)))
            # An HTML listing (until: a regex the page must match) ends at the first page without it.
            if rule.get("until"):
                if not (got and re.search(rule["until"], got[1].decode("utf-8", "replace"))):
                    break
                continue  # the page itself is saved by get(); an HTML listing has no JSON items to count
            try:
                data = json.loads(got[1]) if got else []
            except ValueError:
                data = []
            # A dotted key ("data.products.items") walks nested objects (14 Dec 2026, pureit's GraphQL answer); a plain key is unchanged.
            items = data
            if rule.get("key") and isinstance(data, dict):
                items = data
                for part in rule["key"].split("."):
                    items = items.get(part) if isinstance(items, dict) else None
            items = items if isinstance(items, list) else []
            for item in items:
                value = item.get(rule["field"]) if isinstance(item, dict) else None
                if value:
                    found.append(rule["template"].replace("{}", str(value)) if rule.get("template") else str(value))
            if len(items) < rule["size"]:
                break
        return found

    def post(self, url, body, post):
        """One reviewed POST (acer-in, panasonic-in; 15 Dec 2026). The headers are the reviewed content type and the listed Store header only."""
        head = {"User-Agent": self.agent, "Content-Type": post["content_type"], "Accept": "application/json", "Accept-Language": ACCEPT_HEADERS["Accept-Language"]}
        head.update({name: value for name, value in post.get("headers", {}).items() if name.lower() in POST_HEADERS})
        if self.blocked(url):
            raise Stopped("refused_earlier")
        time.sleep(max(0.0, self.delay - (time.monotonic() - self.last)))
        raw = bytearray()
        try:
            with self.client.stream("POST", url, content=body, headers=head) as response:
                for chunk in response.iter_bytes():
                    raw.extend(chunk)
                    if len(raw) > GRAPHQL_MAX_BYTES:
                        break
                status, headers = response.status_code, response.headers
        except httpx.HTTPError:
            raise Stopped("post_transport")
        finally:
            self.last = time.monotonic()
        if len(raw) > GRAPHQL_MAX_BYTES:
            raise Stopped("post_body_cap")
        headers_kept = {name: headers[name] for name in KEEP_HEADERS if name in headers}
        self.result.add({"u": url, "s": status, "h": headers_kept, "b": base64.b64encode(zlib.compress(bytes(raw))).decode()})
        if headers.get("cf-mitigated") or headers.get("x-amzn-waf-action"):
            self.refuse(url, "challenge")
        if status != 200:
            self.refuse(url, f"http_{status}")
        return bytes(raw)

    def from_post(self, rule):
        """Pages 1..N of a reviewed POST listing. Each answer is a row {u, s, h, b} (u is the address, the page is in the body). Stops at total_pages or an empty page."""
        post, url, found = rule["post"], rule["url"], []
        if url not in REVIEWED_POST_URLS or not self.allowed(url):
            raise Stopped("post_refused")
        for number in range(rule["first"], rule["first"] + rule["max"]):
            if time.monotonic() > self.deadline:
                raise Stopped("time")
            body = render_post(post, number)
            if body is None:
                raise Stopped("post_refused")
            raw = self.post(url, body, post)
            try:
                connection = json.loads(raw)["data"][post.get("connection", "products")]
                items, info = connection["items"], connection["page_info"]
                total = int(info["total_pages"])
            except (ValueError, KeyError, TypeError):
                raise Stopped("post_shape")
            if not isinstance(items, list) or not isinstance(info, dict):
                raise Stopped("post_shape")
            if not items or number >= total:
                break
        return found

    def graphql(self):
        """Storefront graphql.json: POST {query, variables: {a: cursor}} page after page. Returns (reason, pages).

        Each answer is one row {u, n, s, h, b}, n = page number from 0. Nothing here is a hold: a refusal, a challenge or a
        429 ends the job with a retry reason, and the private side asks again later at the same slow pace. Robots.txt is not read.
        """
        spec = self.spec["graphql"]
        url, pages, cursor, previous = spec["url"], 0, None, None
        if not self.allowed(url) or "products.json" in url or not url.endswith("graphql.json"):
            return "graphql_refused", 0
        for number in range(int(spec["pages"])):
            if time.monotonic() > self.deadline:
                return "time", pages
            if self.blocked(url):
                return "refused_earlier", pages
            time.sleep(max(0.0, self.delay - (time.monotonic() - self.last)))
            body = json.dumps({"query": spec["query"], "variables": {"a": cursor}}).encode()
            head = {"User-Agent": self.agent, "Content-Type": "application/json", "Accept": "application/json"}
            raw = bytearray()
            try:
                with self.client.stream("POST", url, content=body, headers=head) as response:
                    for chunk in response.iter_bytes():
                        raw.extend(chunk)
                        if len(raw) > GRAPHQL_MAX_BYTES:
                            break
                    status, headers = response.status_code, response.headers
            except httpx.HTTPError:
                return "graphql_transport", pages
            finally:
                self.last = time.monotonic()
            if len(raw) > GRAPHQL_MAX_BYTES:
                return "graphql_body_cap", pages
            if headers.get("cf-mitigated") or headers.get("x-amzn-waf-action"):
                self.refused.add(urlsplit(url).netloc.removeprefix("www."))
                return "graphql_challenge", pages
            if status != 200:
                if status in {401, 403, 429, 430}:
                    self.refused.add(urlsplit(url).netloc.removeprefix("www."))
                return f"graphql_http_{status}", pages
            try:
                connection = json.loads(bytes(raw))["data"][spec["connection"]]
                info, nodes = connection["pageInfo"], connection["nodes"]
            except (ValueError, KeyError, TypeError):
                return "graphql_shape", pages
            if not isinstance(info, dict) or not isinstance(nodes, list):
                return "graphql_shape", pages
            headers_kept = {name: headers[name] for name in KEEP_HEADERS if name in headers}
            self.result.add({"u": url, "n": number, "s": status, "h": headers_kept, "b": base64.b64encode(zlib.compress(bytes(raw))).decode()})
            pages += 1
            if info.get("hasNextPage") is not True:
                return "done", pages
            cursor = info.get("endCursor")
            if not isinstance(cursor, str) or not cursor or cursor == previous:
                return "graphql_cursor", pages
            previous = cursor
        return "page_limit", pages

    def run(self):
        spec, reason, pages = self.spec, "done", 0
        if spec.get("graphql"):
            reason, pages = self.graphql()
            self.result.add({"site": spec["id"], "reason": reason, "pages": pages})
            return
        try:
            first = spec["starts"][0]
            if (spec.get("list") or {}).get("post") and (spec["list"].get("url") not in REVIEWED_POST_URLS or not self.allowed(spec["list"]["url"])):
                raise Stopped("post_refused")  # refused before any request, robots.txt included
            if not (self.brand or self.recorded):
                self.read_robots(f"https://{urlsplit(first).netloc}")
            if spec.get("ocr") in (1, "both"):
                found = list(spec["starts"])  # exactly the images named: nothing is discovered from them
            elif spec.get("list"):
                found = self.from_list(spec["list"])
            elif spec.get("sitemap"):
                found = self.from_maps(list(spec["starts"]))
            else:
                found = self.from_pages(list(spec["starts"]))
                if len(set(found)) < 10:
                    found += self.from_maps([*self.maps[:4], f"https://{urlsplit(first).netloc}/sitemap.xml"])
            failed, last = 0, None
            for url in dict.fromkeys(found):
                if self.known(url):
                    continue
                if pages >= spec["max_pages"]:
                    reason = "page_limit"
                    break
                pages += 1
                try:
                    self.get(re.sub(spec["detail"][0], spec["detail"][1], url) if spec.get("detail") else url)
                except httpx.HTTPError as error:
                    failed, last = failed + 1, error
                    continue
            if pages and failed == pages:  # not one page answered: say why, so the read is not taken as a whole one
                reason = failure_kind(last)
        except Stopped as stop:
            reason = str(stop)
        except httpx.TransportError as error:
            reason = failure_kind(error)
        except Exception as error:
            reason = type(error).__name__
        self.result.add({"site": spec["id"], "reason": reason, "pages": pages})


def run(job, folder, client=None):
    deadline = time.monotonic() + min(job["minutes"], 330) * 60
    lanes = {}
    for spec in job["sites"]:
        lanes.setdefault(spec.get("lane") or spec["id"], []).append(spec)

    refused = set()  # hosts that refused this job: every spec of the job stops at them
    def lane(specs):
        result = Result(folder, job["result_key"])
        shared = client or httpx.Client(timeout=30, trust_env=False)
        for number, spec in enumerate(specs):
            if number:  # 28 Dec 2026: a site's next list keeps the same gap as two pages of one list
                time.sleep(max(MIN_DELAY, spec.get("delay", MIN_DELAY)))
            # 26 Dec 2026: a row with http2 asks over HTTP/2 when the site offers it. Name, contact and every other rule are unchanged.
            own = None if client or not spec.get("http2") else httpx.Client(timeout=30, trust_env=False, http2=True)
            try:
                Site(spec, job["agent"], result, deadline, own or shared, refused).run()
            finally:
                if own:
                    own.close()
            result.flush()

    with ThreadPoolExecutor(min(16, len(lanes) or 1)) as pool:
        list(pool.map(lane, lanes.values()))


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    box = SealedBox(PrivateKey(base64.b64decode(os.environ.pop("OPEN_KEY"))))
    run(json.loads(zlib.decompress(box.decrypt(base64.b64decode(event["inputs"]["job"])))), sys.argv[1])


if __name__ == "__main__":
    try:
        rapid_main() if sys.argv[1:] == ["--rapid"] else main()
    except Exception:  # the message could hold an address
        sys.exit(1)
