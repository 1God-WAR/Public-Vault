"""Measures on the runner itself: Python (main), Python (branch) and Rust feed compaction, and the browser's start cost.
Synthetic data and a local web server only; no outside site is asked for anything."""
import http.server, os, pathlib, random, statistics, subprocess, sys, tempfile, threading, time
ROOT = pathlib.Path(__file__).resolve().parent.parent
TMP = pathlib.Path(tempfile.mkdtemp())
sys.path[:0] = [str(ROOT)]


# copied from tests/test_feed_compact.py, which needs pytest
def _large_feed(count, seed=23):
    rng = random.Random(seed)
    parts = ['<?xml version="1.0" encoding="UTF-8"?>', '<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0">', "<channel>", "<title>Synthetic</title>"]
    for n in range(1, count + 1):
        price = 500 + rng.randrange(90000)
        long = "Long marketing copy that a comparison feed does not need. " * (10 + rng.randrange(20))
        parts.append(
            f"<item><g:id>SKU-{n}</g:id><title>Synthetic product {n} &amp; accessory</title><description>{long}</description>"
            f"<link>https://shop.example.in/product/item-{n}?utm_source=feed&amp;variant={n % 7}</link>"
            f"<g:image_link>https://cdn.example.in/img/item-{n}-large.jpg</g:image_link>"
            f"<g:price>{price}.00 INR</g:price><g:availability>in_stock</g:availability><g:brand>Brand{n % 40}</g:brand>"
            f"<g:gtin>890{100000000 + n:010d}</g:gtin><g:mpn>MPN-{n}</g:mpn></item>")
    parts += ["</channel>", "</rss>", ""]
    return "\n".join(parts).encode("utf-8")

def say(text):
    print(f"::notice::{text}", flush=True)

ONE = """import sys, time, importlib.util, resource
spec = importlib.util.spec_from_file_location("m", sys.argv[1]); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
def chunks():
    with open(sys.argv[2], "rb") as f:
        while True:
            b = f.read(65536)
            if not b: return
            yield b
fn = getattr(m, "compact_body", None)
body = fn(chunks()) if fn else m.compact_json(*m.compact_feed(chunks()))
open(sys.argv[3], "wb").write(body)
"""

def timed(cmd, runs):
    walls = []
    for _ in range(runs):
        began = time.perf_counter()
        subprocess.run(cmd, check=True)
        walls.append((time.perf_counter() - began) * 1000)
    return statistics.median(walls), 0

def feeds(rust):
    import json
    (TMP / "one.py").write_text(ONE)
    for items in (400, 2200, 5500, 52000):
        feed = TMP / f"{items}.xml"
        made = _large_feed(items)
        if isinstance(made, (bytes, str)):
            feed.write_bytes(made if isinstance(made, bytes) else made.encode())
        else:
            feed = pathlib.Path(made)
        parts, seen = [], []
        for name, cmd in (("python_main", [sys.executable, str(TMP / "one.py"), str(ROOT / "feed_compact.py")]),
                          ("python_branch", [sys.executable, str(TMP / "one.py"), str(ROOT / "bench/feed_compact_v2.py")]),
                          ("rust", [rust])):
            out = TMP / f"{name}.json"
            ms, _ = timed([*cmd, str(feed), str(out)], 5)
            rows = json.loads(out.read_bytes()); rows.pop("parse_ms"); seen.append(rows)
            parts.append(f"{name}={ms:.0f}ms")
        say(f"feed {feed.stat().st_size / 1e6:.1f}MB same_output={seen[0] == seen[1] == seen[2]} " + " ".join(parts))

PAGE = b"<!doctype html><title>t</title><h1>Specs</h1><table>" + b"<tr><th>Weight</th><td>1 kg</td></tr>" * 200 + \
    b"</table><details><summary>More specifications</summary><p>Power: 10 W</p></details><script>setTimeout(()=>fetch('/x'),100)</script>"

class Quiet(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.send_header("content-type", "text/html"); self.end_headers(); self.wfile.write(PAGE)
    def log_message(self, *args):
        pass

def browser():
    from playwright.sync_api import sync_playwright
    import drain
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Quiet)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}/p"
    args = ["--no-proxy-server", "--disable-features=IsolateOrigins,site-per-process"]
    start = []
    for _ in range(10):
        began = time.perf_counter()
        with sync_playwright() as p:
            b = p.chromium.launch(headless=True, args=args); b.new_context().new_page(); b.close()
        start.append((time.perf_counter() - began) * 1000)
    with sync_playwright() as p:
        b = p.chromium.launch(headless=True, args=args)
        again = []
        for _ in range(10):
            began = time.perf_counter()
            c = b.new_context(); c.new_page(); c.close()
            again.append((time.perf_counter() - began) * 1000)
        b.close()
    pages = [drain.render_page(url, "bench")["ms"] for _ in range(10)]
    say(f"browser new_per_page={statistics.median(start):.0f}ms kept_open={statistics.median(again):.0f}ms local_page_total={statistics.median(pages):.0f}ms")

if __name__ == "__main__":
    import traceback
    for step in (lambda: feeds(sys.argv[1]), browser):
        try:
            step()
        except Exception:
            say(" | ".join(traceback.format_exc().strip().splitlines()[-3:]))
