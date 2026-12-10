"""Compact a merchant XML feed for the runner: stream it and keep only the offer fields (JSON format v1).

Standard library only. The feed is streamed: each item is reduced to its offer fields and released, so memory is
bounded by one item. Generic: it knows XML feed tags, never a store, brand, selector or address.

Output (UTF-8 JSON, no spaces):
  {"v":1,"raw_bytes":<bytes read>,"parse_ms":<milliseconds>,"rows":[{"t":"item","c":[["g:title","Text",{}], ...]}, ...]}
  t: row tag (item, a:entry, product); c: [child tag, text, attrs] for the child tags the offer readers read.
  Namespaces are short: "g:" = Google Base, "a:" = Atom. Pictures, descriptions and tracking parameters on links are dropped.
"""
import json
import re
import time
import xml.etree.ElementTree as ET
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

VERSION = 1
GOOGLE = "{http://base.google.com/ns/1.0}"
ATOM = "{http://www.w3.org/2005/Atom}"
SHORT = ((GOOGLE, "g:"), (ATOM, "a:"))
ROW_TYPES = ("item", ATOM + "entry", "product")
# The child tags the offer readers read.
KEEP = {GOOGLE + name for name in ("title", "link", "price", "sale_price", "availability", "brand", "gtin", "mpn",
                                   "google_product_category", "id")} | {
    "title", "link", ATOM + "title", ATOM + "link", "price", "Product_Page_Url", "Stock", "brand", "SKU", "Product_Category"}
LINK_TAGS = {"link", "Product_Page_Url", ATOM + "link"}
# Query parameters that only record where a click came from.
TRACKING = re.compile(r"^(utm_[a-z0-9_]+|gclid|gbraid|wbraid|fbclid|msclkid|gad_source|mc_cid|mc_eid|igshid|_ga|ref|affid)$", re.I)


def short(tag):
    for long, prefix in SHORT:
        if tag.startswith(long):
            return prefix + tag[len(long):]
    return tag


def strip_tracking(value):
    """The address without tracking parameters; anything that is not an absolute address is returned unchanged."""
    if not isinstance(value, str) or "?" not in value:
        return value
    try:
        parts = urlsplit(value.strip())
    except ValueError:
        return value
    if not parts.scheme or not parts.netloc:
        return value
    pairs = [(key, val) for key, val in parse_qsl(parts.query, keep_blank_values=True) if not TRACKING.match(key)]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(pairs), parts.fragment))


def compact_row(element):
    children = []
    for child in element:
        if child.tag not in KEEP:
            continue
        attrs = {key: value for key, value in child.attrib.items() if key in ("rel", "href")}
        text = child.text or ""
        if child.tag in LINK_TAGS:
            if attrs.get("href"):
                attrs["href"] = strip_tracking(attrs["href"])
            else:
                text = strip_tracking(text)
        children.append([short(child.tag), text, attrs])
    return {"t": short(element.tag), "c": children}


def compact_feed(chunks, max_raw=None):
    """Compact rows of a feed given as an iterable of byte chunks. Raises ValueError over max_raw bytes, and on malformed XML."""
    started = time.monotonic()
    parser = ET.XMLPullParser(events=("start", "end"))
    rows, depth, row_depth, raw = [], 0, None, 0
    for chunk in chunks:
        raw += len(chunk)
        if max_raw is not None and raw > max_raw:
            raise ValueError("XML response exceeded store byte limit")
        parser.feed(chunk)
        for event, element in parser.read_events():
            if event == "start":
                depth += 1
                if row_depth is None and depth > 1 and element.tag in ROW_TYPES:
                    row_depth = depth
            else:
                if row_depth is not None and depth == row_depth:
                    rows.append(compact_row(element))
                    element.clear()  # the item's children go now; the empty item stays on its parent (a few bytes)
                    row_depth = None
                depth -= 1
    parser.close()
    return rows, raw, round((time.monotonic() - started) * 1000)


def compact_json(rows, raw_bytes, parse_ms):
    """The v1 JSON text as UTF-8 bytes, with the run metrics."""
    text = json.dumps({"v": VERSION, "raw_bytes": raw_bytes, "parse_ms": parse_ms, "rows": rows},
                      ensure_ascii=False, separators=(",", ":"))
    return text.encode("utf-8")


def compact_body(chunks, max_raw=None):
    """One call for the runner: the compact body (bytes) of a feed given as chunks."""
    rows, raw, parse_ms = compact_feed(chunks, max_raw)
    return compact_json(rows, raw, parse_ms)
