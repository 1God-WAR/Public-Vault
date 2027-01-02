"""Compact a merchant XML feed for the runner: stream it and keep only the offer fields (JSON format v1).

Standard library only. expat callbacks build no element tree, and each row is written into one buffer as it closes, so
memory grows only with the compact output. Generic: it knows XML feed tags, never a store, brand, selector or address.

Output (UTF-8 JSON, no spaces):
  {"v":1,"raw_bytes":<bytes read>,"parse_ms":<milliseconds>,"rows":[{"t":"item","c":[["g:title","Text",{}], ...]}, ...]}
  t: row tag (item, a:entry, product); c: [child tag, text, attrs] for the child tags the offer readers read.
  Namespaces are short: "g:" = Google Base, "a:" = Atom. Pictures, descriptions and tracking parameters on links are dropped.
"""
import json
import re
import time
import xml.etree.ElementTree as ET
from json.encoder import encode_basestring as quoted
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from xml.parsers import expat

GOOGLE = "http://base.google.com/ns/1.0}"
ATOM = "http://www.w3.org/2005/Atom}"


def _names():
    google = ("title", "link", "price", "sale_price", "availability", "brand", "gtin", "mpn", "google_product_category", "id")
    keep = {GOOGLE + n: "g:" + n for n in google}
    keep.update({ATOM + "title": "a:title", ATOM + "link": "a:link"})
    keep.update({n: n for n in ("title", "link", "price", "Product_Page_Url", "Stock", "brand", "SKU", "Product_Category")})
    return keep


KEEP = _names()
ROWS = {"item": "item", ATOM + "entry": "a:entry", "product": "product"}
LINKS = {"link", "Product_Page_Url", "a:link"}
TRACKING = re.compile(r"^(utm_[a-z0-9_]+|gclid|gbraid|wbraid|fbclid|msclkid|gad_source|mc_cid|mc_eid|igshid|_ga|ref|affid)$", re.I)
# An address whose query is only key=value pairs that parse_qsl + urlencode would give back unchanged.
PLAIN = re.compile(r"(https?://[A-Za-z0-9.:@_%-]+(?:/[^?#\t\r\n]*)?)\?((?:[A-Za-z0-9_.~+-]*=[A-Za-z0-9_.~+-]*)(?:&[A-Za-z0-9_.~+-]*=[A-Za-z0-9_.~+-]*)*)", re.ASCII)


def strip_tracking(value):
    if "?" not in value:
        return value
    plain = PLAIN.fullmatch(value)
    if plain and value[-1] > " ":
        base, query = plain.groups()
        kept = "&".join(p for p in query.split("&") if not TRACKING.match(p.partition("=")[0].replace("+", " ")))
        return base + "?" + kept if kept else base
    try:
        parts = urlsplit(value.strip())
    except ValueError:
        return value
    if not parts.scheme or not parts.netloc:
        return value
    pairs = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not TRACKING.match(k)]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(pairs), parts.fragment))


def _compact(chunks, max_raw):
    """(rows as comma-joined JSON, raw bytes, parse ms). Raises ValueError over max_raw, ET.ParseError on bad XML."""
    started = time.monotonic()
    parser = expat.ParserCreate(namespace_separator="}")
    parser.buffer_text = True
    out = bytearray()
    depth = row_depth = rows = 0
    name = None      # short tag of the kept child being read
    attrs = None
    pieces = []      # its text, up to its first sub-element
    children = []    # finished children of the open row, already JSON
    row = None

    def start(tag, attributes):
        nonlocal depth, row_depth, name, attrs, row
        depth += 1
        if name is not None:
            parser.CharacterDataHandler = None
        if not row_depth:
            if depth > 1 and tag in ROWS:
                row_depth, row = depth, ROWS[tag]
        elif depth == row_depth + 1:
            name = KEEP.get(tag)
            if name is not None:
                attrs = {k: v for k, v in attributes.items() if k in ("rel", "href")} if attributes else {}
                pieces.clear()
                parser.CharacterDataHandler = pieces.append

    def end(tag):
        nonlocal depth, row_depth, name, rows
        if row_depth:
            if depth == row_depth + 1 and name is not None:
                parser.CharacterDataHandler = None
                text = "".join(pieces)
                if name in LINKS:
                    if attrs.get("href"):
                        attrs["href"] = strip_tracking(attrs["href"])
                    else:
                        text = strip_tracking(text)
                inner = ",".join(quoted(k) + ":" + quoted(v) for k, v in attrs.items()) if attrs else ""
                children.append("[" + quoted(name) + "," + quoted(text) + ",{" + inner + "}]")
                name = None
            elif depth == row_depth:
                if rows:
                    out.extend(b",")
                out.extend(('{"t":' + quoted(row) + ',"c":[' + ",".join(children) + "]}").encode("utf-8"))
                children.clear()
                rows += 1
                row_depth = 0
        depth -= 1

    def skipped(entity, is_parameter):
        raise ET.ParseError(f"undefined entity {entity}")

    parser.StartElementHandler = start
    parser.EndElementHandler = end
    parser.SkippedEntityHandler = skipped
    raw = 0
    try:
        for chunk in chunks:
            raw += len(chunk)
            if max_raw is not None and raw > max_raw:
                raise ValueError("XML response exceeded store byte limit")
            parser.Parse(chunk, False)
        parser.Parse(b"", True)
    except expat.ExpatError as error:
        raise ET.ParseError(str(error)) from None
    finally:
        # the handlers refer to the parser: break the cycle
        parser.StartElementHandler = parser.EndElementHandler = parser.CharacterDataHandler = None
    return out, raw, round((time.monotonic() - started) * 1000)


def compact_feed(chunks, max_raw=None):
    """Compact rows of a feed given as an iterable of byte chunks, as Python lists."""
    out, raw, parse_ms = _compact(chunks, max_raw)
    return json.loads(b"[" + out + b"]"), raw, parse_ms


def _wrap(out, raw, parse_ms):
    out[0:0] = b'{"v":1,"raw_bytes":%d,"parse_ms":%d,"rows":[' % (raw, parse_ms)
    out.extend(b"]}")
    return bytes(out)


def compact_json(rows, raw_bytes, parse_ms):
    """The v1 JSON text as UTF-8 bytes, with the run metrics."""
    return json.dumps({"v": 1, "raw_bytes": raw_bytes, "parse_ms": parse_ms, "rows": rows},
                      ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def compact_body(chunks, max_raw=None):
    """One call for the runner: the compact body (bytes) of a feed given as chunks."""
    return _wrap(*_compact(chunks, max_raw))
