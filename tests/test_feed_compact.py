"""Tests for feed_compact.py. Run from this folder: python -m pytest test_feed_compact.py

The expected rows come from a reference compactor on the same fixture. The large feed is built here (about 8.5 MB) and is not committed.
"""
import json
import pathlib
import random

import pytest

import feed_compact as fc

HERE = pathlib.Path(__file__).parent
FIXTURES = HERE / "fixtures"


def chunks_of(data, size):
    for at in range(0, len(data), size):
        yield data[at:at + size]


def expected(name):
    return json.loads((FIXTURES / f"{name}.expected-rows.json").read_text(encoding="utf8"))


@pytest.mark.parametrize("name", ["synthetic-small-60items"])
def test_rows_equal_the_reference_compactor(name):
    data = (FIXTURES / f"{name}.xml").read_bytes()
    rows, raw, _ = fc.compact_feed([data])
    assert raw == len(data)
    assert rows == expected(name)


def test_chunk_edges_anywhere_give_the_same_rows():
    data = (FIXTURES / "synthetic-small-60items.xml").read_bytes()
    assert fc.compact_feed(chunks_of(data, 1))[0] == expected("synthetic-small-60items")
    assert fc.compact_feed(chunks_of(data, 37))[0] == expected("synthetic-small-60items")


def test_body_has_the_v1_envelope_and_no_pictures_or_tracking():
    data = (FIXTURES / "synthetic-small-60items.xml").read_bytes()
    body = fc.compact_body([data])
    assert body.startswith(b'{"v":1,"raw_bytes":')
    text = body.decode("utf-8")
    assert "image_link" not in text and "description" not in text and "cdn.example" not in text
    assert "utm_" not in text
    parsed = json.loads(text)
    assert parsed["v"] == 1 and parsed["raw_bytes"] == len(data) and len(parsed["rows"]) == 60


def test_tracking_parameters_go_and_the_rest_stays():
    assert fc.strip_tracking("https://a.example/p/1?utm_source=x&variant=2&gclid=g") == "https://a.example/p/1?variant=2"
    assert fc.strip_tracking("https://a.example/p/1?utm_source=x") == "https://a.example/p/1"
    assert fc.strip_tracking("https://a.example/p/1") == "https://a.example/p/1"
    assert fc.strip_tracking("not a url?utm_source=x") == "not a url?utm_source=x"


def test_a_feed_over_the_byte_limit_is_refused():
    data = (FIXTURES / "synthetic-small-60items.xml").read_bytes()
    with pytest.raises(ValueError, match="byte limit"):
        fc.compact_feed([data], max_raw=2000)


def test_a_cut_off_feed_is_refused():
    data = (FIXTURES / "synthetic-small-60items.xml").read_bytes()
    with pytest.raises(Exception):
        fc.compact_feed([data[:-120]])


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


def test_large_feed_of_about_8_5_mb_streams_to_a_fraction_of_its_size():
    data = _large_feed(5500)
    assert 8_000_000 < len(data) < 9_000_000, len(data)
    body = fc.compact_body(chunks_of(data, 65536))
    parsed = json.loads(body)
    assert len(parsed["rows"]) == 5500
    assert parsed["raw_bytes"] == len(data)
    assert len(body) * 4 < len(data), (len(body), len(data))
    assert b"image_link" not in body and b"description" not in body
    assert parsed["parse_ms"] >= 0
