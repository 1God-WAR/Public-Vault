//! Rust port of feed_compact.py. Usage: feed_compact <feed.xml> <out.json>
//! Same v1 JSON. Reads the file in 64 KiB pieces and writes each row as soon as it closes.
//! Handles UTF-8 feeds only (the Python original also reads other declared encodings).
use quick_xml::events::Event;
use quick_xml::name::ResolveResult;
use quick_xml::NsReader;
use std::borrow::Cow;
use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::time::Instant;

const GOOGLE: &str = "http://base.google.com/ns/1.0";
const ATOM: &str = "http://www.w3.org/2005/Atom";

/// Short name of a tag: "g:price", "a:link", "title", or "{ns}name" for other namespaces.
fn short(ns: &ResolveResult, local: &[u8]) -> Result<String, String> {
    let local = std::str::from_utf8(local).map_err(|e| e.to_string())?;
    Ok(match ns {
        ResolveResult::Bound(n) if n.0 == GOOGLE.as_bytes() => format!("g:{local}"),
        ResolveResult::Bound(n) if n.0 == ATOM.as_bytes() => format!("a:{local}"),
        ResolveResult::Bound(n) => format!("{{{}}}{local}", String::from_utf8_lossy(n.0)),
        ResolveResult::Unbound => local.to_string(),
        ResolveResult::Unknown(_) => return Err("unbound prefix".into()),
    })
}
fn is_row(t: &str) -> bool { matches!(t, "item" | "a:entry" | "product") }
fn is_kept(t: &str) -> bool {
    matches!(t, "g:title" | "g:link" | "g:price" | "g:sale_price" | "g:availability" | "g:brand" | "g:gtin" | "g:mpn"
        | "g:google_product_category" | "g:id" | "title" | "link" | "a:title" | "a:link" | "price" | "Product_Page_Url"
        | "Stock" | "brand" | "SKU" | "Product_Category")
}
fn is_link(t: &str) -> bool { matches!(t, "link" | "Product_Page_Url" | "a:link") }

fn is_tracking(key: &str) -> bool {
    let k = key.to_ascii_lowercase();
    let utm = k.strip_prefix("utm_").is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
    utm || matches!(k.as_str(), "gclid" | "gbraid" | "wbraid" | "fbclid" | "msclkid" | "gad_source" | "mc_cid" | "mc_eid" | "igshid" | "_ga" | "ref" | "affid")
}
fn unquote_plus(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    let hex = |c: u8| (c as char).to_digit(16);
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2])) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
fn quote_plus(s: &str, out: &mut String) {
    for &b in s.as_bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => out.push(b as char),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
}
/// Mirrors the Python: urlsplit -> drop tracking pairs -> urlencode -> urlunsplit.
fn strip_tracking(value: &str) -> Cow<'_, str> {
    let keep = Cow::Borrowed(value);
    if !value.contains('?') { return keep; }
    let cleaned: String = value.trim().trim_start_matches(|c: char| c <= ' ').chars().filter(|c| !matches!(c, '\t' | '\r' | '\n')).collect();
    let Some(colon) = cleaned.find(':') else { return keep };
    let scheme = &cleaned[..colon];
    if scheme.is_empty() || !scheme.as_bytes()[0].is_ascii_alphabetic()
        || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')) { return keep; }
    let Some(rest) = cleaned[colon + 1..].strip_prefix("//") else { return keep };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (netloc, rest) = rest.split_at(end);
    if netloc.is_empty() || netloc.contains('[') != netloc.contains(']') { return keep; }
    let (rest, fragment) = rest.split_once('#').unwrap_or((rest, ""));
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    let mut q = String::new();
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let k = unquote_plus(k);
        if is_tracking(&k) { continue; }
        if !q.is_empty() { q.push('&'); }
        quote_plus(&k, &mut q);
        q.push('=');
        quote_plus(&unquote_plus(v), &mut q);
    }
    let mut url = scheme.to_ascii_lowercase();
    url.push_str("://");
    url.push_str(netloc);
    url.push_str(path);
    if !q.is_empty() { url.push('?'); url.push_str(&q); }
    if !fragment.is_empty() { url.push('#'); url.push_str(fragment); }
    Cow::Owned(url)
}

struct Child { tag: String, text: String, rel: Option<String>, href: Option<String>, order_href_first: bool, open: bool }

fn json_str(out: &mut Vec<u8>, s: &str) { serde_json::to_writer(out, s).unwrap(); }

fn write_child(out: &mut Vec<u8>, c: &mut Child) {
    if is_link(&c.tag) {
        match c.href.as_deref().filter(|h| !h.is_empty()) {
            Some(h) => c.href = Some(strip_tracking(h).into_owned()),
            None => c.text = strip_tracking(&c.text).into_owned(),
        }
    }
    out.push(b'['); json_str(out, &c.tag); out.push(b','); json_str(out, &c.text); out.extend_from_slice(b",{");
    let mut attrs = [("rel", &c.rel), ("href", &c.href)];
    if c.order_href_first { attrs.swap(0, 1); }
    let mut first = true;
    for (k, v) in attrs {
        if let Some(v) = v {
            if !first { out.push(b','); }
            first = false;
            json_str(out, k); out.push(b':'); json_str(out, v);
        }
    }
    out.extend_from_slice(b"}]");
}

/// XML 1.0 forbids most control characters; quick-xml lets them through, expat does not.
fn legal(s: &str) -> Result<(), String> {
    match s.chars().find(|&c| (c < ' ' && !matches!(c, '\t' | '\n' | '\r')) || c == '\u{fffe}' || c == '\u{ffff}') {
        Some(c) => Err(format!("invalid character U+{:04X}", c as u32)),
        None => Ok(()),
    }
}

struct Counting<R> { inner: R, n: u64 }
impl<R: Read> Read for Counting<R> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> { let n = self.inner.read(b)?; self.n += n as u64; Ok(n) }
}

fn run(input: &str, output: &str) -> Result<(), String> {
    let started = Instant::now();
    let file = Counting { inner: File::open(input).map_err(|e| e.to_string())?, n: 0 };
    let mut reader = NsReader::from_reader(BufReader::with_capacity(65536, file));
    let mut buf = Vec::new();
    let mut rows: Vec<u8> = Vec::new();
    let (mut depth, mut row_depth, mut seen_root) = (0u32, None::<u32>, false);
    let mut child: Option<Child> = None;
    let mut first_row = true;
    let mut first_child = true;
    loop {
        buf.clear();
        let (ns, ev) = reader.read_resolved_event_into(&mut buf).map_err(|e| e.to_string())?;
        match ev {
            Event::Start(ref e) | Event::Empty(ref e) => {
                if depth == 0 && seen_root { return Err("junk after document element".into()); }
                seen_root = true;
                depth += 1;
                let tag = short(&ns, e.local_name().as_ref())?;
                if let Some(c) = child.as_mut() { c.open = false; } // text after a sub-element is not "child.text"
                if row_depth.is_none() && depth > 1 && is_row(&tag) {
                    row_depth = Some(depth);
                    if !first_row { rows.push(b','); }
                    first_row = false;
                    first_child = true;
                    rows.extend_from_slice(b"{\"t\":"); json_str(&mut rows, &tag); rows.extend_from_slice(b",\"c\":[");
                } else if row_depth == Some(depth - 1) && is_kept(&tag) {
                    let mut c = Child { tag, text: String::new(), rel: None, href: None, order_href_first: false, open: true };
                    for a in e.attributes() {
                        let a = a.map_err(|e| e.to_string())?;
                        let key = a.key.as_ref();
                        if key != b"rel" && key != b"href" { continue; }
                        let raw = std::str::from_utf8(&a.value).map_err(|e| e.to_string())?.replace("\r\n", " ").replace(['\r', '\n', '\t'], " ");
                        let v = quick_xml::escape::unescape(&raw).map_err(|e| e.to_string())?.into_owned();
                        if key == b"rel" { c.rel = Some(v) } else { c.order_href_first = c.rel.is_none(); c.href = Some(v) }
                    }
                    child = Some(c);
                }
                if matches!(ev, Event::Empty(_)) { close(&mut depth, &mut row_depth, &mut child, &mut rows, &mut first_child); }
            }
            Event::End(_) => close(&mut depth, &mut row_depth, &mut child, &mut rows, &mut first_child),
            Event::Text(t) => {
                let s = t.xml_content().map_err(|e| e.to_string())?;
                legal(&s)?;
                if depth == 0 && !s.trim().is_empty() && s.trim() != "\u{feff}" { return Err("text outside the root".into()); }
                if let Some(c) = child.as_mut().filter(|c| c.open) { c.text.push_str(&s); }
            }
            Event::CData(t) => {
                if let Some(c) = child.as_mut().filter(|c| c.open) { c.text.push_str(&t.xml_content().map_err(|e| e.to_string())?); }
            }
            Event::GeneralRef(r) => {
                let ch = match r.resolve_char_ref().map_err(|e| e.to_string())? {
                    Some(c) => c,
                    None => match r.decode().map_err(|e| e.to_string())?.as_ref() {
                        "amp" => '&', "lt" => '<', "gt" => '>', "quot" => '"', "apos" => '\'',
                        _ => return Err("undefined entity".into()),
                    },
                };
                if let Some(c) = child.as_mut().filter(|c| c.open) { c.text.push(ch); }
            }
            Event::Comment(_) | Event::PI(_) => {}
            Event::Decl(_) | Event::DocType(_) => {}
            Event::Eof => break,
        }
    }
    if !seen_root || depth != 0 { return Err("no element found / cut-off document".into()); }
    let raw = reader.into_inner().into_inner().n;
    let mut out = std::io::BufWriter::new(File::create(output).map_err(|e| e.to_string())?);
    write!(out, "{{\"v\":1,\"raw_bytes\":{raw},\"parse_ms\":{},\"rows\":[", started.elapsed().as_millis()).map_err(|e| e.to_string())?;
    out.write_all(&rows).and_then(|_| out.write_all(b"]}")).map_err(|e| e.to_string())
}

fn close(depth: &mut u32, row_depth: &mut Option<u32>, child: &mut Option<Child>, rows: &mut Vec<u8>, first_child: &mut bool) {
    if let Some(rd) = *row_depth {
        if *depth == rd {
            rows.extend_from_slice(b"]}");
            *row_depth = None;
        } else if *depth == rd + 1 {
            if let Some(mut c) = child.take() {
                if !*first_child { rows.push(b','); }
                *first_child = false;
                write_child(rows, &mut c);
            }
        } else if let Some(c) = child.as_mut() {
            c.open = false;
        }
    }
    *depth -= 1;
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    if let Err(e) = run(&a[1], &a[2]) { eprintln!("error: {e}"); std::process::exit(1); }
}
