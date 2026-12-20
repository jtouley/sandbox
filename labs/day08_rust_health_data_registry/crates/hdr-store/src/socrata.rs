//! adapters/socrata.py: SODA 2.x pages with $limit/$offset ordered by the row id, so pages never overlap or
//! skip, and the contract's fields named in $select. The getter is a trait, so the paging is tested offline.

use serde_json::{Map, Value};

use crate::guard::{FetchRefused, MAX_URL_LENGTH};
use crate::lake::RawFetch;

pub const PAGE_SIZE: u64 = 50_000;
const MAX_OFFSET: u64 = 1_000_000_000_000 - 1;
/// The adapter type's version, a string in the original (`AdapterType.version = "1"`).
pub const TYPE_VERSION: &str = "1";

/// urllib.parse.quote_plus (safe characters: letters, digits and `_.-~`; a space becomes `+`).
pub fn quote_plus(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn unquote_plus(s: &str) -> String {
    let b = s.replace('+', " ").into_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) =
                u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16)
            {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// socrata.page_url.
pub fn page_url(
    api_url: &str,
    limit: u64,
    offset: u64,
    fields: Option<&[String]>,
) -> Result<String, String> {
    let (base, query) = match api_url.split_once('?') {
        Some((b, q)) => (b, q.split('#').next().unwrap_or("")),
        None => (api_url.split('#').next().unwrap_or(api_url), ""),
    };
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|p| !p.is_empty())
        .filter_map(|p| {
            p.split_once('=')
                .map(|(k, v)| (unquote_plus(k), unquote_plus(v)))
        })
        .filter(|(k, v)| {
            !v.is_empty() && !["$limit", "$offset", "$order", "$select"].contains(&k.as_str())
        })
        .collect();
    if let Some(fields) = fields {
        if fields.iter().any(|f| f.contains('`')) {
            return Err("a Socrata field name can't contain a backtick".into());
        }
        if !fields.is_empty() {
            let mut sorted = fields.to_vec();
            sorted.sort();
            pairs.push((
                "$select".into(),
                sorted
                    .iter()
                    .map(|f| format!("`{f}`"))
                    .collect::<Vec<_>>()
                    .join(","),
            ));
        }
    }
    pairs.push(("$order".into(), ":id".into()));
    pairs.push(("$limit".into(), limit.to_string()));
    pairs.push(("$offset".into(), offset.to_string()));
    let q = pairs
        .iter()
        .map(|(k, v)| format!("{}={}", quote_plus(k), quote_plus(v)))
        .collect::<Vec<_>>()
        .join("&");
    Ok(format!("{base}?{q}"))
}

/// socrata.selected_fields with select: contract: refuse a list too long for one link at any reachable offset.
pub fn selected_fields(
    api_url: &str,
    fields: &[String],
    page_size: u64,
) -> Result<Vec<String>, String> {
    if !fields.is_empty()
        && page_url(api_url, page_size, MAX_OFFSET, Some(fields))?.len() > MAX_URL_LENGTH
    {
        return Err(format!(
            "the contract reads {} columns, too many to name in one link; set `socrata: {{select: all}}`",
            fields.len()
        ));
    }
    Ok(fields.to_vec())
}

/// What a page fetch needs: a guarded, paced GET of one catalogued link.
pub trait Getter {
    fn get(&mut self, url: &str) -> Result<RawFetch, FetchRefused>;
}

pub struct Page {
    pub fetch: RawFetch,
    pub records: Vec<Map<String, Value>>,
}

fn flat(r: Map<String, Value>) -> Map<String, Value> {
    r.into_iter()
        .map(|(k, v)| match v {
            Value::Object(_) | Value::Array(_) => {
                let s = crate::lake::py_json(&crate::lake::sorted_keys(&v));
                (k, Value::String(s))
            }
            other => (k, other),
        })
        .collect()
}

/// socrata.pages: every page of one load (at most `max_rows` rows).
pub fn pages(
    api_url: &str,
    getter: &mut dyn Getter,
    max_rows: Option<u64>,
    fields: &[String],
    page_size: u64,
) -> Result<Vec<Page>, String> {
    let fields = selected_fields(api_url, fields, page_size)?;
    let mut out = Vec::new();
    let mut offset = 0u64;
    loop {
        let limit = match max_rows {
            None => page_size,
            Some(m) => page_size.min(m.saturating_sub(offset)),
        };
        if limit == 0 {
            return Ok(out);
        }
        let url = page_url(api_url, limit, offset, Some(&fields))?;
        let raw = getter.get(&url).map_err(|e| e.message)?;
        let parsed: Value = serde_json::from_slice(&raw.content)
            .map_err(|e| format!("not JSON from {}: {e}", raw.url))?;
        let Value::Array(items) = parsed else {
            return Err(format!("expected a JSON array from {}", raw.url));
        };
        let n = items.len() as u64;
        let records = items
            .into_iter()
            .map(|v| match v {
                Value::Object(m) => Ok(flat(m)),
                _ => Err(format!("expected JSON objects from {}", raw.url)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        out.push(Page {
            fetch: raw,
            records,
        });
        if n < limit {
            return Ok(out);
        }
        offset += n;
    }
}

/// adapters.method_digest for a Socrata source: sha256 of json.dumps(doc, sort_keys=True), with the config block
/// as pydantic dumps it (page_size always; select only when not the default).
pub fn method_digest(block: Option<&serde_yaml::Value>) -> String {
    let page_size = block
        .and_then(|b| b.get("page_size"))
        .and_then(serde_yaml::Value::as_u64)
        .unwrap_or(PAGE_SIZE);
    let mut config = Map::new();
    config.insert("page_size".into(), Value::from(page_size));
    if let Some(sel) = block
        .and_then(|b| b.get("select"))
        .and_then(serde_yaml::Value::as_str)
    {
        if sel != "contract" {
            config.insert("select".into(), Value::from(sel));
        }
    }
    let doc = serde_json::json!({
        "type": "socrata",
        "type_version": TYPE_VERSION,
        "config": Value::Object(config),
        "legacy": {},
        "extensions": [],
    });
    crate::lake::sha256_hex(crate::lake::py_json(&crate::lake::sorted_keys(&doc)).as_bytes())
}
