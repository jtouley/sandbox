//! WooCommerce stores expose the public Store API at /wp-json/wc/store/v1/products (adapters/woocommerce.py).
//!
//! Ported: the product parser, paging until a short page, a store that caps `per_page`, the X-WP-Total check, and
//! variation prices in bulk (`type=variation&parent=`) with one-by-one lookups for the rest. Not ported: asking a
//! page that timed out again in smaller pages.

use std::collections::{BTreeSet, HashMap, HashSet};

use coffee_core::models::{currency_code, parse_grams, payload_hash, CatalogItem, Platform, Roaster, Variant};
use coffee_core::text::html_to_text;
use serde_json::Value;

use crate::client::{FetchError, PoliteClient, Response};
use crate::{py_str, Fetched};

/// The Store API's documented maximum page size.
pub const PER_PAGE: usize = 100;

#[derive(Debug, Default)]
pub struct VariationInfo {
    pub prices: HashMap<String, Option<f64>>,
    pub stock: HashMap<String, Option<bool>>,
    pub currencies: HashMap<String, Option<String>>,
    pub gone: HashSet<String>,
}

/// `int(raw) / 10 ** minor_unit`; None for a missing or empty price.
pub fn price(prices: Option<&Value>) -> Result<Option<f64>, FetchError> {
    let raw = match prices.and_then(|p| p.get("price")) {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::String(s)) if s.is_empty() => return Ok(None),
        Some(v) => v,
    };
    let int = |v: &Value| match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => coffee_core::py::strip(s).parse::<i64>().ok(),
        _ => None,
    };
    let units = int(raw).ok_or_else(|| FetchError::BadPayload(format!("price {raw}")))?;
    let minor = match prices.and_then(|p| p.get("currency_minor_unit")) {
        None => 2,
        Some(v) => int(v).ok_or_else(|| FetchError::BadPayload(format!("currency_minor_unit {v}")))?,
    };
    Ok(Some(units as f64 / 10f64.powi(minor as i32)))
}

fn currency(prices: Option<&Value>) -> Option<String> {
    currency_code(prices.and_then(|p| p.get("currency_code")))
}

/// Attribute name (lowercased) -> term slug -> term name, from the parent's attributes.
fn term_names(parent_attrs: Option<&Value>) -> HashMap<String, HashMap<String, String>> {
    let mut out: HashMap<String, HashMap<String, String>> = HashMap::new();
    for a in parent_attrs.and_then(Value::as_array).into_iter().flatten().filter(|a| a.is_object()) {
        let name = crate::py_str_or_empty(a.get("name")).to_lowercase();
        let terms = out.entry(name).or_default();
        for t in a.get("terms").and_then(Value::as_array).into_iter().flatten() {
            let (slug, tname) = (t.get("slug"), t.get("name"));
            let present = |v: Option<&Value>| v.is_some_and(|v| !v.is_null() && v.as_str() != Some(""));
            if t.is_object() && present(slug) && present(tname) {
                terms.insert(py_str(slug.expect("present")), py_str(tname.expect("present")));
            }
        }
    }
    out
}

/// A variation's readable size, from its attributes: a taxonomy term's slug read as the parent's term name.
fn size_label(attrs: Option<&Value>, parent_attrs: Option<&Value>) -> String {
    let names = term_names(parent_attrs);
    let mut words = Vec::new();
    for a in attrs.and_then(Value::as_array).into_iter().flatten() {
        match a.get("value") {
            None | Some(Value::Null) => words.push(String::new()),
            Some(Value::String(s)) if s.is_empty() => words.push(String::new()),
            Some(v) => {
                let value = py_str(v);
                let attr = crate::py_str_or_empty(a.get("name")).to_lowercase();
                words.push(names.get(&attr).and_then(|t| t.get(&value)).cloned().unwrap_or(value));
            }
        }
    }
    words.join(" ")
}

fn variation_ids(p: &Value) -> Vec<String> {
    p.get("variations")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.get("id").map(py_str))
        .collect()
}

fn needs_variation_prices(p: &Value) -> bool {
    let rng = p.get("prices").and_then(|x| x.get("price_range"));
    let has = p.get("variations").and_then(Value::as_array).is_some_and(|a| !a.is_empty());
    has && rng.and_then(|r| r.get("min_amount")) != rng.and_then(|r| r.get("max_amount"))
}

pub fn parse_product(p: &Value, roaster: &Roaster, info: &VariationInfo) -> Result<CatalogItem, FetchError> {
    let id = p.get("id").ok_or_else(|| FetchError::BadPayload("a product without an id".into()))?;
    let names = |k: &str| -> Vec<String> {
        p.get(k)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(String::from))
            .collect()
    };
    let tags: Vec<String> =
        names("tags").into_iter().chain(names("categories")).collect::<BTreeSet<_>>().into_iter().collect();
    let variations: Vec<&Value> =
        p.get("variations").and_then(Value::as_array).into_iter().flatten().filter(|v| v.is_object()).collect();
    let stock = p.get("is_in_stock").and_then(Value::as_bool);
    let listing_currency = currency(p.get("prices"));
    let mut variants = Vec::new();
    if !variations.is_empty() {
        for v in variations {
            let vid = py_str(v.get("id").ok_or_else(|| FetchError::BadPayload("a variation without an id".into()))?);
            if info.gone.contains(&vid) {
                continue;
            }
            let label = size_label(v.get("attributes"), p.get("attributes"));
            let own = info.stock.get(&vid).copied().flatten();
            variants.push(Variant {
                variant_id: vid.clone(),
                grams: parse_grams(&label),
                title: label,
                price_usd: info.prices.get(&vid).copied().flatten(),
                available: own.or(stock),
                currency: info.currencies.get(&vid).cloned().flatten().or_else(|| listing_currency.clone()),
            });
        }
    } else {
        let name = html_to_text(p.get("name").and_then(Value::as_str));
        variants.push(Variant {
            variant_id: py_str(id),
            grams: parse_grams(&name),
            title: name,
            price_usd: price(p.get("prices"))?,
            available: stock,
            currency: listing_currency,
        });
    }
    let image = p
        .get("images")
        .and_then(Value::as_array)
        .and_then(|a| a.iter().find(|i| i.is_object()))
        .and_then(|i| i.get("src").and_then(Value::as_str).map(String::from));
    let body: Vec<String> = ["short_description", "description"]
        .iter()
        .map(|k| html_to_text(p.get(*k).and_then(Value::as_str)))
        .filter(|s| !s.is_empty())
        .collect();
    let text = |k: &str| p.get(k).and_then(Value::as_str).filter(|s| !s.is_empty()).map(String::from);
    Ok(CatalogItem {
        roaster_id: roaster.roaster_id.clone(),
        product_id: py_str(id),
        handle: text("slug").unwrap_or_else(|| py_str(id)),
        url: text("permalink").unwrap_or_else(|| format!("https://{}/?p={}", roaster.host, py_str(id))),
        title: html_to_text(p.get("name").and_then(Value::as_str)),
        platform: Platform::Woocommerce,
        vendor: String::new(),
        product_type: text("type").unwrap_or_default(),
        tags,
        image,
        variants,
        body_hash: String::new(),
        published_at: None,
        payload_hash: payload_hash(p),
        body_text: body.join("\n"),
    }
    .normalized())
}

fn header_int(r: &Response, name: &str) -> Option<usize> {
    let v = r.header(name)?.trim();
    (!v.is_empty() && v.bytes().all(|b| b.is_ascii_digit())).then(|| v.parse().ok()).flatten()
}

/// On a short first page: the store's own count of the query's items, when every count header says there's more.
fn store_count(r: &Response, read: usize) -> Option<usize> {
    let (total, pages) = (header_int(r, "x-wp-total"), header_int(r, "x-wp-totalpages"));
    if total.is_none() && pages.is_none() {
        return None;
    }
    if total.is_some_and(|t| t <= read) || pages.is_some_and(|p| p <= 1) {
        return None;
    }
    Some(total.unwrap_or(pages.unwrap_or(0) * read))
}

/// Every page of a Store API products query, until a short page, an empty one or a repeat. `total`: the first
/// page's X-WP-Total.
fn pages(
    client: &mut PoliteClient,
    url: &str,
    query: &str,
    mut on_page: impl FnMut(&[Value]) -> bool,
) -> Result<Option<usize>, FetchError> {
    let mut seen: HashSet<String> = HashSet::new();
    let (mut offset, mut per_page, mut bound, mut total) = (0usize, PER_PAGE, None::<usize>, None);
    loop {
        if bound.is_some_and(|b| offset >= b) {
            return Ok(total);
        }
        let page = offset / per_page + 1;
        let (data, r) = client.get_json(&format!("{url}?{query}per_page={per_page}&page={page}"), &[], None)?;
        let Some(items) = data.as_array() else {
            return Err(FetchError::BadPayload(format!("unexpected Store API payload from {url}")));
        };
        if total.is_none() {
            total = header_int(&r, "x-wp-total");
        }
        let ids: HashSet<String> =
            items.iter().filter(|p| p.is_object()).map(|p| p.get("id").map_or("None".into(), py_str)).collect();
        if !items.is_empty() && ids.is_subset(&seen) {
            return Ok(total);
        }
        seen.extend(ids);
        if on_page(items) {
            return Ok(total);
        }
        if items.len() < per_page {
            let count = if !items.is_empty() && offset == 0 { store_count(&r, items.len()) } else { None };
            let Some(count) = count else { return Ok(total) };
            per_page = items.len();
            bound = Some(count + per_page);
        }
        offset += items.len();
    }
}

fn record(info: &mut VariationInfo, vid: String, v: &Value) -> Result<(), FetchError> {
    info.prices.insert(vid.clone(), price(v.get("prices"))?);
    info.stock.insert(vid.clone(), v.get("is_in_stock").and_then(Value::as_bool));
    info.currencies.insert(vid, currency(v.get("prices")));
    Ok(())
}

/// Prices, stock and currency for every variation of `products`: in bulk where the store filters by parent,
/// then one lookup per size still missing (a 404 means the size is gone).
fn variation_prices(
    client: &mut PoliteClient,
    base: &str,
    products: &[&Value],
    info: &mut VariationInfo,
) -> Result<(), FetchError> {
    let wanted: HashSet<String> = products.iter().flat_map(|p| variation_ids(p)).collect();
    let mut batches: Vec<Vec<&Value>> = vec![];
    let mut size = 0;
    for p in products {
        let n = variation_ids(p).len();
        if batches.last().is_some_and(|b| !b.is_empty()) && size + n > PER_PAGE {
            batches.push(vec![]);
            size = 0;
        }
        if batches.is_empty() {
            batches.push(vec![]);
        }
        batches.last_mut().expect("a batch").push(p);
        size += n;
    }
    for batch in batches {
        let mine: HashSet<String> = batch.iter().flat_map(|p| variation_ids(p)).collect();
        let ids: Vec<String> = batch.iter().map(|p| p.get("id").map_or("None".into(), py_str)).collect();
        let parents: HashSet<&String> = ids.iter().collect();
        let query = format!("type=variation&parent={}&", ids.join(","));
        let mut err = None;
        let result = pages(client, base, &query, |data| {
            let mut foreign = false;
            for v in data.iter().filter(|v| v.get("id").is_some()) {
                let parent = v.get("parent").map_or("None".into(), py_str);
                if !parents.contains(&parent) {
                    foreign = true;
                    continue;
                }
                let vid = py_str(&v["id"]);
                if wanted.contains(&vid) {
                    if let Err(e) = record(info, vid, v) {
                        err = Some(e);
                        return true;
                    }
                }
            }
            foreign || mine.iter().all(|m| info.prices.contains_key(m))
        });
        if let Some(e) = err {
            return Err(e);
        }
        match result {
            Ok(_) => {}
            Err(FetchError::Status { status: 400, .. }) => break, // the store rejects the bulk query
            Err(e) => return Err(e),
        }
    }
    let mut missing: Vec<&String> = wanted.iter().filter(|v| !info.prices.contains_key(*v)).collect();
    missing.sort_by_key(|v| (v.len(), v.to_string()));
    for vid in missing {
        if !(vid.is_ascii() && !vid.is_empty() && vid.bytes().all(|b| b.is_ascii_digit())) {
            info.gone.insert(vid.clone()); // a variation id is a post id: only digits go into a path
            continue;
        }
        let r = client.get(&format!("{base}/{vid}"), &[], None)?;
        if r.status == 404 {
            info.gone.insert(vid.clone());
            continue;
        }
        if !(200..300).contains(&r.status) {
            return Err(FetchError::Status { url: r.url, status: r.status });
        }
        let v = r.json()?;
        if !v.is_object() {
            return Err(FetchError::BadPayload(format!("variation {vid}: unexpected Store API payload")));
        }
        record(info, vid.clone(), &v)?;
    }
    Ok(())
}

/// A product whose sizes all cost the same: the listing's one price for every size.
fn listing_prices(raw: &[Value], info: &mut VariationInfo) {
    for p in raw {
        if !needs_variation_prices(p) {
            let pr = price(p.get("prices")).ok().flatten();
            for vid in variation_ids(p) {
                info.prices.insert(vid, pr);
            }
        }
    }
}

/// A stored listing (one page or several, as fetched) read without the network: sizes whose prices differ stay
/// unpriced, since their prices come from requests this can't make.
pub fn parse_listing(raw: &[Value], roaster: &Roaster) -> Result<Vec<CatalogItem>, FetchError> {
    let mut info = VariationInfo::default();
    listing_prices(raw, &mut info);
    raw.iter().filter(|p| p.is_object()).map(|p| parse_product(p, roaster, &info)).collect()
}

pub fn fetch(client: &mut PoliteClient, roaster: &Roaster) -> Fetched {
    let mut out = Fetched::default();
    let base = format!("{}/wp-json/wc/store/v1/products", client.base_url(&roaster.host));
    let mut raw: Vec<Value> = vec![];
    let mut listed: HashSet<String> = HashSet::new();
    let mut info = VariationInfo::default();
    let listing = pages(client, &base, "", |data| {
        out.pages += 1;
        for p in data.iter().filter(|p| p.is_object()) {
            if listed.insert(p.get("id").map_or("None".into(), py_str)) {
                raw.push(p.clone());
            }
        }
        false
    });
    let total = match listing {
        Ok(t) => t,
        Err(e) => {
            out.error = Some(e);
            None
        }
    };
    listing_prices(&raw, &mut info);
    if out.error.is_none() {
        let needs: Vec<&Value> = raw.iter().filter(|p| needs_variation_prices(p)).collect();
        if let Err(e) = variation_prices(client, &base, &needs, &mut info) {
            out.error = Some(e);
        }
    }
    for p in &raw {
        let done = variation_ids(p).iter().all(|v| info.prices.contains_key(v) || info.gone.contains(v));
        if out.error.is_some() && !done {
            continue; // only products read whole are kept from a fetch that failed part-way
        }
        match parse_product(p, roaster, &info) {
            Ok(item) => {
                out.insert(item);
            }
            Err(e) => out.error = Some(e),
        }
    }
    if out.error.is_none() {
        if let Some(t) = total.filter(|t| *t != listed.len()) {
            out.error = Some(FetchError::BadPayload(format!(
                "{}: {} products read, X-WP-Total says {t} (partial)",
                roaster.host,
                listed.len()
            )));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prices_and_labels() {
        assert_eq!(price(Some(&json!({"price": "1850", "currency_minor_unit": 2}))).unwrap(), Some(18.5));
        assert_eq!(price(Some(&json!({"price": "250", "currency_minor_unit": 0}))).unwrap(), Some(250.0));
        assert_eq!(price(Some(&json!({"price": ""}))).unwrap(), None);
        let parent = json!([{"name": "Size", "terms": [{"slug": "12-oz", "name": "12 oz"}]}]);
        let attrs = json!([{"name": "size", "value": "12-oz"}, {"name": "Grind", "value": null}]);
        assert_eq!(size_label(Some(&attrs), Some(&parent)), "12 oz ");
    }
}
