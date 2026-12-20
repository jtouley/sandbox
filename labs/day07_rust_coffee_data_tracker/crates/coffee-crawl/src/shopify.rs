//! Shopify storefronts publish their catalog at /products.json (adapters/shopify.py).

use chrono::{DateTime, NaiveDateTime, Utc};
use coffee_core::models::{currency_code, parse_grams, payload_hash, CatalogItem, Platform, Roaster, Variant};
use coffee_core::text::{html_to_text, to_float};
use serde_json::Value;

use crate::client::{FetchError, PoliteClient, Response};
use crate::pace::PlatformLimiter;
use crate::{py_str, py_str_or_empty, Fetched};

/// The most a page holds (Shopify's documented maximum `limit`).
pub const PAGE_LIMIT: usize = 250;
pub const CURRENCY_COOKIE: &str = "cart_currency";

/// `datetime.fromisoformat`, in UTC to the second; anything unreadable is None.
pub fn published_at(value: &Value) -> Option<DateTime<Utc>> {
    let s = value.as_str().filter(|s| !s.is_empty())?;
    let t = DateTime::parse_from_rfc3339(s).map(|t| t.with_timezone(&Utc)).ok().or_else(|| {
        ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"]
            .iter()
            .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())
            .map(|n| n.and_utc())
    })?;
    t.with_nanosecond_zero()
}

trait NoNanos {
    fn with_nanosecond_zero(self) -> Option<DateTime<Utc>>;
}

impl NoNanos for DateTime<Utc> {
    fn with_nanosecond_zero(self) -> Option<DateTime<Utc>> {
        use chrono::Timelike;
        self.with_nanosecond(0)
    }
}

/// The currency a page is priced in: the `cart_currency` cookie the response sets, else the one sent with it.
pub fn page_currency(r: &Response, sent: Option<&str>) -> Option<String> {
    for header in r.headers_all("set-cookie") {
        let (name, value) = header.split_once('=').unwrap_or((header, ""));
        if name.trim() == CURRENCY_COOKIE {
            let v = value.split(';').next().unwrap_or("").trim();
            return currency_code(Some(&Value::String(v.to_string())));
        }
    }
    sent.and_then(|s| currency_code(Some(&Value::String(s.to_string()))))
}

/// One product of a /products.json page; `currency` is the page's.
pub fn parse_product(p: &Value, roaster: &Roaster, currency: Option<&str>) -> Result<CatalogItem, FetchError> {
    let id = p.get("id").ok_or_else(|| FetchError::BadPayload("a product without an id".into()))?;
    let mut tags: Vec<String> = match p.get("tags") {
        Some(Value::String(s)) => s.split(',').map(str::trim).filter(|t| !t.is_empty()).map(String::from).collect(),
        Some(Value::Array(a)) => a.iter().map(py_str).collect(),
        _ => vec![],
    };
    tags.sort();
    let mut variants = Vec::new();
    for v in p.get("variants").and_then(Value::as_array).into_iter().flatten() {
        let title = ["title", "option1", "option2", "option3"]
            .iter()
            .map(|k| py_str_or_empty(v.get(*k)))
            .collect::<Vec<_>>()
            .join(" ");
        let mut grams = parse_grams(&title);
        if grams.is_none() {
            if let Some(g) = v.get("grams").and_then(Value::as_i64).filter(|g| (30..=25_000).contains(g)) {
                grams = Some(g as i32);
            }
        }
        let vid = v.get("id").ok_or_else(|| FetchError::BadPayload("a variant without an id".into()))?;
        variants.push(Variant {
            variant_id: py_str(vid),
            title: py_str_or_empty(v.get("title")),
            price_usd: v.get("price").and_then(to_float),
            grams,
            available: v.get("available").and_then(Value::as_bool),
            currency: currency.map(String::from),
        });
    }
    let image = p.get("images").and_then(Value::as_array).and_then(|a| a.first()).and_then(|i| match i {
        Value::Object(o) => o.get("src").and_then(Value::as_str).map(String::from),
        other => Some(py_str(other)),
    });
    let handle_value = p.get("handle").and_then(Value::as_str).filter(|h| !h.is_empty());
    let url_handle = p.get("handle").map_or("None".to_string(), py_str);
    Ok(CatalogItem {
        roaster_id: roaster.roaster_id.clone(),
        product_id: py_str(id),
        handle: handle_value.map_or_else(|| py_str(id), String::from),
        url: format!("https://{}/products/{url_handle}", roaster.host),
        title: coffee_core::py::strip(p.get("title").and_then(Value::as_str).unwrap_or("")).to_string(),
        platform: Platform::Shopify,
        vendor: p.get("vendor").and_then(Value::as_str).unwrap_or("").to_string(),
        product_type: p.get("product_type").and_then(Value::as_str).unwrap_or("").to_string(),
        tags,
        image,
        variants,
        body_hash: String::new(),
        published_at: p.get("published_at").and_then(published_at),
        payload_hash: payload_hash(p),
        body_text: html_to_text(p.get("body_html").and_then(Value::as_str)),
    }
    .normalized())
}

/// The whole catalog: pages until an empty one or one that repeats. A failure part-way keeps the pages read.
pub fn fetch(client: &mut PoliteClient, roaster: &Roaster, limiter: &PlatformLimiter) -> Fetched {
    let mut out = Fetched::default();
    let mut currency: Option<String> = None;
    let base = client.base_url(&roaster.host);
    for page in 1.. {
        let url = format!("{base}/products.json?limit={PAGE_LIMIT}&page={page}");
        let cookie = currency.as_ref().map(|c| format!("{CURRENCY_COOKIE}={c}"));
        let extra: Vec<(&str, &str)> = cookie.iter().map(|c| ("Cookie", c.as_str())).collect();
        let (data, r) = match client.get_json(&url, &extra, Some(limiter)) {
            Ok(x) => x,
            Err(e) => {
                out.error = Some(e);
                break;
            }
        };
        out.pages += 1;
        let Some(products) = data.get("products").and_then(Value::as_array) else {
            out.error =
                Some(FetchError::BadPayload(format!("unexpected /products.json payload from {}", roaster.host)));
            break;
        };
        currency = page_currency(&r, currency.as_deref());
        let mut new = 0;
        for p in products {
            match parse_product(p, roaster, currency.as_deref()) {
                Ok(item) => {
                    if out.insert(item) {
                        new += 1;
                    }
                }
                Err(e) => {
                    out.error = Some(e);
                    return out;
                }
            }
        }
        if new == 0 {
            break;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn roaster() -> Roaster {
        Roaster {
            roaster_id: "r.com".into(),
            name: "R".into(),
            host: "www.r.com".into(),
            platform: "shopify".into(),
            city: String::new(),
            state: String::new(),
        }
    }

    #[test]
    fn parses_a_product() {
        let p = json!({
            "id": 42, "title": " Ethiopia &amp;amp; Friends ", "handle": "eth", "vendor": "R",
            "product_type": "Coffee", "tags": "washed, light ,", "body_html": "<p>Floral<br>tea</p>",
            "published_at": "2026-01-02T03:04:05.678-05:00",
            "images": [{"src": "https://cdn/x.jpg"}],
            "variants": [
                {"id": 1, "title": "12 oz", "option1": "12 oz", "price": "19.50", "available": true, "grams": 0},
                {"id": 2, "title": "Default Title", "price": "60", "available": false, "grams": 2268}
            ]
        });
        let item = parse_product(&p, &roaster(), Some("USD")).unwrap();
        assert_eq!(item.title, "Ethiopia & Friends");
        assert_eq!(item.tags, vec!["light", "washed"]);
        assert_eq!(item.url, "https://www.r.com/products/eth");
        assert_eq!(item.variants[0].grams, Some(340));
        assert_eq!(item.variants[1].grams, Some(2268));
        assert_eq!(item.variants[0].price_usd, Some(19.5));
        assert_eq!(item.body_text, "Floral\ntea");
        assert_eq!(item.published_at.unwrap().to_rfc3339(), "2026-01-02T08:04:05+00:00");
        assert_eq!(item.body_hash.len(), 16);
        assert_eq!(item.payload_hash.len(), 32);
    }
}
