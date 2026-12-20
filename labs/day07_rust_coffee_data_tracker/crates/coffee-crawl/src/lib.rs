//! The polite crawler: robots.txt for our product tokens, a challenge or a block as a refusal, pacing that can only
//! get slower, one truthful user agent; and the Shopify and WooCommerce adapters that read a store's catalog into
//! [`CatalogItem`]s.

pub mod client;
pub mod netguard;
pub mod pace;
pub mod robots;
pub mod shopify;
pub mod woocommerce;

#[cfg(test)]
mod mock;
#[cfg(test)]
mod tests;

use std::collections::HashSet;

use coffee_core::models::CatalogItem;
use coffee_core::py::float_repr;
use serde_json::Value;

pub use client::{FetchError, PoliteClient};

/// What one store's fetch read: its products (each once, in the order first seen), the pages, and the error that
/// ended it early, if one did (then the items are a partial catalog).
#[derive(Debug, Default)]
pub struct Fetched {
    pub items: Vec<CatalogItem>,
    pub pages: usize,
    pub error: Option<FetchError>,
    seen: HashSet<String>,
}

impl Fetched {
    /// Add an item; false when its product id was already read (a page that repeats or overlaps).
    pub fn insert(&mut self, item: CatalogItem) -> bool {
        if !self.seen.insert(item.product_id.clone()) {
            return false;
        }
        self.items.push(item);
        true
    }
}

/// Python's `str()` of a JSON value: `123`, `1.5`, `True`, `None`, or the string itself.
pub fn py_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "None".into(),
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => i.to_string(),
            (_, Some(u)) => u.to_string(),
            _ => float_repr(n.as_f64().unwrap_or(f64::NAN)),
        },
        other => other.to_string(),
    }
}

/// `str(x or "")`: empty for a missing, null, false, zero or empty value.
pub fn py_str_or_empty(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) | Some(Value::Bool(false)) => String::new(),
        Some(Value::String(s)) if s.is_empty() => String::new(),
        Some(Value::Number(n)) if n.as_f64() == Some(0.0) => String::new(),
        Some(v) => py_str(v),
    }
}
