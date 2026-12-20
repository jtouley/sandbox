//! Micro-benchmarks of the hot rules, on a few representative listings (synthetic).

use coffee_core::bag_weight::{self, Option_, Product, Settings};
use coffee_core::models::{payload_hash, CatalogItem, Platform, Variant};
use coffee_core::{classify, extract, text};
use criterion::{black_box, criterion_group, criterion_main, Criterion};

fn item(title: &str, ptype: &str, tags: &[&str], body: &str) -> CatalogItem {
    CatalogItem {
        roaster_id: "bench.example".into(),
        product_id: "1".into(),
        handle: "h".into(),
        url: "https://bench.example/products/h".into(),
        title: title.into(),
        platform: Platform::Shopify,
        vendor: String::new(),
        product_type: ptype.into(),
        tags: tags.iter().map(|t| t.to_string()).collect(),
        image: None,
        variants: vec![Variant {
            variant_id: "1".into(),
            title: "12 oz / Whole Bean".into(),
            price_usd: Some(18.0),
            currency: Some("USD".into()),
            grams: Some(340),
            available: Some(true),
        }],
        body_hash: String::new(),
        published_at: None,
        payload_hash: String::new(),
        body_text: body.into(),
    }
    .normalized()
}

const BODY: &str = "Origin: Colombia\nGrown in Huila, Colombia, at 1,700-2,000 masl by the Ortiz family.\n\
Tasting notes: cherry, jasmine & brown sugar.\nProcess: Washed\nVariety: Pink Bourbon, Caturra\n\
A 12 oz bag of freshly roasted coffee. Brew 20 g of coffee with 320 g of water.";

fn benches(c: &mut Criterion) {
    let items = [
        item("Colombia Huila Pink Bourbon - 12 oz", "Coffee", &["origin:Colombia", "roastlevel__light"], BODY),
        item("Hario V60 Dripper", "Brewing", &[], ""),
        item("Morning Light Blend", "", &["Notes: plum, cacao"], "A sweet everyday coffee."),
        item("Kenya SL-28 Natural", "Single Origin", &[], "Origin: Ethiopia"),
    ];
    c.bench_function("classify::decision x4", |b| {
        b.iter(|| items.iter().map(|i| classify::decision(black_box(i)).is_coffee()).filter(|x| *x).count())
    });
    c.bench_function("extract::rules x4", |b| {
        b.iter(|| items.iter().filter(|i| extract::rules(black_box(i)).origin_country.is_some()).count())
    });
    let tags = vec!["12oz".to_string()];
    let product = Product {
        title: Some("Colombia Huila 12 oz"),
        body: Some(BODY),
        tags: &tags,
        handle: Some("colombia-huila-12oz"),
    };
    let options = [
        Option_ { title: Some("Whole Bean"), price: Some(18.0), stored: Some(340) },
        Option_ { title: Some("2 Bags"), price: Some(34.0), stored: None },
        Option_ { title: Some("5 lb / Ground"), price: Some(80.0), stored: Some(2268) },
    ];
    c.bench_function("bag_weight::product_grams", |b| {
        b.iter(|| bag_weight::product_grams(black_box(&product), black_box(&options), &Settings::default()))
    });
    let html = "<p>Origin: <b>Colombia</b> &amp; more</p><ul><li>cherry</li><li>jasmine</li></ul>".repeat(20);
    c.bench_function("text::html_to_text (1.6 KB)", |b| b.iter(|| text::html_to_text(Some(black_box(&html)))));
    let payload: serde_json::Value = serde_json::json!({
        "id": 1, "title": "Colombia", "tags": ["a", "b"], "variants": [{"id": 2, "price": "18.00", "grams": 340}],
        "body_html": BODY, "options": [{"name": "Size", "values": ["12 oz", "5 lb"]}]
    });
    c.bench_function("models::payload_hash", |b| b.iter(|| payload_hash(black_box(&payload))));
}

criterion_group!(core, benches);
criterion_main!(core);
