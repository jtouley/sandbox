//! The politeness layer and both adapters against a mock store on 127.0.0.1.

use std::time::Duration;

use coffee_core::models::Roaster;
use serde_json::json;

use crate::client::{FetchError, PoliteClient, USER_AGENT};
use crate::mock::{Answer, MockProxy, MockStore};
use crate::netguard::NetPolicy;
use crate::pace::{Pace, PlatformLimiter};
use crate::{shopify, woocommerce};

fn client() -> PoliteClient {
    PoliteClient::new(NetPolicy::loopback_for_tests(), 200).unwrap().with_test_pace(Pace::unchecked(Duration::ZERO))
}

fn roaster(store: &MockStore, platform: &str) -> Roaster {
    Roaster {
        roaster_id: "mock.example".into(),
        name: "Mock".into(),
        host: store.netloc.clone(),
        platform: platform.into(),
        city: String::new(),
        state: String::new(),
    }
}

fn products(ids: std::ops::Range<u32>) -> String {
    let ps: Vec<_> = ids
        .map(|i| {
            json!({"id": i, "title": format!("Coffee {i}"), "handle": format!("c{i}"),
                        "variants": [{"id": i * 10, "title": "12 oz", "price": "18.00", "available": true}]})
        })
        .collect();
    json!({ "products": ps }).to_string()
}

#[test]
fn robots_disallow_means_no_catalog_request() {
    let s = MockStore::start();
    s.route("/robots.txt", Answer::new(200, "User-agent: RegistryCoffeeBot\nDisallow: /products.json\n"));
    let mut c = client();
    let url = format!("http://{}/products.json?limit=250&page=1", s.netloc);
    assert!(matches!(c.get(&url, &[], None), Err(FetchError::Disallowed(_))));
    assert_eq!(s.targets(), vec!["/robots.txt"]);
}

#[test]
fn robots_groups_for_the_old_token_apply_too() {
    let s = MockStore::start();
    s.route(
        "/robots.txt",
        Answer::new(200, "User-agent: *\nAllow: /\n\nUser-agent: coffee-data\nDisallow: /wp-json/\n"),
    );
    let mut c = client();
    let url = format!("http://{}/wp-json/wc/store/v1/products?per_page=100&page=1", s.netloc);
    assert!(matches!(c.get(&url, &[], None), Err(FetchError::Disallowed(_))));
}

#[test]
fn robots_unavailable_closes_the_host() {
    for answer in [
        Answer::new(503, "busy"),
        Answer::new(429, "slow down"),
        Answer::new(200, "User-agent: *\nAllow: /\n").header("cf-mitigated", "challenge"),
        Answer::new(200, "").header("sg-captcha", "challenge"),
        Answer::new(202, ""),
    ] {
        let s = MockStore::start();
        s.route("/robots.txt", answer);
        let mut c = client();
        let url = format!("http://{}/products.json", s.netloc);
        assert!(matches!(c.get(&url, &[], None), Err(FetchError::RobotsUnavailable { .. })));
        assert!(matches!(c.get(&url, &[], None), Err(FetchError::HostClosed { .. })));
        assert_eq!(s.targets(), vec!["/robots.txt"], "robots.txt is asked once and nothing else");
    }
}

#[test]
fn robots_403_disallows_and_404_allows() {
    let s = MockStore::start();
    s.route("/robots.txt", Answer::new(403, "no"));
    let mut c = client();
    assert!(matches!(c.get(&format!("http://{}/products.json", s.netloc), &[], None), Err(FetchError::Disallowed(_))));
    let s = MockStore::start();
    s.route("/products.json", Answer::new(200, "{}"));
    let mut c = client();
    assert_eq!(c.get(&format!("http://{}/products.json", s.netloc), &[], None).unwrap().status, 200);
}

#[test]
fn a_challenge_mid_catalog_stops_the_store_and_the_platform() {
    let s = MockStore::start();
    s.route("/products.json?limit=250&page=1", Answer::new(200, products(1..4)));
    s.route("/products.json?limit=250&page=2", Answer::new(429, "").header("cf-mitigated", "challenge"));
    let mut c = client();
    let limiter = PlatformLimiter::for_tests();
    let got = shopify::fetch(&mut c, &roaster(&s, "shopify"), &limiter);
    assert_eq!(got.items.len(), 3, "the pages read before the challenge are kept");
    assert!(matches!(got.error, Some(FetchError::Refused { status: 429, challenge: true, .. })));
    assert!(limiter.acquire().is_err(), "a challenge halts the platform");
    assert!(matches!(
        shopify::fetch(&mut c, &roaster(&s, "shopify"), &limiter).error,
        Some(FetchError::HostClosed { .. })
    ));
    assert_eq!(s.targets().len(), 3, "robots.txt, page 1, page 2; nothing after the refusal");
}

#[test]
fn a_403_or_429_is_a_refusal_never_retried() {
    for status in [403, 429, 401, 430, 503] {
        let s = MockStore::start();
        s.route("/products.json", Answer::new(status, "").header("Retry-After", "1"));
        let mut c = client();
        let url = format!("http://{}/products.json", s.netloc);
        assert!(matches!(c.get(&url, &[], None), Err(FetchError::Refused { .. })), "{status}");
        assert!(matches!(c.get(&url, &[], None), Err(FetchError::HostClosed { .. })));
        assert_eq!(s.targets(), vec!["/robots.txt", "/products.json"], "{status}");
    }
}

#[test]
fn the_user_agent_is_the_truthful_one_on_every_request() {
    let s = MockStore::start();
    s.route("/products.json?limit=250&page=1", Answer::new(200, products(1..3)));
    let mut c = client();
    shopify::fetch(&mut c, &roaster(&s, "shopify"), &PlatformLimiter::for_tests());
    let seen = s.seen();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|r| r.header("user-agent") == Some(USER_AGENT)));
}

#[test]
fn crawl_delay_slows_the_host_and_is_capped() {
    let s = MockStore::start();
    s.route("/robots.txt", Answer::new(200, "User-agent: *\nCrawl-delay: 0.3\n"));
    s.route("/a", Answer::new(200, "{}"));
    let mut c = client();
    c.get(&format!("http://{}/a", s.netloc), &[], None).unwrap();
    let seen = s.seen();
    assert!(seen[1].at - seen[0].at >= Duration::from_millis(295), "the catalog request waits the Crawl-delay");
    let s = MockStore::start();
    s.route("/robots.txt", Answer::new(200, "User-agent: *\nCrawl-delay: 9999\nDisallow: /\n"));
    let mut c = client();
    let _ = c.get(&format!("http://{}/a", s.netloc), &[], None);
    assert_eq!(c.host_pace(&s.netloc).unwrap().interval(), Duration::from_secs(60));
}

#[test]
fn the_default_pace_is_one_second_per_host() {
    let s = MockStore::start();
    s.route("/a", Answer::new(200, "{}"));
    let mut c = PoliteClient::new(NetPolicy::loopback_for_tests(), 10).unwrap().with_pace(Pace::new(Duration::ZERO));
    c.get(&format!("http://{}/a", s.netloc), &[], None).unwrap();
    let seen = s.seen();
    assert!(seen[1].at - seen[0].at >= Duration::from_millis(990), "robots.txt, then the page a second later");
}

#[test]
fn the_request_budget_is_a_hard_cap() {
    let s = MockStore::start();
    for page in 1..10 {
        s.route(&format!("/products.json?limit=250&page={page}"), Answer::new(200, products(page * 10..page * 10 + 2)));
    }
    let mut c =
        PoliteClient::new(NetPolicy::loopback_for_tests(), 4).unwrap().with_test_pace(Pace::unchecked(Duration::ZERO));
    let got = shopify::fetch(&mut c, &roaster(&s, "shopify"), &PlatformLimiter::for_tests());
    assert!(matches!(got.error, Some(FetchError::Budget(4))));
    assert_eq!(s.targets().len(), 4);
    assert_eq!(c.log().len(), 4);
}

#[test]
fn redirects_stay_on_the_site() {
    let s = MockStore::start();
    s.route("/a", Answer::new(301, "").header("Location", "https://elsewhere.example/a"));
    s.route("/b", Answer::new(302, "").header("Location", "/c"));
    s.route("/c", Answer::new(200, "{\"ok\": true}"));
    let mut c = client();
    assert!(matches!(c.get(&format!("http://{}/a", s.netloc), &[], None), Err(FetchError::OffSite { .. })));
    let (v, _) = c.get_json(&format!("http://{}/b", s.netloc), &[], None).unwrap();
    assert_eq!(v["ok"], true);
}

#[test]
fn the_public_policy_refuses_addresses_and_plain_http() {
    let mut c = PoliteClient::new(NetPolicy::public(), 10).unwrap();
    assert!(matches!(c.get("https://127.0.0.1/products.json", &[], None), Err(FetchError::Address(_))));
    assert!(matches!(c.get("https://2130706433/products.json", &[], None), Err(FetchError::Address(_))));
    assert!(matches!(c.get("http://example.com/products.json", &[], None), Err(FetchError::Address(_))));
    assert_eq!(c.requests_sent(), 0);
}

#[test]
fn shopify_reads_every_page_and_keeps_the_currency() {
    let s = MockStore::start();
    s.route(
        "/products.json?limit=250&page=1",
        Answer::new(200, products(1..4)).header("Set-Cookie", "cart_currency=CAD; path=/"),
    );
    s.route("/products.json?limit=250&page=2", Answer::new(200, products(4..6)));
    s.route("/products.json?limit=250&page=3", Answer::new(200, products(4..6)));
    let mut c = client();
    let got = shopify::fetch(&mut c, &roaster(&s, "shopify"), &PlatformLimiter::for_tests());
    assert!(got.error.is_none(), "{:?}", got.error);
    assert_eq!(got.items.len(), 5);
    assert_eq!(got.pages, 3, "a repeated page ends the catalog");
    assert!(got.items.iter().all(|i| i.variants[0].currency.as_deref() == Some("CAD")));
    assert_eq!(s.seen()[2].header("cookie"), Some("cart_currency=CAD"));
}

#[test]
fn woocommerce_prices_variations_in_bulk_and_drops_gone_sizes() {
    let s = MockStore::start();
    let prices = |p: &str| json!({"price": p, "currency_minor_unit": 2, "currency_code": "USD"});
    let listing = json!([
        {"id": 1, "name": "Kenya &amp; Co", "slug": "kenya", "permalink": "https://r/kenya", "type": "simple",
         "prices": prices("2100"), "is_in_stock": true, "tags": [{"name": "light"}], "categories": [{"name": "Coffee"}]},
        {"id": 2, "name": "Blend", "slug": "blend", "type": "variable", "is_in_stock": true,
         "prices": {"price": "1500", "currency_minor_unit": 2, "currency_code": "USD",
                    "price_range": {"min_amount": "1500", "max_amount": "4000"}},
         "attributes": [{"name": "Size", "terms": [{"slug": "12-oz", "name": "12 oz"}, {"slug": "2-lb", "name": "2 lb"}]}],
         "variations": [{"id": 21, "attributes": [{"name": "size", "value": "12-oz"}]},
                        {"id": 22, "attributes": [{"name": "size", "value": "2-lb"}]},
                        {"id": 23, "attributes": [{"name": "size", "value": "5-lb"}]}]}
    ]);
    let base = "/wp-json/wc/store/v1/products";
    s.route(&format!("{base}?per_page=100&page=1"), Answer::new(200, listing.to_string()).header("X-WP-Total", "2"));
    let bulk = json!([{"id": 21, "parent": 2, "prices": prices("1500"), "is_in_stock": true},
                      {"id": 22, "parent": 2, "prices": prices("4000"), "is_in_stock": false}]);
    s.route(&format!("{base}?type=variation&parent=2&per_page=100&page=1"), Answer::new(200, bulk.to_string()));
    let mut c = client();
    let got = woocommerce::fetch(&mut c, &roaster(&s, "woocommerce"));
    assert!(got.error.is_none(), "{:?}", got.error);
    assert_eq!(got.items.len(), 2);
    let simple = &got.items[0];
    assert_eq!(simple.title, "Kenya & Co");
    assert_eq!(simple.tags, vec!["Coffee", "light"]);
    assert_eq!(simple.variants[0].price_usd, Some(21.0));
    let blend = &got.items[1];
    let sizes: Vec<_> = blend.variants.iter().map(|v| (v.title.as_str(), v.grams, v.price_usd, v.available)).collect();
    assert_eq!(sizes, vec![("12 oz", Some(340), Some(15.0), Some(true)), ("2 lb", Some(907), Some(40.0), Some(false))]);
    assert!(s.targets().contains(&format!("{base}/23")), "a size the bulk query missed is asked on its own");
}

#[test]
fn woocommerce_flags_a_count_that_differs_from_x_wp_total() {
    let s = MockStore::start();
    let listing = json!([{"id": 1, "name": "A", "prices": {"price": "100"}}]);
    s.route(
        "/wp-json/wc/store/v1/products?per_page=100&page=1",
        Answer::new(200, listing.to_string()).header("X-WP-Total", "1"),
    );
    let mut c = client();
    assert!(woocommerce::fetch(&mut c, &roaster(&s, "woocommerce")).error.is_none());
    let s = MockStore::start();
    s.route(
        "/wp-json/wc/store/v1/products?per_page=100&page=1",
        Answer::new(200, listing.to_string()).header("X-WP-Total", "3").header("X-WP-TotalPages", "1"),
    );
    let mut c = client();
    let got = woocommerce::fetch(&mut c, &roaster(&s, "woocommerce"));
    assert_eq!(got.items.len(), 1);
    assert!(matches!(got.error, Some(FetchError::BadPayload(m)) if m.contains("X-WP-Total says 3")));
}

#[test]
fn through_a_connect_proxy_the_request_line_is_origin_form() {
    // The live check found a store whose rewrite rule broke on an absolute-form request line (`GET https://host/...`)
    // sent inside a CONNECT tunnel, which ureq 2 does; the store must see `GET /path?query`.
    let s = MockStore::start();
    s.route("/products.json?limit=250&page=1", Answer::new(200, products(1..3)));
    s.route("/products.json?limit=250&page=2", Answer::new(200, products(0..0)));
    let proxy = MockProxy::start();
    let mut c = PoliteClient::new(NetPolicy::loopback_via_proxy_for_tests(&proxy.url), 10)
        .unwrap()
        .with_test_pace(Pace::unchecked(Duration::ZERO));
    let got = shopify::fetch(&mut c, &roaster(&s, "shopify"), &PlatformLimiter::for_tests());
    assert!(got.error.is_none(), "{:?}", got.error);
    assert_eq!(got.items.len(), 2);
    assert!(
        proxy.connects().iter().all(|l| l.starts_with(&format!("CONNECT {} ", s.netloc))),
        "{:?}",
        proxy.connects()
    );
    assert!(s.targets().iter().all(|t| t.starts_with('/')), "{:?}", s.targets());
}

#[test]
#[ignore = "network: TLS through the session's HTTPS proxy to a public, non-store host"]
fn tls_through_the_session_proxy() {
    let proxy = std::env::var("HTTPS_PROXY").expect("HTTPS_PROXY");
    let mut c = PoliteClient::new(NetPolicy::via_proxy(&proxy), 2).unwrap();
    let _ = c.get("https://github.com/robots.txt", &[], None);
    // Any HTTP status means the CONNECT tunnel and the TLS handshake (the proxy's CA, via the platform verifier)
    // worked; what the host answers doesn't matter here.
    assert!(c.log()[0].status.is_some(), "{:?}", c.log());
}
