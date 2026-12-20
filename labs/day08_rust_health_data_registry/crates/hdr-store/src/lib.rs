//! The local lake, the fetch guard, robots.txt and the Socrata adapter, ported from store.py, fetch.py,
//! crawl.py and adapters/socrata.py. Everything writes to a local directory the caller names; nothing here
//! publishes to a hub or a cloud service.

pub mod guard;
pub mod lake;
pub mod robots;
pub mod snapshot;
pub mod socrata;
pub mod staging;

#[cfg(feature = "live")]
pub mod net;

pub use guard::{is_public_address, validate_url, FetchRefused, USER_AGENT};
pub use lake::{latest_snapshot, FetchLog, Manifest, RawFetch, StoreError, Utc};
