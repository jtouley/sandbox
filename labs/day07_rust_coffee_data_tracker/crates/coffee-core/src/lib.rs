//! The coffee catalog's domain: models, the product classifier, origin and attribute extraction, bag weights and
//! rule settings. A port of the Python `coffeedata` package's pure functions; nothing here touches the network or
//! the disk.

pub mod bag_weight;
pub mod classify;
pub mod extract;
pub mod models;
pub mod origins;
pub mod py;
pub mod rules;
pub mod text;
