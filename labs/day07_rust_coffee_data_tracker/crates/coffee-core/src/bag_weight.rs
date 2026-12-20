//! Bag weights (grams) read again from text the lake already stores (the original's `bag_weight.py`).
//!
//! The grams are what an option's price buys: a pack with an explicit count is its total, and the rules abstain
//! rather than guess. The Python signals "this reads two ways" with an exception (`_Ambiguous`) that several
//! callers catch; here it is a `Result<_, Ambiguous>` that the compiler makes every caller handle.

use crate::models::parse_grams;
use crate::py::{self, caps, caps_iter, compile, find_iter, hit, Caps, Rx};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

pub const MIN_G: i64 = 30;
pub const MAX_G: i64 = 25_000;
pub const SAME_PRICE: f64 = 1.15;
pub const AGREE: f64 = 0.02;
pub const MAX_COUNT: i64 = 99;
pub const COUNT_PRICE: f64 = 1.5;
const FRACTIONS: [i64; 5] = [2, 3, 4, 8, 16];
const TAG_MAX: usize = 30;

const NUM: &str = concat!(
    r"(?P<num>(?P<whole>\d+)[\s-]+(?P<fn>\d{1,2})/(?P<fd>\d{1,2})",
    r"|(?P<n>\d{1,2})/(?P<d>\d{1,2}(?:\.\d+)?)",
    r"|(?P<sa>\d)-(?P<sb>\d)(?=-)",
    r"|\d{1,2},\d{3}(?![\d,])",
    r"|\d+(?:\.\d+)?|\.\d+",
    r"|[½¼¾]|half|quarter|one|two|three|four|five)",
);
const UNIT: &str = r"(?P<unit>kilo(?:gram)?s?|kgs?|lbs?|pounds?|ounces?|ozs?|onz|grams?|grs?|gms?|g)(?![a-z])";
const N: &str = r"(\d{1,3}|one|two|three|four|five|six|seven|eight|nine|ten|twelve)";

static WEIGHT: Rx =
    LazyLock::new(|| compile(&format!(r"(?i)(?<![\w.])(?<!\d,){NUM}(?:\s*[-_]?\s*{UNIT}|\s?(?P<hash>#)(?![\w#]))")));
static UNREAD_COUNT: Rx = LazyLock::new(|| compile(r"(?i)(?:\d{4,}|\d{1,3}(?:,\d{3})+)[\s-]*bags?\b"));
static COUNT_BEFORE: LazyLock<Vec<py::Pattern>> = LazyLock::new(|| {
    [
        r"(?i)(?<![\w.])(\d{1,3})\s*[x×]\s*$",
        r"(?i)(?<![\w.#/])(?<!no\.\s)(?<!no\s)(?<!no\.)(?<!#\s)(\d{1,3})\s*/\s*$",
        r"(?i)\b(?:case|pack|box)\s+of\s+(\d{1,3})\s*[-–:,(]*\s*$",
        r"(?i)(?<![\w.])(\d{1,3})\s*[-\s]?(?:count|ct|packs?|pk)\s*(?:case|box)?\s*[-–:,(]*\s*$",
        r"(?i)\(\s*(two|three|four|five|six)\s+$",
    ]
    .into_iter()
    .map(compile)
    .collect()
});
static BAGS_BEFORE: Rx =
    LazyLock::new(|| compile(&format!(r"(?i)(?<![\w.]){N}[\s-]*bags?\s*(?P<sep>(?:of\s+|[-–:,(/x×]\s*)*)$")));
static COUNT_BEFORE_BAGS: Rx = LazyLock::new(|| compile(&format!(r"(?i)(?:(?<![\w.]){N}|\(\s*{N}\s*\))\s+$")));
static BAGS_NEXT: Rx = LazyLock::new(|| compile(r"(?i)^\.?\s*bags\b"));
static COUNT_AFTER: LazyLock<Vec<py::Pattern>> = LazyLock::new(|| {
    [
        r"(?i)^\.?\s*(?:bags?|tins?|cans?|jars?|pouch(?:es)?|packs?)?\s*[x×]\s*(\d{1,3})(?![\w.])",
        r"(?i)^[\s.,\-–(]*(?:bags?\s*)?(?:pp\s*)?(\d{1,3})\s*-?\s*(?:packs?|pk|ct|count)\b",
        r"(?i)^\.?\s*(?:bags?\s*)?case\s*pack\s*\(\s*(\d{1,3})\s*\)",
        r"(?i)^\.?\s*(?:bags?\s*)?[(\[,\-–]?\s*(?:pack|case|box|bundle)\s+of\s+(\d{1,3})\b",
    ]
    .into_iter()
    .map(compile)
    .collect()
});
static BAGS_AFTER: Rx =
    LazyLock::new(|| compile(&format!(r"(?i)^\.?\s*(?:bags?\s*)?(?P<sep>[(\[,\-–/]?)\s*(?P<x>x\s*)?{N}[\s-]*bags?\b")));
static TOTAL: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(?:total|in\s+all|combined|altogether|packed\s+(?:in|as)|ships?\s+(?:in|as)|split\s+into|divided\s+into)\b",
    )
});
static BAGS_WORD: Rx = LazyLock::new(|| compile(r"(?i)\bbags?\b"));
static EACH: Rx = LazyLock::new(|| compile(r"(?i)\b(?:each|per\s+bag|apiece|a\s+bag)\b"));
static TIER: Rx = LazyLock::new(|| {
    compile(r"(?i)\bor\s+more\b|\band\s+up\b|\bat\s+least\b|\bminimum\b|\bmin\.|\bbags?\s*\+|\d\s*\+\s*bags?")
});
static BAG_COUNT: Rx = LazyLock::new(|| compile(&format!(r"(?i)(?<![\w.])(?:x\s*)?{N}[\s-]*bags?\b")));
static TIMES_GLUED: Rx = LazyLock::new(|| compile(r"(?i)(\d)\s*([x×])(?=\d)"));
static BY_THE_POUND: Rx = LazyLock::new(|| compile(r"(?i)\bby\s+the\s+(?:pound|lb)\b\.?"));
static PACK: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(?:(?<!portion\s)packs?|pk|ct|count|cases?|bundles?|set\s+of|box\s+of|variety|flight|trio|duo|gift\s*(?:set|box)|",
        r"prepaid|\d+\s*months?|half\s*(?:and|&)\s*half)\b|",
        r"\+\s*(?:a\s+|free\s+)?(?:mug|cup|tumbler|shirt|tee|hat|tote|sticker|gift|grinder|book)|",
        r"\bwith\s+(?:a\s+)?(?:mug|tumbler|grinder)\b",
    ))
});
static DRINK: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(?:fl\.?\s*oz|fluid|ml|concentrate|nitro|ready[-\s]?to[-\s]?drink|rtd|canned|bottles?|",
        r"cold\s*brew\s+(?:cans?|bottles?)|cans?\s+of\s+cold\s*brew)\b",
    ))
});
static DRINK_NAMES: Rx = LazyLock::new(|| {
    compile(r"(?i)\b(?:latte|americano|cappuccino|cortado|double\s+shot|brewed\s+coffee|by\s+the\s+cup)\b")
});
static CAN: Rx = LazyLock::new(|| compile(r"(?i)\bcans?\b"));
static NOT_BEANS: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(?:k[-\s]?cups?|pods?|capsules?|sachets?|single[-\s]?serve|steep(?:ed)?\s*bags?|drip\s*bags?|instant|",
        r"samplers?|green\s*(?:coffee|beans?)|unroasted)\b",
    ))
});
static TITLE_ONLY: Rx = LazyLock::new(|| compile(r"(?i)(?<!small\s)(?<!small-)\bbatch(?:es)?\b|\btea\b|\bchai\b"));
static SEVERAL_SIZES: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(?:also|available|availability|offered|options?|sizes|choose|choice|select\s+(?:a|your|from)|upgrade)\b",
    )
});
static LOT: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(?:limited|run\s+of|harvest|crop|lots?\b|this\s+year|in\s+total|total\s+of|only\s+\d|ship(?:s|ping|ped)?\b|",
        r"orders?\b|over\s+\d|\d+\s*(?:-|to|–)\s*\d+\s*(?:lb|pound|oz|ounce|kg|g\b))",
    ))
});
static ONLY: Rx = LazyLock::new(|| {
    compile(r"(?i)\bonly\s+(?:available|sold|comes?)\s+in\b|\bavailable\s+(?:only\s+)?in\s+[^\n,;]{0,25}\bonly\b")
});
static BREWING: Rx = LazyLock::new(|| {
    compile(concat!(
        r"(?i)\b(?:water|liquid|milk|cup|cups|mug|per|ratio|dose|dosed|shots?|brew|brewed|brewing|drinks?|latte|iced|",
        r"serving|servings|tbsp|tbs|tablespoons?|scoops?|grind|yield|roast(?:er|ed|ing)?\s+in|roaster|drum|",
        r"batch(?:es)?)\b",
    ))
});
static WATER_PROCESS: Rx =
    LazyLock::new(|| compile(r"(?i)\b(?:swiss|mountain|mtn\.?)\s+water\b|\bwater[-\s]+process(?:ed)?\b"));
static PACKED_AS: Rx = LazyLock::new(|| compile(r"(?i)\(\s*(?:packed\s+)?(?:in|as)\s+(?:separate|individual)\b"));
static SLUG_DECIMAL: Rx = LazyLock::new(|| compile(&format!(r"(?i)(?<![\w.])(\d)-(\d)(?=-{UNIT})")));
static WORD: Rx = LazyLock::new(|| compile(r"[a-z]+"));

/// Bag sizes a store sells by (grams): a stored weight the listing never states is kept only when it is one of these
/// (with `Unsupported::Standard`).
static STANDARD: LazyLock<Vec<i64>> = LazyLock::new(|| {
    let oz = [2, 3, 4, 5, 6, 8, 10, 11, 12, 14, 16, 20, 24, 32, 40, 48, 80];
    let lb = [1.0, 1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 10.0];
    let fixed = [100, 125, 150, 200, 250, 300, 350, 400, 454, 500, 750, 1000, 2000, 2500];
    let set: BTreeSet<i64> = oz
        .iter()
        .map(|o| py::round(f64::from(*o) * 28.3495))
        .chain(lb.iter().map(|l| py::round(l * 453.592)))
        .chain(fixed)
        .collect();
    set.into_iter().collect()
});

/// A weight that can't be read one way ("4/5 lb", "1 2/5 lb", "2 bags or more").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ambiguous;

type Read<T> = Result<T, Ambiguous>;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Mention {
    /// What the price buys: the bag's weight times any explicit count.
    pub grams: f64,
    /// One bag's weight.
    pub bag: f64,
    pub counted: bool,
    pub start: usize,
    pub end: usize,
}

/// What to do with a stored weight (Shopify's variant grams) the listing never states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Unsupported {
    Standard,
    #[default]
    Drop,
    Keep,
}

/// A count of bags away from the weight ("12oz Whole Beans ... x 2 Bags"): multiply the weight, or abstain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BagCounts {
    #[default]
    Multiply,
    Block,
}

/// Where a text came from: the stops that apply differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Where {
    Option,
    Title,
    Tags,
    Handle,
}

/// The product-level sources step 2 reads, in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Title,
    Tags,
    Body,
    Handle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reading {
    pub grams: Option<i64>,
    /// The text says the price buys something other than one weight of coffee: nothing from elsewhere fills it.
    pub blocked: bool,
    /// A count of bags the text gives without a weight.
    pub bags: Option<i64>,
}

impl Reading {
    const fn new(grams: Option<i64>, blocked: bool) -> Self {
        Reading { grams, blocked, bags: None }
    }
}

fn norm(text: &str) -> String {
    let glued = py::sub(&TIMES_GLUED, text, "${1} ${2} ");
    py::sub(&BY_THE_POUND, &glued, "by the 1 lb")
}

fn factor(unit: &str) -> f64 {
    match unit.chars().next() {
        Some('k') => 1000.0,
        Some('l') | Some('p') | Some('#') => 453.592,
        Some('o') => 28.3495,
        _ => 1.0,
    }
}

fn group_int(m: &Caps, name: &str) -> i64 {
    m.name(name).and_then(|g| py::int(g.as_str())).unwrap_or(0)
}

/// (one bag's grams, a count the token itself gives): "1/2 lb" is (227, 1); "48/2 oz" is (57, 48).
fn value(m: &Caps) -> Read<(f64, i64)> {
    let unit = m.name("unit").map_or("#".to_string(), |u| u.as_str().to_lowercase());
    let factor = factor(&unit);
    let ounces_or_grams = matches!(unit.chars().next(), Some('o') | Some('g'));
    let mut count = 1;
    let num = if m.name("whole").is_some() {
        let (fnum, fd) = (group_int(m, "fn"), group_int(m, "fd"));
        if !FRACTIONS.contains(&fd) || fnum >= fd {
            return Err(Ambiguous);
        }
        group_int(m, "whole") as f64 + fnum as f64 / fd as f64
    } else if m.name("n").is_some() {
        let n = group_int(m, "n");
        let d: f64 = m.name("d").and_then(|g| crate::models::parse_number(g.as_str())).unwrap_or(0.0);
        if d.fract() == 0.0 && (n as f64) < d && FRACTIONS.contains(&(d as i64)) {
            n as f64 / d
        } else if n as f64 >= d || (ounces_or_grams && d >= 8.0) {
            count = n;
            d
        } else {
            return Err(Ambiguous);
        }
    } else if let (Some(sa), Some(sb)) = (m.name("sa"), m.name("sb")) {
        if !slug_decimal(sa.as_str(), sb.as_str()) {
            return Err(Ambiguous);
        }
        group_int(m, "sa") as f64 + group_int(m, "sb") as f64 / 10.0
    } else {
        let raw = m.name("num").map_or(String::new(), |g| g.as_str().to_lowercase().replace(',', ""));
        match raw.as_str() {
            "½" | "half" => 0.5,
            "¼" | "quarter" => 0.25,
            "¾" => 0.75,
            "one" => 1.0,
            "two" => 2.0,
            "three" => 3.0,
            "four" => 4.0,
            "five" => 5.0,
            _ => crate::models::parse_number(&raw).ok_or(Ambiguous)?,
        }
    };
    Ok((num * factor, count))
}

fn as_count(word: &str) -> i64 {
    match word.to_lowercase().as_str() {
        "one" => 1,
        "two" => 2,
        "three" => 3,
        "four" => 4,
        "five" => 5,
        "six" => 6,
        "seven" => 7,
        "eight" => 8,
        "nine" => 9,
        "ten" => 10,
        "twelve" => 12,
        w => py::int(w).unwrap_or(0),
    }
}

fn line_end(text: &str, i: usize) -> usize {
    text[i..].find('\n').map_or(text.len(), |j| i + j)
}

fn line_start(text: &str, i: usize) -> usize {
    text[..i].rfind('\n').map_or(0, |j| j + 1)
}

/// The count a weight's neighbours give it, or None.
fn count(text: &str, start: usize, end: usize) -> Read<Option<i64>> {
    let before = &text[py::back(text, start, 30)..start];
    let after = &text[end..py::fwd(text, end, 30)];
    for p in COUNT_BEFORE.iter() {
        if let Some(m) = caps(p, before) {
            return Ok(Some(as_count(&m[1])));
        }
    }
    let lo = py::back(text, start, 30).max(line_start(text, start));
    let hi = py::fwd(text, end, 30).min(line_end(text, end));
    let context = &text[lo..hi.max(lo)];
    if hit(&BAGS_NEXT, after) {
        if let Some(m) = caps(&COUNT_BEFORE_BAGS, before) {
            let word = m.get(1).or(m.get(2)).expect("a count").as_str();
            return bags_count(as_count(word), context, true); // "Two 12 oz bags"
        }
    }
    if let Some(m) = caps(&BAGS_BEFORE, before) {
        let each = !m.name("sep").is_some_and(|s| s.as_str().contains('('));
        return bags_count(as_count(&m[1]), context, each);
    }
    for p in COUNT_AFTER.iter() {
        if let Some(m) = caps(p, after) {
            return Ok(Some(as_count(&m[1])));
        }
    }
    if let Some(m) = caps(&BAGS_AFTER, after) {
        let each = m.name("x").is_some() || m.name("sep").is_some_and(|s| s.as_str() == "/");
        return bags_count(as_count(&m[3]), context, each);
    }
    Ok(None)
}

fn bags_count(n: i64, context: &str, each: bool) -> Read<Option<i64>> {
    if hit(&TIER, context) || n == 0 {
        return Err(Ambiguous);
    }
    if n == 1 {
        return Ok(None);
    }
    if hit(&TOTAL, context) {
        return Ok(Some(1));
    }
    if each || hit(&EACH, context) {
        return Ok(Some(n));
    }
    Err(Ambiguous)
}

/// The one count of bags a title or an option states away from a weight, else None.
pub fn bag_count(text: &str) -> Read<Option<i64>> {
    let text = norm(text);
    let counts: BTreeSet<i64> = caps_iter(&BAG_COUNT, &text).map(|m| as_count(&m[1])).collect();
    if counts.len() > 1 || (!counts.is_empty() && hit(&TIER, &text)) || counts.contains(&0) {
        return Err(Ambiguous);
    }
    Ok(counts.into_iter().next())
}

/// Every weight the text states, in grams, with its span (in the normalised text).
pub fn mentions(text: &str) -> Read<Vec<Mention>> {
    let text = norm(text);
    let mut out = Vec::new();
    for m in caps_iter(&WEIGHT, &text) {
        let whole = m.get(0).expect("match");
        let (bag, own) = value(&m)?;
        let n = count(&text, whole.start(), whole.end())?;
        if own > 1 && n.is_some_and(|n| n != 0) {
            return Err(Ambiguous);
        }
        let n = if own > 1 { Some(own) } else { n };
        if let Some(n) = n {
            if !(1..=MAX_COUNT).contains(&n) {
                return Err(Ambiguous);
            }
        }
        out.push(Mention {
            grams: bag * n.unwrap_or(1) as f64,
            bag,
            counted: n.is_some(),
            start: whole.start(),
            end: whole.end(),
        });
    }
    Ok(out)
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= AGREE * a.max(b)
}

/// The weight several statements agree on, or None.
fn one(ms: &[Mention]) -> Option<i64> {
    let first = ms.first()?;
    let counted: Vec<&Mention> = ms.iter().filter(|m| m.counted).collect();
    let value = if let Some(c) = counted.first() {
        if counted.iter().any(|m| !close(m.grams, c.grams))
            || ms.iter().filter(|m| !m.counted).any(|m| !(close(m.grams, c.grams) || close(m.grams, c.bag)))
        {
            return None;
        }
        c.grams
    } else {
        if ms.iter().any(|m| !close(m.grams, first.grams)) {
            return None;
        }
        first.grams
    };
    let g = py::round(value);
    (MIN_G..=MAX_G).contains(&g).then_some(g)
}

fn slug_decimal(whole: &str, tenth: &str) -> bool {
    tenth == "5" || (whole == "2" && tenth == "2")
}

/// The one weight a title, an option, a tag or a URL handle states.
pub fn read(text: Option<&str>, place: Where, bag_counts: BagCounts) -> Reading {
    let owned;
    let text = if place == Where::Handle {
        owned = py::sub_with(&SLUG_DECIMAL, text.unwrap_or(""), |m| {
            if slug_decimal(&m[1], &m[2]) {
                format!("{}.{}", &m[1], &m[2])
            } else {
                m[0].to_string()
            }
        })
        .replace('-', " ");
        owned.as_str()
    } else {
        text.unwrap_or("")
    };
    if py::strip(text).is_empty() {
        return Reading::new(None, false);
    }
    let (Ok(mut ms), Ok(n)) = (mentions(text), bag_count(text)) else {
        return Reading::new(None, true);
    };
    let stopped = hit(&DRINK, text)
        || (matches!(place, Where::Option | Where::Title) && hit(&DRINK_NAMES, text))
        || (place != Where::Option && hit(&NOT_BEANS, text))
        || (place == Where::Title && hit(&TITLE_ONLY, text));
    if stopped || hit(&UNREAD_COUNT, text) || (hit(&TIER, text) && hit(&BAGS_WORD, text)) {
        return Reading::new(None, true);
    }
    if let Some(n) = n {
        if !ms.iter().any(|m| m.counted) {
            if ms.is_empty() {
                if hit(&PACK, text) {
                    return Reading::new(None, true);
                }
                return Reading { grams: None, blocked: n > 1, bags: Some(n) };
            }
            if n > 1 && hit(&TOTAL, text) {
                ms.iter_mut().for_each(|m| m.counted = true);
            } else if n > 1 {
                if bag_counts != BagCounts::Multiply {
                    return Reading::new(None, true);
                }
                ms.iter_mut().for_each(|m| {
                    m.grams = m.bag * n as f64;
                    m.counted = true;
                });
            }
        }
    }
    if hit(&PACK, text) && !ms.iter().any(|m| m.counted) {
        return Reading::new(None, true);
    }
    if hit(&PACKED_AS, text) && !ms.is_empty() {
        ms.truncate(1);
    }
    let g = one(&ms);
    Reading::new(g, g.is_none() && !ms.is_empty())
}

/// The one bag weight a title (beans_only) or an option states, else None.
pub fn text_grams(text: &str, beans_only: bool) -> Option<i64> {
    read(Some(text), if beans_only { Where::Title } else { Where::Option }, BagCounts::Multiply).grams
}

/// The one bag weight a description states; weights about brewing are ignored, and a description that offers
/// several sizes, a lot, a count of bags or pods gives none.
pub fn body_grams(text: &str) -> Option<i64> {
    if text.is_empty() {
        return None;
    }
    let text = norm(text);
    let ms = mentions(&text).ok()?;
    let mut kept = Vec::new();
    for m in ms.into_iter().filter(|m| (MIN_G as f64..=MAX_G as f64).contains(&m.grams)) {
        let near_lo = py::back(&text, m.start, 40).max(line_start(&text, m.start));
        let near_hi = py::fwd(&text, m.end, 40).min(line_end(&text, m.end));
        let near = &text[near_lo..near_hi.max(near_lo)];
        if m.counted || [&PACK, &NOT_BEANS, &DRINK, &LOT].iter().any(|p| hit(p, near)) {
            return None;
        }
        if caps_iter(&BAG_COUNT, near).any(|b| as_count(&b[1]) > 1) {
            return None;
        }
        if hit(&SEVERAL_SIZES, near) && !hit(&ONLY, near) {
            return None;
        }
        let close_lo = py::back(&text, m.start, 25).max(line_start(&text, m.start));
        let close_hi = py::fwd(&text, m.end, 15).min(line_end(&text, m.end));
        let close_by = &text[close_lo..close_hi.max(close_lo)];
        if hit(&BREWING, &py::sub(&WATER_PROCESS, close_by, " ")) {
            continue;
        }
        kept.push(m);
    }
    one(&kept)
}

/// The one size the tags name: every short tag that states a weight must state the same one.
pub fn tags_grams(tags: &[String], bag_counts: BagCounts) -> Option<i64> {
    let mut values = Vec::new();
    for t in tags {
        if py::len(t) > TAG_MAX || hit(&LOT, t) {
            continue;
        }
        let r = read(Some(t), Where::Tags, bag_counts);
        if r.blocked {
            return None;
        }
        values.extend(r.grams);
    }
    let first = *values.first()?;
    values.iter().all(|v| close(*v as f64, first as f64)).then_some(first)
}

fn standard(g: i64) -> bool {
    STANDARD.iter().any(|s| close(g as f64, *s as f64))
}

/// One variant as the build sees it: its option title, price and stored grams.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Option_<'a> {
    pub title: Option<&'a str>,
    pub price: Option<f64>,
    pub stored: Option<i64>,
}

/// The levers eval/bag_grams compares; the defaults are the measured choices.
#[derive(Debug, Clone, Copy)]
pub struct Settings<'a> {
    pub unsupported: Unsupported,
    pub sources: &'a [Source],
    pub bag_counts: BagCounts,
    pub count_fill: bool,
}

impl Default for Settings<'_> {
    fn default() -> Self {
        Settings {
            unsupported: Unsupported::Drop,
            sources: &[Source::Title, Source::Tags, Source::Body, Source::Handle],
            bag_counts: BagCounts::Multiply,
            count_fill: true,
        }
    }
}

/// The product-level text the rules read.
#[derive(Debug, Clone, Copy, Default)]
pub struct Product<'a> {
    pub title: Option<&'a str>,
    pub body: Option<&'a str>,
    pub tags: &'a [String],
    pub handle: Option<&'a str>,
}

/// Each variant's grams, from its option and the product's title, tags, description and URL handle (see the
/// original's docstring for the three steps).
pub fn product_grams(p: &Product, variants: &[Option_], s: &Settings) -> Vec<Option<i64>> {
    let mut out: Vec<Option<i64>> = Vec::with_capacity(variants.len());
    let mut blocked = false;
    let mut elsewhere: BTreeSet<usize> = BTreeSet::new();
    let readings: Vec<Reading> = variants.iter().map(|v| read(v.title, Where::Option, s.bag_counts)).collect();
    let mut counts: BTreeMap<usize, i64> = readings
        .iter()
        .enumerate()
        .filter(|(_, r)| r.grams.is_none())
        .filter_map(|(i, r)| r.bags.map(|b| (i, b)))
        .collect();
    for (i, (v, r)) in variants.iter().zip(&readings).enumerate() {
        if counts.contains_key(&i) {
            out.push(None);
        } else if let Some(g) = r.grams {
            out.push(match v.stored {
                Some(st) if close(g as f64, st as f64) => Some(st),
                _ => Some(g),
            });
        } else if r.blocked
            // a stored weight read from this title before, but not by these rules: dropped, not refilled
            || (v.stored.is_some() && parse_grams(v.title.unwrap_or("")).map(i64::from) == v.stored)
        {
            out.push(None);
            blocked = true;
        } else {
            out.push(v.stored);
            if v.stored.is_some() {
                elsewhere.insert(i);
            }
        }
    }
    if variants.is_empty() {
        return out;
    }
    if !counts.is_empty() {
        let bag = if s.count_fill && !blocked { count_bag(p, variants, &counts, s) } else { None };
        for (&i, &n) in &counts {
            if let Some(bag) = bag {
                let total = py::round(bag as f64 * n as f64);
                out[i] = (MIN_G..=MAX_G).contains(&total).then_some(total);
            } else if n == 1 && variants[i].stored.is_some() {
                out[i] = variants[i].stored;
                elsewhere.insert(i);
            }
        }
        if bag.is_none() {
            counts.retain(|_, n| *n > 1);
        }
    }
    let own = (0..out.len()).any(|i| out[i].is_some() && !elsewhere.contains(&i) && !counts.contains_key(&i));
    let need: Vec<usize> =
        (0..out.len()).filter(|i| (out[*i].is_none() || elsewhere.contains(i)) && !counts.contains_key(i)).collect();
    let mut fill = None;
    if !need.is_empty() && !own && !blocked {
        let prices: Vec<f64> = need.iter().filter_map(|i| variants[*i].price).filter(|p| *p > 0.0).collect();
        if !prices.is_empty() {
            let (lo, hi) = min_max(&prices);
            if hi <= SAME_PRICE * lo {
                fill = product_weight(p, s.sources, s.bag_counts);
            }
        }
    }
    let mut stated: Option<Vec<f64>> = None;
    for i in need {
        if fill.is_some() {
            out[i] = fill;
        } else if elsewhere.contains(&i) {
            let g = out[i];
            let stated = stated.get_or_insert_with(|| stated_weights(p, variants));
            let supported = g.is_some_and(|g| stated.iter().any(|x| close(g as f64, *x)));
            let keep = supported
                || s.unsupported == Unsupported::Keep
                || (s.unsupported == Unsupported::Standard && g.is_some_and(standard));
            let can = hit(&CAN, variants[i].title.unwrap_or("")) || hit(&CAN, p.title.unwrap_or(""));
            out[i] = if keep && !blocked && !(can && !supported) { g } else { None };
        }
    }
    out
}

fn min_max(xs: &[f64]) -> (f64, f64) {
    xs.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), x| (lo.min(*x), hi.max(*x)))
}

/// One bag's weight for options that give only a count ("1 Bag", "3 bags"), when their prices per bag agree.
fn count_bag(p: &Product, variants: &[Option_], counts: &BTreeMap<usize, i64>, s: &Settings) -> Option<i64> {
    let truthy = |x: Option<f64>| x.filter(|v| *v != 0.0);
    let mut per: Vec<f64> = counts
        .iter()
        .filter_map(|(&i, &n)| truthy(variants[i].price).filter(|_| n >= 1).map(|pr| pr / n as f64))
        .collect();
    if per.len() != counts.len() {
        return None;
    }
    if counts.len() == 1 {
        per.extend(
            variants.iter().enumerate().filter(|(i, _)| !counts.contains_key(i)).filter_map(|(_, v)| truthy(v.price)),
        );
    }
    if per.len() < 2 {
        return None;
    }
    let (lo, hi) = min_max(&per);
    if lo <= 0.0 || hi > COUNT_PRICE * lo {
        return None;
    }
    let title = p.title.unwrap_or("");
    match (bag_count(title), mentions(title)) {
        (Ok(c), Ok(ms)) if !(c.is_some_and(|c| c != 0) || ms.iter().any(|m| m.counted)) => {}
        _ => return None,
    }
    product_weight(p, s.sources, s.bag_counts)
}

/// Every weight the listing states anywhere (one bag each), so a stored weight it states is supported.
fn stated_weights(p: &Product, variants: &[Option_]) -> Vec<f64> {
    let texts = [p.title, p.body]
        .into_iter()
        .chain(p.tags.iter().map(|t| Some(t.as_str())))
        .chain(variants.iter().map(|v| v.title));
    texts.filter_map(|t| mentions(t.unwrap_or("")).ok()).flatten().map(|m| m.bag).collect()
}

/// The one weight the product as a whole states, from the first source that states one.
fn product_weight(p: &Product, sources: &[Source], bag_counts: BagCounts) -> Option<i64> {
    let t = read(p.title, Where::Title, bag_counts);
    if t.blocked {
        return None;
    }
    if p.tags.iter().filter(|x| py::len(x) <= TAG_MAX).any(|x| hit(&NOT_BEANS, x) || hit(&DRINK, x)) {
        return None;
    }
    let title_states = t.grams.is_some_and(|g| g != 0) || has_weight(p.title);
    for src in sources {
        match src {
            Source::Title if t.grams.is_some() => return t.grams,
            Source::Tags if !title_states => {
                if let Some(g) = tags_grams(p.tags, bag_counts) {
                    return Some(g);
                }
            }
            Source::Body if !title_states => {
                if let Some(g) = body_grams(p.body.unwrap_or("")) {
                    return Some(g);
                }
            }
            Source::Handle if !title_states && handle_is_title(p.handle, p.title) => {
                let h = read(p.handle, Where::Handle, bag_counts);
                if h.blocked {
                    return None;
                }
                if h.grams.is_some() {
                    return h.grams;
                }
            }
            _ => {}
        }
    }
    None
}

const HANDLE_NOISE: &[&str] =
    &["oz", "ounce", "ounces", "lb", "lbs", "pound", "pounds", "g", "kg", "bag", "bags", "coffee", "the"];

/// A URL handle made from this product's own title: most of its words must be the title's.
fn handle_is_title(handle: Option<&str>, title: Option<&str>) -> bool {
    let handle = handle.unwrap_or("").to_lowercase();
    let words: Vec<&str> =
        find_iter(&WORD, &handle).map(|m| m.as_str()).filter(|w| !HANDLE_NOISE.contains(w)).collect();
    if words.is_empty() || words.contains(&"copy") {
        return false;
    }
    let title = title.unwrap_or("").to_lowercase();
    let title_words: BTreeSet<&str> = find_iter(&WORD, &title).map(|m| m.as_str()).collect();
    let shared = words.iter().filter(|w| title_words.contains(*w)).count();
    shared as f64 >= 0.8 * words.len() as f64
}

fn has_weight(text: Option<&str>) -> bool {
    mentions(text.unwrap_or("")).map_or(true, |ms| !ms.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> Option<i64> {
        text_grams(s, true)
    }

    fn opt(s: &str) -> Option<i64> {
        text_grams(s, false)
    }

    #[test]
    fn titles() {
        assert_eq!(t("Bolivian - 1 lb"), Some(454));
        assert_eq!(t("12 oz (340 g)"), Some(340));
        assert_eq!(t("1/2 lb"), Some(227));
        assert_eq!(t("4/5 lb"), None);
        assert_eq!(t("4 x 12 oz"), Some(1361));
        assert_eq!(t("12oz - 3 Pack"), Some(1021));
        assert_eq!(t("Bundle 12oz"), None);
        assert_eq!(t("Nitro Cold Brew 12oz Can"), None);
        assert_eq!(t("Two 12 oz bags"), Some(680));
        assert_eq!(t("5# bag"), Some(2268));
        assert_eq!(t("1,000g"), Some(1000));
        assert_eq!(t("Inti Honey - 20lb batch"), None);
        assert_eq!(opt("2 Bags - 12 oz"), Some(680));
        assert_eq!(opt("2 Bags (24 oz total)"), Some(680));
        assert_eq!(opt("5lb (4 bags or more)"), None);
        assert_eq!(opt("sold by the pound"), Some(454));
    }

    #[test]
    fn body_and_tags() {
        assert_eq!(body_grams("Fair-Trade Organic\n12oz. bag of freshly roasted coffee beans"), Some(340));
        assert_eq!(body_grams("Brew 20 g of coffee with 320 g of water"), None);
        assert_eq!(body_grams("Available in 12 oz and 5 lb sizes"), None);
        let tags = vec!["12oz".to_string(), "Size: 12 oz".to_string()];
        assert_eq!(tags_grams(&tags, BagCounts::Multiply), Some(340));
    }

    #[test]
    fn product_level_fill() {
        let tags: Vec<String> = vec![];
        let p = Product { title: Some("Ethiopia Guji - 12 oz"), body: None, tags: &tags, handle: None };
        let vs = [
            Option_ { title: Some("Whole Bean"), price: Some(18.0), stored: None },
            Option_ { title: Some("Ground"), price: Some(18.0), stored: None },
        ];
        assert_eq!(product_grams(&p, &vs, &Settings::default()), vec![Some(340), Some(340)]);
        // Shopify's shipping weight is dropped when nothing in the listing states it.
        let p = Product { title: Some("House"), body: None, tags: &tags, handle: None };
        let vs = [Option_ { title: Some("Whole Bean"), price: Some(18.0), stored: Some(500) }];
        assert_eq!(product_grams(&p, &vs, &Settings::default()), vec![None]);
        let s = Settings { unsupported: Unsupported::Standard, ..Settings::default() };
        assert_eq!(product_grams(&p, &vs, &s), vec![Some(500)]);
        // Count-only options take the product's one bag weight.
        let p = Product { title: Some("Colombia 12oz"), body: None, tags: &tags, handle: None };
        let vs = [
            Option_ { title: Some("1 Bag"), price: Some(16.0), stored: None },
            Option_ { title: Some("2 Bags"), price: Some(30.0), stored: None },
        ];
        assert_eq!(product_grams(&p, &vs, &Settings::default()), vec![Some(340), Some(680)]);
    }

    #[test]
    fn handles() {
        assert!(handle_is_title(Some("ethiopia-guji-12oz"), Some("Ethiopia Guji")));
        assert!(!handle_is_title(Some("italian-roast-12oz"), Some("French Roast")));
        assert_eq!(read(Some("colombia-0-5-lb"), Where::Handle, BagCounts::Multiply).grams, Some(227));
    }
}
