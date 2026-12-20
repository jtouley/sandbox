//! Structured coffee attributes from deterministic rules (the original's `extract.py`, rules only).
//!
//! The optional LLM step of the original is not ported: these rules abstain (leave a field empty) where the listing
//! isn't clear, and [`needs_llm`] says which products would go on to it.

use crate::models::{CatalogItem, Enrichment, Process, RoastLevel};
use crate::origins::{canonical_country, region_country, COUNTRIES, REGIONS};
use crate::py::{self, caps, caps_iter, compile, escape, find, find_iter, hit, match_at, Rx};
use std::collections::{BTreeSet, HashMap};
use std::sync::LazyLock;

static PROCESS: LazyLock<Vec<(Process, py::Pattern)>> = LazyLock::new(|| {
    [
        (Process::Anaerobic, r"anaerobic|carbonic|thermal shock|co-?ferment"),
        (Process::Honey, r"\b(honey|pulped natural|semi-washed|wet-hulled|giling basah)\b"),
        (Process::Natural, r"\b(natural|dry process(ed)?|sun-?dried)\b"),
        (Process::Washed, r"\b(washed|wet process(ed)?|fully washed)\b"),
    ]
    .into_iter()
    .map(|(p, s)| (p, compile(&format!("(?i){s}"))))
    .collect()
});

static ROAST: LazyLock<Vec<(RoastLevel, &str, py::Pattern, py::Pattern)>> = LazyLock::new(|| {
    [
        (
            RoastLevel::Light,
            "light",
            r"\b(light|light-medium|nordic)\b[ -]?roast|roast(ed)?[ :-]*light|roastlevel__light",
        ),
        (RoastLevel::Dark, "dark", r"\b(dark|french|italian)\b[ -]?roast|roast(ed)?[ :-]*dark|roastlevel__dark"),
        (
            RoastLevel::Medium,
            "medium",
            r"\b(medium|medium-dark|city)\b[ -]?roast|roast(ed)?[ :-]*medium|roastlevel__medium",
        ),
    ]
    .into_iter()
    .map(|(r, name, s)| (r, name, compile(&format!(r"(?i)\b{name}\b")), compile(&format!("(?i){s}"))))
    .collect()
});

pub const VARIETALS: &[&str] = &[
    "Gesha",
    "Geisha",
    "Bourbon",
    "Pink Bourbon",
    "Red Bourbon",
    "Yellow Bourbon",
    "Typica",
    "Caturra",
    "Catuai",
    "Catuaí",
    "Pacamara",
    "Pacas",
    "SL28",
    "SL34",
    "Ruiru 11",
    "Batian",
    "Castillo",
    "Heirloom",
    "74110",
    "74112",
    "74158",
    "Wush Wush",
    "Sidra",
    "Maragogype",
    "Mundo Novo",
    "Villa Sarchi",
    "Java",
    "Catimor",
    "Sarchimor",
    "Parainema",
    "Obata",
    "Laurina",
    "Eugenioides",
    "Mokka",
    "Tabi",
];

fn varietal_alternatives() -> String {
    VARIETALS
        .iter()
        .map(|v| match *v {
            "SL28" => r"SL[- ]?28".to_string(),
            "SL34" => r"SL[- ]?34".to_string(),
            "Ruiru 11" => r"Ruiru[- ]?11".to_string(),
            v => escape(v),
        })
        .collect::<Vec<_>>()
        .join("|")
}

/// The body of `_VARIETAL.pattern` (without flags), reused by the variety check after a title's country.
pub(crate) static VARIETAL_PATTERN: LazyLock<String> = LazyLock::new(|| format!(r"\b({})\b", varietal_alternatives()));
static VARIETAL: Rx = LazyLock::new(|| compile(&format!("(?i){}", *VARIETAL_PATTERN)));
static SEP_RUN: Rx = LazyLock::new(|| compile(r"[\s-]"));
static VARIETAL_NAME: LazyLock<HashMap<String, &'static str>> =
    LazyLock::new(|| VARIETALS.iter().map(|v| (py::sub(&SEP_RUN, &v.to_lowercase(), ""), *v)).collect());

fn varietal_name(s: &str) -> String {
    let key = py::sub(&SEP_RUN, &s.to_lowercase(), "");
    VARIETAL_NAME.get(&key).map_or_else(|| py::title(s), |v| (*v).to_string())
}

fn alternation<'a>(words: impl Iterator<Item = &'a str>) -> String {
    words.map(escape).collect::<Vec<_>>().join("|")
}

pub(crate) static COUNTRY: Rx =
    LazyLock::new(|| compile(&format!(r"(?i)\b({})\b", alternation(COUNTRIES.iter().copied()))));

/// Demonyms and their countries, in the original's order.
pub const DEMONYMS: &[(&str, &str)] = &[
    ("kenyan", "Kenya"),
    ("ethiopian", "Ethiopia"),
    ("colombian", "Colombia"),
    ("guatemalan", "Guatemala"),
    ("rwandan", "Rwanda"),
    ("brazilian", "Brazil"),
    ("honduran", "Honduras"),
    ("peruvian", "Peru"),
    ("mexican", "Mexico"),
    ("burundian", "Burundi"),
    ("ugandan", "Uganda"),
    ("salvadoran", "El Salvador"),
    ("salvadorian", "El Salvador"),
    ("salvadorean", "El Salvador"),
    ("costa rican", "Costa Rica"),
    ("panamanian", "Panama"),
    ("nicaraguan", "Nicaragua"),
    ("indonesian", "Indonesia"),
    ("tanzanian", "Tanzania"),
    ("yemeni", "Yemen"),
    ("ecuadorian", "Ecuador"),
    ("bolivian", "Bolivia"),
    ("congolese", "Democratic Republic of the Congo"),
    ("sumatran", "Indonesia"),
    ("javanese", "Indonesia"),
    ("hawaiian", "United States"),
    ("papuan", "Papua New Guinea"),
];

pub(crate) static DEMONYM_PATTERN: LazyLock<String> =
    LazyLock::new(|| format!(r"\b({})\b", DEMONYMS.iter().map(|(d, _)| *d).collect::<Vec<_>>().join("|")));
pub(crate) static DEMONYM: Rx = LazyLock::new(|| compile(&format!("(?i){}", *DEMONYM_PATTERN)));

fn demonym_country(d: &str) -> Option<&'static str> {
    let key = d.to_lowercase();
    DEMONYMS.iter().find(|(k, _)| *k == key).map(|(_, c)| *c)
}

static MASL: Rx = LazyLock::new(|| {
    compile(r"(?i)(\d[\d,.]{2,5})\s*(?:[-–to]+\s*(\d[\d,.]{2,5}))?\s*(?:masl|m\.?a\.?s\.?l|meters|metres|m\b)")
});
static NOTES: Rx = LazyLock::new(|| {
    compile(
        r"(?i)(?:tasting notes?|flavor notes?|cup notes?|notes? of|we taste|tastes like|notes?)\s*[:\-–]\s*([^\n.]{3,160})",
    )
});

fn elevation(s: Option<&str>) -> Option<i32> {
    let s = s.filter(|s| !s.is_empty())?;
    let v: f64 = s.replace(',', "").parse().ok()?;
    let v = v.trunc();
    (300.0..=3000.0).contains(&v).then_some(v as i32)
}

static FILLER_LEAD: Rx = LazyLock::new(|| {
    compile(
        r"^(a|an|the|and|with|hints? of|notes? of|touch of|bit of|some|lots of|lingering|bright|sweet and|juicy and)\s+",
    )
});
static FILLER_TAIL: Rx =
    LazyLock::new(|| compile(r"\s+(notes?|taste|tastes|flavou?rs?|finish|aftertaste|undertones?|tones?|vibes?)$"));
static NOTE_SPLIT: Rx = LazyLock::new(|| compile(r",|\||/|•|·|;|\band\b|&|\+"));
static NOT_NOTE_CHARS: Rx = LazyLock::new(|| compile(r"[^a-z' -]"));

/// 'Blackberry, Milk Chocolate & a hint of lime notes' -> ['blackberry', 'milk chocolate', 'lime'].
pub fn split_notes(s: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for part in py::split(&NOTE_SPLIT, s) {
        let lowered = py::strip(part).to_lowercase();
        let mut n = py::sub(&NOT_NOTE_CHARS, &lowered, "").trim_matches([' ', '-', '\'']).to_string();
        for _ in 0..2 {
            n = py::sub(&FILLER_LEAD, &n, "");
        }
        let n = py::strip(&py::sub(&FILLER_TAIL, &n, "")).to_string();
        let chars = py::len(&n);
        if chars > 2 && chars <= 25 && n.split(py::is_space).filter(|w| !w.is_empty()).count() <= 3 && !out.contains(&n)
        {
            out.push(n);
        }
    }
    out.truncate(8);
    out
}

static TAG_KV: Rx = LazyLock::new(|| compile(r"^\s*([A-Za-z _-]{2,20}?)\s*(?:__|:)\s*(.+)"));
static NOT_LOWER: Rx = LazyLock::new(|| compile(r"[^a-z]"));

/// Structured tags like 'origin:Panama', 'roastlevel__light-roast', 'process: Natural', keyed by the letters of
/// their name.
pub fn tag_values(tags: &[String]) -> Vec<(String, Vec<String>)> {
    let mut kv: Vec<(String, Vec<String>)> = Vec::new();
    for t in tags {
        if let Some(c) = caps(&TAG_KV, t) {
            let key = py::sub(&NOT_LOWER, &c[1].to_lowercase(), "");
            let value = py::strip(&c[2].replace('-', " ")).to_string();
            match kv.iter_mut().find(|(k, _)| *k == key) {
                Some((_, vs)) => vs.push(value),
                None => kv.push((key, vec![value])),
            }
        }
    }
    kv
}

fn first(kv: &[(String, Vec<String>)], keys: &[&str]) -> String {
    keys.iter()
        .flat_map(|k| kv.iter().filter(move |(key, _)| key == k).flat_map(|(_, v)| v.iter().map(String::as_str)))
        .collect::<Vec<_>>()
        .join(" ")
}

static JAVA_ORIGIN: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b((west|east|central) java|java (estate|sunda|preanger|ijen|frinsa|kayumas|blawan|jampit|taman|garut|halu|island|arabica)|indonesia)\b",
    )
});
static JAVA: Rx = LazyLock::new(|| compile(r"(?i)\bjava\b"));
static MOCHA_JAVA: Rx = LazyLock::new(|| compile(r"(?i)\bmo[ck]h?a[- ]java\b"));
static NO_ORIGIN: Rx =
    LazyLock::new(|| compile(r"(?i)\b(random|mystery|surprise|roaster'?s pick|roaster'?s choice)\b"));
static FALSE_PLACES: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(?:(?:las|los|de)\s+(flores)|new\s+(mexico)|(brazil)\s+nuts?|(?:variedad|var\.?|variety|varietal|cultivar)\s+(colombia)|(colombia)\s+(?:variet(?:y|al|ies)|cultivar))\b",
    )
});

fn blank(s: &str) -> String {
    " ".repeat(py::len(s))
}

/// Blank out (keeping character offsets) "java" unless the text names a Javanese place, and the names in
/// FALSE_PLACES.
fn strip_false_places(text: &str) -> String {
    let text = if hit(&JAVA_ORIGIN, text) { text.to_string() } else { py::sub_with(&JAVA, text, |c| blank(&c[0])) };
    py::sub_with(&FALSE_PLACES, &text, |c| {
        let whole = c.get(0).expect("match");
        let g = (1..6).find_map(|i| c.get(i)).expect("one group matches");
        let (s, e) = (g.start() - whole.start(), g.end() - whole.start());
        let m = whole.as_str();
        format!("{}{}{}", &m[..s], blank(&m[s..e]), &m[e..])
    })
}

fn dedup(found: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for f in found {
        if !out.contains(&f) {
            out.push(f);
        }
    }
    out
}

/// The countries a text names, in order (its first demonym if it names none).
fn countries(text: &str) -> Vec<String> {
    let text = strip_false_places(text);
    let mut found: Vec<String> = find_iter(&COUNTRY, &text).map(|m| canonical_country(m.as_str())).collect();
    if found.is_empty() {
        if let Some(m) = find(&DEMONYM, &text) {
            found.extend(demonym_country(m.as_str()).map(String::from));
        }
    }
    dedup(found)
}

fn country(text: &str) -> Option<String> {
    countries(text).into_iter().next()
}

static REGION_NAMES: LazyLock<String> = LazyLock::new(|| {
    let mut names: Vec<&str> = REGIONS.iter().map(|(r, _)| *r).collect();
    names.sort_by_key(|r| std::cmp::Reverse(py::len(r)));
    format!(r"\b({})\b", alternation(names.into_iter()))
});
// What may not follow a region: Antigua and Barbuda grows no coffee to speak of; Santa Barbara, California is a
// roaster's home.
const NOT_AFTER_REGION: &str = r"\s*(?:and|&)\s+barbuda|,?\s+(?:ca|california)\b";
static REGION_PATTERN: LazyLock<String> = LazyLock::new(|| format!("{}(?!{NOT_AFTER_REGION})", *REGION_NAMES));
// The original's `_REGION` is the names followed by a negative look-ahead, which keeps the whole pattern on the
// backtracking engine. The same matches come from the names alone (a linear-time pattern) with the look-ahead
// checked once at each match's end: no region name holds another at a word boundary, so a rejected candidate never
// hides a shorter region at the same place.
static REGION_ONLY: Rx = LazyLock::new(|| compile(&format!("(?i){}", *REGION_NAMES)));
static REGION_REJECT: Rx = LazyLock::new(|| compile(&format!("(?i){NOT_AFTER_REGION}")));

fn region_matches(text: &str) -> impl Iterator<Item = py::Match<'_>> {
    find_iter(&REGION_ONLY, text).filter(move |m| !match_at(&REGION_REJECT, text, m.end()))
}
static FARM_NAME: Rx =
    LazyLock::new(|| compile(r"(?i)\b(?:finca|hacienda|fazenda|s[ií]tio|beneficio|estate|farm)\s+$"));
static LABEL_FIELD: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(?:origins?|country(?: of origin)?|region|location)\s*[:|\-–]\s*(.{1,100}?)(?=\n|\.\s|;|\s[A-Z][\w ]{1,20}:|$)",
    )
});
static REGION_COMMA: Rx = LazyLock::new(|| compile(&format!(r"(?i){},\s*$", *REGION_PATTERN)));
static PLACE_COMMA: Rx =
    LazyLock::new(|| compile(r"\b(?:in|at|from)\s+([A-Z][\w'’.-]*(?:\s+(?:de\s+|del\s+)?[A-Z][\w'’.-]*){0,3}),\s*$"));
static LIST_GOES_ON: Rx = LazyLock::new(|| compile(r"(?i)\s*(?:,|&|\band\b)"));
static VARIETY_NEXT: Rx = LazyLock::new(|| {
    compile(&format!(r"(?i)^[\s-]*(?:{}|\bvariet(?:y|al)\b|\bcultivar\b|\blandrace\b)", *VARIETAL_PATTERN))
});

/// Countries and demonyms in `text`, as countries, in order of where they start.
fn named(text: &str) -> Vec<String> {
    // `\b(...)\b` patterns: group 1 is the whole match.
    let mut found: Vec<(usize, String)> =
        find_iter(&COUNTRY, text).map(|m| (m.start(), canonical_country(m.as_str()))).collect();
    found.extend(find_iter(&DEMONYM, text).filter_map(|m| Some((m.start(), demonym_country(m.as_str())?.to_string()))));
    found.sort();
    found.into_iter().map(|(_, c)| c).collect()
}

/// Countries the description gives as its origin, as opposed to mentioning them.
fn stated_origins(body: &str) -> Vec<String> {
    let text = strip_false_places(body);
    let mut out: Vec<String> = caps_iter(&LABEL_FIELD, &text).flat_map(|m| named(&m[1])).collect();
    for g in find_iter(&COUNTRY, &text) {
        let country = canonical_country(g.as_str());
        let window = &text[py::back(&text, g.start(), 80)..g.start()];
        let before = window.rsplit('\n').next().unwrap_or(window);
        let region = caps(&REGION_COMMA, before);
        let place = caps(&PLACE_COMMA, before);
        let in_list = match_at(&LIST_GOES_ON, &text, g.end());
        let region_ok =
            region.as_ref().and_then(|r| region_country(&r[1].to_lowercase())).is_some_and(|c| c == country);
        let place_ok = place.as_ref().is_some_and(|p| named(&p[1]).is_empty()) && !in_list;
        if region_ok || place_ok {
            out.push(country);
        }
    }
    dedup(out)
}

/// Countries of the one-country growing regions a text names, leaving out farms named after one.
fn regions(text: &str) -> Vec<String> {
    // The region is the whole match (the pattern's look-ahead is zero-width).
    dedup(region_matches(text).filter_map(|g| {
        let before = &text[py::back(text, g.start(), 20)..g.start()];
        if hit(&FARM_NAME, before) {
            return None;
        }
        region_country(&g.as_str().to_lowercase()).map(String::from)
    }))
}

/// Whether every mention of `country` in the title is part of a variety's name ("Kenya SL-28").
fn title_is_variety(title: &str, country: &str) -> bool {
    let text = strip_false_places(title);
    let mut ends = Vec::new();
    for m in find_iter(&COUNTRY, &text) {
        if canonical_country(m.as_str()) == country {
            ends.push(m.end());
        }
    }
    for m in find_iter(&DEMONYM, &text) {
        if demonym_country(m.as_str()) == Some(country) {
            ends.push(m.end());
        }
    }
    !ends.is_empty() && ends.iter().all(|&e| hit(&VARIETY_NEXT, &text[e..]))
}

fn one(found: &[String]) -> Option<String> {
    (found.len() == 1).then(|| found[0].clone())
}

fn subset(a: &[String], b: &[String]) -> bool {
    a.iter().all(|x| b.contains(x))
}

/// Where the coffee grew, or None when the listing doesn't say clearly (see the original for the order of rules).
pub fn origin_country(title: &str, in_title: &[String], body: &str, tag_region: &str) -> Option<String> {
    let stated = stated_origins(body);
    let regs = dedup(regions(title).into_iter().chain(regions(tag_region)).chain(regions(body)));
    if let Some(c) = in_title.first() {
        let others = stated.iter().chain(regs.iter()).any(|x| x != c);
        if title_is_variety(title, c) && others {
            return None;
        }
        return Some(c.clone());
    }
    if !stated.is_empty() {
        return one(&stated);
    }
    let top = countries(py::prefix(body, 1500));
    if !top.is_empty() {
        return if subset(&regs, &top) { one(&top) } else { None };
    }
    if !countries(body).is_empty() {
        return None;
    }
    one(&regs)
}

fn process(text: &str) -> Option<Process> {
    PROCESS.iter().find(|(_, re)| hit(re, text)).map(|(p, _)| *p)
}

static LABELLED_PROCESS: Rx = LazyLock::new(|| compile(r"(?i)process(?:ing)?\s*[:\-–]\s*([^\n]{2,40})"));
static DECAF: Rx = LazyLock::new(|| compile(r"(?i)\bdecaf"));
static BLEND: Rx = LazyLock::new(|| compile(r"(?i)\bblend\b"));

/// Cheap, deterministic extraction from structured tags, title, then labelled body text.
pub fn rules(item: &CatalogItem) -> Enrichment {
    let kv = tag_values(&item.tags);
    let tags = item.tags.join(" ");
    let body = py::prefix(&item.body_text, 4000);
    let mut e = Enrichment { body_hash: item.body_hash.clone(), ..Default::default() };

    let origin_tag = first(&kv, &["origin", "country", "region"]);
    let in_title = countries(&item.title);
    let no_origin = in_title.len() > 1 || hit(&NO_ORIGIN, &item.title);
    e.origin_country = country(&origin_tag).or_else(|| {
        if no_origin {
            None
        } else {
            origin_country(&item.title, &in_title, body, &origin_tag)
        }
    });
    e.process = process(&first(&kv, &["process", "processing"]))
        .or_else(|| process(&item.title))
        .or_else(|| caps(&LABELLED_PROCESS, body).and_then(|c| process(&c[1])));
    let roast_text = first(&kv, &["roast", "roastlevel", "roastprofile"]);
    let roast_haystack = format!("{} {}\n{}", item.title, tags, body);
    e.roast_level = ROAST
        .iter()
        .find(|(_, _, word, pat)| hit(word, &roast_text) || hit(pat, &roast_haystack))
        .map(|(r, _, _, _)| *r);
    let varietal_text = format!("{} {} {}", item.title, first(&kv, &["variety", "varietal"]), body);
    let names: BTreeSet<String> = find_iter(&VARIETAL, &varietal_text).map(|v| varietal_name(v.as_str())).collect();
    e.varietals = names.into_iter().take(6).collect();
    if let Some(m) = caps(&MASL, body) {
        let lo = m.get(1).map(|g| g.as_str());
        e.elevation_masl_min = elevation(lo);
        e.elevation_masl_max = elevation(m.get(2).map(|g| g.as_str()).or(lo));
    }
    let notes = first(&kv, &["notes", "note", "flavor", "flavors", "flavornotes", "tastingnotes", "tasting"]);
    if !notes.is_empty() {
        e.tasting_notes = split_notes(&if notes.contains(',') { notes } else { notes.replace(' ', ",") });
    } else if let Some(m) = caps(&NOTES, body) {
        e.tasting_notes = split_notes(&m[1]);
    }
    let head = format!("{} {}", item.title, tags);
    e.is_decaf = Some(hit(&DECAF, &head) || first(&kv, &["caffeine"]).to_lowercase().contains("decaf"));
    let origin_kind = first(&kv, &["origin", "type"]).to_lowercase();
    let is_blend = hit(&BLEND, &item.title) || hit(&MOCHA_JAVA, &item.title) || origin_kind.contains("blend");
    e.is_blend = Some(is_blend);
    if is_blend && !origin_kind.contains("single") && in_title.is_empty() {
        e.origin_country = None;
    }
    e
}

/// Whether the rules left something an LLM would be asked to fill in.
pub fn needs_llm(e: &Enrichment) -> bool {
    !(e.origin_country.is_some() || e.is_blend == Some(true)) || e.process.is_none() || e.tasting_notes.is_empty()
}

static PROCESS_HINT: Rx = LazyLock::new(|| {
    compile(
        r"(?i)wash|natural|honey|anaerob|ferment|pulp|dried|drying|process|macerat|hull|giling|semi[- ]?wash|monsoon|carbonic|lavado|miel|mucilage|cherr(?:y|ies)\s+(?:were|are|is)|raised\s+bed|patio",
    )
});
static DECAF_TEXT: Rx = LazyLock::new(|| {
    compile(
        r"(?i)\b(?:(?:swiss|mountain|mtn\.?)\s+water(?:[®™\s]+(?:decaf\w*\s+)?process\w*)?|water[- ]process\w*|sugar[- ]?cane(?:\s+(?:e\.?a\.?|ethyl[- ]acetate|decaf\w*))?(?:\s+process\w*)?|co2(?:\s+process\w*)?|ethyl[- ]acetate(?:\s+process\w*)?|e\.?a\.?(?:\s+process\w*)\b|natural(?:ly)?\s+decaf\w*(?:\s+process\w*)?|decaf\w*\s+process\w*)",
    )
});

/// Whether an LLM should read this coffee ahead of the rest of the queue: a single origin whose process the rules
/// left empty, and whose text has a word that suggests it states one.
pub fn process_first(item: &CatalogItem, e: &Enrichment) -> bool {
    if e.process.is_some() || e.is_blend == Some(true) {
        return false;
    }
    let text = format!("{} {} {}", item.title, item.tags.join(" "), py::prefix(&item.body_text, 4000));
    hit(&PROCESS_HINT, &py::sub(&DECAF_TEXT, &text, " "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::Platform;

    fn item(title: &str, tags: &[&str], body: &str) -> CatalogItem {
        CatalogItem {
            roaster_id: "r.com".into(),
            product_id: "1".into(),
            handle: "h".into(),
            url: "https://r.com/products/h".into(),
            title: title.into(),
            platform: Platform::Shopify,
            vendor: String::new(),
            product_type: String::new(),
            tags: tags.iter().map(|t| t.to_string()).collect(),
            image: None,
            variants: vec![],
            body_hash: String::new(),
            published_at: None,
            payload_hash: String::new(),
            body_text: body.into(),
        }
        .normalized()
    }

    #[test]
    fn region_shortcut_matches_lookahead() {
        let full = compile(&format!("(?i){}", *REGION_PATTERN));
        for t in ["Antigua and Barbuda", "Santa Barbara, CA roasted", "Huila, Colombia", "antigua & barbuda x Antigua"]
        {
            let a: Vec<_> = find_iter(&full, t).map(|m| (m.start(), m.end())).collect();
            let b: Vec<_> = region_matches(t).map(|m| (m.start(), m.end())).collect();
            assert_eq!(a, b, "{t}");
        }
    }

    #[test]
    fn notes() {
        assert_eq!(
            split_notes("Blackberry, Milk Chocolate & a hint of lime notes"),
            vec!["blackberry", "milk chocolate", "lime"]
        );
    }

    #[test]
    fn origin_from_title_region_and_label() {
        assert_eq!(rules(&item("Ethiopia Guji", &[], "")).origin_country.as_deref(), Some("Ethiopia"));
        assert_eq!(
            rules(&item("Finca Lot 7", &[], "Grown in Marcala, Honduras.")).origin_country.as_deref(),
            Some("Honduras")
        );
        assert_eq!(rules(&item("House Blend", &[], "Origin: Brazil")).origin_country, None);
        assert_eq!(rules(&item("Mystery Coffee", &[], "Kenya")).origin_country, None);
        assert_eq!(rules(&item("Java Chip", &[], "")).origin_country, None);
        assert_eq!(rules(&item("Kenya SL-28", &[], "Origin: Ethiopia")).origin_country, None);
        assert_eq!(rules(&item("Lot 3", &["origin:Panama"], "")).origin_country.as_deref(), Some("Panama"));
    }

    #[test]
    fn process_roast_varietal_elevation() {
        let e = rules(&item(
            "Colombia Pink Bourbon Natural",
            &["roastlevel__light-roast"],
            "Grown at 1,800-2,000 masl. Tasting notes: plum, cacao",
        ));
        assert_eq!(e.process, Some(Process::Natural));
        assert_eq!(e.roast_level, Some(RoastLevel::Light));
        assert_eq!(e.varietals, vec!["Pink Bourbon"]);
        assert_eq!((e.elevation_masl_min, e.elevation_masl_max), (Some(1800), Some(2000)));
        assert_eq!(e.tasting_notes, vec!["plum", "cacao"]);
        assert!(!needs_llm(&e));
    }

    #[test]
    fn decaf_process_is_not_a_hint() {
        let i = item("Decaf Colombia", &[], "Swiss Water Process decaf.");
        let e = rules(&i);
        assert_eq!(e.is_decaf, Some(true));
        assert!(!process_first(&i, &e));
    }
}
