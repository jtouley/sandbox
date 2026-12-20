//! robots.txt for us (RFC 9309), as http.py's RobotsRules reads it: the groups naming `RegistryCoffeeBot`
//! combined (else the `*` groups), plus any naming the old token `coffee-data`; longest match decides, allow on a
//! tie, `*` and `$` wildcards, Crawl-delay honoured up to [`MAX_CRAWL_DELAY`].

use percent_encoding::percent_decode_str;

/// The product token we send, then the old one, whose groups apply too.
pub const ROBOTS_TOKENS: [&str; 2] = ["RegistryCoffeeBot", "coffee-data"];
/// The longest Crawl-delay honoured, in seconds; a longer (or unreadable) one gets this.
pub const MAX_CRAWL_DELAY: f64 = 60.0;
/// The most of a robots.txt body read.
pub const ROBOTS_BODY_MAX_BYTES: usize = 500 * 1024;

#[derive(Debug, Default)]
struct Group {
    agents: Vec<String>,
    rules: Vec<(bool, String)>,
    delays: Vec<String>,
}

fn groups(lines: &[&str]) -> Vec<Group> {
    let mut out: Vec<Group> = Vec::new();
    let mut in_rules = false;
    for (n, raw) in lines.iter().enumerate() {
        let raw = if n == 0 { raw.trim_start_matches('\u{feff}') } else { raw };
        let line = raw.split('#').next().unwrap_or("").trim();
        let Some((key, value)) = line.split_once(':') else { continue };
        let (key, value) = (key.trim().to_lowercase(), value.trim());
        match key.as_str() {
            "user-agent" => {
                if out.is_empty() || in_rules {
                    out.push(Group::default());
                    in_rules = false;
                }
                out.last_mut().expect("a group").agents.push(value.to_string());
            }
            "allow" | "disallow" | "crawl-delay" | "request-rate" if !out.is_empty() => {
                in_rules = true;
                let g = out.last_mut().expect("a group");
                match key.as_str() {
                    "crawl-delay" => g.delays.push(value.to_string()),
                    "request-rate" => {}
                    k => g.rules.push((k == "allow", value.to_string())),
                }
            }
            _ => {}
        }
    }
    out
}

/// A user-agent line names this product token: the whole token, case-insensitively, optionally followed by a
/// version (`/1.0`) or a space. `RegistryCoffeeBot2` is another crawler's.
fn names(agent: &str, token: &str) -> bool {
    let a = agent.trim();
    if a.len() < token.len() || !a.is_char_boundary(token.len()) || !a[..token.len()].eq_ignore_ascii_case(token) {
        return false;
    }
    let rest = &a[token.len()..];
    rest.is_empty() || rest.starts_with('/') || rest.starts_with(char::is_whitespace)
}

/// `quote(unquote(path), safe="/?#[]@!$&'()*+,;=:~")`: percent-encoding normalised for comparison.
fn normalize(path: &str) -> String {
    let decoded = percent_decode_str(path).decode_utf8_lossy();
    let mut out = String::with_capacity(decoded.len());
    for b in decoded.as_bytes() {
        let c = *b as char;
        if c.is_ascii_alphanumeric() || "_.-~/?#[]@!$&'()*+,;=:".contains(c) {
            out.push(c);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[derive(Debug)]
struct Rule {
    allow: bool,
    len: usize,
    parts: Vec<String>,
    anchored: bool,
}

impl Rule {
    fn new(allow: bool, value: &str) -> Option<Rule> {
        if value.is_empty() {
            return None;
        }
        let (body, anchored) = match value.strip_suffix('$') {
            Some(b) => (b, true),
            None => (value, false),
        };
        let parts: Vec<String> = body.split('*').map(normalize).collect();
        let len = parts.iter().map(|p| p.chars().count()).sum::<usize>() + parts.len() - 1 + usize::from(anchored);
        Some(Rule { allow, len, parts, anchored })
    }

    /// Matches from the start, without backtracking: each literal run taken at its leftmost place.
    fn matches(&self, target: &str) -> bool {
        let (first, rest) = self.parts.split_first().expect("at least one part");
        if rest.is_empty() {
            return if self.anchored { target == first } else { target.starts_with(first.as_str()) };
        }
        if !target.starts_with(first.as_str()) {
            return false;
        }
        let mut pos = first.len();
        let (middle, last) = if self.anchored { (&rest[..rest.len() - 1], rest.last()) } else { (rest, None) };
        for part in middle {
            match target[pos..].find(part.as_str()) {
                Some(found) => pos += found + part.len(),
                None => return false,
            }
        }
        match last {
            None => true,
            Some(last) => target.len() >= pos + last.len() && target.ends_with(last.as_str()),
        }
    }
}

/// The path and query a URL's rules match, normalised ("/" for an empty path).
fn target(url: &str) -> String {
    let after = url.split_once("://").map_or(url, |(_, r)| r);
    let rest = after.find(['/', '?', '#']).map_or("", |i| &after[i..]);
    let rest = rest.split('#').next().unwrap_or("");
    let (path, query) = match rest.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (rest, None),
    };
    let path = if path.is_empty() { "/" } else { path };
    match query {
        Some(q) if !q.is_empty() => normalize(&format!("{path}?{q}")),
        _ => normalize(path),
    }
}

fn verdict(rules: &[Rule], target: &str) -> bool {
    let mut best: Option<&Rule> = None;
    for r in rules.iter().filter(|r| r.matches(target)) {
        if best.is_none_or(|b| (r.len, r.allow) > (b.len, b.allow)) {
            best = Some(r);
        }
    }
    best.is_none_or(|b| b.allow)
}

/// A Crawl-delay's leading number, in seconds; infinite when none parses, so the cap applies.
fn delay_seconds(value: &str) -> f64 {
    let v = value.trim_start();
    let bytes = v.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    let int_digits = i;
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if int_digits == 0 && i <= 1 {
        return f64::INFINITY;
    }
    let mut end = i;
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let mut j = i + 1;
        if j < bytes.len() && (bytes[j] == b'+' || bytes[j] == b'-') {
            j += 1;
        }
        let k = j;
        while j < bytes.len() && bytes[j].is_ascii_digit() {
            j += 1;
        }
        if j > k {
            end = j;
        }
    }
    v[..end].parse().unwrap_or(f64::INFINITY)
}

#[derive(Debug)]
pub struct RobotsRules {
    disallow_all: bool,
    pub refused_with: Option<u16>,
    rule_sets: Vec<Vec<Rule>>,
    /// The longest Crawl-delay the applicable groups ask, in seconds (infinite when one doesn't parse).
    pub crawl_delay: Option<f64>,
}

impl RobotsRules {
    pub fn parse(body: &str) -> Self {
        let lines = coffee_core::py::splitlines(body);
        let gs = groups(&lines);
        let named = |t: &str| gs.iter().filter(|g| g.agents.iter().any(|a| names(a, t))).collect::<Vec<_>>();
        let (current, old) = (named(ROBOTS_TOKENS[0]), named(ROBOTS_TOKENS[1]));
        let first = if current.is_empty() {
            gs.iter().filter(|g| g.agents.iter().any(|a| a == "*")).collect()
        } else {
            current
        };
        let mut selected = vec![first];
        if !old.is_empty() {
            selected.push(old);
        }
        let rule_sets = selected
            .iter()
            .map(|gs| gs.iter().flat_map(|g| g.rules.iter().filter_map(|(a, v)| Rule::new(*a, v))).collect())
            .collect();
        let crawl_delay = selected
            .iter()
            .flat_map(|gs| gs.iter().flat_map(|g| g.delays.iter().map(|d| delay_seconds(d))))
            .fold(None, |m: Option<f64>, d| Some(m.map_or(d, |m| m.max(d))));
        RobotsRules { disallow_all: false, refused_with: None, rule_sets, crawl_delay }
    }

    pub fn refused(status: u16) -> Self {
        RobotsRules { disallow_all: true, refused_with: Some(status), rule_sets: vec![], crawl_delay: None }
    }

    pub fn can_fetch(&self, url: &str) -> bool {
        if self.disallow_all {
            return false;
        }
        let t = target(url);
        t == "/robots.txt" || self.rule_sets.iter().all(|rules| verdict(rules, &t))
    }

    /// The spacing the Crawl-delay asks for, capped at [`MAX_CRAWL_DELAY`].
    pub fn applied_delay(&self) -> Option<f64> {
        self.crawl_delay.map(|d| d.min(MAX_CRAWL_DELAY))
    }
}

/// What a robots.txt answer means.
#[derive(Debug)]
pub enum RobotsAnswer {
    /// Rules to follow (a 2xx body, or a 401/403 that disallows everything).
    Rules(RobotsRules),
    /// No robots.txt (any other 4xx but a block): no restrictions.
    NoRules,
    /// A 5xx, a block (429, 430, 503) or a challenge: no answer, so nothing on the host is fetched.
    Unavailable,
}

pub fn robots_answer(status: u16, challenge: bool, body: &str) -> RobotsAnswer {
    if challenge {
        return RobotsAnswer::Unavailable;
    }
    match status {
        200..=299 => RobotsAnswer::Rules(RobotsRules::parse(body)),
        401 | 403 => RobotsAnswer::Rules(RobotsRules::refused(status)),
        429 | 430 | 503 => RobotsAnswer::Unavailable,
        400..=499 => RobotsAnswer::NoRules,
        _ => RobotsAnswer::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_for_our_tokens() {
        let r = RobotsRules::parse(
            "User-agent: *\nDisallow: /\n\nUser-agent: RegistryCoffeeBot/1.0\nAllow: /products.json\nDisallow: /\
             admin\nCrawl-delay: 5\n\nUser-agent: coffee-data\nDisallow: /wp-json/private\n",
        );
        assert!(r.can_fetch("https://r.com/products.json?limit=250&page=1"));
        assert!(r.can_fetch("https://r.com/collections"));
        assert!(!r.can_fetch("https://r.com/admin/x"));
        assert!(!r.can_fetch("https://r.com/wp-json/private/1"));
        assert_eq!(r.applied_delay(), Some(5.0));
        // RegistryCoffeeBot2 is another crawler: the `*` group applies
        let other = RobotsRules::parse("User-agent: RegistryCoffeeBot2\nAllow: /\nUser-agent: *\nDisallow: /\n");
        assert!(!other.can_fetch("https://r.com/products.json"));
        assert!(other.can_fetch("https://r.com/robots.txt"));
    }

    #[test]
    fn longest_match_wildcards_and_ties() {
        let r = RobotsRules::parse("User-agent: *\nDisallow: /*.json$\nAllow: /products.json$\nDisallow: /a*b*c\n");
        assert!(r.can_fetch("https://r.com/products.json"));
        assert!(!r.can_fetch("https://r.com/x.json"));
        assert!(r.can_fetch("https://r.com/x.json?x=1"));
        assert!(!r.can_fetch("https://r.com/a-b-c-d"));
        let tie = RobotsRules::parse("User-agent: *\nDisallow: /p\nAllow: /p\n");
        assert!(tie.can_fetch("https://r.com/p"));
        let enc = RobotsRules::parse("User-agent: *\nDisallow: /caf%C3%A9\n");
        assert!(!enc.can_fetch("https://r.com/café"));
        // a hostile pattern doesn't backtrack
        let hostile = RobotsRules::parse(&format!("User-agent: *\nDisallow: /{}X\n", "*a".repeat(40)));
        assert!(hostile.can_fetch(&format!("https://r.com/{}", "a".repeat(5000))));
    }

    #[test]
    fn delays_and_answers() {
        assert_eq!(delay_seconds("10s"), 10.0);
        assert_eq!(delay_seconds(".5"), 0.5);
        assert_eq!(delay_seconds("1e3"), 1000.0);
        assert!(delay_seconds("ten").is_infinite());
        assert!(delay_seconds("-5").is_infinite());
        let r = RobotsRules::parse("User-agent: *\nCrawl-delay: ten\n");
        assert_eq!(r.applied_delay(), Some(MAX_CRAWL_DELAY));
        assert!(matches!(robots_answer(404, false, ""), RobotsAnswer::NoRules));
        assert!(matches!(robots_answer(429, false, ""), RobotsAnswer::Unavailable));
        assert!(matches!(robots_answer(200, true, ""), RobotsAnswer::Unavailable));
        assert!(matches!(robots_answer(500, false, ""), RobotsAnswer::Unavailable));
        let RobotsAnswer::Rules(r) = robots_answer(403, false, "") else { panic!("rules") };
        assert!(!r.can_fetch("https://r.com/products.json"));
        let RobotsAnswer::Rules(empty) = robots_answer(204, false, "") else { panic!("rules") };
        assert!(empty.can_fetch("https://r.com/anything"));
    }
}
