//! robots.txt as the original reads it: Python's urllib.robotparser of the interpreter it runs on (CPython
//! 3.13.18 here, whose parser follows RFC 9309): groups by user agent (an exact name first, then a name the
//! agent contains, then `*`; repeated groups merge), the longest matching rule wins and an Allow wins a tie,
//! `*` and a final `$` in a rule are patterns, an empty Disallow allows everything, and /robots.txt itself is
//! always allowed. A 401 or 403 disallows everything; another 4xx allows everything.

use std::collections::BTreeMap;

pub const ROBOTS_AGENT: &str = "health-data-registry";

#[derive(Debug, Clone, Default)]
struct Rule {
    path: String,
    fullmatch: bool,
    allow: bool,
}

impl Rule {
    fn new(path: &str, allow: bool) -> Option<Rule> {
        let allow = allow || path.is_empty();
        let mut p = collapse(path, '*', &['*']);
        p = collapse(&p, '$', &['$', '*']);
        let p = normalize_pattern(&p);
        let fullmatch = p.ends_with('$');
        let p = p.trim_end_matches('$').to_string();
        if p.contains('$') {
            return None;
        }
        Some(Rule {
            path: p,
            fullmatch,
            allow,
        })
    }

    /// The match length plus one, or 0 when the rule does not apply.
    fn applies_to(&self, name: &str) -> usize {
        if self.path.contains('*') {
            return glob(&self.path, name, self.fullmatch).map_or(0, |end| end + 1);
        }
        if self.fullmatch {
            if name == self.path {
                return self.path.len() + 1;
            }
        } else if name.starts_with(self.path.as_str()) {
            return self.path.len() + 1;
        }
        0
    }
}

/// `re.sub(r'[c][set]+', c, s)`: a run of `c` followed by characters of `set` becomes one `c`.
fn collapse(s: &str, c: char, set: &[char]) -> String {
    let chars: Vec<char> = s.chars().collect();
    let mut out = String::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == c {
            let mut j = i + 1;
            while j < chars.len() && set.contains(&chars[j]) {
                j += 1;
            }
            out.push(c);
            i = j;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// translate_pattern's regex, matched from the start: the end of the match, as `re.match(...).end()`.
/// Segments between `*` are matched lazily and atomically, the last `*` is greedy, as the translation does.
fn glob(pattern: &str, name: &str, fullmatch: bool) -> Option<usize> {
    let parts: Vec<&str> = pattern.split('*').collect();
    if !name.starts_with(parts[0]) {
        return None;
    }
    let mut pos = parts[0].len();
    let n = parts.len();
    for part in &parts[1..n - 1] {
        let found = name[pos..].find(part)?;
        pos += found + part.len();
    }
    let last = parts[n - 1];
    // `.*last`, greedy: the last place `last` occurs after pos (at the end when fullmatch).
    if fullmatch {
        return (name.len() >= pos + last.len() && name.ends_with(last)).then_some(name.len());
    }
    if last.is_empty() {
        return Some(name.len());
    }
    name[pos..].rfind(last).map(|i| pos + i + last.len())
}

#[derive(Debug, Clone, Default)]
struct Entry {
    agents: Vec<String>,
    rules: Vec<Rule>,
    delay: Option<f64>,
}

impl Entry {
    fn applies_to(&self, agent: &str) -> bool {
        let agent = agent.split('/').next().unwrap_or("").to_lowercase();
        self.agents
            .iter()
            .any(|a| a != "*" && agent.contains(&a.to_lowercase()))
    }
    fn allowance(&self, name: &str) -> bool {
        let mut best = 0usize;
        let mut allow = true;
        for r in &self.rules {
            let m = r.applies_to(name);
            if m > 0 {
                if m > best || best == 0 {
                    best = m;
                    allow = r.allow;
                } else if m == best && !allow {
                    allow = r.allow;
                }
            }
        }
        allow
    }
}

#[derive(Debug, Clone, Default)]
pub struct Robots {
    groups: BTreeMap<String, Entry>,
    order: Vec<String>,
    pub disallow_all: bool,
    pub allow_all: bool,
}

fn hexval(b: u8) -> Option<u8> {
    (b as char).to_digit(16).map(|d| d as u8)
}

fn unquote(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let (Some(h), Some(l)) = (hexval(b[i + 1]), hexval(b[i + 2])) {
                out.push(h * 16 + l);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

/// urllib.parse.quote(safe="/") over bytes.
fn quote(b: &[u8]) -> String {
    let mut out = String::new();
    for &c in b {
        if c.is_ascii_alphanumeric() || b"_.-~/".contains(&c) {
            out.push(c as char);
        } else {
            out.push_str(&format!("%{c:02X}"));
        }
    }
    out
}

fn normalize(s: &str) -> String {
    quote(&unquote(s))
}

/// Normalise each run of characters not in `keep` (re.sub(r'[^keep]+', normalize, s)).
fn normalize_runs(s: &str, keep: &[char]) -> String {
    let mut out = String::new();
    let mut run = String::new();
    for c in s.chars() {
        if keep.contains(&c) {
            if !run.is_empty() {
                out.push_str(&normalize(&run));
                run.clear();
            }
            out.push(c);
        } else {
            run.push(c);
        }
    }
    if !run.is_empty() {
        out.push_str(&normalize(&run));
    }
    out
}

fn normalize_pattern(p: &str) -> String {
    match p.split_once('?') {
        Some((path, query)) => format!(
            "{}?{}",
            normalize_runs(path, &['*', '$']),
            normalize_runs(query, &['=', '&', '*', '$'])
        ),
        None => normalize_runs(p, &['*', '$']),
    }
}

fn normalize_uri(p: &str) -> String {
    match p.split_once('?') {
        Some((path, query)) => {
            format!("{}?{}", normalize(path), normalize_runs(query, &['=', '&']))
        }
        None => normalize(p),
    }
}

impl Robots {
    pub fn from_status(status: u16, body: &str) -> Robots {
        match status {
            401 | 403 => Robots {
                disallow_all: true,
                ..Default::default()
            },
            400..=499 => Robots {
                allow_all: true,
                ..Default::default()
            },
            _ => Robots::parse(body),
        }
    }

    fn add(&mut self, e: Entry) {
        for a in &e.agents {
            let key = a.to_lowercase();
            match self.groups.get(&key) {
                None => {
                    self.order.push(key.clone());
                    self.groups.insert(key, e.clone());
                }
                Some(e1) => {
                    let merged = Entry {
                        agents: e1
                            .agents
                            .iter()
                            .filter(|x| e.agents.contains(x))
                            .cloned()
                            .collect(),
                        rules: e1.rules.iter().chain(&e.rules).cloned().collect(),
                        delay: e.delay.or(e1.delay),
                    };
                    self.groups.insert(key, merged);
                }
            }
        }
    }

    pub fn parse(text: &str) -> Robots {
        let mut r = Robots::default();
        let mut state = 0;
        let mut entry = Entry::default();
        for raw in text.lines() {
            let line = raw.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let key = k.trim().to_lowercase();
            let val = v.trim();
            match key.as_str() {
                "user-agent" => {
                    if state == 2 {
                        r.add(std::mem::take(&mut entry));
                    }
                    entry.agents.push(val.to_string());
                    state = 1;
                }
                "disallow" | "allow" if state != 0 => {
                    state = 2;
                    if let Some(rule) = Rule::new(val, key == "allow") {
                        entry.rules.push(rule);
                    }
                }
                "crawl-delay" if state != 0 => {
                    if !val.is_empty() && val.chars().all(|c| c.is_ascii_digit()) {
                        entry.delay = val.parse::<f64>().ok();
                    }
                    state = 2;
                }
                "request-rate" if state != 0 => state = 2,
                _ => {}
            }
        }
        if state != 0 {
            r.add(entry);
        }
        r
    }

    fn find(&self, agent: &str) -> Option<&Entry> {
        if let Some(e) = self.groups.get(&agent.to_lowercase()) {
            return Some(e);
        }
        self.order
            .iter()
            .filter_map(|k| self.groups.get(k))
            .find(|e| e.applies_to(agent))
            .or_else(|| self.groups.get("*"))
    }

    /// RobotFileParser.can_fetch for a request's path and query ("/resource/x.json?$limit=5").
    pub fn can_fetch(&self, agent: &str, target: &str) -> bool {
        if self.disallow_all {
            return false;
        }
        if self.allow_all {
            return true;
        }
        let mut url = normalize_uri(target);
        if url.is_empty() {
            url = "/".into();
        }
        if url == "/robots.txt" {
            return true;
        }
        self.find(agent).is_none_or(|e| e.allowance(&url))
    }

    pub fn crawl_delay(&self, agent: &str) -> Option<f64> {
        self.find(agent).and_then(|e| e.delay)
    }
}
