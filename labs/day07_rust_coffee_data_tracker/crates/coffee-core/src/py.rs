//! Small helpers that reproduce Python string semantics the original code relies on.
//!
//! Python slices strings by code point (`text[start - 30:start]`); Rust indexes by byte. The rules keep byte
//! offsets everywhere and move them by characters with [`back`] and [`fwd`], so a window of "30 characters" means
//! the same thing in both ports, including around multi-byte text such as "Nariño" or "½ lb".

use fancy_regex::Regex as FancyRegex;
use std::ops::Index;
use std::sync::LazyLock;

/// A Python-style pattern, compiled by the fastest engine that can run it.
///
/// - A pattern with no look-around and no back-reference runs on the `regex` crate (finite automata, linear time).
///   fancy-regex can run these too, but measured 230x slower than `regex` on the country pattern here (it doesn't
///   hand every plain pattern to `regex` whole), and slower than Python's `re`.
/// - A pattern with look-around runs on fancy-regex's backtracking VM, behind a prefilter: the same pattern with
///   its look-arounds removed, on `regex`. Removing a look-around only widens what a pattern matches, so "the
///   prefilter doesn't match" proves "the pattern doesn't match", and the slow engine runs only on texts that might.
pub enum Pattern {
    Plain(regex::Regex),
    Fancy { full: FancyRegex, pre: Option<regex::Regex> },
}

/// A compiled pattern, built on first use.
pub type Rx = LazyLock<Pattern>;

/// One match or group: its text and its span in the haystack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Match<'t> {
    slice: &'t str,
    start: usize,
    end: usize,
}

impl<'t> Match<'t> {
    fn new(text: &'t str, start: usize, end: usize) -> Self {
        Match { slice: &text[start..end], start, end }
    }
    pub fn start(&self) -> usize {
        self.start
    }
    pub fn end(&self) -> usize {
        self.end
    }
    pub fn as_str(&self) -> &'t str {
        self.slice
    }
}

/// One match's groups, from either engine.
pub enum Caps<'t> {
    Plain(regex::Captures<'t>),
    Fancy(fancy_regex::Captures<'t>),
}

impl<'t> Caps<'t> {
    pub fn get(&self, i: usize) -> Option<Match<'t>> {
        match self {
            Caps::Plain(c) => c.get(i).map(|m| Match { slice: m.as_str(), start: m.start(), end: m.end() }),
            Caps::Fancy(c) => c.get(i).map(|m| Match { slice: m.as_str(), start: m.start(), end: m.end() }),
        }
    }
    pub fn name(&self, name: &str) -> Option<Match<'t>> {
        match self {
            Caps::Plain(c) => c.name(name).map(|m| Match { slice: m.as_str(), start: m.start(), end: m.end() }),
            Caps::Fancy(c) => c.name(name).map(|m| Match { slice: m.as_str(), start: m.start(), end: m.end() }),
        }
    }
}

impl Index<usize> for Caps<'_> {
    type Output = str;
    fn index(&self, i: usize) -> &str {
        match self {
            Caps::Plain(c) => &c[i],
            Caps::Fancy(c) => &c[i],
        }
    }
}

impl Pattern {
    /// Whether the pattern can match `text` at all (a plain pattern's own answer, a fancy one's prefilter).
    fn may_match(&self, text: &str) -> bool {
        match self {
            Pattern::Plain(_) => true,
            Pattern::Fancy { pre, .. } => pre.as_ref().is_none_or(|p| p.is_match(text)),
        }
    }
}

/// `pattern` without its look-around groups (`(?=..)`, `(?!..)`, `(?<=..)`, `(?<!..)`). None when nothing was
/// removed.
pub fn without_lookaround(pattern: &str) -> Option<String> {
    let b = pattern.as_bytes();
    let (mut out, mut i, mut removed, mut class) = (String::with_capacity(pattern.len()), 0, false, false);
    while i < b.len() {
        let c = b[i];
        let ch_len = pattern[i..].chars().next().map_or(1, char::len_utf8);
        if c == b'\\' && i + 1 < b.len() {
            let next = pattern[i + 1..].chars().next().map_or(1, char::len_utf8);
            out.push_str(&pattern[i..i + 1 + next]);
            i += 1 + next;
            continue;
        }
        if class {
            class = c != b']';
        } else if c == b'[' {
            class = true;
            out.push('[');
            i += 1;
            // a leading `]` or `^]` is literal
            if b.get(i) == Some(&b'^') {
                out.push('^');
                i += 1;
            }
            if b.get(i) == Some(&b']') {
                out.push(']');
                i += 1;
            }
            continue;
        } else if c == b'(' && ["(?=", "(?!", "(?<=", "(?<!"].iter().any(|p| pattern[i..].starts_with(p)) {
            i = group_end(b, i);
            removed = true;
            continue;
        }
        out.push_str(&pattern[i..i + ch_len]);
        i += ch_len;
    }
    removed.then_some(out)
}

/// The index just past the group that opens at `start`.
fn group_end(b: &[u8], start: usize) -> usize {
    let (mut depth, mut i, mut class) = (0usize, start, false);
    while i < b.len() {
        match b[i] {
            b'\\' => i += 1,
            b'[' if !class => class = true,
            b']' if class => class = false,
            b'(' if !class => depth += 1,
            b')' if !class => {
                depth -= 1;
                if depth == 0 {
                    return i + 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    b.len()
}

/// Compile a Python-style pattern. Panics at first use if the pattern is invalid, which the unit tests exercise.
pub fn compile(pattern: &str) -> Pattern {
    match without_lookaround(pattern) {
        None => match regex::Regex::new(pattern) {
            Ok(r) => Pattern::Plain(r),
            // a back-reference: only fancy-regex can run it
            Err(_) => Pattern::Fancy { full: fancy(pattern), pre: None },
        },
        Some(stripped) => Pattern::Fancy { full: fancy(pattern), pre: regex::Regex::new(&stripped).ok() },
    }
}

fn fancy(pattern: &str) -> FancyRegex {
    FancyRegex::new(pattern).unwrap_or_else(|e| panic!("bad pattern {pattern:?}: {e}"))
}

/// Escape a literal for a pattern.
pub fn escape(s: &str) -> String {
    regex::escape(s)
}

/// `pattern.search(text)` as a bool. A backtracking limit error counts as no match (Python has no such limit,
/// and none of these patterns come close to it on real listings).
pub fn hit(re: &Pattern, text: &str) -> bool {
    match re {
        Pattern::Plain(r) => r.is_match(text),
        Pattern::Fancy { full, .. } => re.may_match(text) && full.is_match(text).unwrap_or(false),
    }
}

/// `pattern.search(text)`'s captures.
pub fn caps<'t>(re: &Pattern, text: &'t str) -> Option<Caps<'t>> {
    match re {
        Pattern::Plain(r) => r.captures(text).map(Caps::Plain),
        Pattern::Fancy { full, .. } if re.may_match(text) => full.captures(text).ok().flatten().map(Caps::Fancy),
        Pattern::Fancy { .. } => None,
    }
}

/// `pattern.finditer(text)`, as captures.
pub fn caps_iter<'t>(re: &Pattern, text: &'t str) -> std::vec::IntoIter<Caps<'t>> {
    let v: Vec<Caps<'t>> = match re {
        Pattern::Plain(r) => r.captures_iter(text).map(Caps::Plain).collect(),
        Pattern::Fancy { full, .. } if re.may_match(text) => {
            full.captures_iter(text).filter_map(Result::ok).map(Caps::Fancy).collect()
        }
        Pattern::Fancy { .. } => Vec::new(),
    };
    v.into_iter()
}

/// `pattern.finditer(text)`, as whole matches only (faster than captures).
pub fn find_iter<'t>(re: &Pattern, text: &'t str) -> std::vec::IntoIter<Match<'t>> {
    let v: Vec<Match<'t>> = match re {
        Pattern::Plain(r) => r.find_iter(text).map(|m| Match::new(text, m.start(), m.end())).collect(),
        Pattern::Fancy { full, .. } if re.may_match(text) => {
            full.find_iter(text).filter_map(Result::ok).map(|m| Match::new(text, m.start(), m.end())).collect()
        }
        Pattern::Fancy { .. } => Vec::new(),
    };
    v.into_iter()
}

/// `pattern.search(text)`'s match.
pub fn find<'t>(re: &Pattern, text: &'t str) -> Option<Match<'t>> {
    match re {
        Pattern::Plain(r) => r.find(text).map(|m| Match::new(text, m.start(), m.end())),
        Pattern::Fancy { full, .. } if re.may_match(text) => {
            full.find(text).ok().flatten().map(|m| Match::new(text, m.start(), m.end()))
        }
        Pattern::Fancy { .. } => None,
    }
}

/// `pattern.match(text, pos)`: a match that starts exactly at `pos`.
pub fn match_at(re: &Pattern, text: &str, pos: usize) -> bool {
    match re {
        Pattern::Plain(r) => r.find_at(text, pos).is_some_and(|m| m.start() == pos),
        Pattern::Fancy { full, .. } => matches!(full.find_from_pos(text, pos), Ok(Some(m)) if m.start() == pos),
    }
}

/// `pattern.sub(rep, text)` with a fixed replacement (`${1}` style groups).
pub fn sub(re: &Pattern, text: &str, rep: &str) -> String {
    match re {
        Pattern::Plain(r) => r.replace_all(text, rep).into_owned(),
        Pattern::Fancy { full, .. } if re.may_match(text) => full.replace_all(text, rep).into_owned(),
        Pattern::Fancy { .. } => text.to_string(),
    }
}

/// `pattern.sub(fn, text)`: each match replaced by what `f` makes of its groups.
pub fn sub_with(re: &Pattern, text: &str, mut f: impl FnMut(&Caps) -> String) -> String {
    let mut out = String::with_capacity(text.len());
    let mut last = 0;
    for c in caps_iter(re, text) {
        let m = c.get(0).expect("whole match");
        out.push_str(&text[last..m.start()]);
        out.push_str(&f(&c));
        last = m.end();
    }
    out.push_str(&text[last..]);
    out
}

/// `pattern.split(text)` (a pattern without groups).
pub fn split<'t>(re: &Pattern, text: &'t str) -> Vec<&'t str> {
    let mut out = Vec::new();
    let mut last = 0;
    for m in find_iter(re, text) {
        out.push(&text[last..m.start()]);
        last = m.end();
    }
    out.push(&text[last..]);
    out
}

/// The byte offset `n` characters before `i` (clamped at 0): Python's `max(0, i - n)` on code points.
pub fn back(text: &str, i: usize, n: usize) -> usize {
    text[..i].char_indices().rev().take(n).last().map_or(i, |(pos, _)| pos)
}

/// The byte offset `n` characters after `i` (clamped at the end): Python's `i + n` on code points.
pub fn fwd(text: &str, i: usize, n: usize) -> usize {
    match text[i..].char_indices().nth(n) {
        Some((pos, _)) => i + pos,
        None => text.len(),
    }
}

/// The first `n` characters (Python `text[:n]`).
pub fn prefix(text: &str, n: usize) -> &str {
    &text[..fwd(text, 0, n)]
}

/// Character count (Python `len(text)`).
pub fn len(text: &str) -> usize {
    text.chars().count()
}

/// Python `str.title()`: the first cased character of each run of cased characters is upper case, the rest lower.
pub fn title(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut prev_cased = false;
    for c in text.chars() {
        let cased = c.is_lowercase() || c.is_uppercase();
        if cased && !prev_cased {
            out.extend(c.to_uppercase());
        } else if cased {
            out.extend(c.to_lowercase());
        } else {
            out.push(c);
        }
        // Python treats any uncased character (an apostrophe, a digit) as ending a word: "o'hara" -> "O'Hara".
        prev_cased = cased;
    }
    out
}

/// Python `str.splitlines()`: every line boundary Python recognises, without the separators.
pub fn splitlines(text: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((i, c)) = chars.next() {
        let boundary =
            matches!(c, '\n' | '\r' | '\x0b' | '\x0c' | '\x1c' | '\x1d' | '\x1e' | '\u{85}' | '\u{2028}' | '\u{2029}');
        if boundary {
            out.push(&text[start..i]);
            let mut next = i + c.len_utf8();
            if c == '\r' {
                if let Some(&(j, '\n')) = chars.peek() {
                    chars.next();
                    next = j + 1;
                }
            }
            start = next;
        }
    }
    if start < text.len() {
        out.push(&text[start..]);
    }
    out
}

/// Python's whitespace (`str.isspace()`), which also counts the ASCII separators 0x1c-0x1f.
pub fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

/// Python `str.strip()`.
pub fn strip(text: &str) -> &str {
    text.trim_matches(is_space)
}

/// Python `" ".join(text.split())`.
pub fn squash(text: &str) -> String {
    text.split(is_space).filter(|w| !w.is_empty()).collect::<Vec<_>>().join(" ")
}

/// Python's `round()` on a float: halves go to the even neighbour.
pub fn round(x: f64) -> i64 {
    x.round_ties_even() as i64
}

/// `int(s)` for a run of decimal digits (Unicode digits included, as Python accepts them).
pub fn int(s: &str) -> Option<i64> {
    if let Ok(v) = s.parse() {
        return Some(v);
    }
    let ascii: String =
        s.chars().map(|c| c.to_digit(10).map(|d| char::from(b'0' + d as u8))).collect::<Option<String>>()?;
    ascii.parse().ok()
}

/// A Python-style float repr (`repr(1e16) == '1e+16'`, `repr(12.0) == '12.0'`), for canonical JSON hashing.
pub fn float_repr(x: f64) -> String {
    if x.is_nan() {
        return "NaN".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "Infinity".into() } else { "-Infinity".into() };
    }
    if x == 0.0 {
        return if x.is_sign_negative() { "-0.0".into() } else { "0.0".into() };
    }
    let sci = format!("{x:e}"); // shortest round-trip digits, e.g. "1.5e-5"
    let (mant, exp) = sci.split_once('e').expect("exponent");
    let exp: i32 = exp.parse().expect("exponent");
    if (-4..16).contains(&exp) {
        let neg = mant.starts_with('-');
        let digits: String = mant.chars().filter(|c| c.is_ascii_digit()).collect();
        let point = exp + 1; // digits before the decimal point
        let mut s = String::new();
        if point <= 0 {
            s.push_str("0.");
            s.push_str(&"0".repeat((-point) as usize));
            s.push_str(&digits);
        } else if point as usize >= digits.len() {
            s.push_str(&digits);
            s.push_str(&"0".repeat(point as usize - digits.len()));
            s.push_str(".0");
        } else {
            s.push_str(&digits[..point as usize]);
            s.push('.');
            s.push_str(&digits[point as usize..]);
        }
        if neg {
            s.insert(0, '-');
        }
        s
    } else {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mant}e{sign}{:02}", exp.abs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefilters_drop_only_lookaround() {
        assert_eq!(without_lookaround(r"(?<![\w.])(\d)(?=-x)[(?=]"), Some(r"(\d)[(?=]".to_string()));
        assert_eq!(without_lookaround(r"(?P<n>\d)(?:a|b)"), None);
        let p = compile(r"(?i)\bcleaner(?! cup)");
        assert!(hit(&p, "Machine Cleaner"));
        assert!(!hit(&p, "Cleaner cup"));
        assert!(!p.may_match("house blend"));
        assert!(matches!(compile(r"(?i)\b(a|b)\b"), Pattern::Plain(_)));
        assert!(matches!(compile(r"(?i)<(s)>.*</\1>"), Pattern::Fancy { pre: None, .. }));
        let words = compile(r",|\band\b");
        assert_eq!(split(&words, "a, b and c"), vec!["a", " b ", " c"]);
        let sp = sub_with(&compile(r"(\d)-(\d)"), "0-5-lb", |c| format!("{}.{}", &c[1], &c[2]));
        assert_eq!(sp, "0.5-lb");
        let m = caps(&compile(r"x(\d+)"), "abx12").expect("match");
        assert_eq!((m.get(1).expect("g").start(), m.get(1).expect("g").end(), &m[1]), (3, 5, "12"));
    }

    #[test]
    fn windows_count_characters() {
        let t = "añb½c";
        let end = t.len();
        assert_eq!(&t[back(t, end, 2)..], "½c");
        assert_eq!(&t[..fwd(t, 0, 2)], "añ");
        assert_eq!(back(t, end, 99), 0);
        assert_eq!(fwd(t, 0, 99), t.len());
        assert_eq!(prefix(t, 3), "añb");
    }

    #[test]
    fn title_and_lines() {
        assert_eq!(title("costa rica"), "Costa Rica");
        assert_eq!(title("o'hara MIX"), "O'Hara Mix");
        assert_eq!(splitlines("a\r\nb\nc\u{2028}d\n"), vec!["a", "b", "c", "d"]);
        assert_eq!(squash("  a \t b\n"), "a b");
    }

    #[test]
    fn python_rounding_and_floats() {
        assert_eq!(round(2.5), 2);
        assert_eq!(round(3.5), 4);
        assert_eq!(float_repr(12.0), "12.0");
        assert_eq!(float_repr(1e16), "1e+16");
        assert_eq!(float_repr(1.5e-5), "1.5e-05");
        assert_eq!(float_repr(0.001), "0.001");
        assert_eq!(float_repr(159.5), "159.5");
        assert_eq!(int("12"), Some(12));
    }
}
