//! Small text helpers (the original's `text.py`).

use crate::py;
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

static BREAKS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)<\s*(br|/p|/li|/h\d|/div)\s*/?>").expect("pattern"));
// Python's `<(script|style)\b.*?</\1>` with re.I: a case-insensitive back-reference, written out per tag.
static TAG: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)<script\b.*?</script>|<style\b.*?</style>|<[^>]+>").expect("pattern"));

/// HTML entities decoded the way Python's `html.unescape` does (the HTML5 rules, legacy entities included).
pub fn unescape(s: &str) -> String {
    htmlize::unescape(s).into_owned()
}

/// A description's text: line breaks kept, tags and scripts dropped, entities decoded, blank lines removed.
pub fn html_to_text(s: Option<&str>) -> String {
    let Some(s) = s.filter(|s| !s.is_empty()) else {
        return String::new();
    };
    let s = BREAKS.replace_all(s, "\n");
    let s = unescape(&TAG.replace_all(&s, " "));
    py::splitlines(&s)
        .into_iter()
        .filter(|line| !py::strip(line).is_empty())
        .map(py::squash)
        .collect::<Vec<_>>()
        .join("\n")
}

/// A price as a store writes it ("$1,234.50", 12.5): None when it isn't a number.
pub fn to_float(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => py::strip(&s.replace(['$', ','], "")).parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn html_to_text_keeps_lines() {
        let t = html_to_text(Some("<p>Notes: <b>cherry</b> &amp; cocoa</p><script>x()</SCRIPT><br/>Origin: Peru"));
        assert_eq!(t, "Notes: cherry & cocoa\nOrigin: Peru");
        assert_eq!(html_to_text(None), "");
    }

    #[test]
    fn prices() {
        assert_eq!(to_float(&json!("$1,234.50")), Some(1234.5));
        assert_eq!(to_float(&json!(12)), Some(12.0));
        assert_eq!(to_float(&json!("n/a")), None);
        assert_eq!(to_float(&json!(null)), None);
    }
}
