//! fetch.py's guard as pure policy: `validate_url` (a plain HTTPS link to a catalogued host) and
//! `is_public_address` (a globally routable unicast address, never this machine or a private network), with
//! Python's `ipaddress` rules for `is_global`, `is_private`, `is_reserved` and the rest written out as tables.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

pub const MAX_URL_LENGTH: usize = 4096;
pub const HTTPS_PORT: u16 = 443;
/// The same user agent as the original, so a publisher sees one client whichever implementation asks.
pub const USER_AGENT: &str =
    "health-data-registry/0.1.2 (+https://github.com/jtouley/health-data-registry)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRefused {
    pub code: &'static str,
    pub message: String,
    pub status: Option<u16>,
}

impl FetchRefused {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        FetchRefused {
            code,
            message: message.into(),
            status: None,
        }
    }
}

impl std::fmt::Display for FetchRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for FetchRefused {}

/// The parts of a checked link that the getter needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedUrl {
    pub host: String,
    /// Path and query, as sent in the request line ("/" when the link has none).
    pub target: String,
}

/// urllib.parse.urlsplit, as far as validate_url reads it: scheme, netloc (userinfo, host, port), path+query.
fn split(text: &str) -> Option<(String, String, String)> {
    // urlsplit: a scheme only when the text before the first ':' is a valid one; otherwise the scheme is empty.
    let (scheme, rest) = match text.find(':') {
        Some(colon)
            if colon > 0
                && text.as_bytes()[0].is_ascii_alphabetic()
                && text[..colon]
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"+-.".contains(&b)) =>
        {
            (&text[..colon], &text[colon + 1..])
        }
        _ => ("", text),
    };
    let Some(after) = rest.strip_prefix("//") else {
        return Some((scheme.to_lowercase(), String::new(), rest.to_string()));
    };
    let end = after.find(['/', '?', '#']).unwrap_or(after.len());
    let netloc = after[..end].to_string();
    let mut target = after[end..].split('#').next().unwrap_or("").to_string();
    if target.is_empty() || target.starts_with('?') {
        target.insert(0, '/');
    }
    Some((scheme.to_lowercase(), netloc, target))
}

/// Parse `url`; refuse anything but a plain HTTPS link to an allowed host (fetch.validate_url).
pub fn validate_url<S: AsRef<str>>(
    url: &str,
    allowed_hosts: &[S],
) -> Result<CheckedUrl, FetchRefused> {
    let text = url.trim_matches(|c: char| c.is_whitespace());
    if text.is_empty() {
        return Err(FetchRefused::new("invalid_url", "The link is empty."));
    }
    if text.chars().count() > MAX_URL_LENGTH {
        return Err(FetchRefused::new("invalid_url", "The link is too long."));
    }
    if text.chars().any(|c| (c as u32) < 0x21 || c as u32 == 0x7f) {
        return Err(FetchRefused::new(
            "invalid_url",
            "The link has spaces or hidden characters in it.",
        ));
    }
    let invalid = || FetchRefused::new("invalid_url", "That is not a valid web link.");
    let (scheme, netloc, target) = split(text).ok_or_else(invalid)?;
    // urlsplit refuses an unbalanced IPv6 bracket in the netloc.
    if netloc.contains('[') != netloc.contains(']') {
        return Err(invalid());
    }
    let (userinfo, hostport) = match netloc.rfind('@') {
        Some(i) => (Some(&netloc[..i]), &netloc[i + 1..]),
        None => (None, netloc.as_str()),
    };
    let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
        let close = rest.find(']').ok_or_else(invalid)?;
        let after = &rest[close + 1..];
        (rest[..close].to_string(), after.strip_prefix(':'))
    } else {
        // SplitResult._hostinfo partitions at the first ':'.
        match hostport.find(':') {
            Some(i) => (hostport[..i].to_string(), Some(&hostport[i + 1..])),
            None => (hostport.to_string(), None),
        }
    };
    // Python's SplitResult.port: digits only (ASCII), 0..=65535, an empty port reads as None.
    let port = match port {
        None | Some("") => None,
        Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => Some(
            p.parse::<u32>()
                .ok()
                .filter(|n| *n <= 65535)
                .ok_or_else(invalid)?,
        ),
        Some(_) => return Err(invalid()),
    };
    if scheme != "https" {
        return Err(FetchRefused::new(
            "insecure_scheme",
            "Only secure links (https://) are fetched.",
        ));
    }
    if host.is_empty() {
        return Err(FetchRefused::new(
            "invalid_url",
            "The link has no host name in it.",
        ));
    }
    if userinfo.is_some() {
        return Err(FetchRefused::new(
            "invalid_url",
            "Links with a user name or password in them are not fetched.",
        ));
    }
    if port.is_some_and(|p| p != u32::from(HTTPS_PORT)) {
        return Err(FetchRefused::new(
            "invalid_url",
            "Only standard https:// links are fetched (no port number).",
        ));
    }
    let host = host.to_lowercase();
    if !allowed_hosts
        .iter()
        .any(|h| h.as_ref().to_lowercase() == host)
    {
        return Err(FetchRefused::new(
            "host_not_allowed",
            format!("{host} is not a catalogued publisher host, so it is not fetched."),
        ));
    }
    Ok(CheckedUrl { host, target })
}

fn in4(ip: Ipv4Addr, net: [u8; 4], len: u32) -> bool {
    let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
    (u32::from(ip) & mask) == (u32::from(Ipv4Addr::from(net)) & mask)
}

fn in6(ip: Ipv6Addr, net: u128, len: u32) -> bool {
    let mask = if len == 0 {
        0
    } else {
        u128::MAX << (128 - len)
    };
    (u128::from(ip) & mask) == (net & mask)
}

/// ipaddress.IPv4Address._private_networks (CPython 3.13).
const V4_PRIVATE: &[([u8; 4], u32)] = &[
    ([0, 0, 0, 0], 8),
    ([10, 0, 0, 0], 8),
    ([127, 0, 0, 0], 8),
    ([169, 254, 0, 0], 16),
    ([172, 16, 0, 0], 12),
    ([192, 0, 0, 0], 24),
    ([192, 0, 0, 170], 31),
    ([192, 0, 2, 0], 24),
    ([192, 168, 0, 0], 16),
    ([198, 18, 0, 0], 15),
    ([198, 51, 100, 0], 24),
    ([203, 0, 113, 0], 24),
    ([240, 0, 0, 0], 4),
    ([255, 255, 255, 255], 32),
];
const V4_PRIVATE_EXCEPTIONS: &[([u8; 4], u32)] = &[([192, 0, 0, 9], 32), ([192, 0, 0, 10], 32)];

/// ipaddress.IPv6Address._private_networks and its exceptions (CPython 3.13).
const V6_PRIVATE: &[(u128, u32)] = &[
    (0x0000_0000_0000_0000_0000_0000_0000_0001, 128),
    (0, 128),
    (0x0000_0000_0000_0000_0000_ffff_0000_0000, 96),
    (0x0064_ff9b_0001_0000_0000_0000_0000_0000, 48),
    (0x0100_0000_0000_0000_0000_0000_0000_0000, 64),
    (0x2001_0000_0000_0000_0000_0000_0000_0000, 23),
    (0x2001_0db8_0000_0000_0000_0000_0000_0000, 32),
    (0x2002_0000_0000_0000_0000_0000_0000_0000, 16),
    (0x3fff_0000_0000_0000_0000_0000_0000_0000, 20),
    (0xfc00_0000_0000_0000_0000_0000_0000_0000, 7),
    (0xfe80_0000_0000_0000_0000_0000_0000_0000, 10),
];
const V6_PRIVATE_EXCEPTIONS: &[(u128, u32)] = &[
    (0x2001_0001_0000_0000_0000_0000_0000_0001, 128),
    (0x2001_0001_0000_0000_0000_0000_0000_0002, 128),
    (0x2001_0003_0000_0000_0000_0000_0000_0000, 32),
    (0x2001_0004_0112_0000_0000_0000_0000_0000, 48),
    (0x2001_0020_0000_0000_0000_0000_0000_0000, 28),
    (0x2001_0030_0000_0000_0000_0000_0000_0000, 28),
];
/// ipaddress.IPv6Address.is_reserved: the IETF-reserved prefixes.
const V6_RESERVED: &[(u128, u32)] = &[
    (0x0000 << 112, 8),
    (0x0100 << 112, 8),
    (0x0200 << 112, 7),
    (0x0400 << 112, 6),
    (0x0800 << 112, 5),
    (0x1000 << 112, 4),
    (0x4000 << 112, 3),
    (0x6000 << 112, 3),
    (0x8000 << 112, 3),
    (0xa000 << 112, 3),
    (0xc000 << 112, 3),
    (0xe000 << 112, 4),
    (0xf000 << 112, 5),
    (0xf800 << 112, 6),
    (0xfe00 << 112, 9),
];

fn v4_is_private(ip: Ipv4Addr) -> bool {
    V4_PRIVATE.iter().any(|(n, l)| in4(ip, *n, *l))
        && !V4_PRIVATE_EXCEPTIONS.iter().any(|(n, l)| in4(ip, *n, *l))
}

fn v4_public(ip: Ipv4Addr) -> bool {
    // _ALWAYS_BLOCKED: carrier-grade NAT and the IETF protocol assignments.
    if in4(ip, [100, 64, 0, 0], 10) || in4(ip, [192, 0, 0, 0], 24) {
        return false;
    }
    let is_global = !in4(ip, [100, 64, 0, 0], 10) && !v4_is_private(ip);
    let multicast = in4(ip, [224, 0, 0, 0], 4);
    let reserved = in4(ip, [240, 0, 0, 0], 4);
    let loopback = in4(ip, [127, 0, 0, 0], 8);
    let link_local = in4(ip, [169, 254, 0, 0], 16);
    is_global && !(multicast || reserved || loopback || link_local || v4_is_private(ip))
}

/// True only for a globally routable unicast address (fetch.is_public_address).
pub fn is_public_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4_public(v4),
        IpAddr::V6(v6) => {
            let n = u128::from(v6);
            let mut embedded = if n >> 32 == 0xffff {
                Some(Ipv4Addr::from(n as u32))
            } else {
                None
            };
            if embedded.is_none()
                && (in6(v6, 0x0064_ff9b << 96, 96) || in6(v6, 0x0064_ff9b_0001 << 80, 48))
            {
                embedded = Some(Ipv4Addr::from(n as u32));
            }
            if embedded.is_none() && n >> 32 == 0 {
                return false; // IPv4-compatible (::a.b.c.d), deprecated
            }
            if let Some(e) = embedded {
                return v4_public(e);
            }
            let sixtofour = in6(v6, 0x2002 << 112, 16);
            let teredo = in6(v6, 0x2001_0000 << 96, 32);
            if sixtofour || teredo {
                return false;
            }
            if in6(v6, 0x2001 << 112, 23) {
                return false;
            }
            let private = V6_PRIVATE.iter().any(|(p, l)| in6(v6, *p, *l))
                && !V6_PRIVATE_EXCEPTIONS.iter().any(|(p, l)| in6(v6, *p, *l));
            let is_global = !private;
            let multicast = in6(v6, 0xff << 120, 8);
            let reserved = V6_RESERVED.iter().any(|(p, l)| in6(v6, *p, *l));
            let loopback = n == 1;
            let link_local = in6(v6, 0xfe80 << 112, 10);
            is_global && !(multicast || reserved || loopback || link_local || private)
        }
    }
}

/// Resolve `host` on the HTTPS port; refuse it unless every address is public (fetch.public_addresses).
pub fn public_addresses(host: &str) -> Result<Vec<IpAddr>, FetchRefused> {
    use std::net::ToSocketAddrs;
    let found = (host, HTTPS_PORT).to_socket_addrs().map_err(|_| {
        FetchRefused::new("dns_failed", format!("The host {host} could not be found."))
    })?;
    let mut out: Vec<IpAddr> = Vec::new();
    for a in found {
        if !out.contains(&a.ip()) {
            out.push(a.ip());
        }
    }
    if out.is_empty() {
        return Err(FetchRefused::new(
            "dns_failed",
            format!("The host {host} could not be found."),
        ));
    }
    if out.iter().any(|ip| !is_public_address(*ip)) {
        return Err(FetchRefused::new(
            "blocked_address",
            format!("{host} did not resolve to a public internet address."),
        ));
    }
    Ok(out)
}
