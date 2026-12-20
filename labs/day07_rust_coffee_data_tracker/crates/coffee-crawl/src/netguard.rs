//! Which hosts and addresses a request may reach (netguard.py): a roaster has a name, never an address, and every
//! address it resolves to must be globally routable.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// The host is an address, not a name: a dotted or IPv6 address, or any all-numeric form a resolver would read as
/// one (`10.1`, `0x7f.1`, `2130706433`): no top-level domain is numeric or starts with 0x.
pub fn ip_literal(host: &str) -> bool {
    let h = host.trim().trim_matches(|c| c == '[' || c == ']').trim_end_matches('.');
    if h.is_empty() {
        return false;
    }
    if h.parse::<IpAddr>().is_ok() {
        return true;
    }
    let last = h.rsplit('.').next().unwrap_or(h).to_ascii_lowercase();
    match last.strip_prefix("0x") {
        Some(hex) => hex.chars().all(|c| c.is_ascii_hexdigit()),
        None => !last.is_empty() && last.chars().all(|c| c.is_ascii_digit()),
    }
}

fn site(host: &str) -> String {
    let h = host.trim().to_lowercase();
    let h = h.trim_end_matches('.');
    // ^www\d?\.
    if let Some(rest) = h.strip_prefix("www") {
        let rest = rest.strip_prefix(|c: char| c.is_ascii_digit()).unwrap_or(rest);
        if let Some(rest) = rest.strip_prefix('.') {
            return rest.to_string();
        }
    }
    h.to_string()
}

/// `host` is on `site_host`'s site: the same host or a subdomain of it, either side without a leading `www.`.
pub fn on_site(host: &str, site_host: &str) -> bool {
    if host.is_empty() || ip_literal(host) {
        return false;
    }
    let (h, s) = (site(host), site(site_host));
    !s.is_empty() && (h == s || h.ends_with(&format!(".{s}")))
}

fn v4_global(a: Ipv4Addr) -> bool {
    let [x, y, ..] = a.octets();
    !(a.is_private()
        || a.is_loopback()
        || a.is_link_local()
        || a.is_broadcast()
        || a.is_documentation()
        || a.is_unspecified()
        || a.is_multicast()
        || x == 0
        || (x == 100 && (64..128).contains(&y)) // shared address space (RFC 6598)
        || (x == 192 && y == 0 && a.octets()[2] == 0) // IETF protocol assignments
        || (x == 198 && (y == 18 || y == 19)) // benchmarking
        || x >= 240) // reserved
}

fn embedded_v4(a: Ipv6Addr) -> Option<Ipv4Addr> {
    let s = a.segments();
    let low = Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    if let Some(m) = a.to_ipv4_mapped() {
        return Some(m);
    }
    if s[0] == 0x2002 {
        // 6to4: the IPv4 address is bits 16-47
        return Some(Ipv4Addr::new((s[1] >> 8) as u8, s[1] as u8, (s[2] >> 8) as u8, s[2] as u8));
    }
    let nat64 = s[0] == 0x64 && s[1] == 0xff9b && s[2..6] == [0, 0, 0, 0];
    let nat64_local = s[0] == 0x64 && s[1] == 0xff9b && s[2] == 1;
    let translated = s[0..4] == [0, 0, 0, 0] && s[4] == 0xffff && s[5] == 0;
    let compatible = s[0..6] == [0, 0, 0, 0, 0, 0];
    (nat64 || nat64_local || translated || compatible).then_some(low)
}

fn v6_global(a: Ipv6Addr) -> bool {
    let s = a.segments();
    let unique_local = (s[0] & 0xfe00) == 0xfc00;
    let link_local = (s[0] & 0xffc0) == 0xfe80;
    let site_local = (s[0] & 0xffc0) == 0xfec0;
    let documentation = s[0] == 0x2001 && s[1] == 0x0db8;
    !(a.is_multicast() || unique_local || link_local || site_local || documentation)
}

/// A globally routable address. An IPv6 address that carries an IPv4 one (mapped, NAT64, translated, compatible,
/// 6to4) needs that IPv4 address to be global too.
pub fn address_allowed(a: IpAddr) -> bool {
    match a {
        IpAddr::V4(v4) => v4_global(v4),
        IpAddr::V6(v6) => match embedded_v4(v6) {
            Some(inner) => v4_global(inner),
            None => v6_global(v6),
        },
    }
}

/// Where requests may go. Built only by its constructors: [`NetPolicy::public`] reaches globally routable hosts
/// over HTTPS, [`NetPolicy::via_proxy`] does the same through the session's egress proxy, and only a test build can
/// make the loopback policy the mock server needs.
#[derive(Debug, Clone)]
pub struct NetPolicy {
    proxy: Option<String>,
    loopback: bool,
}

impl NetPolicy {
    pub fn public() -> Self {
        NetPolicy { proxy: None, loopback: false }
    }

    /// Through an HTTP CONNECT proxy (`http://host:port`). The proxy resolves the target's name, so the address
    /// check applies to the connection this process makes, the proxy's, which is allowed by name here.
    pub fn via_proxy(proxy: &str) -> Self {
        NetPolicy { proxy: Some(proxy.to_string()), loopback: false }
    }

    #[cfg(test)]
    pub(crate) fn loopback_for_tests() -> Self {
        NetPolicy { proxy: None, loopback: true }
    }

    #[cfg(test)]
    pub(crate) fn loopback_via_proxy_for_tests(proxy: &str) -> Self {
        NetPolicy { proxy: Some(proxy.to_string()), loopback: true }
    }

    pub fn proxy(&self) -> Option<&str> {
        self.proxy.as_deref()
    }

    pub fn loopback(&self) -> bool {
        self.loopback
    }

    /// The scheme catalog URLs use: HTTPS, except the test build's plain-HTTP mock server.
    pub fn scheme(&self) -> &'static str {
        if self.loopback {
            "http"
        } else {
            "https"
        }
    }

    fn proxy_netloc(&self) -> Option<String> {
        let p = self.proxy.as_deref()?;
        let rest = p.split_once("://").map_or(p, |(_, r)| r);
        Some(rest.trim_end_matches('/').to_string())
    }
}

/// The resolver every connection goes through: every address a name resolves to must be allowed, or none is used,
/// and the connection goes to exactly the addresses vetted here. Through a CONNECT proxy only the proxy's own name
/// is resolved here (the proxy resolves the store's).
#[derive(Debug)]
pub struct GuardedResolver {
    policy: NetPolicy,
    inner: ureq::unversioned::resolver::DefaultResolver,
}

impl GuardedResolver {
    pub(crate) fn new(policy: NetPolicy) -> Self {
        GuardedResolver { policy, inner: Default::default() }
    }
}

impl ureq::unversioned::resolver::Resolver for GuardedResolver {
    fn resolve(
        &self,
        uri: &ureq::http::Uri,
        config: &ureq::config::Config,
        timeout: ureq::unversioned::transport::NextTimeout,
    ) -> Result<ureq::unversioned::resolver::ResolvedSocketAddrs, ureq::Error> {
        let addrs = self.inner.resolve(uri, config, timeout)?;
        let netloc = uri.authority().map(|a| a.as_str().to_string());
        if netloc.is_some() && netloc == self.policy.proxy_netloc() {
            return Ok(addrs);
        }
        let ok = |a: &SocketAddr| address_allowed(a.ip()) || (self.policy.loopback && a.ip().is_loopback());
        if addrs.is_empty() || !addrs.iter().all(ok) {
            let refused = io::Error::new(io::ErrorKind::PermissionDenied, "refused: not a globally routable address");
            return Err(ureq::Error::Io(refused));
        }
        Ok(addrs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_and_sites() {
        for h in ["10.1", "0x7f.1", "2130706433", "[::1]", "127.0.0.1", "1.2.3.4."] {
            assert!(ip_literal(h), "{h}");
        }
        for h in ["roaster.com", "shop.r.co", "123coffee.com", ""] {
            assert!(!ip_literal(h), "{h}");
        }
        assert!(on_site("www.r.com", "r.com"));
        assert!(on_site("shop.r.com", "www2.r.com"));
        assert!(!on_site("r.com.evil.net", "r.com"));
        assert!(!on_site("r.com", "shop.r.com"));
        assert!(!on_site("1.2.3.4", "1.2.3.4"));
    }

    #[test]
    fn addresses() {
        for a in ["8.8.8.8", "2606:4700::1111", "::ffff:8.8.8.8", "2002:808:808::1"] {
            assert!(address_allowed(a.parse().unwrap()), "{a}");
        }
        let refused = [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "fec0::1",
            "::ffff:127.0.0.1",
            "64:ff9b::a00:1",
            "2002:7f00:1::1",
            "224.0.0.1",
        ];
        for a in refused {
            assert!(!address_allowed(a.parse().unwrap()), "{a}");
        }
    }
}
