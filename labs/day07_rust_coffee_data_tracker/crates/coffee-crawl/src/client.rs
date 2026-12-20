//! PoliteClient (http.py): every request asks robots.txt first, waits its host's turn and its platform's, sends
//! the one truthful user agent, and treats a challenge or a block as a refusal that closes the host for the run.
//!
//! Stricter than the original in three places, all on purpose for a dev port: no retries (the original retries
//! 5xx and backs off 429s; here any block closes the store), redirects stay on the store's own site, and a
//! challenge on a platform limiter halts that platform for the run instead of pausing it.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::netguard::{ip_literal, on_site, GuardedResolver, NetPolicy};
use crate::pace::{Halted, Pace, PlatformLimiter};
use crate::robots::{robots_answer, RobotsAnswer, RobotsRules, ROBOTS_BODY_MAX_BYTES};

/// The only user agent this crate sends. There is no setter: a request can't go out under another name.
pub const USER_AGENT: &str = "RegistryCoffeeBot/1.0 (+https://registry.coffee/bot; support@registry.coffee)";
const ACCEPT: &str = "application/json, text/html;q=0.9, */*;q=0.5";
/// Statuses that are a store refusing us: never retried, and the store is not asked again this run.
pub const REFUSAL_STATUSES: [u16; 5] = [401, 403, 429, 430, 503];
const CHALLENGE_STATUSES: [u16; 1] = [202];
const MAX_REDIRECTS: usize = 5;
pub const MAX_RESPONSE_BYTES: usize = 32 << 20;

#[derive(Debug, Clone)]
pub struct Response {
    pub url: String,
    pub status: u16,
    headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    pub fn headers_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.headers.iter().filter(move |(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    /// An edge's challenge, not the page: a 202, SiteGround's `sg-captcha` header, or Cloudflare's
    /// `cf-mitigated: challenge`, whatever the status.
    pub fn is_challenge(&self) -> bool {
        CHALLENGE_STATUSES.contains(&self.status)
            || self.header("sg-captcha").is_some()
            || self.header("cf-mitigated").is_some_and(|v| v.eq_ignore_ascii_case("challenge"))
    }

    pub fn json(&self) -> Result<serde_json::Value, FetchError> {
        serde_json::from_slice(&self.body).map_err(|e| FetchError::BadPayload(format!("{}: {e}", self.url)))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("refused: HTTP {status}{} {url}", if *.challenge { " (a challenge)" } else { "" })]
    Refused { url: String, status: u16, challenge: bool },
    #[error("not asked: {host} refused us earlier this run ({why})")]
    HostClosed { host: String, why: String },
    #[error("robots.txt unavailable for {host} ({why}): nothing fetched")]
    RobotsUnavailable { host: String, why: String },
    #[error("robots.txt disallows {0}")]
    Disallowed(String),
    #[error("refused: a redirect off the store's site ({from} -> {to})")]
    OffSite { from: String, to: String },
    #[error("refused: {0}")]
    Address(String),
    #[error("the run's request budget ({0}) is spent")]
    Budget(usize),
    #[error(transparent)]
    Halted(#[from] Halted),
    #[error("transport error for {url}: {detail}")]
    Transport { url: String, detail: String },
    #[error("HTTP {status} {url}")]
    Status { url: String, status: u16 },
    #[error("response over {limit} bytes: {url}")]
    TooLarge { url: String, limit: usize },
    #[error("unexpected payload: {0}")]
    BadPayload(String),
    #[error("too many redirects: {0}")]
    TooManyRedirects(String),
}

impl FetchError {
    pub fn is_refusal(&self) -> bool {
        matches!(self, FetchError::Refused { .. } | FetchError::HostClosed { .. } | FetchError::Halted(_))
    }
}

/// One request as it went out, for the run's log.
#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    pub at: String,
    pub url: String,
    pub status: Option<u16>,
    pub ms: u64,
    pub robots: bool,
    pub outcome: String,
}

#[derive(Default)]
struct HostState {
    /// None: robots.txt not asked yet; Some(None): no robots.txt (no restrictions).
    robots: Option<Option<RobotsRules>>,
    pace: Pace,
    last: Option<Instant>,
    closed: Option<String>,
}

pub struct PoliteClient {
    agent: ureq::Agent,
    policy: NetPolicy,
    base_pace: Pace,
    hosts: HashMap<String, HostState>,
    max_requests: usize,
    sent: usize,
    max_response: usize,
    log: Vec<LogEntry>,
    log_file: Option<File>,
}

/// The parts of a URL the client needs: scheme, `host[:port]` and host.
fn split_url(url: &str) -> Option<(&str, &str, &str)> {
    let (scheme, rest) = url.split_once("://")?;
    let netloc = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let host = if netloc.starts_with('[') {
        &netloc[..netloc.find(']').map_or(netloc.len(), |i| i + 1)]
    } else {
        netloc.rsplit_once(':').map_or(netloc, |(h, _)| h)
    };
    (!host.is_empty() && !netloc.contains('@')).then_some((scheme, netloc, host))
}

impl PoliteClient {
    /// A client for `policy`, at most `max_requests` requests in all (robots.txt included).
    pub fn new(policy: NetPolicy, max_requests: usize) -> Result<Self, FetchError> {
        let proxy = match policy.proxy() {
            Some(p) => Some(ureq::Proxy::new(p).map_err(|e| FetchError::Address(format!("proxy {p}: {e}")))?),
            None => None, // explicitly none: ureq would otherwise read a proxy from the environment
        };
        // ring, not aws-lc-rs: no C toolchain in the build. rustls marks ring's provider deprecated because it has
        // no post-quantum key exchange; for a dev crawler reading public catalogs that is an accepted gap.
        #[allow(deprecated)]
        let tls = ureq::tls::TlsConfig::builder()
            .root_certs(ureq::tls::RootCerts::PlatformVerifier)
            .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .build();
        let config = ureq::Agent::config_builder()
            .max_redirects(0)
            .http_status_as_error(false)
            .timeout_connect(Some(Duration::from_secs(10)))
            .timeout_recv_body(Some(Duration::from_secs(15)))
            .timeout_global(Some(Duration::from_secs(120)))
            .user_agent(USER_AGENT)
            .proxy(proxy)
            .tls_config(tls)
            .build();
        let agent = ureq::Agent::with_parts(
            config,
            ureq::unversioned::transport::DefaultConnector::default(),
            GuardedResolver::new(policy.clone()),
        );
        Ok(PoliteClient {
            agent,
            policy,
            base_pace: Pace::default(),
            hosts: HashMap::new(),
            max_requests,
            sent: 0,
            max_response: MAX_RESPONSE_BYTES,
            log: Vec::new(),
            log_file: None,
        })
    }

    /// Every request is also appended to `file` as one JSON line.
    pub fn log_to(mut self, file: File) -> Self {
        self.log_file = Some(file);
        self
    }

    /// Space requests to each host by at least `pace` (never less than the floor `Pace` enforces).
    pub fn with_pace(mut self, pace: Pace) -> Self {
        self.base_pace = self.base_pace.slower(pace.interval());
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_pace(mut self, pace: Pace) -> Self {
        self.base_pace = pace;
        self
    }

    pub fn base_url(&self, host: &str) -> String {
        format!("{}://{host}", self.policy.scheme())
    }

    pub fn log(&self) -> &[LogEntry] {
        &self.log
    }

    pub fn requests_sent(&self) -> usize {
        self.sent
    }

    pub fn host_pace(&self, netloc: &str) -> Option<Pace> {
        self.hosts.get(netloc).map(|h| h.pace)
    }

    fn note(&mut self, entry: LogEntry) {
        if let Some(f) = self.log_file.as_mut() {
            let line = serde_json::to_string(&entry).expect("a log line serialises");
            let _ = writeln!(f, "{line}");
        }
        self.log.push(entry);
    }

    fn check_url<'u>(&self, url: &'u str) -> Result<(&'u str, &'u str), FetchError> {
        let (scheme, netloc, host) = split_url(url).ok_or_else(|| FetchError::Address(format!("not a URL: {url}")))?;
        if scheme != self.policy.scheme() {
            return Err(FetchError::Address(format!("only {} is fetched: {url}", self.policy.scheme())));
        }
        if ip_literal(host) && !self.policy.loopback() {
            return Err(FetchError::Address("an IP address, not a host name".into()));
        }
        Ok((netloc, host))
    }

    /// One request, after the host's turn and the platform's: no robots check here (callers do it).
    fn send(
        &mut self,
        url: &str,
        extra: &[(&str, &str)],
        robots: bool,
        limiter: Option<&PlatformLimiter>,
    ) -> Result<Response, FetchError> {
        let (netloc, _) = self.check_url(url)?;
        let netloc = netloc.to_string();
        if self.sent >= self.max_requests {
            return Err(FetchError::Budget(self.max_requests));
        }
        let base = self.base_pace;
        let state = self.hosts.entry(netloc.clone()).or_insert_with(|| HostState { pace: base, ..Default::default() });
        if let Some(why) = &state.closed {
            return Err(FetchError::HostClosed { host: netloc, why: why.clone() });
        }
        if let Some(last) = state.last {
            let due = last + state.pace.interval();
            let now = Instant::now();
            if due > now {
                std::thread::sleep(due - now);
            }
        }
        let _slot = limiter.map(|l| l.acquire()).transpose()?;
        self.sent += 1;
        let started = Instant::now();
        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut req = self.agent.get(url).header("Accept", ACCEPT);
        for (k, v) in extra {
            assert!(!k.eq_ignore_ascii_case("user-agent"), "the user agent is fixed");
            req = req.header(*k, *v);
        }
        let result = req.call().map_err(|e| e.to_string());
        self.hosts.get_mut(&netloc).expect("host state").last = Some(Instant::now());
        let r = match result {
            Ok(r) => r,
            Err(detail) => {
                let ms = started.elapsed().as_millis() as u64;
                let outcome = format!("transport: {}", detail.chars().take(200).collect::<String>());
                self.note(LogEntry { at, url: url.into(), status: None, ms, robots, outcome });
                return Err(FetchError::Transport { url: url.into(), detail });
            }
        };
        let status = r.status().as_u16();
        let headers: Vec<(String, String)> = r
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned()))
            .collect();
        let limit = if robots { ROBOTS_BODY_MAX_BYTES } else { self.max_response };
        let mut body = Vec::new();
        let read = r.into_body().into_reader().take(limit as u64 + 1).read_to_end(&mut body);
        let ms = started.elapsed().as_millis() as u64;
        let resp = Response { url: url.into(), status, headers, body };
        let outcome = match (&read, resp.body.len() > limit) {
            (Err(e), _) => format!("read error: {e}"),
            (_, true) if !robots => "too large".into(),
            _ if resp.is_challenge() => "challenge".into(),
            _ => "ok".into(),
        };
        self.note(LogEntry { at, url: url.into(), status: Some(status), ms, robots, outcome: outcome.clone() });
        if let Err(e) = read {
            return Err(FetchError::Transport { url: url.into(), detail: e.to_string() });
        }
        if outcome == "too large" {
            return Err(FetchError::TooLarge { url: url.into(), limit });
        }
        let mut resp = resp;
        resp.body.truncate(limit);
        Ok(resp)
    }

    fn close(&mut self, netloc: &str, why: String) {
        self.hosts.entry(netloc.to_string()).or_default().closed = Some(why);
    }

    /// The host's rules, asking its robots.txt the first time. An unavailable robots.txt closes the host.
    fn ensure_robots(&mut self, netloc: &str, host: &str) -> Result<(), FetchError> {
        if self.hosts.get(netloc).is_some_and(|h| h.robots.is_some()) {
            return Ok(());
        }
        if let Some(why) = self.hosts.get(netloc).and_then(|h| h.closed.clone()) {
            return Err(FetchError::HostClosed { host: netloc.into(), why });
        }
        let mut url = format!("{}/robots.txt", self.base_url(netloc));
        let mut answer = None;
        for _ in 0..=MAX_REDIRECTS {
            let r = match self.send(&url, &[], true, None) {
                Ok(r) => r,
                Err(e @ (FetchError::Budget(_) | FetchError::HostClosed { .. })) => return Err(e),
                Err(e) => {
                    self.close(netloc, format!("robots.txt: {e}"));
                    return Err(FetchError::RobotsUnavailable { host: netloc.into(), why: e.to_string() });
                }
            };
            if matches!(r.status, 301 | 302 | 303 | 307 | 308) && !r.is_challenge() {
                let to = self.location(&r)?;
                let to_host = split_url(&to).map(|(_, _, h)| h.to_string()).unwrap_or_default();
                if !on_site(&to_host, host) && !(self.policy.loopback() && to_host == host) {
                    self.close(netloc, "robots.txt redirected off the site".into());
                    return Err(FetchError::RobotsUnavailable {
                        host: netloc.into(),
                        why: format!("redirect to {to}"),
                    });
                }
                url = to;
                continue;
            }
            answer = Some(robots_answer(r.status, r.is_challenge(), &String::from_utf8_lossy(&r.body)));
            if r.is_challenge() || REFUSAL_STATUSES.contains(&r.status) && r.status != 401 && r.status != 403 {
                self.close(netloc, format!("robots.txt answered HTTP {}", r.status));
            }
            break;
        }
        let rules = match answer {
            Some(RobotsAnswer::Rules(r)) => Some(r),
            Some(RobotsAnswer::NoRules) => None,
            Some(RobotsAnswer::Unavailable) | None => {
                self.close(netloc, "robots.txt unavailable".into());
                return Err(FetchError::RobotsUnavailable {
                    host: netloc.into(),
                    why: "no answer about its rules".into(),
                });
            }
        };
        let state = self.hosts.entry(netloc.to_string()).or_default();
        if let Some(delay) = rules.as_ref().and_then(|r| r.applied_delay()) {
            state.pace = state.pace.slower(Duration::from_secs_f64(delay));
        }
        state.robots = Some(rules);
        Ok(())
    }

    fn location(&self, r: &Response) -> Result<String, FetchError> {
        let loc = r
            .header("location")
            .ok_or_else(|| FetchError::BadPayload(format!("redirect without location: {}", r.url)))?;
        if loc.starts_with("http://") || loc.starts_with("https://") {
            return Ok(loc.to_string());
        }
        let (scheme, netloc, _) = split_url(&r.url).expect("a checked URL");
        if loc.starts_with('/') && !loc.starts_with("//") {
            return Ok(format!("{scheme}://{netloc}{loc}"));
        }
        Err(FetchError::BadPayload(format!("unsupported redirect location {loc:?}")))
    }

    /// GET a catalog URL: robots.txt checked for every hop, redirects only on the store's site, a refusal closes
    /// the host. Any status that isn't a refusal is returned for the adapter to read (a 404 is an answer).
    pub fn get(
        &mut self,
        url: &str,
        extra: &[(&str, &str)],
        limiter: Option<&PlatformLimiter>,
    ) -> Result<Response, FetchError> {
        let (_, first_host) = self.check_url(url)?;
        let first_host = first_host.to_string();
        let mut url = url.to_string();
        for _ in 0..=MAX_REDIRECTS {
            let (netloc, host) = self.check_url(&url)?;
            let (netloc, host) = (netloc.to_string(), host.to_string());
            self.ensure_robots(&netloc, &host)?;
            let allowed =
                self.hosts[&netloc].robots.as_ref().expect("asked").as_ref().is_none_or(|r| r.can_fetch(&url));
            if !allowed {
                return Err(FetchError::Disallowed(url));
            }
            let r = self.send(&url, extra, false, limiter)?;
            if r.is_challenge() || REFUSAL_STATUSES.contains(&r.status) {
                let challenge = r.is_challenge();
                self.close(&netloc, format!("HTTP {}{}", r.status, if challenge { ", a challenge" } else { "" }));
                if let Some(l) = limiter {
                    if challenge {
                        l.halt();
                    } else if matches!(r.status, 429 | 430 | 503) {
                        l.slower(1.0 / (2.0 * l.interval().as_secs_f64()));
                    }
                }
                return Err(FetchError::Refused { url, status: r.status, challenge });
            }
            if matches!(r.status, 301 | 302 | 303 | 307 | 308) {
                let to = self.location(&r)?;
                let to_host = split_url(&to).map(|(_, _, h)| h.to_string()).unwrap_or_default();
                if !on_site(&to_host, &first_host) && !(self.policy.loopback() && to_host == first_host) {
                    return Err(FetchError::OffSite { from: url, to });
                }
                url = to;
                continue;
            }
            return Ok(r);
        }
        Err(FetchError::TooManyRedirects(url))
    }

    /// GET and parse JSON; any status but 2xx is an error.
    pub fn get_json(
        &mut self,
        url: &str,
        extra: &[(&str, &str)],
        limiter: Option<&PlatformLimiter>,
    ) -> Result<(serde_json::Value, Response), FetchError> {
        let r = self.get(url, extra, limiter)?;
        if !(200..300).contains(&r.status) {
            return Err(FetchError::Status { url: r.url.clone(), status: r.status });
        }
        Ok((r.json()?, r))
    }
}

/// The platform limiters a run shares.
#[derive(Clone)]
pub struct Limiters {
    pub shopify: Arc<PlatformLimiter>,
}

impl Default for Limiters {
    fn default() -> Self {
        Limiters { shopify: Arc::new(PlatformLimiter::shopify()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_split() {
        assert_eq!(split_url("https://r.com/a?b"), Some(("https", "r.com", "r.com")));
        assert_eq!(split_url("http://127.0.0.1:8080/x"), Some(("http", "127.0.0.1:8080", "127.0.0.1")));
        assert_eq!(split_url("https://u:p@r.com/"), None);
    }
}
