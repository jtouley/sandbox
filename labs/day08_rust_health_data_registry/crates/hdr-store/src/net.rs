//! The one polite getter (feature `live`): every request is checked by the guard (HTTPS, a catalogued host,
//! public addresses), asked of robots.txt first (read once per host per run, and that read counts as a request),
//! paced (at least `min_interval_s` between two requests to a host, or the robots.txt crawl delay when longer),
//! sent with the original's user agent, capped at `max_requests` in all, and logged in the fetch log. A 401 or
//! 403 blocks the host for the rest of the run; a disallow is never fetched; a redirect is refused, not followed.
//! Like the original, `HDR_HTTPS_PROXY` (http://host:port) routes through a CONNECT proxy, which then does its
//! own DNS lookup, so the address check is advisory there.

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::guard::{public_addresses, validate_url, FetchRefused, USER_AGENT};
use crate::lake::{Attempt, FetchLog, RawFetch, Utc};
use crate::robots::{Robots, ROBOTS_AGENT};
use crate::socrata::Getter;

pub const MAX_BODY_BYTES: u64 = 256 * 1024 * 1024;

pub struct PoliteGetter {
    agent: ureq::Agent,
    pub allowed_hosts: Vec<String>,
    pub min_interval: Duration,
    pub max_requests: usize,
    pub requests: usize,
    last: HashMap<String, Instant>,
    robots: HashMap<String, Robots>,
    blocked: HashSet<String>,
    log: FetchLog,
}

impl PoliteGetter {
    pub fn new(
        lake: PathBuf,
        source: &str,
        allowed_hosts: Vec<String>,
        min_interval: Duration,
        max_requests: usize,
    ) -> Result<Self, FetchRefused> {
        let mut b = ureq::AgentBuilder::new()
            .redirects(0)
            .timeout_connect(Duration::from_secs(15))
            .timeout_read(Duration::from_secs(30))
            .user_agent(USER_AGENT);
        if let Ok(p) = std::env::var("HDR_HTTPS_PROXY") {
            if !p.trim().is_empty() {
                if !p.starts_with("http://") || p.contains('@') {
                    return Err(FetchRefused::new(
                        "proxy_config",
                        "HDR_HTTPS_PROXY must look like http://host:port (no credentials).",
                    ));
                }
                let proxy = ureq::Proxy::new(p.trim()).map_err(|_| {
                    FetchRefused::new(
                        "proxy_config",
                        "HDR_HTTPS_PROXY is not a valid proxy address.",
                    )
                })?;
                b = b.proxy(proxy);
            }
        }
        Ok(PoliteGetter {
            agent: b.build(),
            allowed_hosts,
            min_interval,
            max_requests,
            requests: 0,
            last: HashMap::new(),
            robots: HashMap::new(),
            blocked: HashSet::new(),
            log: FetchLog::new(&lake, source),
        })
    }

    fn wait_turn(&mut self, host: &str) {
        let delay = self
            .robots
            .get(host)
            .and_then(|r| r.crawl_delay(ROBOTS_AGENT))
            .map(Duration::from_secs_f64)
            .unwrap_or_default();
        let pace = self.min_interval.max(delay);
        if let Some(t) = self.last.get(host) {
            let since = t.elapsed();
            if since < pace {
                std::thread::sleep(pace - since);
            }
        }
    }

    /// One GET, guarded and paced: (status, body).
    fn send(&mut self, url: &str) -> Result<(u16, Vec<u8>), FetchRefused> {
        let checked = validate_url(url, &self.allowed_hosts)?;
        if self.blocked.contains(&checked.host) {
            return Err(FetchRefused::new("blocked", format!("{} refused this program's requests earlier in this run, so it is not asked again.", checked.host)));
        }
        if self.requests >= self.max_requests {
            return Err(FetchRefused::new(
                "request_budget",
                format!(
                    "the run's budget of {} requests is spent",
                    self.max_requests
                ),
            ));
        }
        public_addresses(&checked.host)?;
        self.wait_turn(&checked.host);
        self.requests += 1;
        let resp = self.agent.get(url).set("Accept", "*/*").call();
        self.last.insert(checked.host.clone(), Instant::now());
        let resp = match resp {
            Ok(r) => r,
            Err(ureq::Error::Status(_, r)) => r,
            Err(e) => {
                return Err(FetchRefused::new(
                    "network",
                    format!("the request to {} failed ({e})", checked.host),
                ))
            }
        };
        let status = resp.status();
        let mut body = Vec::new();
        resp.into_reader()
            .take(MAX_BODY_BYTES + 1)
            .read_to_end(&mut body)
            .map_err(|_| FetchRefused::new("damaged", "the answer was cut off"))?;
        if body.len() as u64 > MAX_BODY_BYTES {
            return Err(FetchRefused::new(
                "too_large",
                "the answer is larger than this program reads",
            ));
        }
        Ok((status, body))
    }

    fn rules(&mut self, host: &str) -> Result<(), FetchRefused> {
        if self.robots.contains_key(host) {
            return Ok(());
        }
        let url = format!("https://{host}/robots.txt");
        self.wait_turn(host); // so attempted_at is the time the request went out, after any pause
        let now = Utc::now();
        let (status, body) = self.send(&url)?;
        let _ = self.log.record(
            &url,
            now,
            &Attempt {
                ok: status == 200,
                http_status: Some(status),
                size: Some(body.len() as u64),
                error: (status != 200).then_some("robots.txt"),
                ..Default::default()
            },
        );
        if status == 401 || status == 403 {
            self.blocked.insert(host.to_string());
            return Err(FetchRefused { code: "blocked", message: format!("{host} refused this program's request for its robots.txt (status {status}), so nothing is fetched from it in this run. This is recorded and not worked around."), status: Some(status) });
        }
        if status >= 500 {
            return Err(FetchRefused::new(
                "robots_unreadable",
                format!("{host}'s robots.txt could not be read (status {status})"),
            ));
        }
        self.robots.insert(
            host.to_string(),
            Robots::from_status(status, &String::from_utf8_lossy(&body)),
        );
        Ok(())
    }
}

impl Getter for PoliteGetter {
    fn get(&mut self, url: &str) -> Result<RawFetch, FetchRefused> {
        let checked = validate_url(url, &self.allowed_hosts)?;
        self.rules(&checked.host)?;
        if !self.robots[&checked.host].can_fetch(ROBOTS_AGENT, &checked.target) {
            let e = FetchRefused::new(
                "robots_disallowed",
                format!(
                    "{}'s robots.txt does not allow this page, so it is not fetched.",
                    checked.host
                ),
            );
            let _ = self.log.record(
                url,
                Utc::now(),
                &Attempt {
                    error: Some(&e.message),
                    code: Some(e.code),
                    ..Default::default()
                },
            );
            return Err(e);
        }
        self.wait_turn(&checked.host);
        let now = Utc::now();
        let (status, body) = match self.send(url) {
            Ok(x) => x,
            Err(e) => {
                let _ = self.log.record(
                    url,
                    now,
                    &Attempt {
                        error: Some(&e.message),
                        code: Some(e.code),
                        ..Default::default()
                    },
                );
                return Err(e);
            }
        };
        if status != 200 {
            if status == 401 || status == 403 {
                self.blocked.insert(checked.host.clone());
            }
            let msg = format!("{} answered {status}", checked.host);
            let _ = self.log.record(
                url,
                now,
                &Attempt {
                    http_status: Some(status),
                    error: Some(&msg),
                    code: Some("http_status"),
                    ..Default::default()
                },
            );
            return Err(FetchRefused {
                code: "http_status",
                message: msg,
                status: Some(status),
            });
        }
        let f = RawFetch::new(url, body, now);
        let _ = self.log.record(
            url,
            now,
            &Attempt {
                ok: true,
                http_status: Some(200),
                size: Some(f.content.len() as u64),
                sha256: Some(&f.sha256),
                ..Default::default()
            },
        );
        Ok(f)
    }
}
