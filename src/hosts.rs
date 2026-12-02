//! `Host` header check against DNS rebinding.
//!
//! The mirror lends its `HF_TOKEN` to anyone on the LAN. Without this check, any web page
//! opened in a LAN browser could rebind its own domain to the mirror's IP address and, being
//! "same-origin", read private or gated repos through it. Browsers always send the page's
//! domain as `Host`, so refusing unknown host names closes that hole.

/// Suffixes of names that can't be registered publicly, so an attacker can't point them at
/// the mirror from the outside.
const PRIVATE_SUFFIXES: &[&str] = &[
    ".local",
    ".lan",
    ".home",
    ".internal",
    ".home.arpa",
    ".localdomain",
    ".localhost",
];

#[derive(Clone, Debug, Default)]
pub struct HostPolicy {
    any: bool,
    exact: Vec<String>,
    suffixes: Vec<String>,
}

impl HostPolicy {
    pub fn new(allowed: &[String]) -> Self {
        let mut policy = Self::default();
        for entry in allowed {
            let entry = entry.trim().trim_end_matches('.').to_ascii_lowercase();
            if entry == "*" {
                policy.any = true;
            } else if let Some(suffix) = entry.strip_prefix("*.") {
                policy.suffixes.push(format!(".{suffix}"));
            } else if !entry.is_empty() {
                policy.exact.push(entry);
            }
        }
        policy
    }

    /// Whether a request whose `Host` (or HTTP/2 authority) is `host` may be served.
    /// A missing host (HTTP/1.0) is accepted: browsers always send one.
    pub fn allows(&self, host: Option<&str>) -> bool {
        if self.any {
            return true;
        }
        let Some(host) = host else {
            return true;
        };
        let Some(name) = host_name(host) else {
            return false;
        };
        if name.parse::<std::net::IpAddr>().is_ok() {
            return true;
        }
        if name == "localhost" || !name.contains('.') {
            return true;
        }
        PRIVATE_SUFFIXES.iter().any(|s| name.ends_with(s))
            || self.exact.contains(&name)
            || self.suffixes.iter().any(|s| name.ends_with(s.as_str()))
    }
}

/// Lowercased host name without port, brackets or trailing dot. `None` if malformed.
fn host_name(host: &str) -> Option<String> {
    let host = host.trim();
    let name = if let Some(rest) = host.strip_prefix('[') {
        // [v6]:port
        let (addr, after) = rest.split_once(']')?;
        if !(after.is_empty() || after.starts_with(':')) {
            return None;
        }
        addr
    } else {
        match host.rsplit_once(':') {
            Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
            Some(_) => return None,
            None => host,
        }
    };
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    let valid = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b':'));
    valid.then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(allowed: &[&str]) -> HostPolicy {
        HostPolicy::new(&allowed.iter().map(|s| s.to_string()).collect::<Vec<_>>())
    }

    #[test]
    fn default_accepts_lan_names_only() {
        let p = policy(&[]);
        for ok in [
            "192.168.1.10:8080",
            "10.0.0.2",
            "[fe80::1]:8080",
            "[::1]",
            "localhost:8080",
            "mirror:8080",
            "mirror.lan:8080",
            "nas.local",
            "hf.home.arpa",
            "MIRROR.LAN.",
        ] {
            assert!(p.allows(Some(ok)), "{ok}");
        }
        for bad in [
            "evil.com",
            "evil.com:8080",
            "192.168.1.10.nip.io",
            "mirror.lan.evil.com",
            "a b",
            "evil.com:80x",
            "[::1]x",
        ] {
            assert!(!p.allows(Some(bad)), "{bad}");
        }
        assert!(p.allows(None));
    }

    #[test]
    fn configured_names() {
        let p = policy(&["hf.example.com", "*.ts.net"]);
        assert!(p.allows(Some("HF.example.com:8080")));
        assert!(p.allows(Some("box.tail1234.ts.net")));
        assert!(!p.allows(Some("example.com")));
        assert!(!p.allows(Some("ts.net")));
        assert!(policy(&["*"]).allows(Some("anything.example")));
    }
}
