//! Signal v2 client finite state machine and target URL validation.

use alloc::string::{String, ToString};

use crate::{SignalError, WS_PATH};

/// Explicit Signal v2 client finite state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientState {
    #[default]
    Idle,
    Connecting,
    Attached,
    Handover,
    Reconnecting,
    Closed,
}

impl ClientState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Connecting => "connecting",
            Self::Attached => "attached",
            Self::Handover => "handover",
            Self::Reconnecting => "reconnecting",
            Self::Closed => "closed",
        }
    }
}

/// Validates allowed transitions in the 6-state client FSM.
pub fn valid_client_transition(from: ClientState, to: ClientState) -> bool {
    if from == ClientState::Closed {
        return false;
    }
    if to == ClientState::Closed {
        return true;
    }
    match from {
        ClientState::Idle => to == ClientState::Connecting,
        ClientState::Connecting => matches!(to, ClientState::Attached | ClientState::Reconnecting),
        ClientState::Attached => matches!(to, ClientState::Handover | ClientState::Reconnecting),
        ClientState::Handover => matches!(to, ClientState::Attached | ClientState::Reconnecting),
        ClientState::Reconnecting => {
            matches!(to, ClientState::Attached | ClientState::Connecting)
        }
        ClientState::Closed => false,
    }
}

/// Rejects invalid migrate URLs and blocks downgrades to plaintext `ws://`
/// unless the client's active URL already uses `ws://`.
pub fn is_valid_migrate_url(active_url: &str, mig_url: &str) -> bool {
    if mig_url.is_empty() {
        return true;
    }
    let Ok(parsed) = parse_connector_target(mig_url, WS_PATH) else {
        return false;
    };
    if parsed.ws_only {
        return active_url
            .as_bytes()
            .get(..5)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"ws://"));
    }
    true
}

/// Parsed connector target derived from a `host:port` or `ws://`/`wss://` URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedTarget {
    pub host_port: String,
    pub host: String,
    pub ws_url: String,
    pub ws_only: bool,
}

/// Parse a target string (`host:port`, `[::1]:443`, `wss://...`, or `ws://...`).
pub fn parse_connector_target(
    target: &str,
    default_ws_path: &str,
) -> Result<ParsedTarget, SignalError> {
    if target.is_empty() {
        return Err(SignalError::Invalid("empty target"));
    }
    if let Some((scheme, rest)) = target.split_once("://") {
        let lower_ws = scheme.eq_ignore_ascii_case("ws");
        let lower_wss = scheme.eq_ignore_ascii_case("wss");
        let lower_https = scheme.eq_ignore_ascii_case("https");
        if !lower_ws && !lower_wss && !lower_https {
            return Err(SignalError::Invalid("unsupported scheme"));
        }
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        if authority.is_empty() {
            return Err(SignalError::Invalid("invalid target URL"));
        }
        // Reject userinfo (`user@host`), whitespace, and ASCII control characters.
        if authority.as_bytes().contains(&b'@')
            || target.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'\\')
        {
            return Err(SignalError::Invalid("invalid target URL"));
        }
        let (host, opt_port) = split_host_optional_port(authority)
            .map_err(|_| SignalError::Invalid("invalid host"))?;
        if host.is_empty() {
            return Err(SignalError::Invalid("missing host"));
        }
        let port = match opt_port {
            Some(p) => p,
            None if lower_ws => "80",
            None => "443",
        };
        let host_port = join_host_port(host, port);
        let ws_url = if lower_https {
            let mut s = String::with_capacity(6 + rest.len());
            s.push_str("wss://");
            s.push_str(rest);
            s
        } else {
            target.to_string()
        };
        return Ok(ParsedTarget {
            host_port,
            host: host.to_string(),
            ws_url,
            ws_only: lower_ws,
        });
    }

    if target
        .bytes()
        .any(|b| b <= 0x20 || b == 0x7f || matches!(b, b'/' | b'?' | b'#' | b'\\' | b'@'))
    {
        return Err(SignalError::Invalid("invalid target host:port"));
    }
    let (host, opt_port) = split_host_optional_port(target)
        .map_err(|_| SignalError::Invalid("invalid target host:port"))?;
    let port = opt_port.ok_or(SignalError::Invalid("invalid target host:port"))?;
    if host.is_empty() || port.is_empty() {
        return Err(SignalError::Invalid("invalid target host:port"));
    }
    let host_port = join_host_port(host, port);
    let (leading_slash, path) = if default_ws_path.is_empty() {
        ("", WS_PATH)
    } else if default_ws_path.starts_with('/') {
        ("", default_ws_path)
    } else {
        ("/", default_ws_path)
    };
    let mut ws_url = String::with_capacity(6 + host_port.len() + leading_slash.len() + path.len());
    ws_url.push_str("wss://");
    ws_url.push_str(&host_port);
    ws_url.push_str(leading_slash);
    ws_url.push_str(path);
    Ok(ParsedTarget {
        host_port,
        host: host.to_string(),
        ws_url,
        ws_only: false,
    })
}

fn split_host_optional_port(authority: &str) -> Result<(&str, Option<&str>), ()> {
    if authority.as_bytes().contains(&b'@') {
        return Err(());
    }
    let bytes = authority.as_bytes();
    if bytes.first() == Some(&b'[') {
        let close = bytes[1..].iter().position(|&b| b == b']').ok_or(())? + 1;
        let host = &authority[1..close];
        if host.is_empty() || host.parse::<core::net::Ipv6Addr>().is_err() {
            return Err(());
        }
        let rest = &authority[close + 1..];
        if rest.is_empty() {
            return Ok((host, None));
        }
        let port = rest.strip_prefix(':').ok_or(())?;
        validate_port(port)?;
        return Ok((host, Some(port)));
    }
    if bytes.contains(&b'[') || bytes.contains(&b']') {
        return Err(());
    }
    if let Some(colon) = bytes.iter().rposition(|&b| b == b':') {
        let host = &authority[..colon];
        if host.is_empty() || host.as_bytes().contains(&b':') {
            // Bare IPv6 literal without brackets is invalid with a port.
            return Err(());
        }
        let port = &authority[colon + 1..];
        validate_port(port)?;
        Ok((host, Some(port)))
    } else {
        Ok((authority, None))
    }
}

fn validate_port(port: &str) -> Result<(), ()> {
    if port.is_empty() {
        return Err(());
    }
    let mut n: u32 = 0;
    for &b in port.as_bytes() {
        if !b.is_ascii_digit() {
            return Err(());
        }
        n = n
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as u32))
            .ok_or(())?;
        if n > u16::MAX as u32 {
            return Err(());
        }
    }
    if n == 0 {
        return Err(());
    }
    Ok(())
}

fn join_host_port(host: &str, port: &str) -> String {
    if host.as_bytes().contains(&b':') {
        let mut s = String::with_capacity(host.len() + port.len() + 3);
        s.push('[');
        s.push_str(host);
        s.push_str("]:");
        s.push_str(port);
        s
    } else {
        let mut s = String::with_capacity(host.len() + port.len() + 1);
        s.push_str(host);
        s.push(':');
        s.push_str(port);
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{action_for_close_code, CloseAction, CloseCode};

    #[test]
    fn fsm_transitions_enforced() {
        assert!(valid_client_transition(
            ClientState::Idle,
            ClientState::Connecting
        ));
        assert!(!valid_client_transition(
            ClientState::Idle,
            ClientState::Attached
        ));
        assert!(valid_client_transition(
            ClientState::Connecting,
            ClientState::Attached
        ));
        assert!(valid_client_transition(
            ClientState::Connecting,
            ClientState::Reconnecting
        ));
        assert!(valid_client_transition(
            ClientState::Attached,
            ClientState::Handover
        ));
        assert!(valid_client_transition(
            ClientState::Attached,
            ClientState::Reconnecting
        ));
        assert!(valid_client_transition(
            ClientState::Handover,
            ClientState::Attached
        ));
        assert!(valid_client_transition(
            ClientState::Handover,
            ClientState::Reconnecting
        ));
        assert!(valid_client_transition(
            ClientState::Reconnecting,
            ClientState::Connecting
        ));
        assert!(valid_client_transition(
            ClientState::Reconnecting,
            ClientState::Attached
        ));
        assert!(valid_client_transition(
            ClientState::Attached,
            ClientState::Closed
        ));
        assert!(!valid_client_transition(
            ClientState::Closed,
            ClientState::Idle
        ));
        assert!(!valid_client_transition(
            ClientState::Closed,
            ClientState::Closed
        ));
    }

    #[test]
    fn close_code_actions_including_unknown() {
        for c in [
            CloseCode::Drain,
            CloseCode::CallFull,
            CloseCode::Unavailable,
        ] {
            assert_eq!(action_for_close_code(c), CloseAction::RetryBackoff);
        }
        for c in [CloseCode::ResumeExpired, CloseCode::Unauthorized] {
            assert_eq!(action_for_close_code(c), CloseAction::RefreshToken);
        }
        for c in [
            CloseCode::Unspecified,
            CloseCode::Leave,
            CloseCode::Replaced,
            CloseCode::Kicked,
            CloseCode::CallEnded,
            CloseCode::Forbidden,
            CloseCode::E2eeRequired,
            CloseCode::StaleGeneration,
            CloseCode::Invalid,
            CloseCode::Unknown(999),
        ] {
            assert_eq!(action_for_close_code(c), CloseAction::Terminal);
        }
    }

    #[test]
    fn migrate_url_blocks_downgrade() {
        assert!(is_valid_migrate_url("sfu.example.com:443", ""));
        assert!(is_valid_migrate_url(
            "sfu.example.com:443",
            "sfu2.example.com:443"
        ));
        assert!(is_valid_migrate_url(
            "sfu.example.com:443",
            "wss://sfu2.example.com/signal/v2"
        ));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "ws://sfu2.example.com/signal/v2"
        ));
        assert!(!is_valid_migrate_url(
            "wss://sfu.example.com/signal/v2",
            "ws://sfu2.example.com/signal/v2"
        ));
        assert!(is_valid_migrate_url(
            "ws://localhost:8080/signal/v2",
            "ws://localhost:8081/signal/v2"
        ));
        assert!(is_valid_migrate_url(
            "sfu.example.com:443",
            "https://sfu2.example.com"
        ));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "http://sfu2.example.com"
        ));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "wss:///signal/v2"
        ));
        assert!(!is_valid_migrate_url("sfu.example.com:443", "not-a-host"));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "user@sfu2.example.com:443"
        ));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "wss://user@sfu2.example.com/signal/v2"
        ));
        assert!(!is_valid_migrate_url("sfu.example.com:443", "[not-v6]:443"));
        assert!(!is_valid_migrate_url(
            "sfu.example.com:443",
            "wss://[not-v6]/signal/v2"
        ));
        assert!(is_valid_migrate_url("sfu.example.com:443", "[::1]:443"));
        assert!(is_valid_migrate_url(
            "sfu.example.com:443",
            "wss://[::1]/signal/v2"
        ));
    }

    #[test]
    fn parse_connector_targets() {
        let p = parse_connector_target("sfu.example.com:443", "").unwrap();
        assert_eq!(p.host_port, "sfu.example.com:443");
        assert_eq!(p.host, "sfu.example.com");
        assert_eq!(p.ws_url, "wss://sfu.example.com:443/signal/v2");
        assert!(!p.ws_only);

        let v6 = parse_connector_target("[::1]:8443", "custom").unwrap();
        assert_eq!(v6.host_port, "[::1]:8443");
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.ws_url, "wss://[::1]:8443/custom");

        let wss = parse_connector_target("wss://edge.stream.io/v2", "").unwrap();
        assert_eq!(wss.host_port, "edge.stream.io:443");
        assert!(!wss.ws_only);

        let https = parse_connector_target("https://sfu.example.com/signal/v2", "").unwrap();
        assert_eq!(https.host_port, "sfu.example.com:443");
        assert_eq!(https.host, "sfu.example.com");
        assert_eq!(https.ws_url, "wss://sfu.example.com/signal/v2");
        assert!(!https.ws_only);

        let https_port =
            parse_connector_target("https://sfu.example.com:8443/signal/v2?x=1", "").unwrap();
        assert_eq!(https_port.host_port, "sfu.example.com:8443");
        assert_eq!(
            https_port.ws_url,
            "wss://sfu.example.com:8443/signal/v2?x=1"
        );
        assert!(!https_port.ws_only);

        let ws = parse_connector_target("ws://127.0.0.1/sig", "").unwrap();
        assert_eq!(ws.host_port, "127.0.0.1:80");
        assert!(ws.ws_only);

        assert!(parse_connector_target("", "").is_err());
        assert!(parse_connector_target("sfu.example.com", "").is_err());
        assert!(parse_connector_target("http://sfu.example.com", "").is_err());
        assert!(parse_connector_target("sfu.example.com:443/path", "").is_err());
        assert!(parse_connector_target("user@sfu.example.com:443", "").is_err());
        assert!(parse_connector_target("wss://user@sfu.example.com/v2", "").is_err());
        assert!(parse_connector_target("[not-v6]:443", "").is_err());
        assert!(parse_connector_target("wss://sfu.example.com/\x00bad", "").is_err());
        assert!(parse_connector_target("sfu.example.com:443\x7f", "").is_err());
    }
}
