//! Resolve transport allowlists once, including the public resource advertised by the app.
use crate::config::McpConfig;
use http::{HeaderMap, Uri, header, uri::Authority};
use url::Url;

const LOOPBACK: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

fn host_entry(input: &str) -> Option<String> {
    if input == "::1" {
        return Some("[::1]".into());
    }
    let authority = input.parse::<Authority>().ok()?;
    let host = authority.host();
    if host.is_empty() || input.contains('@') {
        return None;
    }
    let name = url::Host::parse(host)
        .ok()?
        .to_string()
        .to_ascii_lowercase();
    if !host.starts_with('[')
        && !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
    {
        return None;
    }
    let suffix = input.get(host.len()..)?;
    if suffix.is_empty() {
        Some(name)
    } else {
        Some(format!(
            "{name}:{}",
            suffix.strip_prefix(':')?.parse::<u16>().ok()?
        ))
    }
}

fn origin_entry(input: &str, allow_any_port: bool) -> Option<String> {
    let (scheme, authority) = input.split_once("://")?;
    let default = match scheme {
        "http" => 80,
        "https" => 443,
        _ => return None,
    };
    let wildcard = allow_any_port && authority.ends_with(":*");
    let authority = if wildcard {
        authority.strip_suffix(":*")?
    } else {
        authority
    };
    let host = host_entry(authority)?;
    let parsed = host.parse::<Authority>().ok()?;
    if wildcard && parsed.port().is_some() {
        return None;
    }
    let port = if wildcard {
        "*".into()
    } else {
        parsed.port_u16().unwrap_or(default).to_string()
    };
    Some(format!("{scheme}://{}:{port}", parsed.host()))
}

fn add(entries: &mut Vec<String>, value: String) {
    if !entries.contains(&value) {
        entries.push(value);
    }
}

pub(crate) fn resolve(
    mcp: &mut McpConfig,
    resource: &str,
) -> Result<(), (&'static str, &'static str)> {
    let mut hosts = Vec::new();
    let mut origins = Vec::new();
    let default_hosts = mcp.allowed_hosts.is_empty();
    let default_origins = mcp.allowed_origins.is_empty();
    if default_hosts {
        hosts.extend(LOOPBACK.map(String::from));
    } else {
        for entry in &mcp.allowed_hosts {
            add(
                &mut hosts,
                host_entry(entry).ok_or((
                    "server.mcp.allowed_hosts",
                    "expected a hostname or host:port",
                ))?,
            );
        }
    }
    if default_origins {
        for host in LOOPBACK {
            for scheme in ["http", "https"] {
                origins.push(format!("{scheme}://{host}:*"));
            }
        }
    } else {
        for entry in &mcp.allowed_origins {
            add(
                &mut origins,
                origin_entry(entry, true).ok_or((
                    "server.mcp.allowed_origins",
                    "expected an HTTP(S) origin with an optional port",
                ))?,
            );
        }
    }
    if !resource.is_empty() {
        let invalid = ("auth.resource", "expected an absolute HTTP(S) resource URL");
        let url = Url::parse(resource).map_err(|_| invalid)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid);
        }
        let host = url.host_str().ok_or(invalid)?;
        let port = url.port_or_known_default().ok_or(invalid)?;
        if default_hosts {
            add(&mut hosts, host.to_owned());
            add(&mut hosts, format!("{host}:{port}"));
        }
        if default_origins {
            add(&mut origins, format!("{}://{host}:{port}", url.scheme()));
        }
    }
    mcp.allowed_hosts = hosts;
    mcp.allowed_origins = origins;
    Ok(())
}

// Framework-owned MCP streams and session operations run outside the rmcp service.
// Apply the same lists before any framework handler can act on the request.
pub(crate) fn check(mcp: &McpConfig, uri: &Uri, headers: &HeaderMap) -> Result<(), &'static str> {
    let host = match headers.get(header::HOST) {
        Some(value) => value.to_str().ok(),
        None => uri.authority().map(Authority::as_str),
    };
    let host = host.and_then(host_entry).ok_or("Invalid Host header")?;
    let authority = host
        .parse::<Authority>()
        .map_err(|_| "Invalid Host header")?;
    if !mcp
        .allowed_hosts
        .iter()
        .any(|entry| entry == &host || entry == authority.host())
    {
        return Err("Host header is not allowed");
    }
    if let Some(value) = headers.get(header::ORIGIN) {
        let origin = value
            .to_str()
            .ok()
            .and_then(|s| origin_entry(s, false))
            .ok_or("Invalid Origin header")?;
        let (base, _) = origin
            .rsplit_once(':')
            .expect("normalized origin includes port");
        let any_port = format!("{base}:*");
        if !mcp
            .allowed_origins
            .iter()
            .any(|entry| entry == &origin || entry == &any_port)
        {
            return Err("Origin header is not allowed");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_entries_during_config_resolution() {
        for entry in [
            "",
            "https://ledger.example",
            "ledger.example/mcp",
            "user@ledger.example",
            "ledger.example:65536",
            "*",
        ] {
            let mut cfg = McpConfig {
                allowed_hosts: vec![entry.into()],
                ..Default::default()
            };
            assert_eq!(
                resolve(&mut cfg, "").unwrap_err().0,
                "server.mcp.allowed_hosts",
                "{entry}"
            );
        }
        for entry in [
            "ledger.example",
            "file://ledger.example",
            "https://ledger.example/mcp",
            "https://ledger.example?x",
            "http://ledger.example:bad",
        ] {
            let mut cfg = McpConfig {
                allowed_origins: vec![entry.into()],
                ..Default::default()
            };
            assert_eq!(
                resolve(&mut cfg, "").unwrap_err().0,
                "server.mcp.allowed_origins",
                "{entry}"
            );
        }
        let mut cfg = McpConfig::default();
        resolve(&mut cfg, "https://[2001:db8::1]/mcp").unwrap();
        assert!(cfg.allowed_hosts.contains(&"[2001:db8::1]:443".into()));
        assert!(
            cfg.allowed_origins
                .contains(&"https://[2001:db8::1]:443".into())
        );
    }
}
