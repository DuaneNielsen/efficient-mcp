//! Host-only administration of runner tokens through the configured framework store.
use crate::api_tokens::{now, prepare};
use crate::app::App;
use crate::config::ConfigSource;
use crate::runtime::{open_store, resolve_config};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::process::ExitCode;

const USAGE: &str = "api-token mint --subject USER --label LABEL --scopes LIST --out FILE [--expires-in SECONDS]\napi-token list [--subject USER]\napi-token revoke --id ID [--subject USER]";

pub(crate) async fn run(app: &App, src: &ConfigSource, args: &[String]) -> ExitCode {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    match execute(app, src, args).await {
        Ok(metadata) => {
            println!("{metadata}");
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("api-token: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn execute(app: &App, src: &ConfigSource, args: &[String]) -> Result<Value, String> {
    let (command, args) = args.split_first().ok_or(USAGE)?;
    let flags: &[&str] = match command.as_str() {
        "mint" => &["--subject", "--label", "--scopes", "--out", "--expires-in"],
        "list" => &["--subject"],
        "revoke" => &["--subject", "--id"],
        _ => return Err(USAGE.into()),
    };
    let mut options = BTreeMap::new();
    for pair in args.chunks(2) {
        if pair.len() != 2 || !flags.contains(&pair[0].as_str()) || pair[1].starts_with("--") {
            return Err(USAGE.into());
        }
        if options.insert(pair[0].as_str(), pair[1].as_str()).is_some() {
            return Err("duplicate option".into());
        }
    }
    let required = |key| {
        options
            .get(key)
            .copied()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("missing value for {key}"))
    };
    let cfg = resolve_config(app, src).map_err(|_| "invalid framework configuration")?;
    let auth = &cfg.framework.auth;
    if !auth.enabled || !auth.api_tokens.enabled {
        return Err(
            "enable auth.enabled and auth.api_tokens.enabled in the service configuration".into(),
        );
    }
    let issuer = auth.identity_issuer();
    let store = open_store(app, &cfg, Default::default())
        .await
        .map_err(|_| "could not open configured framework store")?;
    match command.as_str() {
        "mint" => {
            let subject = required("--subject")?;
            let scopes: Vec<String> = required("--scopes")?
                .split(|c: char| c == ',' || c.is_whitespace())
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
            if scopes.is_empty()
                || (!auth.scopes_supported.is_empty()
                    && scopes.iter().any(|s| !auth.scopes_supported.contains(s)))
            {
                return Err("supply scopes supported by the configured service".into());
            }
            let expires_in = options
                .get("--expires-in")
                .map(|v| v.parse::<u64>())
                .transpose()
                .map_err(|_| "invalid --expires-in seconds")?;
            let (record, minted) = prepare(
                &auth.api_tokens,
                issuer,
                subject,
                required("--label")?.into(),
                scopes,
                expires_in,
            )
            .map_err(|e| e.to_string())?;
            let operator = operator_name()?;
            let metadata = json!({"id":record.info.id,"subject":subject,"label":record.info.label,"scopes":record.info.scopes,"expires_at":record.info.expires_at,"minted_by":operator});
            let out = Path::new(required("--out")?);
            write_secret(out, &minted.token)?;
            if store
                .insert_api_token(record, Some(operator))
                .await
                .is_err()
            {
                std::fs::remove_file(out).map_err(
                    |_| "token insertion failed; remove the output file before retrying",
                )?;
                return Err("token insertion failed".into());
            }
            Ok(metadata)
        }
        "list" => {
            let rows = store
                .operator_list_tokens(
                    issuer.to_owned(),
                    options.get("--subject").map(|s| (*s).to_owned()),
                )
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({"tokens":rows}))
        }
        _ => {
            let id = required("--id")?;
            let record = store
                .api_token(id.into())
                .await
                .map_err(|e| e.to_string())?
                .filter(|r| {
                    r.issuer == issuer && options.get("--subject").is_none_or(|s| *s == r.subject)
                })
                .ok_or("API token not found")?;
            store
                .revoke_api_token(id.into(), issuer.to_owned(), record.subject, now())
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({"id":id}))
        }
    }
}

#[cfg(unix)]
fn operator_name() -> Result<String, String> {
    let id = std::process::Command::new("id")
        .arg("-un")
        .output()
        .map_err(|_| "cannot determine local operator")?;
    let name = String::from_utf8_lossy(&id.stdout).trim().to_owned();
    if id.status.success() && !name.is_empty() {
        Ok(name)
    } else {
        Err("cannot determine local operator".into())
    }
}
#[cfg(not(unix))]
fn operator_name() -> Result<String, String> {
    Err("operator mint requires a Unix account and mode-0600 output".into())
}

#[cfg(unix)]
fn write_secret(out: &Path, secret: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut file =
        tempfile::NamedTempFile::new_in(parent).map_err(|_| "cannot create private output file")?;
    file.as_file()
        .set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|_| "cannot set mode 0600")?;
    writeln!(file, "{secret}")
        .and_then(|_| file.as_file().sync_all())
        .map_err(|_| "cannot write private output file")?;
    file.persist_noclobber(out)
        .map_err(|_| "cannot create output file (destination must be a new path)")?;
    Ok(())
}
#[cfg(not(unix))]
fn write_secret(_: &Path, _: &str) -> Result<(), String> {
    Err("operator mint requires mode-0600 output".into())
}
