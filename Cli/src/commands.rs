//! Command implementations.
//!
//! Config-editing commands follow the same sequence: parse the config, apply
//! the edit in memory, write it atomically, then ask the Hub to reload. If the
//! Hub rejects the reload, the previous file is restored and the pending token
//! is never printed.

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde_json::Value;
use toml_edit::DocumentMut;
use uuid::Uuid;

use crate::admin::{Admin, AdminClient};
use crate::cli::{Cli, Command, ProxyCommand, RoleArg, TokenCommand};
use crate::config::{self, NewProxy, NewToken, Trust};
use crate::crypto;

/// Execute a parsed command.
pub fn run(cli: Cli, out: &mut dyn Write) -> Result<()> {
    match &cli.command {
        Command::Agents => {
            let admin = admin_client(&cli)?;
            let body = admin.agents()?;
            print_body(out, &body)
        }
        Command::Token { command } => match command {
            TokenCommand::Issue { role } => {
                let config_path = require_config(&cli)?;
                let admin = admin_client(&cli)?;
                issue_role_token(&config_path, *role, &admin, out)
            }
            TokenCommand::List => {
                let config_path = require_config(&cli)?;
                list_role_tokens(&config_path, out)
            }
            TokenCommand::Revoke { id } => {
                let config_path = require_config(&cli)?;
                let admin = admin_client(&cli)?;
                revoke_role_token(&config_path, id, &admin, out)
            }
            TokenCommand::Rotate => {
                let config_path = require_config(&cli)?;
                let admin = admin_client(&cli)?;
                rotate_shared_token(&config_path, &admin, out)
            }
        },
        Command::Proxy { command } => match command {
            ProxyCommand::Issue { machine, name } => {
                let config_path = require_config(&cli)?;
                let admin = admin_client(&cli)?;
                issue_proxy_token(&config_path, machine, name.as_deref(), &admin, out)
            }
            ProxyCommand::Revoke { id } => {
                let config_path = require_config(&cli)?;
                let admin = admin_client(&cli)?;
                revoke_proxy_token(&config_path, id, &admin, out)
            }
        },
        Command::Kick { target } => {
            validate_target(target)?;
            let admin = admin_client(&cli)?;
            let body = admin.kick(target)?;
            print_body(out, &body)
        }
        Command::Unkick { target } => {
            validate_target(target)?;
            let admin = admin_client(&cli)?;
            let body = admin.unkick(target)?;
            print_body(out, &body)
        }
        Command::Move {
            target,
            machine,
            harness,
            name,
        } => {
            validate_target(target)?;
            validate_component("--machine", machine)?;
            validate_component("--harness", harness)?;
            if let Some(name) = name {
                validate_component("--name", name)?;
            }
            let admin = admin_client(&cli)?;
            let body = admin.move_agent(target, machine, harness, name.as_deref())?;
            print_body(out, &body)
        }
        Command::Release { target } => {
            validate_target(target)?;
            let admin = admin_client(&cli)?;
            let body = admin.release(target)?;
            print_body(out, &body)
        }
        Command::ReissueSession { target } => {
            validate_target(target)?;
            let admin = admin_client(&cli)?;
            let body = admin.reissue_session(target)?;
            print_body(out, &body)
        }
        Command::ResetSession { target } => {
            validate_target(target)?;
            let admin = admin_client(&cli)?;
            let body = admin.reset_session(target)?;
            print_body(out, &body)
        }
        Command::Reload => {
            let config_path = require_config(&cli)?;
            let admin = admin_client(&cli)?;
            let bytes = std::fs::read(&config_path)
                .with_context(|| format!("reading config {}", config_path.display()))?;
            let body = admin.reload(&crypto::sha256_hex(&bytes))?;
            print_body(out, &body)
        }
    }
}

/// Issue a `cm2_` role token and append its verifier to `[[auth.tokens]]`.
pub fn issue_role_token(
    config_path: &Path,
    role: RoleArg,
    admin: &dyn Admin,
    out: &mut dyn Write,
) -> Result<()> {
    let token = crypto::new_role_token();
    let id = Uuid::now_v7().to_string();
    edit_and_reload(config_path, admin, |doc| {
        config::require_trust(doc, Trust::Credential)?;
        let pepper = checked_pepper(doc)?;
        let hash = crypto::credential_hash(&pepper, &token);
        config::push_token(
            doc,
            NewToken {
                id: &id,
                role: role.as_str(),
                hmac_sha256: &hash,
            },
        )
    })?;
    writeln!(out, "issued {role} role token id={id}")?;
    writeln!(out, "{token}")?;
    writeln!(out, "store this token now; it will not be shown again")?;
    Ok(())
}

/// List role tokens. The raw token and its verifier are never stored, so only
/// ids, roles, and revocation state are available.
pub fn list_role_tokens(config_path: &Path, out: &mut dyn Write) -> Result<()> {
    let doc = config::read_document(config_path)?;
    let records = config::token_records(&doc)?;
    if records.is_empty() {
        writeln!(out, "no role tokens configured")?;
        return Ok(());
    }
    writeln!(out, "{:<36}  {:<8}  REVOKED", "ID", "ROLE")?;
    for record in records {
        writeln!(
            out,
            "{:<36}  {:<8}  {}",
            record.id,
            record.role,
            if record.revoked { "yes" } else { "no" }
        )?;
    }
    Ok(())
}

/// Revoke a role token by id.
pub fn revoke_role_token(
    config_path: &Path,
    id: &str,
    admin: &dyn Admin,
    out: &mut dyn Write,
) -> Result<()> {
    if id.trim().is_empty() {
        bail!("token id must not be empty");
    }
    edit_and_reload(config_path, admin, |doc| config::revoke_token(doc, id))?;
    writeln!(out, "revoked role token {id}")?;
    Ok(())
}

/// Replace the shared/global token. Existing connections stay connected; new
/// handshakes must use the new token.
pub fn rotate_shared_token(
    config_path: &Path,
    admin: &dyn Admin,
    out: &mut dyn Write,
) -> Result<()> {
    let token = crypto::new_shared_token();
    edit_and_reload(config_path, admin, |doc| {
        config::require_trust(doc, Trust::Shared)?;
        config::set_shared_token(doc, &token)
    })?;
    writeln!(out, "rotated shared token")?;
    writeln!(out, "{token}")?;
    writeln!(
        out,
        "store this token now; existing connections stay connected"
    )?;
    Ok(())
}

/// Issue a `cmp_` proxy token bound to a machine code.
pub fn issue_proxy_token(
    config_path: &Path,
    machine_code: &str,
    name: Option<&str>,
    admin: &dyn Admin,
    out: &mut dyn Write,
) -> Result<()> {
    validate_machine_code(machine_code)?;
    if let Some(name) = name
        && name.trim().is_empty()
    {
        bail!("--name must not be empty");
    }
    let machine = name.unwrap_or(machine_code);
    let token = crypto::new_proxy_token();
    let id = Uuid::now_v7().to_string();
    edit_and_reload(config_path, admin, |doc| {
        match config::trust(doc)? {
            Some(Trust::Shared | Trust::Credential) => {}
            None => bail!(
                "missing [auth].trust (expected \"shared\" or \"credential\"); \
                 cmctl targets the protocol v2 §16 config"
            ),
        }
        let pepper = checked_pepper(doc)?;
        let hash = crypto::credential_hash(&pepper, &token);
        config::push_proxy(
            doc,
            NewProxy {
                id: &id,
                machine,
                machine_code,
                hmac_sha256: &hash,
            },
        )
    })?;
    writeln!(out, "issued proxy token id={id} machine={machine}")?;
    writeln!(out, "{token}")?;
    writeln!(
        out,
        "store this token in the proxy configuration now; it will not be shown again"
    )?;
    Ok(())
}

/// Revoke a proxy token by id.
pub fn revoke_proxy_token(
    config_path: &Path,
    id: &str,
    admin: &dyn Admin,
    out: &mut dyn Write,
) -> Result<()> {
    if id.trim().is_empty() {
        bail!("proxy id must not be empty");
    }
    edit_and_reload(config_path, admin, |doc| config::revoke_proxy(doc, id))?;
    writeln!(out, "revoked proxy token {id}")?;
    Ok(())
}

/// Apply `edit`, atomically replace the config, and reload the Hub. On reload
/// failure the previous bytes are restored.
fn edit_and_reload<T>(
    config_path: &Path,
    admin: &dyn Admin,
    edit: impl FnOnce(&mut DocumentMut) -> Result<T>,
) -> Result<T> {
    let original = std::fs::read(config_path)
        .with_context(|| format!("reading config {}", config_path.display()))?;
    let text = std::str::from_utf8(&original)
        .with_context(|| format!("config {} is not valid UTF-8", config_path.display()))?;
    let mut doc = text
        .parse::<DocumentMut>()
        .with_context(|| format!("parsing config {}", config_path.display()))?;
    let value = edit(&mut doc)?;
    let updated = doc.to_string().into_bytes();
    let checksum = crypto::sha256_hex(&updated);
    config::atomic_write(config_path, &updated, 0o600)?;
    match admin.reload(&checksum) {
        Ok(_) => Ok(value),
        Err(reload_error) => match config::atomic_write(config_path, &original, 0o600) {
            Ok(()) => Err(reload_error.context(format!(
                "the hub rejected the change; {} was restored",
                config_path.display()
            ))),
            Err(restore_error) => Err(reload_error.context(format!(
                "the hub rejected the change and restoring {} failed: {restore_error:#}",
                config_path.display()
            ))),
        },
    }
}

fn checked_pepper(doc: &DocumentMut) -> Result<String> {
    let pepper = config::pepper(doc)?;
    if pepper.chars().count() < 16 {
        bail!("auth.pepper must be at least 16 characters");
    }
    Ok(pepper.to_string())
}

fn validate_machine_code(code: &str) -> Result<()> {
    if code.is_empty() {
        bail!("--machine must not be empty");
    }
    if code.len() > 256 {
        bail!("--machine is too long (maximum 256 characters)");
    }
    if !code.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        bail!("--machine must be a hexadecimal machine code");
    }
    Ok(())
}

fn validate_target(target: &str) -> Result<()> {
    if target.trim().is_empty() {
        bail!("target must not be empty");
    }
    Ok(())
}

fn validate_component(flag: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{flag} must not be empty");
    }
    Ok(())
}

fn require_config(cli: &Cli) -> Result<PathBuf> {
    cli.config
        .clone()
        .ok_or_else(|| anyhow::anyhow!("--config <hub.toml> is required for this command"))
}

fn admin_client(cli: &Cli) -> Result<AdminClient> {
    let secret = admin_secret(cli)?;
    AdminClient::new(&cli.hub, secret)
}

fn admin_secret(cli: &Cli) -> Result<String> {
    let path = match &cli.admin_secret_file {
        Some(path) => path.clone(),
        None => default_admin_secret_path(cli.config.as_deref())?,
    };
    read_admin_secret(&path)
}

fn default_admin_secret_path(config_path: Option<&Path>) -> Result<PathBuf> {
    let base = match config_path {
        Some(config_path) => {
            let doc = config::read_document(config_path)?;
            match config::server_state_dir(&doc)? {
                Some(state_dir) => state_dir,
                None => config::server_data_dir(&doc)?,
            }
        }
        None => PathBuf::from(config::DEFAULT_DATA_DIR),
    };
    Ok(base.join("admin.secret"))
}

fn read_admin_secret(path: &Path) -> Result<String> {
    #[cfg(unix)]
    check_permissions(path)?;

    let bytes =
        std::fs::read(path).with_context(|| format!("reading admin secret {}", path.display()))?;
    let text = std::str::from_utf8(&bytes)
        .with_context(|| format!("admin secret {} is not valid UTF-8", path.display()))?;
    let secret = text.trim_end_matches(['\r', '\n']);
    if secret.is_empty() {
        bail!("admin secret {} is empty", path.display());
    }
    if secret.contains(['\r', '\n']) {
        bail!("admin secret {} must contain a single line", path.display());
    }
    Ok(secret.to_string())
}

/// Refuse to use an admin secret that other users can read. The Hub creates
/// this file with mode 0600; a looser mode is an operational error, not
/// something `cmctl` silently papers over.
#[cfg(unix)]
fn check_permissions(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(metadata) = std::fs::metadata(path) {
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            bail!(
                "admin secret {} has mode {mode:04o}; expected 0600 (chmod 600)",
                path.display()
            );
        }
    }
    Ok(())
}

fn print_body(out: &mut dyn Write, body: &str) -> Result<()> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        writeln!(out, "ok")?;
        return Ok(());
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(value) => writeln!(out, "{}", serde_json::to_string_pretty(&value)?)?,
        Err(_) => writeln!(out, "{trimmed}")?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use anyhow::bail;
    use tempfile::tempdir;

    use super::*;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const TOKEN_ID: &str = "0192f3a4-9999-7abc-8def-0123456789ab";

    #[derive(Default)]
    struct FakeAdmin {
        reload_result: Option<Result<String, String>>,
        reloads: RefCell<Vec<String>>,
    }

    impl FakeAdmin {
        fn ok() -> Self {
            Self {
                reload_result: Some(Ok(String::new())),
                reloads: RefCell::new(Vec::new()),
            }
        }

        fn failing() -> Self {
            Self {
                reload_result: Some(Err("hub is unreachable".to_string())),
                reloads: RefCell::new(Vec::new()),
            }
        }
    }

    impl Admin for FakeAdmin {
        fn reload(&self, checksum: &str) -> Result<String> {
            self.reloads.borrow_mut().push(checksum.to_string());
            match self.reload_result.as_ref().expect("reload result is set") {
                Ok(body) => Ok(body.clone()),
                Err(message) => bail!("{message}"),
            }
        }
    }

    fn credential_config() -> String {
        format!(
            r#"[server]
data_dir = "data"

[auth]
trust = "credential"
pepper = "0123456789abcdef"

[[auth.tokens]]
id = "{TOKEN_ID}"
role = "member"
hmac_sha256 = "{HASH}"
revoked = false
"#
        )
    }

    fn shared_config() -> String {
        r#"[auth]
trust = "shared"
token = "old-token-value"
"#
        .to_string()
    }

    fn write_config(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("hub.toml");
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    fn issued_token(text: &str, prefix: &str) -> String {
        text.lines()
            .find(|line| line.starts_with(prefix))
            .unwrap_or_else(|| panic!("no {prefix} token in output: {text}"))
            .to_string()
    }

    #[test]
    fn issue_token_prints_the_raw_token_exactly_once() {
        let (_dir, path) = write_config(&credential_config());
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        issue_role_token(&path, RoleArg::Member, &admin, &mut out).unwrap();

        let text = String::from_utf8(out).unwrap();
        let token = issued_token(&text, crypto::ROLE_TOKEN_PREFIX);
        assert_eq!(text.matches(&token).count(), 1);

        let doc = config::read_document(&path).unwrap();
        let records = config::token_records(&doc).unwrap();
        assert_eq!(records.len(), 2);
        let record = records.last().unwrap();
        assert_eq!(record.role, "member");
        assert!(!record.revoked);
        let stored_hash = doc["auth"]["tokens"]
            .as_array_of_tables()
            .and_then(|entries| entries.iter().last())
            .and_then(|entry| entry.get("hmac_sha256"))
            .and_then(toml_edit::Item::as_str)
            .expect("stored verifier");
        assert_eq!(
            stored_hash,
            crypto::credential_hash(config::pepper(&doc).unwrap(), &token)
        );

        let checksum = crypto::sha256_hex(&std::fs::read(&path).unwrap());
        let reloads = admin.reloads.borrow();
        assert_eq!(reloads.len(), 1);
        assert_eq!(reloads[0], checksum);
    }

    #[test]
    fn issue_token_restores_the_config_when_reload_fails() {
        let (_dir, path) = write_config(&credential_config());
        let original = std::fs::read(&path).unwrap();
        let admin = FakeAdmin::failing();
        let mut out = Vec::new();
        let error = issue_role_token(&path, RoleArg::Leader, &admin, &mut out).unwrap_err();

        assert!(out.is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        let message = format!("{error:#}");
        assert!(message.contains("restored"), "{message}");
        assert!(!message.contains(crypto::ROLE_TOKEN_PREFIX), "{message}");
    }

    #[test]
    fn issue_token_requires_credential_trust() {
        let (_dir, path) = write_config(&shared_config());
        let original = std::fs::read(&path).unwrap();
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        let error = issue_role_token(&path, RoleArg::Member, &admin, &mut out).unwrap_err();

        assert!(out.is_empty());
        assert!(admin.reloads.borrow().is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(error.to_string().contains("auth.trust"));
    }

    #[test]
    fn rotate_shared_token_prints_once_and_updates_the_config() {
        let (_dir, path) = write_config(&shared_config());
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        rotate_shared_token(&path, &admin, &mut out).unwrap();

        let text = String::from_utf8(out).unwrap();
        let token = text
            .lines()
            .find(|line| line.len() == 64 && line.bytes().all(|b| b.is_ascii_hexdigit()))
            .expect("rotated token in output")
            .to_string();
        assert_eq!(text.matches(&token).count(), 1);
        assert_eq!(admin.reloads.borrow().len(), 1);

        let doc = config::read_document(&path).unwrap();
        let stored = doc["auth"]["token"].as_str().unwrap();
        assert_eq!(stored, token);
        assert_ne!(stored, "old-token-value");
    }

    #[test]
    fn issue_proxy_token_records_the_machine_binding() {
        let (_dir, path) = write_config(&credential_config());
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        issue_proxy_token(&path, "a1b2c3d4", Some("runner-1"), &admin, &mut out).unwrap();

        let text = String::from_utf8(out).unwrap();
        let token = issued_token(&text, crypto::PROXY_TOKEN_PREFIX);
        assert_eq!(text.matches(&token).count(), 1);

        let reported_id = text
            .lines()
            .find_map(|line| line.strip_prefix("issued proxy token id="))
            .and_then(|rest| rest.split_whitespace().next())
            .expect("proxy id in output")
            .to_string();

        let doc = config::read_document(&path).unwrap();
        let records = config::proxy_records(&doc).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, reported_id);
        assert_eq!(records[0].machine, "runner-1");
        assert_eq!(records[0].machine_code, "a1b2c3d4");
        assert!(!records[0].revoked);
    }

    #[test]
    fn revoke_unknown_token_leaves_the_config_alone() {
        let (_dir, path) = write_config(&credential_config());
        let original = std::fs::read(&path).unwrap();
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        let error = revoke_role_token(&path, "missing", &admin, &mut out).unwrap_err();

        assert!(error.to_string().contains("not found"));
        assert!(out.is_empty());
        assert!(admin.reloads.borrow().is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[test]
    fn revoke_proxy_updates_the_record() {
        let (_dir, path) = write_config(&credential_config());
        let admin = FakeAdmin::ok();
        let mut out = Vec::new();
        issue_proxy_token(&path, "a1b2c3d4", None, &admin, &mut out).unwrap();
        let doc = config::read_document(&path).unwrap();
        let id = config::proxy_records(&doc).unwrap()[0].id.clone();
        admin.reloads.borrow_mut().clear();

        revoke_proxy_token(&path, &id, &admin, &mut out).unwrap();
        let doc = config::read_document(&path).unwrap();
        assert!(config::proxy_records(&doc).unwrap()[0].revoked);
        assert_eq!(admin.reloads.borrow().len(), 1);
        assert!(String::from_utf8_lossy(&out).contains(&id));
    }

    #[test]
    fn list_role_tokens_hides_verifiers() {
        let (_dir, path) = write_config(&credential_config());
        let mut out = Vec::new();
        list_role_tokens(&path, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains(TOKEN_ID));
        assert!(text.contains("member"));
        assert!(!text.contains(HASH));
    }

    #[test]
    fn admin_secret_is_read_without_trailing_newlines() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("admin.secret");
        std::fs::write(&path, b"super-secret\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(read_admin_secret(&path).unwrap(), "super-secret");

        std::fs::write(&path, b"line-one\nline-two\n").unwrap();
        assert!(read_admin_secret(&path).is_err());
    }

    #[test]
    fn admin_secret_defaults_to_state_dir_then_data_dir() {
        let dir = tempdir().unwrap();
        let state = dir.path().join("state");
        let data = dir.path().join("data");
        let with_state = dir.path().join("with-state.toml");
        std::fs::write(
            &with_state,
            format!("[server]\ndata_dir = {:?}\nstate_dir = {:?}\n", data, state),
        )
        .unwrap();
        assert_eq!(
            default_admin_secret_path(Some(&with_state)).unwrap(),
            state.join("admin.secret")
        );

        let without_state = dir.path().join("without-state.toml");
        std::fs::write(&without_state, format!("[server]\ndata_dir = {:?}\n", data)).unwrap();
        assert_eq!(
            default_admin_secret_path(Some(&without_state)).unwrap(),
            data.join("admin.secret")
        );
    }

    #[test]
    fn machine_codes_must_be_hex() {
        assert!(validate_machine_code("a1b2c3d4").is_ok());
        assert!(validate_machine_code("").is_err());
        assert!(validate_machine_code("not-hex").is_err());
    }
}
