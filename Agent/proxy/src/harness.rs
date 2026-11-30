//! Argv rendering, parameter validation, and per-launch MCP configuration.
//!
//! Everything here is pure filesystem/string logic so it can be unit tested
//! without spawning a process. The security rule is simple: a parameter value
//! is substituted inside **one** argv element and never re-parsed. NUL is
//! rejected everywhere; configured argv elements and session ids also reject
//! CR/LF, but parameter values may contain newlines because they are never
//! re-parsed.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use regex::Regex;
use serde_json::{Map, Value, json};

use crate::config::{PLACEHOLDER_PATTERN, ParamSpec, has_control};

static PLACEHOLDER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(PLACEHOLDER_PATTERN).expect("static placeholder regex"));

/// Validate that every placeholder in `argv` names a declared parameter (and,
/// when `allow_session`, may also use the reserved `{session}`).
pub fn validate_placeholders(
    argv: &[String],
    declared: &HashMap<String, ParamSpec>,
    allow_session: bool,
) -> Result<(), String> {
    for arg in argv {
        for capture in PLACEHOLDER.captures_iter(arg) {
            let name = capture.get(1).expect("placeholder capture").as_str();
            if name == "session" && allow_session {
                continue;
            }
            if !declared.contains_key(name) {
                return Err(format!("undeclared placeholder {{{name}}}"));
            }
        }
    }
    Ok(())
}

/// Validate one provided parameter value against its declared spec.
pub fn validate_param(name: &str, spec: &ParamSpec, value: &str) -> Result<(), String> {
    // Newlines are allowed: the value stays inside a single argv element and
    // is never re-parsed. NUL cannot cross an exec boundary, so it is rejected.
    if value.contains('\0') {
        return Err(format!("parameter {name} contains a NUL character"));
    }
    if let Some(max) = spec.max_len
        && value.chars().count() > max
    {
        return Err(format!("parameter {name} exceeds max_len {max}"));
    }
    if let Some(pattern) = &spec.pattern {
        let regex = Regex::new(pattern)
            .map_err(|err| format!("invalid pattern for parameter {name}: {err}"))?;
        if !regex.is_match(value) {
            return Err(format!("parameter {name} does not match {pattern}"));
        }
    }
    Ok(())
}

/// Substitute `{name}` placeholders into `argv`, one element at a time.
///
/// * Undeclared parameters are rejected.
/// * Undeclared placeholders are rejected.
/// * With `enforce_required`, every `required` declared parameter must be
///   present and non-empty (create). Wake passes `false`, because resume
///   arguments only need `{session}`.
/// * Substituted values are never re-scanned for placeholders.
pub fn render_argv(
    argv: &[String],
    params: &HashMap<String, String>,
    declared: &HashMap<String, ParamSpec>,
    session: Option<&str>,
    enforce_required: bool,
) -> Result<Vec<String>, String> {
    for name in params.keys() {
        if !declared.contains_key(name) {
            return Err(format!("undeclared parameter {name}"));
        }
    }
    if enforce_required {
        for (name, spec) in declared {
            if spec.required && params.get(name).is_none_or(|value| value.is_empty()) {
                return Err(format!("missing required parameter {name}"));
            }
        }
    }
    for (name, value) in params {
        let spec = declared
            .get(name)
            .expect("undeclared parameters were rejected above");
        validate_param(name, spec, value)?;
    }
    if let Some(session) = session {
        if has_control(session) {
            return Err("session id contains a control character".to_string());
        }
        if session.chars().count() > 4096 {
            return Err("session id is longer than 4096 characters".to_string());
        }
    }

    let mut rendered_argv = Vec::with_capacity(argv.len());
    for arg in argv {
        if has_control(arg) {
            return Err("configured argv element contains a control character".to_string());
        }
        let mut rendered = String::with_capacity(arg.len());
        let mut last = 0;
        for capture in PLACEHOLDER.captures_iter(arg) {
            let whole = capture.get(0).expect("placeholder capture");
            let name = capture.get(1).expect("placeholder capture").as_str();
            let (value, is_session) = match params.get(name) {
                Some(value) => (value.as_str(), false),
                None if name == "session" => (
                    session.ok_or_else(|| {
                        "placeholder {session} is only valid for a resume command".to_string()
                    })?,
                    true,
                ),
                None => return Err(format!("undeclared placeholder {{{name}}}")),
            };
            if is_session && has_control(value) {
                return Err("session id contains a control character (NUL, CR, or LF)".to_string());
            }
            if !is_session && value.contains('\0') {
                return Err(format!("parameter {name} contains a NUL character"));
            }
            rendered.push_str(&arg[last..whole.start()]);
            rendered.push_str(value);
            last = whole.end();
        }
        rendered.push_str(&arg[last..]);
        rendered_argv.push(rendered);
    }
    Ok(rendered_argv)
}

/// Validate a launch id before it is used as a path component.
pub fn validate_launch_id(launch_id: &str) -> Result<(), String> {
    if launch_id.is_empty() {
        return Err("launch_id must not be empty".to_string());
    }
    if launch_id.chars().count() > 64 {
        return Err("launch_id is longer than 64 characters".to_string());
    }
    if launch_id == "." || launch_id == ".." {
        return Err("launch_id must not be \".\" or \"..\"".to_string());
    }
    if !launch_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(
            "launch_id may only contain ASCII letters, digits, '-', '_', and '.'".to_string(),
        );
    }
    Ok(())
}

/// `<cwd>/.crossmessage/<launch_id>/mcp.json`.
pub fn mcp_config_path(cwd: &Path, launch_id: &str) -> Result<PathBuf, String> {
    validate_launch_id(launch_id)?;
    Ok(cwd.join(".crossmessage").join(launch_id).join("mcp.json"))
}

/// Per-launch MCP configuration written into the child's own cwd.
pub struct McpConfigSpec<'a> {
    pub server_name: &'a str,
    pub command: &'a str,
    pub args: &'a [String],
    /// Injected environment; only `CM_*` entries are copied into the file.
    pub env: &'a [(String, String)],
}

/// Write `<cwd>/.crossmessage/<launch_id>/mcp.json` atomically and return its
/// path. Never touches the workspace `.mcp.json`.
pub fn write_mcp_config(
    cwd: &Path,
    launch_id: &str,
    spec: &McpConfigSpec<'_>,
) -> Result<PathBuf, String> {
    let path = mcp_config_path(cwd, launch_id)?;
    let dir = path.parent().expect("mcp config path always has a parent");
    std::fs::create_dir_all(dir).map_err(|err| format!("creating {}: {err}", dir.display()))?;
    restrict_permissions(dir, 0o700);

    let mut env_object = Map::new();
    for (key, value) in spec.env {
        if key.starts_with("CM_") {
            env_object.insert(key.clone(), Value::String(value.clone()));
        }
    }
    let mut servers = Map::new();
    servers.insert(
        spec.server_name.to_string(),
        json!({
            "command": spec.command,
            "args": spec.args,
            "env": Value::Object(env_object),
        }),
    );
    let document = json!({ "mcpServers": Value::Object(servers) });
    let bytes = serde_json::to_vec_pretty(&document)
        .map_err(|err| format!("encoding MCP config: {err}"))?;

    let temp = dir.join(format!("mcp.json.tmp-{}", std::process::id()));
    write_private(&temp, &bytes)?;
    if path.exists() {
        std::fs::remove_file(&path)
            .map_err(|err| format!("replacing {}: {err}", path.display()))?;
    }
    std::fs::rename(&temp, &path)
        .map_err(|err| format!("renaming MCP config into place: {err}"))?;
    restrict_permissions(&path, 0o600);
    Ok(path)
}

/// Append the Claude Code per-launch configuration flags to a rendered argv.
pub fn append_mcp_flags(argv: &mut Vec<String>, path: &Path) {
    argv.push("--mcp-config".to_string());
    argv.push(path.to_string_lossy().into_owned());
    argv.push("--strict-mcp-config".to_string());
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file =
        std::fs::File::create(path).map_err(|err| format!("creating {}: {err}", path.display()))?;
    file.write_all(bytes)
        .map_err(|err| format!("writing {}: {err}", path.display()))?;
    file.sync_all()
        .map_err(|err| format!("syncing {}: {err}", path.display()))?;
    restrict_permissions(path, 0o600);
    Ok(())
}

#[cfg(unix)]
fn restrict_permissions(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    if let Err(err) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)) {
        tracing::warn!(path = %path.display(), %err, "failed to restrict permissions");
    }
}

#[cfg(not(unix))]
fn restrict_permissions(path: &Path, _mode: u32) {
    if let Err(err) = crossmessage_secure_fs::secure_file(path) {
        tracing::warn!(path = %path.display(), %err, "failed to restrict permissions");
    }
}

/// Hub URL suitable for `CM_HUB`: strip a `/ws` or `/ws/proxy` suffix because
/// adapters derive the WebSocket path themselves.
pub fn agent_hub_url(raw: &str) -> String {
    let mut value = raw.trim().trim_end_matches('/').to_string();
    for suffix in ["/ws/proxy", "/ws"] {
        if let Some(stripped) = value.strip_suffix(suffix) {
            value = stripped.trim_end_matches('/').to_string();
            break;
        }
    }
    value
}

/// Full proxy WebSocket URL for `[proxy].hub`.
pub fn proxy_websocket_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let with_scheme = if let Some(rest) = trimmed.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if trimmed.starts_with("ws://") || trimmed.starts_with("wss://") {
        trimmed.to_string()
    } else {
        format!("ws://{trimmed}")
    };
    let base = with_scheme.trim_end_matches('/');
    if base.ends_with("/ws/proxy") {
        base.to_string()
    } else if let Some(prefix) = base.strip_suffix("/ws") {
        format!("{prefix}/ws/proxy")
    } else {
        format!("{base}/ws/proxy")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::is_placeholder_name;

    fn spec(required: bool) -> ParamSpec {
        ParamSpec {
            required,
            max_len: Some(64),
            pattern: None,
        }
    }

    fn declared(names: &[&str]) -> HashMap<String, ParamSpec> {
        names
            .iter()
            .map(|name| ((*name).to_string(), spec(true)))
            .collect()
    }

    #[test]
    fn substitutes_inside_one_argv_element() {
        let params = HashMap::from([("prompt".to_string(), "hello world".to_string())]);
        let argv = vec!["--prompt={prompt}".to_string(), "tail".to_string()];
        let rendered =
            render_argv(&argv, &params, &declared(&["prompt"]), None, true).expect("render");
        assert_eq!(rendered, vec!["--prompt=hello world", "tail"]);
        assert_eq!(
            rendered.len(),
            2,
            "value never splits into new argv elements"
        );
    }

    #[test]
    fn rejects_nul_but_allows_newlines_in_values() {
        let argv = vec!["{prompt}".to_string()];
        let params = HashMap::from([("prompt".to_string(), "a\0b".to_string())]);
        assert!(
            render_argv(&argv, &params, &declared(&["prompt"]), None, true).is_err(),
            "NUL must still be rejected"
        );

        for value in ["a\nb", "a\rb", "line 1\r\nline 2"] {
            let params = HashMap::from([("prompt".to_string(), value.to_string())]);
            let rendered = render_argv(&argv, &params, &declared(&["prompt"]), None, true)
                .expect("newlines are allowed");
            assert_eq!(
                rendered,
                vec![value],
                "value stays inside one argv element unchanged"
            );
        }
    }

    #[test]
    fn rejects_undeclared_params_and_placeholders() {
        let argv = vec!["{other}".to_string()];
        assert!(render_argv(&argv, &HashMap::new(), &declared(&["prompt"]), None, true).is_err());

        let params = HashMap::from([("other".to_string(), "x".to_string())]);
        assert!(render_argv(&argv, &params, &declared(&["prompt"]), None, true).is_err());
    }

    #[test]
    fn enforces_required_max_len_and_pattern() {
        let argv = vec!["{prompt}".to_string()];
        assert!(render_argv(&argv, &HashMap::new(), &declared(&["prompt"]), None, true).is_err());

        let params = HashMap::from([("prompt".to_string(), "x".repeat(65))]);
        assert!(render_argv(&argv, &params, &declared(&["prompt"]), None, true).is_err());

        let mut spec = spec(true);
        spec.pattern = Some("^[a-z]+$".to_string());
        let declared = HashMap::from([("prompt".to_string(), spec)]);
        let params = HashMap::from([("prompt".to_string(), "ABC".to_string())]);
        assert!(render_argv(&argv, &params, &declared, None, true).is_err());
    }

    #[test]
    fn substituted_value_is_not_re_expanded() {
        let params = HashMap::from([("prompt".to_string(), "{other}".to_string())]);
        let argv = vec!["{prompt}".to_string()];
        let rendered =
            render_argv(&argv, &params, &declared(&["prompt"]), None, true).expect("render");
        assert_eq!(rendered, vec!["{other}"]);
    }

    #[test]
    fn session_only_renders_for_resume() {
        let argv = vec!["--resume".to_string(), "{session}".to_string()];
        let rendered = render_argv(&argv, &HashMap::new(), &HashMap::new(), Some("s-1"), false)
            .expect("render");
        assert_eq!(rendered, vec!["--resume", "s-1"]);
        assert!(
            render_argv(&argv, &HashMap::new(), &HashMap::new(), None, false).is_err(),
            "session is required for resume"
        );
        assert!(render_argv(&argv, &HashMap::new(), &HashMap::new(), Some("a\nb"), false).is_err());
    }

    #[test]
    fn wake_does_not_require_create_only_params() {
        let argv = vec!["--resume".to_string(), "{session}".to_string()];
        let declared = declared(&["prompt"]);
        let rendered = render_argv(&argv, &HashMap::new(), &declared, Some("s-1"), false)
            .expect("wake render");
        assert_eq!(rendered, vec!["--resume", "s-1"]);
    }

    #[test]
    fn launch_id_is_path_safe() {
        assert!(validate_launch_id("0192f3a4-7777-7abc-8def-0123456789ab").is_ok());
        for bad in ["", ".", "..", "a/b", "a\\b", "../x", "x\0y"] {
            assert!(validate_launch_id(bad).is_err(), "{bad:?} must be rejected");
        }
        assert!(validate_launch_id(&"a".repeat(65)).is_err());
    }

    #[test]
    fn writes_mcp_config_in_the_per_launch_directory() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = dir.path();
        let env = vec![
            ("PATH".to_string(), "/usr/bin".to_string()),
            ("CM_HUB".to_string(), "ws://127.0.0.1:8787".to_string()),
            ("CM_TOKEN".to_string(), "cm2_child-token".to_string()),
            ("CM_SESSION_SECRET".to_string(), "secret-value".to_string()),
        ];
        let args = vec![
            "run".to_string(),
            "--directory".to_string(),
            "/opt/Agent/claude".to_string(),
            "crossmessage-mcp".to_string(),
        ];
        let spec = McpConfigSpec {
            server_name: "crossmessage",
            command: "uv",
            args: &args,
            env: &env,
        };
        let path = write_mcp_config(cwd, "launch-1", &spec).expect("write");
        assert_eq!(
            path,
            cwd.join(".crossmessage").join("launch-1").join("mcp.json")
        );
        assert!(!cwd.join(".mcp.json").exists(), "workspace file untouched");

        let document: Value =
            serde_json::from_slice(&std::fs::read(&path).expect("read")).expect("json");
        let server = &document["mcpServers"]["crossmessage"];
        assert_eq!(server["command"], "uv");
        assert_eq!(server["args"][0], "run");
        assert_eq!(server["env"]["CM_TOKEN"], "cm2_child-token");
        assert_eq!(server["env"]["CM_SESSION_SECRET"], "secret-value");
        assert!(server["env"].get("PATH").is_none(), "only CM_* is copied");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }

    #[test]
    fn appends_mcp_flags() {
        let mut argv = vec!["-p".to_string()];
        append_mcp_flags(&mut argv, Path::new("/tmp/mcp.json"));
        assert_eq!(
            argv,
            vec!["-p", "--mcp-config", "/tmp/mcp.json", "--strict-mcp-config"]
        );
    }

    #[test]
    fn normalizes_hub_urls() {
        assert_eq!(agent_hub_url("ws://h:1"), "ws://h:1");
        assert_eq!(agent_hub_url("ws://h:1/"), "ws://h:1");
        assert_eq!(agent_hub_url("ws://h:1/ws"), "ws://h:1");
        assert_eq!(agent_hub_url("ws://h:1/ws/proxy"), "ws://h:1");
    }

    #[test]
    fn builds_proxy_websocket_urls() {
        assert_eq!(
            proxy_websocket_url("127.0.0.1:8787"),
            "ws://127.0.0.1:8787/ws/proxy"
        );
        assert_eq!(
            proxy_websocket_url("http://127.0.0.1:8787"),
            "ws://127.0.0.1:8787/ws/proxy"
        );
        assert_eq!(
            proxy_websocket_url("https://hub.example/"),
            "wss://hub.example/ws/proxy"
        );
        assert_eq!(
            proxy_websocket_url("ws://hub.example/ws"),
            "ws://hub.example/ws/proxy"
        );
        assert_eq!(
            proxy_websocket_url("ws://hub.example/ws/proxy"),
            "ws://hub.example/ws/proxy"
        );
    }

    #[test]
    fn validates_configured_placeholders() {
        let declared = declared(&["prompt"]);
        assert!(validate_placeholders(&["{prompt}".to_string()], &declared, false).is_ok());
        assert!(validate_placeholders(&["{session}".to_string()], &declared, false).is_err());
        assert!(validate_placeholders(&["{session}".to_string()], &declared, true).is_ok());
        assert!(validate_placeholders(&["{other}".to_string()], &declared, true).is_err());
        assert!(is_placeholder_name("prompt_2"));
        assert!(is_placeholder_name("2name"));
        assert!(!is_placeholder_name(""));
        assert!(!is_placeholder_name("bad-name"));
    }
}
