use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, bail};
use clap::Parser;
use crossmessage_hub::protocol::{
    AgentInfo, ClientFrame, HostCommand, HostRegistration, HostResultStatus, HostTemplate,
    LaunchState, ServerFrame,
};
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use serde::Deserialize;
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(name = "cm-host", about = "CrossMessage remote-host agent", version)]
struct Cli {
    #[arg(long, value_name = "FILE", default_value = "cm-host.toml")]
    config: PathBuf,
}

#[derive(Debug, Deserialize)]
struct HostFile {
    host: HostSection,
    #[serde(default)]
    templates: Vec<TemplateConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct HostSection {
    hub: String,
    credential: String,
    machine: String,
    name: String,
    #[serde(default = "default_host_harness")]
    harness: String,
    #[serde(default = "default_max_launches")]
    max_launches: usize,
}

fn default_host_harness() -> String {
    "host".to_string()
}

fn default_max_launches() -> usize {
    4
}

fn default_true() -> bool {
    true
}

fn default_env_allow() -> Vec<String> {
    ["PATH", "HOME", "LANG", "TMPDIR", "TEMP", "SYSTEMROOT"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

#[derive(Debug, Clone, Deserialize)]
struct TemplateConfig {
    name: String,
    #[serde(default)]
    description: Option<String>,
    program: String,
    argv: Vec<String>,
    #[serde(default)]
    resume_argv: Option<Vec<String>>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    rooms: Vec<String>,
    #[serde(default = "default_true")]
    headless: bool,
    #[serde(default)]
    machine: Option<String>,
    #[serde(default)]
    harness: Option<String>,
    #[serde(default)]
    agent_name: Option<String>,
    #[serde(default = "default_env_allow")]
    env_allow: Vec<String>,
    #[serde(default)]
    max_runtime_ms: Option<u64>,
    #[serde(default)]
    params: HashMap<String, ParamSpec>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct ParamSpec {
    #[serde(default)]
    required: bool,
    #[serde(default)]
    max_len: Option<usize>,
    #[serde(default)]
    pattern: Option<String>,
}

impl TemplateConfig {
    fn registration(&self, host: &HostSection) -> HostTemplate {
        HostTemplate {
            name: self.name.clone(),
            description: self.description.clone(),
            headless: self.headless,
            rooms: self.rooms.clone(),
            machine: self.machine.clone().unwrap_or_else(|| host.machine.clone()),
            harness: self
                .harness
                .clone()
                .unwrap_or_else(|| "claude-code".to_string()),
            agent_name: self.agent_name.clone(),
        }
    }
}

struct Runtime {
    host: HostSection,
    templates: HashMap<String, TemplateConfig>,
    outbound: mpsc::UnboundedSender<String>,
    launches: Mutex<HashMap<Uuid, CancellationToken>>,
    active: AtomicUsize,
}

impl Runtime {
    fn send(&self, frame: &ClientFrame) {
        match serde_json::to_string(frame) {
            Ok(text) => {
                let _ = self.outbound.send(text);
            }
            Err(err) => tracing::error!(%err, "failed to encode host frame"),
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let cli = Cli::parse();
    let text = std::fs::read_to_string(&cli.config)
        .with_context(|| format!("reading {}", cli.config.display()))?;
    let file: HostFile =
        toml::from_str(&text).with_context(|| format!("parsing {}", cli.config.display()))?;
    if file.host.max_launches == 0 {
        bail!("host.max_launches must be greater than zero");
    }
    if file.templates.is_empty() {
        bail!("at least one [[templates]] entry is required");
    }
    let templates: HashMap<String, TemplateConfig> = file
        .templates
        .into_iter()
        .map(|template| (template.name.clone(), template))
        .collect();

    loop {
        match run_once(&file.host, &templates).await {
            Ok(()) => tracing::warn!("hub connection closed; reconnecting"),
            Err(err) => tracing::warn!(%err, "hub connection failed; reconnecting"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

async fn run_once(
    host: &HostSection,
    templates: &HashMap<String, TemplateConfig>,
) -> anyhow::Result<()> {
    let url = websocket_url(&host.hub);
    let (ws, _) = tokio_tungstenite::connect_async(&url)
        .await
        .with_context(|| format!("connecting to {url}"))?;
    let (mut sink, mut stream) = ws.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
    });

    let registration = HostRegistration {
        templates: templates
            .values()
            .map(|template| template.registration(host))
            .collect(),
    };
    let hello = ClientFrame::Hello(crossmessage_hub::protocol::Hello {
        protocol: 2,
        token: String::new(),
        credential: host.credential.clone(),
        codecs: vec!["json".to_string()],
        agent: AgentInfo {
            machine: host.machine.clone(),
            harness: host.harness.clone(),
            name: host.name.clone(),
            id: None,
            rooms: Vec::new(),
            session: None,
            cwd: None,
            ip: None,
            port: None,
            caps: vec!["host".to_string()],
        },
        host: Some(registration),
    });
    tx.send(serde_json::to_string(&hello)?)?;

    let runtime = Arc::new(Runtime {
        host: host.clone(),
        templates: templates.clone(),
        outbound: tx,
        launches: Mutex::new(HashMap::new()),
        active: AtomicUsize::new(0),
    });

    while let Some(message) = stream.next().await {
        let message = match message {
            Ok(message) => message,
            Err(err) => {
                tracing::warn!(%err, "websocket read error");
                break;
            }
        };
        let Message::Text(text) = message else {
            continue;
        };
        let frame: ServerFrame = match serde_json::from_str(text.as_ref()) {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(%err, "malformed hub frame");
                continue;
            }
        };
        match frame {
            ServerFrame::Welcome { agent_id, .. } => {
                tracing::info!(%agent_id, "registered with hub as {}/{}/{}", host.machine, host.harness, host.name);
            }
            ServerFrame::HostCmd {
                request_id,
                command,
                launch_id,
                template,
                room,
                params,
                agent,
                credential,
                session,
            } => {
                let runtime = Arc::clone(&runtime);
                tokio::spawn(async move {
                    handle_command(
                        runtime, request_id, command, launch_id, template, room, params, agent,
                        credential, session,
                    )
                    .await;
                });
            }
            ServerFrame::Error { code, message } => {
                tracing::error!(code = code.as_str(), %message, "hub error");
            }
            _ => {}
        }
    }
    writer.abort();
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn handle_command(
    runtime: Arc<Runtime>,
    request_id: Uuid,
    command: HostCommand,
    launch_id: Uuid,
    template_name: Option<String>,
    room: Option<String>,
    params: HashMap<String, String>,
    agent: Option<AgentInfo>,
    credential: Option<String>,
    session: Option<String>,
) {
    match command {
        HostCommand::Launch => {
            launch(
                runtime,
                request_id,
                launch_id,
                template_name,
                room,
                params,
                agent,
                credential,
                None,
            )
            .await;
        }
        HostCommand::Stop => {
            let launches = runtime.launches.lock().await;
            if let Some(token) = launches.get(&launch_id) {
                token.cancel();
            } else {
                tracing::warn!(%launch_id, "stop for unknown launch");
            }
        }
        HostCommand::Wake => {
            launch(
                runtime,
                request_id,
                launch_id,
                template_name,
                room,
                params,
                agent,
                credential,
                session,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn launch(
    runtime: Arc<Runtime>,
    request_id: Uuid,
    launch_id: Uuid,
    template_name: Option<String>,
    room: Option<String>,
    params: HashMap<String, String>,
    agent: Option<AgentInfo>,
    credential: Option<String>,
    resume_session: Option<String>,
) {
    let Some(template_name) = template_name else {
        reject(&runtime, request_id, launch_id, "missing template");
        return;
    };
    let Some(template) = runtime.templates.get(&template_name).cloned() else {
        reject(&runtime, request_id, launch_id, "unknown template");
        return;
    };
    let Some(agent) = agent else {
        reject(
            &runtime,
            request_id,
            launch_id,
            "missing child agent identity",
        );
        return;
    };
    let Some(credential) = credential else {
        reject(&runtime, request_id, launch_id, "missing child credential");
        return;
    };
    if runtime.active.load(Ordering::SeqCst) >= runtime.host.max_launches {
        reject(&runtime, request_id, launch_id, "max_launches reached");
        return;
    }

    let (argv_source, effective_params) = if let Some(session) = resume_session {
        let Some(resume_argv) = template.resume_argv.clone() else {
            reject(
                &runtime,
                request_id,
                launch_id,
                "template has no resume_argv",
            );
            return;
        };
        let mut resume_params = params;
        resume_params.insert("session".to_string(), session);
        (resume_argv, resume_params)
    } else {
        (template.argv.clone(), params)
    };

    let rendered = match render_argv(&argv_source, &effective_params, &template.params) {
        Ok(rendered) => rendered,
        Err(message) => {
            reject(&runtime, request_id, launch_id, &message);
            return;
        }
    };

    let mut command = Command::new(&template.program);
    command
        .args(&rendered)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env_clear();
    if let Some(cwd) = &template.cwd {
        command.current_dir(cwd);
    }
    for key in &template.env_allow {
        if let Ok(value) = std::env::var(key) {
            command.env(key, value);
        }
    }
    let rooms = room
        .iter()
        .cloned()
        .chain(template.rooms.iter().cloned())
        .collect::<Vec<_>>();
    command
        .env("CM_HUB", &runtime.host.hub)
        .env("CM_CREDENTIAL", &credential)
        .env("CM_MACHINE", &agent.machine)
        .env("CM_HARNESS", &agent.harness)
        .env("CM_AGENT", &agent.name)
        .env("CM_ROOMS", rooms.join(","));

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(err) => {
            reject(
                &runtime,
                request_id,
                launch_id,
                &format!("failed to spawn {}: {err}", template.program),
            );
            return;
        }
    };
    let pid = child.id();
    let token = CancellationToken::new();
    runtime
        .launches
        .lock()
        .await
        .insert(launch_id, token.clone());
    runtime.active.fetch_add(1, Ordering::SeqCst);
    runtime.send(&ClientFrame::HostResult {
        request_id,
        status: HostResultStatus::Accepted,
        launch_id: Some(launch_id),
        code: None,
        message: None,
    });
    runtime.send(&ClientFrame::HostEvent {
        launch_id,
        state: LaunchState::Running,
        pid,
        exit_code: None,
        message: None,
        started_at: Some(now_ms()),
    });

    tokio::spawn(async move {
        let runtime_timeout = template.max_runtime_ms.map(Duration::from_millis);
        let outcome = tokio::select! {
            status = child.wait() => match status {
                Ok(status) => (LaunchState::Exited, status.code(), None),
                Err(err) => (LaunchState::Failed, None, Some(err.to_string())),
            },
            _ = token.cancelled() => {
                (LaunchState::Stopped, None, Some("stopped by host".to_string()))
            }
            _ = async {
                if let Some(limit) = runtime_timeout {
                    tokio::time::sleep(limit).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                (LaunchState::Failed, None, Some("max_runtime_ms exceeded".to_string()))
            }
        };
        if !matches!(outcome.0, LaunchState::Exited) {
            let _ = child.kill().await;
        }
        runtime.launches.lock().await.remove(&launch_id);
        runtime.active.fetch_sub(1, Ordering::SeqCst);
        runtime.send(&ClientFrame::HostEvent {
            launch_id,
            state: outcome.0,
            pid,
            exit_code: outcome.1,
            message: outcome.2,
            started_at: None,
        });
    });
}

fn reject(runtime: &Runtime, request_id: Uuid, launch_id: Uuid, message: &str) {
    tracing::warn!(%launch_id, %message, "rejected launch command");
    runtime.send(&ClientFrame::HostResult {
        request_id,
        status: HostResultStatus::Rejected,
        launch_id: Some(launch_id),
        code: Some("launch_rejected".to_string()),
        message: Some(message.to_string()),
    });
}

fn render_argv(
    argv: &[String],
    params: &HashMap<String, String>,
    declared: &HashMap<String, ParamSpec>,
) -> Result<Vec<String>, String> {
    for (name, spec) in declared {
        let value = params.get(name);
        if spec.required && value.is_none_or(String::is_empty) {
            return Err(format!("missing required parameter {name}"));
        }
        if let Some(value) = value {
            if value.contains('\0') || value.contains('\n') || value.contains('\r') {
                return Err(format!("parameter {name} contains a control character"));
            }
            if let Some(max) = spec.max_len
                && value.chars().count() > max
            {
                return Err(format!("parameter {name} exceeds max_len {max}"));
            }
            if let Some(pattern) = &spec.pattern {
                let regex = Regex::new(pattern)
                    .map_err(|err| format!("invalid pattern for {name}: {err}"))?;
                if !regex.is_match(value) {
                    return Err(format!("parameter {name} does not match {pattern}"));
                }
            }
        }
    }

    let placeholder = Regex::new(r"\{([A-Za-z0-9_]+)\}").expect("static regex");
    let mut out = Vec::with_capacity(argv.len());
    for arg in argv {
        let mut rendered = String::with_capacity(arg.len());
        let mut last = 0;
        for capture in placeholder.captures_iter(arg) {
            let whole = capture.get(0).expect("capture");
            let name = capture.get(1).expect("name").as_str();
            let Some(value) = params.get(name) else {
                return Err(format!("undeclared placeholder {{{name}}}"));
            };
            rendered.push_str(&arg[last..whole.start()]);
            rendered.push_str(value);
            last = whole.end();
        }
        rendered.push_str(&arg[last..]);
        out.push(rendered);
    }
    Ok(out)
}

fn websocket_url(raw: &str) -> String {
    let mut value = raw.trim().to_string();
    if value.starts_with("http://") {
        value = value.replacen("http://", "ws://", 1);
    } else if value.starts_with("https://") {
        value = value.replacen("https://", "wss://", 1);
    } else if !value.starts_with("ws://") && !value.starts_with("wss://") {
        value = format!("ws://{value}");
    }
    if !value.ends_with("/ws") {
        value = format!("{}/ws", value.trim_end_matches('/'));
    }
    value
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(required: bool) -> ParamSpec {
        ParamSpec {
            required,
            max_len: Some(16),
            pattern: None,
        }
    }

    #[test]
    fn renders_one_placeholder_per_argv_element() {
        let declared = HashMap::from([("prompt".to_string(), spec(true))]);
        let params = HashMap::from([("prompt".to_string(), "hello world".to_string())]);
        let argv = vec!["-p".to_string(), "{prompt}".to_string()];
        assert_eq!(
            render_argv(&argv, &params, &declared).expect("render"),
            vec!["-p".to_string(), "hello world".to_string()]
        );
    }

    #[test]
    fn rejects_undeclared_and_missing_parameters() {
        let declared = HashMap::from([("prompt".to_string(), spec(true))]);
        let argv = vec!["{other}".to_string()];
        assert!(render_argv(&argv, &HashMap::new(), &declared).is_err());
        assert!(
            render_argv(
                &argv,
                &HashMap::from([("other".to_string(), "x".to_string())]),
                &declared
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_control_characters() {
        let declared = HashMap::from([("prompt".to_string(), spec(true))]);
        let argv = vec!["{prompt}".to_string()];
        assert!(
            render_argv(
                &argv,
                &HashMap::from([("prompt".to_string(), "a\nb".to_string())]),
                &declared
            )
            .is_err()
        );
    }

    #[test]
    fn websocket_url_is_normalized() {
        assert_eq!(websocket_url("host:8787"), "ws://host:8787/ws");
        assert_eq!(websocket_url("http://host:8787"), "ws://host:8787/ws");
        assert_eq!(websocket_url("wss://host/ws"), "wss://host/ws");
    }
}
