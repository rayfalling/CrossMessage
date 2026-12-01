//! Launch lifecycle: create, stop, wake, and child process supervision.
//!
//! Hub commands are the only source of launches. The proxy resolves a
//! configured harness, validates parameters, writes the child's configuration,
//! and executes the program directly (no shell, no argv re-parsing).
//!
//! Launch records survive reconnects so a wake can resume the same launch id
//! after the proxy channel was briefly down.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use portable_pty;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use serde::{Deserialize, Serialize};

use crate::config::{ConfigMode, HarnessConfig, ProxySection, has_control, validate_component};
use crate::frames::{
    AgentRef, CommandKind, HarnessAnnouncement, LaunchState, ProxyCommand, ProxyEvent, ProxyResult,
};
use crate::harness::{
    McpConfigSpec, agent_hub_url, append_mcp_flags, render_argv, validate_launch_id,
    write_mcp_config,
};

/// Shared daemon state. One instance lives for the whole process so launches
/// and their resume metadata survive proxy-channel reconnects.
/// Default prompt for `wake` when the Hub does not specify one.
/// Keeps a woken agent from exiting immediately when previous tasks are done.
pub const DEFAULT_WAKE_PROMPT: &str = "You have been woken up. Check your CrossMessage inbox (cm_inbox) and continue any unfinished tasks. If all previous tasks are complete and there are no pending messages, do not exit; report that you are ready and wait for user input or new instructions.";

fn replace_legacy_continue_prompt(argv: &mut [String], wake_prompt: &str) {
    let mut i = 0;
    while i + 1 < argv.len() {
        let flag = argv[i].as_str();
        if (flag == "-p" || flag == "--prompt")
            && (argv[i + 1].trim().eq_ignore_ascii_case("continue.")
                || argv[i + 1].trim().eq_ignore_ascii_case("continue"))
        {
            argv[i + 1] = wake_prompt.to_string();
            i += 2;
            continue;
        }
        i += 1;
    }
}

fn validate_model(model: &str) -> Result<(), String> {
    let trimmed = model.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err("model must be between 1 and 128 characters".to_string());
    }
    if trimmed.starts_with('-') {
        return Err("model must not start with '-'".to_string());
    }
    if trimmed
        .chars()
        .any(|c| c.is_control() || c.is_whitespace() || !matches!(c, 'A'..='Z' | 'a'..='z' | '0'..='9' | '.' | '_' | '-' | ':' | '/' | '[' | ']'))
    {
        return Err("model contains invalid characters".to_string());
    }
    Ok(())
}

pub struct Runtime {
    config: ProxySection,
    harnesses: HashMap<String, HarnessConfig>,
    outbound: StdMutex<Option<mpsc::UnboundedSender<String>>>,
    table: StdMutex<LaunchTable>,
    /// Persistent launch file (`<state_dir>/launches.json`).
    state_path: Option<PathBuf>,
    persist_lock: StdMutex<()>,
}

struct LaunchTable {
    launches: HashMap<String, LaunchRecord>,
    /// Number of launches that hold a process slot (starting or running).
    active: usize,
}

#[derive(Clone)]
struct LaunchRecord {
    launch_id: String,
    harness: String,
    cwd: PathBuf,
    env: Vec<(String, String)>,
    agent: AgentRef,
    rooms: Vec<String>,
    state: LaunchState,
    pid: Option<u32>,
    started_at: Option<i64>,
    /// Present while a process is holding the slot; `None` after exit.
    stop: Option<CancellationToken>,
    /// The per-launch MCP config written for this launch, if any.
    mcp_config: Option<PathBuf>,
    /// PTY master writer; present only when the harness is configured with `pty = true`.
    pty_writer: Option<Arc<StdMutex<Box<dyn std::io::Write + Send>>>>,
}

impl std::fmt::Debug for LaunchRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LaunchRecord")
            .field("launch_id", &self.launch_id)
            .field("harness", &self.harness)
            .field("state", &self.state)
            .field("pid", &self.pid)
            .field("pty", &self.pty_writer.is_some())
            .finish()
    }
}

/// Serializable launch state. The live `CancellationToken` and the generated
/// MCP config path are process-local and rebuilt on resume.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedLaunch {
    launch_id: String,
    harness: String,
    cwd: PathBuf,
    env: Vec<(String, String)>,
    agent: AgentRef,
    rooms: Vec<String>,
    state: LaunchState,
    pid: Option<u32>,
    started_at: Option<i64>,
}

impl From<&LaunchRecord> for PersistedLaunch {
    fn from(record: &LaunchRecord) -> Self {
        Self {
            launch_id: record.launch_id.clone(),
            harness: record.harness.clone(),
            cwd: record.cwd.clone(),
            env: record.env.clone(),
            agent: record.agent.clone(),
            rooms: record.rooms.clone(),
            state: record.state,
            pid: record.pid,
            started_at: record.started_at,
        }
    }
}

impl PersistedLaunch {
    fn into_record(mut self) -> LaunchRecord {
        if self.state.is_active() {
            // The previous proxy process owned the child; it can no longer
            // monitor it. Mark it resumable instead of reporting a live slot.
            self.state = LaunchState::Stopped;
            self.pid = None;
        }
        LaunchRecord {
            launch_id: self.launch_id,
            harness: self.harness,
            cwd: self.cwd,
            env: self.env,
            agent: self.agent,
            rooms: self.rooms,
            state: self.state,
            pid: self.pid,
            started_at: self.started_at,
            stop: None,
            mcp_config: None,
            pty_writer: None,
        }
    }
}

impl LaunchTable {
    fn active_for(&self, harness: &str) -> usize {
        self.launches
            .values()
            .filter(|record| record.stop.is_some() && record.harness == harness)
            .count()
    }

    fn prune(&mut self, max_records: usize) {
        if self.launches.len() <= max_records {
            return;
        }
        let mut idle: Vec<(i64, String)> = self
            .launches
            .iter()
            .filter(|(_, record)| record.stop.is_none())
            .map(|(id, record)| (record.started_at.unwrap_or(0), id.clone()))
            .collect();
        idle.sort();
        for (_, id) in idle {
            if self.launches.len() <= max_records {
                break;
            }
            self.launches.remove(&id);
        }
    }
}

#[derive(Debug)]
struct Reject {
    code: &'static str,
    message: String,
}

impl Reject {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

struct LaunchPlan {
    launch_id: String,
    harness: HarnessConfig,
    cwd: PathBuf,
    argv: Vec<String>,
    env: Vec<(String, String)>,
    agent: AgentRef,
    rooms: Vec<String>,
    log_path: Option<PathBuf>,
    mcp_config: Option<PathBuf>,
}

impl Runtime {
    #[cfg(test)]
    pub fn new(config: ProxySection, harnesses: HashMap<String, HarnessConfig>) -> Self {
        Self {
            config,
            harnesses,
            outbound: StdMutex::new(None),
            table: StdMutex::new(LaunchTable {
                launches: HashMap::new(),
                active: 0,
            }),
            state_path: None,
            persist_lock: StdMutex::new(()),
        }
    }

    /// Open the runtime and restore persisted launch records. Active records
    /// from the previous process are marked `Stopped` so they remain resumable.
    pub fn open(
        config: ProxySection,
        harnesses: HashMap<String, HarnessConfig>,
        state_dir: PathBuf,
    ) -> Result<Self, String> {
        std::fs::create_dir_all(&state_dir)
            .map_err(|err| format!("creating state dir {}: {err}", state_dir.display()))?;
        let state_path = state_dir.join("launches.json");
        let runtime = Self {
            config,
            harnesses,
            outbound: StdMutex::new(None),
            table: StdMutex::new(LaunchTable {
                launches: HashMap::new(),
                active: 0,
            }),
            state_path: Some(state_path.clone()),
            persist_lock: StdMutex::new(()),
        };
        if let Ok(bytes) = std::fs::read(&state_path) {
            match serde_json::from_slice::<Vec<PersistedLaunch>>(&bytes) {
                Ok(records) => {
                    let mut table = runtime.table();
                    for record in records {
                        let record = record.into_record();
                        table.launches.insert(record.launch_id.clone(), record);
                    }
                    table.prune(runtime.config.max_launch_records);
                }
                Err(err) => {
                    eprintln!(
                        "cm-proxy: failed to parse {}: {err}; starting with no launches",
                        state_path.display()
                    );
                }
            }
        }
        runtime.persist();
        Ok(runtime)
    }

    fn persist(&self) {
        let Some(path) = &self.state_path else {
            return;
        };
        let Ok(_guard) = self.persist_lock.lock() else {
            return;
        };
        let records: Vec<PersistedLaunch> = self
            .table()
            .launches
            .values()
            .map(PersistedLaunch::from)
            .collect();
        let Ok(bytes) = serde_json::to_vec_pretty(&records) else {
            return;
        };
        let tmp = path.with_extension("json.tmp");
        let result = (|| -> std::io::Result<()> {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(&tmp, &bytes)?;
            crossmessage_secure_fs::secure_file(&tmp)?;
            std::fs::rename(&tmp, path)?;
            Ok(())
        })();
        if let Err(err) = result {
            eprintln!("cm-proxy: failed to persist launches: {err}");
        }
    }

    /// Events describing the restored records, sent after every welcome so a
    /// Hub that restarted knows which launches are resumable.
    pub fn startup_events(&self) -> Vec<ProxyEvent> {
        self.table()
            .launches
            .values()
            .map(|record| {
                let mut event = ProxyEvent::new(&record.launch_id, record.state);
                event.pid = record.pid;
                event.started_at = record.started_at;
                event
            })
            .collect()
    }

    pub fn config(&self) -> &ProxySection {
        &self.config
    }

    /// Advertised harness registry (sorted for a stable hello).
    pub fn announcements(&self) -> Vec<HarnessAnnouncement> {
        let mut list: Vec<HarnessAnnouncement> = self
            .harnesses
            .values()
            .map(|harness| HarnessAnnouncement {
                name: harness.name.clone(),
                headless: true,
            })
            .collect();
        list.sort_by(|a, b| a.name.cmp(&b.name));
        list
    }

    pub fn set_outbound(&self, sender: Option<mpsc::UnboundedSender<String>>) {
        let mut slot = self.outbound.lock().unwrap_or_else(PoisonError::into_inner);
        *slot = sender;
    }

    /// Encode and queue one frame. Frames produced while disconnected are
    /// dropped; the Hub marks the launch unreachable on its side.
    pub fn send<T: serde::Serialize>(&self, frame: &T) {
        let sender = self
            .outbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(sender) = sender else {
            return;
        };
        match serde_json::to_string(frame) {
            Ok(text) => {
                let _ = sender.send(text);
            }
            Err(err) => tracing::error!(%err, "failed to encode proxy frame"),
        }
    }

    pub async fn handle_command(self: Arc<Self>, command: ProxyCommand) {
        match command.command {
            CommandKind::Create => self.handle_create(command).await,
            CommandKind::Wake => self.handle_wake(command).await,
            CommandKind::Stop => self.handle_stop(command),
            CommandKind::Input => self.handle_input(command),
        }
    }

    fn table(&self) -> MutexGuard<'_, LaunchTable> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reject(&self, command: &ProxyCommand, reject: Reject) {
        tracing::warn!(
            launch_id = %command.launch_id,
            code = reject.code,
            message = %reject.message,
            "rejected proxy command"
        );
        self.send(&ProxyResult::rejected(
            &command.request_id,
            &command.launch_id,
            reject.code,
            reject.message,
        ));
    }

    async fn handle_create(self: Arc<Self>, command: ProxyCommand) {
        match self.prepare_create(&command) {
            Ok(plan) => self.start_launch(plan, &command),
            Err(reject) => self.reject(&command, reject),
        }
    }

    async fn handle_wake(self: Arc<Self>, command: ProxyCommand) {
        match self.prepare_wake(&command) {
            Ok(plan) => self.start_launch(plan, &command),
            Err(reject) => self.reject(&command, reject),
        }
    }

    fn prepare_create(&self, command: &ProxyCommand) -> Result<LaunchPlan, Reject> {
        validate_launch_id(&command.launch_id)
            .map_err(|message| Reject::new("invalid_launch_id", message))?;
        let harness = self
            .harnesses
            .get(&command.harness)
            .cloned()
            .ok_or_else(|| {
                Reject::new(
                    "harness_unsupported",
                    format!(
                        "harness {:?} is not configured on this proxy",
                        command.harness
                    ),
                )
            })?;
        let agent = command.agent.clone().ok_or_else(|| {
            Reject::new(
                "missing_agent",
                "proxy_cmd create requires an agent identity",
            )
        })?;
        for (label, value) in [
            ("agent.machine", agent.machine.as_str()),
            ("agent.harness", agent.harness.as_str()),
            ("agent.name", agent.name.as_str()),
        ] {
            validate_component(label, value)
                .map_err(|err| Reject::new("invalid_agent", err.to_string()))?;
        }
        if command.token.is_empty() {
            return Err(Reject::new(
                "missing_token",
                "proxy_cmd create requires a per-launch child token",
            ));
        }
        let cwd = self.resolve_cwd(&harness, command.cwd.as_deref())?;
        let rooms = validate_rooms(&command.rooms)?;

        let mut params = command.params.clone();
        // Optional `model` parameter: if the harness declared `params.model`
        // (for `{model}` in argv), let `render_argv` substitute it; otherwise
        // handle it directly (Claude `--model` + `ANTHROPIC_MODEL`, DSH `CM_MODEL`).
        let implicit_model = if !harness.params.contains_key("model") {
            match params.remove("model") {
                Some(raw) if !raw.trim().is_empty() => {
                    let m = raw.trim().to_string();
                    validate_model(&m)
                        .map_err(|message| Reject::new("invalid_params", message))?;
                    Some(m)
                }
                _ => None,
            }
        } else {
            if let Some(raw) = params.get("model")
                && !raw.trim().is_empty()
            {
                validate_model(raw)
                    .map_err(|message| Reject::new("invalid_params", message))?;
            }
            None
        };
        // `prompt` is a first-class create field; harnesses opt in by
        // declaring `params.prompt`, otherwise it is not part of argv.
        if !command.prompt.is_empty() && harness.params.contains_key("prompt") {
            params
                .entry("prompt".to_string())
                .or_insert_with(|| command.prompt.clone());
        }
        let mut argv = render_argv(&harness.argv, &params, &harness.params, None, true)
            .map_err(|message| Reject::new("invalid_params", message))?;

        let mut env = build_env(
            &self.config,
            &harness,
            &agent,
            &rooms,
            &command.token,
            &command.session_secret,
        );
        if let Some(model) = implicit_model {
            match harness.config_mode {
                ConfigMode::ClaudeMcpConfig => {
                    argv.push("--model".to_string());
                    argv.push(model.clone());
                    set_env(&mut env, "ANTHROPIC_MODEL", &model);
                }
                ConfigMode::DshEnv => {
                    set_env(&mut env, "CM_MODEL", &model);
                }
            }
        }
        let mcp_config = self.write_config(&harness, &cwd, &command.launch_id, &env)?;
        if let Some(path) = &mcp_config {
            append_mcp_flags(&mut argv, path);
        }
        let log_path = self.prepare_log(&command.launch_id)?;

        Ok(LaunchPlan {
            launch_id: command.launch_id.clone(),
            harness,
            cwd,
            argv,
            env,
            agent,
            rooms,
            log_path,
            mcp_config,
        })
    }

    fn prepare_wake(&self, command: &ProxyCommand) -> Result<LaunchPlan, Reject> {
        validate_launch_id(&command.launch_id)
            .map_err(|message| Reject::new("invalid_launch_id", message))?;
        let session = command
            .session
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                Reject::new(
                    "not_wakeable",
                    "proxy_cmd wake requires a session id to resume",
                )
            })?;
        if has_control(session) {
            return Err(Reject::new(
                "not_wakeable",
                "session id contains a control character",
            ));
        }

        let record = {
            let table = self.table();
            table
                .launches
                .get(&command.launch_id)
                .cloned()
                .ok_or_else(|| {
                    Reject::new(
                        "launch_not_found",
                        format!("launch {} is unknown to this proxy", command.launch_id),
                    )
                })?
        };
        if record.stop.is_some() {
            return Err(Reject::new(
                "already_running",
                format!("launch {} is already running", command.launch_id),
            ));
        }
        let harness = self
            .harnesses
            .get(&record.harness)
            .cloned()
            .ok_or_else(|| {
                Reject::new(
                    "harness_unsupported",
                    format!("harness {:?} is no longer configured", record.harness),
                )
            })?;
        if harness.resume_argv.is_empty() {
            return Err(Reject::new(
                "not_wakeable",
                format!("harness {:?} has no resume_argv", harness.name),
            ));
        }
        if !record.cwd.is_dir() {
            return Err(Reject::new(
                "invalid_cwd",
                format!("recorded cwd {} is not a directory", record.cwd.display()),
            ));
        }

        // Reuse the recorded environment; the Hub may send a refreshed secret
        // and token, which take precedence for this launch.
        let mut env = record.env.clone();
        if !command.session_secret.is_empty() {
            set_env(&mut env, "CM_SESSION_SECRET", &command.session_secret);
        }
        if !command.token.is_empty() {
            set_env(&mut env, "CM_TOKEN", &command.token);
        }

        // A rename or move on the Hub changes the identity the resumed child
        // must use. The Hub sends the current one; fall back to the record.
        let (agent, rooms) = match &command.agent {
            Some(agent) => {
                for (label, value) in [
                    ("agent.machine", agent.machine.as_str()),
                    ("agent.harness", agent.harness.as_str()),
                    ("agent.name", agent.name.as_str()),
                ] {
                    validate_component(label, value)
                        .map_err(|err| Reject::new("invalid_agent", err.to_string()))?;
                }
                let rooms = if command.rooms.is_empty() {
                    record.rooms.clone()
                } else {
                    validate_rooms(&command.rooms)?
                };
                set_env(&mut env, "CM_MACHINE", &agent.machine);
                set_env(&mut env, "CM_HARNESS", &agent.harness);
                set_env(&mut env, "CM_AGENT", &agent.name);
                set_env(&mut env, "CM_ROOMS", &rooms.join(","));
                (agent.clone(), rooms)
            }
            None => (record.agent.clone(), record.rooms.clone()),
        };

        let wake_prompt = if !command.prompt.trim().is_empty() {
            command.prompt.trim().to_string()
        } else {
            DEFAULT_WAKE_PROMPT.to_string()
        };
        let mut params = command.params.clone();
        let resume_uses_prompt = harness.resume_argv.iter().any(|arg| arg.contains("{prompt}"));
        if resume_uses_prompt && harness.params.contains_key("prompt") {
            params
                .entry("prompt".to_string())
                .or_insert_with(|| wake_prompt.clone());
        }
        let mut argv = render_argv(
            &harness.resume_argv,
            &params,
            &harness.params,
            Some(session),
            false,
        )
        .map_err(|message| Reject::new("invalid_params", message))?;
        replace_legacy_continue_prompt(&mut argv, &wake_prompt);

        let mcp_config = self.write_config(&harness, &record.cwd, &command.launch_id, &env)?;
        if let Some(path) = &mcp_config {
            append_mcp_flags(&mut argv, path);
        }
        let log_path = self.prepare_log(&command.launch_id)?;

        Ok(LaunchPlan {
            launch_id: command.launch_id.clone(),
            harness,
            cwd: record.cwd,
            argv,
            env,
            agent,
            rooms,
            log_path,
            mcp_config,
        })
    }

    fn start_launch(self: &Arc<Self>, plan: LaunchPlan, command: &ProxyCommand) {
        let record = LaunchRecord {
            launch_id: plan.launch_id.clone(),
            harness: plan.harness.name.clone(),
            cwd: plan.cwd.clone(),
            env: plan.env.clone(),
            agent: plan.agent.clone(),
            rooms: plan.rooms.clone(),
            state: LaunchState::Starting,
            pid: None,
            started_at: None,
            stop: None,
            mcp_config: plan.mcp_config.clone(),
            pty_writer: None,
        };
        let token = match self.reserve(record, &plan.harness) {
            Ok(token) => token,
            Err(reject) => {
                remove_mcp_config(&plan.mcp_config);
                self.reject(command, reject);
                return;
            }
        };

        self.send(&ProxyResult::accepted(&command.request_id, &plan.launch_id));
        self.send(&ProxyEvent::new(&plan.launch_id, LaunchState::Starting));

        let (child, pty_writer) = match spawn_child(&plan, &self.config) {
            Ok(pair) => pair,
            Err(message) => {
                self.finish_without_child(&plan.launch_id, LaunchState::Failed, &message);
                return;
            }
        };
        let pid = child.id();
        let started_at = now_ms();
        {
            let mut table = self.table();
            if let Some(record) = table.launches.get_mut(&plan.launch_id) {
                record.state = LaunchState::Running;
                record.pid = pid;
                record.started_at = Some(started_at);
                record.pty_writer = pty_writer.map(|m| Arc::new(StdMutex::new(m)));
            }
        }
        self.persist();
        let mut event = ProxyEvent::new(&plan.launch_id, LaunchState::Running);
        event.pid = pid;
        event.started_at = Some(started_at);
        self.send(&event);

        let runtime = Arc::clone(self);
        let launch_id = plan.launch_id.clone();
        let grace = Duration::from_millis(self.config.stop_grace_ms);
        let max_runtime_ms = plan.harness.max_runtime_ms;
        tokio::spawn(async move {
            monitor(runtime, child, launch_id, token, grace, max_runtime_ms).await;
        });
    }

    fn reserve(
        &self,
        mut record: LaunchRecord,
        harness: &HarnessConfig,
    ) -> Result<CancellationToken, Reject> {
        let mut table = self.table();
        if table.active >= self.config.max_launches {
            return Err(Reject::new(
                "max_launches",
                format!(
                    "proxy is already running its limit of {} launches",
                    self.config.max_launches
                ),
            ));
        }
        if table.active_for(&harness.name) >= harness.max_launches {
            return Err(Reject::new(
                "max_launches",
                format!(
                    "harness {} is already running its limit of {} launches",
                    harness.name, harness.max_launches
                ),
            ));
        }
        if table
            .launches
            .get(&record.launch_id)
            .is_some_and(|existing| existing.stop.is_some())
        {
            return Err(Reject::new(
                "already_running",
                format!("launch {} is already running", record.launch_id),
            ));
        }
        let token = CancellationToken::new();
        record.stop = Some(token.clone());
        record.state = LaunchState::Starting;
        record.pid = None;
        table.active += 1;
        table.launches.insert(record.launch_id.clone(), record);
        table.prune(self.config.max_launch_records);
        drop(table);
        self.persist();
        Ok(token)
    }

    fn finish_without_child(&self, launch_id: &str, state: LaunchState, message: &str) {
        let config_path = {
            let mut table = self.table();
            let (released, config_path) = match table.launches.get_mut(launch_id) {
                Some(record) => {
                    record.state = state;
                    record.pid = None;
                    (record.stop.take().is_some(), record.mcp_config.take())
                }
                None => (false, None),
            };
            if released {
                table.active = table.active.saturating_sub(1);
            }
            config_path
        };
        remove_mcp_config(&config_path);
        self.persist();
        let mut event = ProxyEvent::new(launch_id, state);
        event.message = Some(message.to_string());
        self.send(&event);
    }

    fn handle_stop(&self, command: ProxyCommand) {
        let outcome = {
            let table = self.table();
            match table.launches.get(&command.launch_id) {
                None => Err(Reject::new(
                    "launch_not_found",
                    format!("launch {} is unknown to this proxy", command.launch_id),
                )),
                Some(record) if record.stop.is_none() || !record.state.is_active() => {
                    Err(Reject::new(
                        "not_running",
                        format!("launch {} is not running", command.launch_id),
                    ))
                }
                Some(record) => {
                    if let Some(pid) = record.pid {
                        tracing::info!(
                            launch_id = %command.launch_id,
                            pid,
                            "stopping launch"
                        );
                    }
                    if let Some(token) = &record.stop {
                        token.cancel();
                    }
                    Ok(())
                }
            }
        };
        match outcome {
            Ok(()) => self.send(&ProxyResult::accepted(
                &command.request_id,
                &command.launch_id,
            )),
            Err(reject) => self.reject(&command, reject),
        }
    }

    fn handle_input(&self, command: ProxyCommand) {
        if command.text.is_empty() {
            self.reject(
                &command,
                Reject::new("invalid_input", "text must not be empty"),
            );
            return;
        }
        let result = {
            let table = self.table();
            match table.launches.get(&command.launch_id) {
                None => Err(Reject::new(
                    "launch_not_found",
                    format!("launch {} is unknown to this proxy", command.launch_id),
                )),
                Some(record) if !record.state.is_active() => Err(Reject::new(
                    "not_running",
                    format!("launch {} is not running", command.launch_id),
                )),
                Some(record) => match &record.pty_writer {
                    None => Err(Reject::new(
                        "unsupported",
                        format!(
                            "launch {} was not started with a PTY; harness does not support input injection",
                            command.launch_id
                        ),
                    )),
                    Some(writer) => {
                        let mut w = writer.lock().unwrap_or_else(PoisonError::into_inner);
                        w.write_all(command.text.as_bytes())
                            .map_err(|err| Reject::new("write_failed", err.to_string()))
                    }
                },
            }
        };
        match result {
            Ok(()) => self.send(&ProxyResult::accepted(
                &command.request_id,
                &command.launch_id,
            )),
            Err(reject) => self.reject(&command, reject),
        }
    }

    fn resolve_cwd(
        &self,
        harness: &HarnessConfig,
        requested: Option<&str>,
    ) -> Result<PathBuf, Reject> {
        let requested = requested.map(str::trim).filter(|value| !value.is_empty());
        let path = match requested {
            Some(value) => {
                if has_control(value) {
                    return Err(Reject::new(
                        "invalid_cwd",
                        "cwd contains a control character",
                    ));
                }
                PathBuf::from(value)
            }
            None => harness.default_cwd.clone().ok_or_else(|| {
                Reject::new(
                    "invalid_cwd",
                    "no cwd was supplied and harness.default_cwd is not set",
                )
            })?,
        };
        let canonical = std::fs::canonicalize(&path).map_err(|err| {
            Reject::new(
                "invalid_cwd",
                format!("resolving cwd {}: {err}", path.display()),
            )
        })?;
        let canonical = simplify_path(canonical);
        if requested.is_some() && !same_path(&simplify_path(path), &canonical) {
            return Err(Reject::new(
                "invalid_cwd",
                format!(
                    "cwd must be canonical; use the resolved path {}",
                    canonical.display()
                ),
            ));
        }
        let metadata = std::fs::metadata(&canonical).map_err(|err| {
            Reject::new(
                "invalid_cwd",
                format!("reading cwd {}: {err}", canonical.display()),
            )
        })?;
        if !metadata.is_dir() {
            return Err(Reject::new(
                "invalid_cwd",
                format!("cwd {} is not a directory", canonical.display()),
            ));
        }
        Ok(canonical)
    }

    fn write_config(
        &self,
        harness: &HarnessConfig,
        cwd: &Path,
        launch_id: &str,
        env: &[(String, String)],
    ) -> Result<Option<PathBuf>, Reject> {
        match harness.config_mode {
            ConfigMode::DshEnv => Ok(None),
            ConfigMode::ClaudeMcpConfig => {
                let command = harness.mcp_command.as_deref().ok_or_else(|| {
                    Reject::new(
                        "harness_unsupported",
                        "harness uses claude-mcp-config without mcp_command",
                    )
                })?;
                let spec = McpConfigSpec {
                    server_name: &harness.mcp_server_name,
                    command,
                    args: &harness.mcp_args,
                    env,
                };
                let path = write_mcp_config(cwd, launch_id, &spec)
                    .map_err(|message| Reject::new("config_failed", message))?;
                Ok(Some(path))
            }
        }
    }

    fn prepare_log(&self, launch_id: &str) -> Result<Option<PathBuf>, Reject> {
        let Some(dir) = &self.config.log_dir else {
            return Ok(None);
        };
        std::fs::create_dir_all(dir).map_err(|err| {
            Reject::new(
                "log_failed",
                format!("creating log_dir {}: {err}", dir.display()),
            )
        })?;
        let path = dir.join(format!("{launch_id}.log"));
        std::fs::File::create(&path).map_err(|err| {
            Reject::new(
                "log_failed",
                format!("creating log file {}: {err}", path.display()),
            )
        })?;
        restrict_private(&path);
        Ok(Some(path))
    }

    /// Return the path to the structured events file for a launch, if log_dir is configured.
    pub fn events_jsonl_path(&self, launch_id: &str) -> Option<PathBuf> {
        self.config.log_dir.as_ref().map(|dir| dir.join(format!("{launch_id}.events.jsonl")))
    }
}

/// Child output may contain sensitive data; keep logs private where the OS
/// supports POSIX modes.
#[cfg(unix)]
fn restrict_private(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Err(err) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
        tracing::warn!(path = %path.display(), %err, "failed to restrict log permissions");
    }
}

#[cfg(not(unix))]
fn restrict_private(_path: &Path) {}

/// Drop Windows' verbatim (`\\?\`) prefix from a canonicalized path so the
/// path stays readable and works as an argv value for node/Python children.
#[cfg(windows)]
fn simplify_path(path: PathBuf) -> PathBuf {
    let text = path.to_string_lossy();
    if let Some(rest) = text.strip_prefix(r"\\?\UNC\") {
        return PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = text.strip_prefix(r"\\?\") {
        return PathBuf::from(rest);
    }
    path
}

#[cfg(not(windows))]
fn simplify_path(path: PathBuf) -> PathBuf {
    path
}

#[cfg(windows)]
fn same_path(a: &std::path::Path, b: &std::path::Path) -> bool {
    a.to_string_lossy()
        .eq_ignore_ascii_case(&b.to_string_lossy())
}

#[cfg(not(windows))]
fn same_path(a: &std::path::Path, b: &std::path::Path) -> bool {
    a == b
}

fn build_env(
    config: &ProxySection,
    harness: &HarnessConfig,
    agent: &AgentRef,
    rooms: &[String],
    token: &str,
    session_secret: &str,
) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = Vec::new();
    for key in &harness.env_allow {
        if let Ok(value) = std::env::var(key) {
            env.push((key.clone(), value));
        }
    }
    // Injected values come last so they cannot be shadowed by env_allow.
    env.push(("CM_HUB".to_string(), agent_hub_url(&config.hub)));
    env.push(("CM_TOKEN".to_string(), token.to_string()));
    env.push(("CM_MACHINE".to_string(), agent.machine.clone()));
    env.push(("CM_HARNESS".to_string(), agent.harness.clone()));
    env.push(("CM_AGENT".to_string(), agent.name.clone()));
    env.push(("CM_ROOMS".to_string(), rooms.join(",")));
    env.push(("CM_SESSION_SECRET".to_string(), session_secret.to_string()));
    env
}

fn set_env(env: &mut Vec<(String, String)>, key: &str, value: &str) {
    match env.iter_mut().find(|(existing, _)| existing == key) {
        Some(entry) => entry.1 = value.to_string(),
        None => env.push((key.to_string(), value.to_string())),
    }
}

#[cfg(test)]
fn env_value<'a>(env: &'a [(String, String)], key: &str) -> Option<&'a str> {
    env.iter()
        .find(|(existing, _)| existing == key)
        .map(|(_, value)| value.as_str())
}

fn remove_mcp_config(path: &Option<PathBuf>) {
    let Some(path) = path else {
        return;
    };
    let _ = std::fs::remove_file(path);
    if let Some(parent) = path.parent() {
        let _ = std::fs::remove_dir(parent);
    }
}

fn validate_rooms(rooms: &[String]) -> Result<Vec<String>, Reject> {
    let mut out: Vec<String> = Vec::new();
    for room in rooms {
        if room.is_empty() {
            return Err(Reject::new("invalid_rooms", "room name must not be empty"));
        }
        if room.chars().count() > 128 {
            return Err(Reject::new(
                "invalid_rooms",
                format!("room {:?} is longer than 128 characters", room),
            ));
        }
        if room.trim() != room
            || room == "."
            || room == ".."
            || room.ends_with('.')
            || !room
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            return Err(Reject::new(
                "invalid_rooms",
                format!("room {room:?} is not a valid room name"),
            ));
        }
        if !out.contains(room) {
            out.push(room.clone());
        }
    }
    Ok(out)
}

fn spawn_child(
    plan: &LaunchPlan,
    config: &ProxySection,
) -> Result<(ChildHandle, Option<Box<dyn std::io::Write + Send>>), String> {
    if plan.harness.pty {
        spawn_pty_child(plan, config)
    } else {
        spawn_plain_child(plan, config).map(|c| (ChildHandle::Tokio(c), None))
    }
}

fn spawn_plain_child(plan: &LaunchPlan, config: &ProxySection) -> Result<Child, String> {
    let mut command = Command::new(&plan.harness.program);
    command
        .args(&plan.argv)
        .stdin(Stdio::null())
        .stdout(if plan.log_path.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(if plan.log_path.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .env_clear()
        .current_dir(&plan.cwd);
    for (key, value) in &plan.env {
        command.env(key, value);
    }
    let mut child = command
        .spawn()
        .map_err(|err| format!("failed to spawn {}: {err}", plan.harness.program))?;
    if let Some(path) = &plan.log_path {
        let written = Arc::new(AtomicU64::new(0));
        let max = config.max_log_bytes;
        if let Some(stdout) = child.stdout.take() {
            let path = path.clone();
            let written = Arc::clone(&written);
            tokio::spawn(async move {
                pump_output_lines(stdout, path, written, max).await;
            });
        }
        if let Some(stderr) = child.stderr.take() {
            let path = path.clone();
            let written = Arc::clone(&written);
            tokio::spawn(async move {
                pump_output(stderr, path, written, max).await;
            });
        }
    }
    Ok(child)
}

fn spawn_pty_child(
    plan: &LaunchPlan,
    config: &ProxySection,
) -> Result<(ChildHandle, Option<Box<dyn std::io::Write + Send>>), String> {
    use portable_pty::{CommandBuilder, PtySize, native_pty_system};

    let pty_system = native_pty_system();
    let pair = pty_system
        .openpty(PtySize {
            rows: 24,
            cols: 220,
            pixel_width: 0,
            pixel_height: 0,
        })
        .map_err(|err| format!("openpty: {err}"))?;

    let mut cmd = CommandBuilder::new(&plan.harness.program);
    for arg in &plan.argv {
        cmd.arg(arg);
    }
    cmd.cwd(&plan.cwd);
    for (key, value) in &plan.env {
        cmd.env(key, value);
    }
    // portable_pty inherits no env by default; set PATH at minimum if not provided.
    if !plan.env.iter().any(|(k, _)| k == "PATH") {
        if let Ok(path) = std::env::var("PATH") {
            cmd.env("PATH", path);
        }
    }

    let child = pair
        .slave
        .spawn_command(cmd)
        .map_err(|err| format!("failed to spawn {}: {err}", plan.harness.program))?;

    let pid = child.process_id();

    // Pump PTY output to log if requested.
    if let Some(log_path) = &plan.log_path {
        let mut reader = pair
            .master
            .try_clone_reader()
            .map_err(|err| format!("pty clone reader: {err}"))?;
        let log_path = log_path.clone();
        let max = config.max_log_bytes;
        std::thread::spawn(move || {
            let written = Arc::new(AtomicU64::new(0));
            let mut buf = vec![0u8; 8192];
            let file = std::fs::OpenOptions::new()
                .append(true)
                .open(&log_path)
                .ok();
            let mut file = file;
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if let Some(ref mut f) = file {
                            let used = written.load(Ordering::Relaxed);
                            if used < max {
                                let _ = f.write_all(&buf[..n]);
                                written.fetch_add(n as u64, Ordering::Relaxed);
                            } else {
                                file = None;
                            }
                        }
                    }
                }
            }
        });
    }

    let writer = pair
        .master
        .take_writer()
        .map_err(|err| format!("pty take_writer: {err}"))?;
    Ok((
        ChildHandle::Pty(Some(child), pid),
        Some(Box::new(writer) as Box<dyn std::io::Write + Send>),
    ))
}

/// Copy child output into a bounded log file, always draining the pipe so the
/// child cannot block on a full buffer.
async fn pump_output<R>(mut reader: R, path: PathBuf, written: Arc<AtomicU64>, max: u64)
where
    R: AsyncRead + Unpin,
{
    let mut file = match tokio::fs::OpenOptions::new().append(true).open(&path).await {
        Ok(file) => Some(file),
        Err(err) => {
            tracing::warn!(path = %path.display(), %err, "failed to open child log");
            None
        }
    };
    let mut buffer = vec![0u8; 8192];
    loop {
        let count = match reader.read(&mut buffer).await {
            Ok(0) => break,
            Ok(count) => count,
            Err(_) => break,
        };
        if file.is_none() {
            continue;
        }
        let used = written.load(Ordering::Relaxed);
        if used >= max {
            file = None;
            continue;
        }
        let take = (count as u64).min(max - used) as usize;
        let mut failed = false;
        if let Some(handle) = file.as_mut() {
            if handle.write_all(&buffer[..take]).await.is_err() {
                failed = true;
            } else {
                written.fetch_add(take as u64, Ordering::Relaxed);
            }
        }
        if failed {
            file = None;
        }
    }
    if let Some(mut handle) = file {
        let _ = handle.flush().await;
    }
}

/// Line-oriented output pump. JSON lines go to `<base>.events.jsonl`; all
/// lines also go to the raw log at `path` (bounded by `max`).
async fn pump_output_lines<R>(
    reader: R,
    path: PathBuf,
    written: Arc<AtomicU64>,
    max: u64,
)
where
    R: AsyncRead + Unpin + Send + 'static,
{
    use tokio::io::AsyncBufReadExt as _;

    let events_path = path.with_extension("events.jsonl");
    let mut raw_file = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .ok();
    let mut events_file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&events_path)
        .await
        .ok();

    let mut lines = tokio::io::BufReader::new(reader).lines();
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) | Err(_) => break,
        };
        let line_bytes = line.as_bytes();

        // Write to raw log (bounded).
        if let Some(ref mut f) = raw_file {
            let used = written.load(Ordering::Relaxed);
            if used < max {
                let with_nl = format!("{line}\n");
                let take = (with_nl.len() as u64).min(max - used) as usize;
                if f.write_all(&with_nl.as_bytes()[..take]).await.is_err() {
                    raw_file = None;
                } else {
                    written.fetch_add(take as u64, Ordering::Relaxed);
                }
            } else {
                raw_file = None;
            }
        }

        // Write JSON lines to structured events file.
        if line_bytes.first() == Some(&b'{') {
            if let Some(ref mut f) = events_file {
                let with_nl = format!("{line}\n");
                if f.write_all(with_nl.as_bytes()).await.is_err() {
                    events_file = None;
                }
            }
        }
    }
    if let Some(mut f) = raw_file { let _ = f.flush().await; }
    if let Some(mut f) = events_file { let _ = f.flush().await; }
}

/// Unified child handle: either a tokio async child or a portable-pty sync child.
enum ChildHandle {
    Tokio(Child),
    /// The child is wrapped in `Option` so we can move it into a wait thread.
    Pty(Option<Box<dyn portable_pty::Child + Send>>, Option<u32>),
}

impl ChildHandle {
    fn id(&self) -> Option<u32> {
        match self {
            ChildHandle::Tokio(c) => c.id(),
            ChildHandle::Pty(_, pid) => *pid,
        }
    }

    async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        match self {
            ChildHandle::Tokio(c) => c.wait().await,
            ChildHandle::Pty(c, _) => {
                let mut child = c.take()
                    .ok_or_else(|| std::io::Error::other("pty child already waited"))?;
                let (tx, rx) = tokio::sync::oneshot::channel();
                std::thread::spawn(move || {
                    let result = child.wait();
                    let _ = tx.send(result);
                });
                let wait_status = rx
                    .await
                    .map_err(|_| std::io::Error::other("pty wait thread dropped sender"))??;
                // Convert portable_pty exit code to std ExitStatus via a dummy command.
                let code = wait_status.exit_code();
                #[cfg(unix)]
                {
                    use std::os::unix::process::ExitStatusExt;
                    Ok(std::process::ExitStatus::from_raw(code as i32))
                }
                #[cfg(windows)]
                {
                    // On Windows build a real ExitStatus by spawning cmd /c exit N.
                    Ok(std::process::Command::new("cmd")
                        .args(["/C", &format!("exit {code}")])
                        .status()
                        .unwrap_or_else(|_| std::process::Command::new("cmd")
                            .args(["/C", "exit 0"])
                            .status()
                            .expect("cmd exit 0")))
                }
            }
        }
    }

    async fn kill(&mut self) -> std::io::Result<()> {
        match self {
            ChildHandle::Tokio(c) => c.kill().await,
            ChildHandle::Pty(c, _) => c.as_mut()
                .ok_or_else(|| std::io::Error::other("pty child already waited"))?
                .kill()
                .map_err(std::io::Error::other),
        }
    }

    fn start_kill(&mut self) -> std::io::Result<()> {
        match self {
            ChildHandle::Tokio(c) => c.start_kill(),
            ChildHandle::Pty(c, _) => c.as_mut()
                .ok_or_else(|| std::io::Error::other("pty child already waited"))?
                .kill()
                .map_err(std::io::Error::other),
        }
    }
}

async fn monitor(
    runtime: Arc<Runtime>,
    mut child: ChildHandle,
    launch_id: String,
    stop: CancellationToken,
    grace: Duration,
    max_runtime_ms: Option<u64>,
) {
    enum Trigger {
        Exited(std::io::Result<std::process::ExitStatus>),
        Stop,
        Timeout,
    }

    // Capture the pid before waiting: tokio clears `Child::id()` once the
    // process has been reaped.
    let pid = child.id();

    // `child.wait()` is the only borrow of `child` in this select; the stop
    // branch terminates after the future is dropped.
    let trigger = tokio::select! {
        status = child.wait() => Trigger::Exited(status),
        _ = stop.cancelled() => Trigger::Stop,
        _ = wait_runtime_limit(max_runtime_ms) => Trigger::Timeout,
    };

    let (state, exit_code, message) = match trigger {
        Trigger::Exited(Ok(status)) => (LaunchState::Exited, status.code(), None),
        Trigger::Exited(Err(err)) => (
            LaunchState::Failed,
            None,
            Some(format!("waiting for child failed: {err}")),
        ),
        Trigger::Stop => terminate(&mut child, grace).await,
        Trigger::Timeout => {
            let _ = child.kill().await;
            (
                LaunchState::Failed,
                None,
                Some(format!(
                    "max_runtime_ms {} exceeded",
                    max_runtime_ms.unwrap_or_default()
                )),
            )
        }
    };

    let config_path = {
        let mut table = runtime.table();
        let config_path = if let Some(record) = table.launches.get_mut(&launch_id) {
            record.state = state;
            record.pid = pid;
            record.stop = None;
            record.mcp_config.take()
        } else {
            None
        };
        table.active = table.active.saturating_sub(1);
        config_path
    };
    remove_mcp_config(&config_path);
    runtime.persist();

    tracing::info!(
        launch_id = %launch_id,
        pid = pid.unwrap_or_default(),
        state = ?state,
        "launch finished"
    );

    let mut event = ProxyEvent::new(&launch_id, state);
    event.pid = pid;
    event.exit_code = exit_code;
    event.message = message;
    runtime.send(&event);
}

async fn wait_runtime_limit(limit: Option<u64>) {
    match limit {
        Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
        None => std::future::pending::<()>().await,
    }
}

/// SIGTERM first (Unix), then kill after the grace period. Windows has no
/// graceful signal; `start_kill` maps to `TerminateProcess`.
async fn terminate(
    child: &mut ChildHandle,
    grace: Duration,
) -> (LaunchState, Option<i32>, Option<String>) {
    #[cfg(unix)]
    {
        if let Some(pid) = child.id() {
            unsafe {
                libc::kill(pid as libc::pid_t, libc::SIGTERM);
            }
        }
    }
    #[cfg(not(unix))]
    {
        if let Err(err) = child.start_kill() {
            return (
                LaunchState::Failed,
                None,
                Some(format!("failed to terminate child: {err}")),
            );
        }
    }

    match tokio::time::timeout(grace, child.wait()).await {
        Ok(Ok(status)) => (
            LaunchState::Stopped,
            status.code(),
            Some("stopped".to_string()),
        ),
        Ok(Err(err)) => (
            LaunchState::Failed,
            None,
            Some(format!("waiting for stopped child failed: {err}")),
        ),
        Err(_) => {
            let _ = child.kill().await;
            (
                LaunchState::Stopped,
                None,
                Some("stopped after grace period".to_string()),
            )
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ParamSpec;

    fn proxy_section() -> ProxySection {
        ProxySection {
            hub: "ws://127.0.0.1:8787/ws".to_string(),
            token: String::new(),
            machine: "linux-01".to_string(),
            name: "runner-1".to_string(),
            machine_code: "abc".to_string(),
            max_launches: 2,
            max_launch_records: 4,
            reconnect_min_ms: 500,
            reconnect_max_ms: 30_000,
            stop_grace_ms: 100,
            log_dir: None,
            max_log_bytes: 1024,
            state_dir: None,
        }
    }

    fn harness(name: &str, max_launches: usize) -> HarnessConfig {
        HarnessConfig {
            name: name.to_string(),
            program: "true".to_string(),
            argv: vec!["{prompt}".to_string()],
            resume_argv: vec!["--resume".to_string(), "{session}".to_string()],
            config_mode: ConfigMode::DshEnv,
            default_cwd: Some(std::env::temp_dir()),
            env_allow: vec!["PATH".to_string()],
            max_runtime_ms: None,
            max_launches,
            pty: false,
            params: HashMap::from([(
                "prompt".to_string(),
                ParamSpec {
                    required: true,
                    max_len: Some(64),
                    pattern: None,
                },
            )]),
            mcp_command: None,
            mcp_args: Vec::new(),
            mcp_server_name: "crossmessage".to_string(),
        }
    }

    fn agent() -> AgentRef {
        AgentRef {
            machine: "linux-01".to_string(),
            harness: "claude-code".to_string(),
            name: "job-42".to_string(),
        }
    }

    fn record(launch_id: &str) -> LaunchRecord {
        LaunchRecord {
            launch_id: launch_id.to_string(),
            harness: "claude-code".to_string(),
            cwd: std::env::temp_dir(),
            env: Vec::new(),
            agent: agent(),
            rooms: Vec::new(),
            state: LaunchState::Exited,
            pid: None,
            started_at: Some(1),
            stop: None,
            pty_writer: None,
            mcp_config: None,
        }
    }

    fn runtime(max_launches: usize, harness_launches: usize) -> Arc<Runtime> {
        let mut section = proxy_section();
        section.max_launches = max_launches;
        let harnesses = HashMap::from([(
            "claude-code".to_string(),
            harness("claude-code", harness_launches),
        )]);
        Arc::new(Runtime::new(section, harnesses))
    }

    #[test]
    fn announces_harnesses_sorted_and_headless() {
        let mut section = proxy_section();
        section.max_launches = 4;
        let harnesses = HashMap::from([
            ("dsh".to_string(), harness("dsh", 1)),
            ("claude-code".to_string(), harness("claude-code", 1)),
        ]);
        let runtime = Runtime::new(section, harnesses);
        let announced = runtime.announcements();
        assert_eq!(announced.len(), 2);
        assert_eq!(announced[0].name, "claude-code");
        assert_eq!(announced[1].name, "dsh");
        assert!(announced.iter().all(|entry| entry.headless));
    }

    #[test]
    fn build_env_injects_cm_values_and_respects_env_allow() {
        let section = proxy_section();
        let harness = harness("claude-code", 1);
        let env = build_env(
            &section,
            &harness,
            &agent(),
            &["build".to_string(), "review".to_string()],
            "cm2_child",
            "secret-value",
        );
        assert_eq!(env_value(&env, "CM_HUB"), Some("ws://127.0.0.1:8787"));
        assert_eq!(env_value(&env, "CM_TOKEN"), Some("cm2_child"));
        assert_eq!(env_value(&env, "CM_MACHINE"), Some("linux-01"));
        assert_eq!(env_value(&env, "CM_HARNESS"), Some("claude-code"));
        assert_eq!(env_value(&env, "CM_AGENT"), Some("job-42"));
        assert_eq!(env_value(&env, "CM_ROOMS"), Some("build,review"));
        assert_eq!(env_value(&env, "CM_SESSION_SECRET"), Some("secret-value"));
        assert!(env_value(&env, "HOME").is_none(), "not in env_allow");
        assert!(
            env_value(&env, "CM_CREDENTIAL").is_none(),
            "v1 name is gone"
        );
    }

    #[test]
    fn set_env_upserts() {
        let mut env = vec![("CM_SESSION_SECRET".to_string(), "old".to_string())];
        set_env(&mut env, "CM_SESSION_SECRET", "new");
        assert_eq!(env.len(), 1);
        assert_eq!(env_value(&env, "CM_SESSION_SECRET"), Some("new"));
    }

    #[test]
    fn rejects_bad_room_encoding() {
        assert!(validate_rooms(&["build".to_string()]).is_ok());
        assert!(validate_rooms(&["a,b".to_string()]).is_err());
        assert!(validate_rooms(&["a\nb".to_string()]).is_err());
        assert!(validate_rooms(&["".to_string()]).is_err());
        let deduped = validate_rooms(&["build".to_string(), "build".to_string()]).expect("rooms");
        assert_eq!(deduped, vec!["build"]);
    }

    #[test]
    fn reserves_and_enforces_launch_limits() {
        let runtime = runtime(2, 2);
        let harness = harness("claude-code", 2);
        let first = runtime.reserve(record("a"), &harness).expect("first");
        assert!(!first.is_cancelled());
        runtime.reserve(record("b"), &harness).expect("second");
        let third = runtime.reserve(record("c"), &harness);
        assert!(third.is_err(), "global max_launches is enforced");

        let table = runtime.table();
        assert_eq!(table.active, 2);
    }

    #[test]
    fn rejects_a_second_reservation_for_a_running_launch() {
        let runtime = runtime(4, 4);
        let harness = harness("claude-code", 4);
        runtime.reserve(record("a"), &harness).expect("first");
        assert!(runtime.reserve(record("a"), &harness).is_err());
    }

    #[test]
    fn prunes_only_idle_records() {
        let runtime = runtime(4, 4);
        let harness = harness("claude-code", 4);
        // Shrink the record budget so pruning is observable.
        let runtime = {
            let mut section = runtime.config.clone();
            section.max_launch_records = 2;
            let harnesses = HashMap::from([("claude-code".to_string(), harness.clone())]);
            Arc::new(Runtime::new(section, harnesses))
        };
        runtime.reserve(record("old"), &harness).expect("old");
        {
            let mut table = runtime.table();
            if let Some(entry) = table.launches.get_mut("old") {
                entry.stop = None;
                entry.started_at = Some(1);
            }
            table.active = 0;
        }
        runtime.reserve(record("new-1"), &harness).expect("new-1");
        runtime.reserve(record("new-2"), &harness).expect("new-2");
        let table = runtime.table();
        assert!(!table.launches.contains_key("old"), "idle record pruned");
        assert!(table.launches.contains_key("new-2"));
    }

    #[test]
    fn stop_rejects_unknown_and_idle_launches() {
        let runtime = runtime(4, 4);
        let (sender, mut receiver) = mpsc::unbounded_channel();
        runtime.set_outbound(Some(sender));

        let mut command = ProxyCommand {
            request_id: "h-1".to_string(),
            command: CommandKind::Stop,
            launch_id: "missing".to_string(),
            harness: String::new(),
            cwd: None,
            prompt: String::new(),
            params: HashMap::new(),
            rooms: Vec::new(),
            token: String::new(),
            session_secret: String::new(),
            session: None,
            agent: None,
            text: String::new(),
        };
        runtime.handle_stop(command.clone());
        let frame = receiver.try_recv().expect("result");
        assert!(frame.contains("\"status\":\"rejected\""));

        let harness = harness("claude-code", 4);
        let token = runtime.reserve(record("idle"), &harness).expect("reserve");
        token.cancel();
        command.launch_id = "idle".to_string();
        command.request_id = "h-2".to_string();
        runtime.handle_stop(command);
        let frame = receiver.try_recv().expect("result");
        assert!(frame.contains("\"status\":\"accepted\""));
    }

    #[test]
    fn wake_requires_a_session_and_a_known_launch() {
        let runtime = runtime(4, 4);
        let mut command = ProxyCommand {
            request_id: "h-1".to_string(),
            command: CommandKind::Wake,
            launch_id: "missing".to_string(),
            harness: "claude-code".to_string(),
            cwd: None,
            prompt: String::new(),
            params: HashMap::new(),
            rooms: Vec::new(),
            token: String::new(),
            session_secret: String::new(),
            session: None,
            agent: None,
            text: String::new(),
        };
        let reject = runtime.prepare_wake(&command).err().expect("reject");
        assert_eq!(reject.code, "not_wakeable");

        command.session = Some("session-1".to_string());
        let reject = runtime.prepare_wake(&command).err().expect("reject");
        assert_eq!(reject.code, "launch_not_found");
    }

    fn create_command() -> ProxyCommand {
        ProxyCommand {
            request_id: "h-1".to_string(),
            command: CommandKind::Create,
            launch_id: "0192f3a4-7777-7abc-8def-0123456789ab".to_string(),
            harness: "claude-code".to_string(),
            cwd: None,
            prompt: "do the thing".to_string(),
            params: HashMap::new(),
            rooms: vec!["build".to_string()],
            token: "cm2_child".to_string(),
            session_secret: "secret".to_string(),
            session: None,
            agent: Some(agent()),
            text: String::new(),
        }
    }

    fn wake_command(launch_id: &str, session: Option<&str>) -> ProxyCommand {
        ProxyCommand {
            request_id: "h-wake".to_string(),
            command: CommandKind::Wake,
            launch_id: launch_id.to_string(),
            harness: "claude-code".to_string(),
            cwd: None,
            prompt: String::new(),
            params: HashMap::new(),
            rooms: Vec::new(),
            token: "cm2_wake".to_string(),
            session_secret: "secret".to_string(),
            session: session.map(str::to_string),
            agent: Some(agent()),
            text: String::new(),
        }
    }

    #[test]
    fn create_validates_harness_and_required_fields_in_order() {
        let runtime = runtime(4, 4);
        let mut command = create_command();
        command.harness = "unknown".to_string();
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "harness_unsupported");

        command.harness = "claude-code".to_string();
        command.agent = None;
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "missing_agent");

        command.agent = Some(agent());
        command.token = String::new();
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "missing_token");

        command.token = "cm2_child".to_string();
        command.launch_id = "../escape".to_string();
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "invalid_launch_id");
    }

    #[test]
    fn create_renders_the_prompt_and_injects_the_environment() {
        let runtime = runtime(4, 4);
        let command = create_command();
        let plan = runtime.prepare_create(&command).expect("plan");
        assert_eq!(plan.argv, vec!["do the thing"]);
        assert_eq!(env_value(&plan.env, "CM_TOKEN"), Some("cm2_child"));
        assert_eq!(env_value(&plan.env, "CM_ROOMS"), Some("build"));
        assert_eq!(env_value(&plan.env, "CM_SESSION_SECRET"), Some("secret"));
        assert_eq!(env_value(&plan.env, "CM_AGENT"), Some("job-42"));
        assert!(plan.log_path.is_none());
    }

    #[test]
    fn create_rejects_undeclared_params() {
        let runtime = runtime(4, 4);
        let mut command = create_command();
        command
            .params
            .insert("extra".to_string(), "value".to_string());
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "invalid_params");
    }

    #[test]
    fn prompt_is_ignored_when_the_harness_does_not_declare_it() {
        let mut harness = harness("claude-code", 4);
        harness.params.clear();
        harness.argv = vec!["-n".to_string(), "1".to_string()];
        harness.resume_argv = vec!["-n".to_string(), "1".to_string()];
        let harnesses = HashMap::from([("claude-code".to_string(), harness)]);
        let runtime = Arc::new(Runtime::new(proxy_section(), harnesses));
        let plan = runtime.prepare_create(&create_command()).expect("plan");
        assert_eq!(plan.argv, vec!["-n", "1"]);
    }

    #[test]
    fn rejects_a_non_canonical_cwd() {
        let runtime = runtime(4, 4);
        let mut command = create_command();
        command.cwd = Some(format!(
            "{}{}.",
            std::env::temp_dir().display(),
            std::path::MAIN_SEPARATOR
        ));
        let reject = runtime.prepare_create(&command).err().expect("reject");
        assert_eq!(reject.code, "invalid_cwd");
    }

    #[cfg(windows)]
    #[test]
    fn strips_windows_verbatim_prefix() {
        assert_eq!(
            simplify_path(PathBuf::from(r"\\?\F:\work")),
            PathBuf::from(r"F:\work")
        );
        assert_eq!(
            simplify_path(PathBuf::from(r"\\?\UNC\server\share")),
            PathBuf::from(r"\\server\share")
        );
    }
    #[test]
    fn launches_survive_a_runtime_reopen() {
        let dir = tempfile::tempdir().expect("temp dir");
        let harnesses = HashMap::from([("claude-code".to_string(), harness("claude-code", 2))]);
        {
            let runtime =
                Runtime::open(proxy_section(), harnesses.clone(), dir.path().to_path_buf())
                    .expect("open");
            let mut record = record("saved");
            record.state = LaunchState::Running;
            record.pid = Some(42);
            runtime.table().launches.insert("saved".to_string(), record);
            runtime.persist();
        }
        let runtime =
            Runtime::open(proxy_section(), harnesses, dir.path().to_path_buf()).expect("reopen");
        let table = runtime.table();
        let restored = table.launches.get("saved").expect("restored");
        assert_eq!(restored.state, LaunchState::Stopped);
        assert!(restored.stop.is_none());
    }

    #[test]
    fn wake_populates_default_prompt_and_upgrades_legacy_continue() {
        // Case 1: resume_argv uses {prompt} placeholder
        let mut h1 = harness("claude-code", 2);
        h1.params.get_mut("prompt").unwrap().max_len = Some(8192);
        h1.resume_argv = vec![
            "--resume".to_string(),
            "{session}".to_string(),
            "-p".to_string(),
            "{prompt}".to_string(),
        ];
        let rt1 = Arc::new(Runtime::new(
            proxy_section(),
            HashMap::from([("claude-code".to_string(), h1)]),
        ));
        rt1.table().launches.insert("l1".to_string(), record("l1"));
        let mut cmd = wake_command("l1", Some("sess-1"));
        cmd.prompt.clear();
        let plan1 = rt1.prepare_wake(&cmd).expect("wake with default prompt");
        assert_eq!(plan1.argv[3], DEFAULT_WAKE_PROMPT);

        // Explicit prompt overrides default
        cmd.prompt = "Check PR #42".to_string();
        let plan_custom = rt1.prepare_wake(&cmd).expect("wake with custom prompt");
        assert_eq!(plan_custom.argv[3], "Check PR #42");

        // Case 2: legacy config with hardcoded "-p", "Continue." is auto-upgraded
        let mut h2 = harness("claude-code", 2);
        h2.resume_argv = vec![
            "--resume".to_string(),
            "{session}".to_string(),
            "-p".to_string(),
            "Continue.".to_string(),
        ];
        let rt2 = Arc::new(Runtime::new(
            proxy_section(),
            HashMap::from([("claude-code".to_string(), h2)]),
        ));
        rt2.table().launches.insert("l2".to_string(), record("l2"));
        let mut cmd2 = wake_command("l2", Some("sess-2"));
        cmd2.prompt.clear();
        let plan2 = rt2.prepare_wake(&cmd2).expect("legacy continue upgraded");
        assert_eq!(plan2.argv[3], DEFAULT_WAKE_PROMPT);
    }

    #[test]
    fn create_supports_model_param_for_claude_and_dsh() {
        // Claude harness: appends --model and sets ANTHROPIC_MODEL
        let mut hc = harness("claude-code", 2);
        hc.config_mode = ConfigMode::ClaudeMcpConfig;
        hc.mcp_command = Some("uv".to_string());
        let rtc = Arc::new(Runtime::new(
            proxy_section(),
            HashMap::from([("claude-code".to_string(), hc)]),
        ));
        let mut cmd = create_command();
        cmd.params
            .insert("model".to_string(), "claude-opus-5-5-hc-yd[1m]".to_string());
        let plan = rtc.prepare_create(&cmd).expect("claude create with model");
        assert!(plan.argv.windows(2).any(|w| w == ["--model", "claude-opus-5-5-hc-yd[1m]"]));
        assert_eq!(
            env_value(&plan.env, "ANTHROPIC_MODEL"),
            Some("claude-opus-5-5-hc-yd[1m]")
        );

        // DSH harness: sets CM_MODEL
        let rtd = runtime(2, 2);
        let mut cmd_d = create_command();
        cmd_d
            .params
            .insert("model".to_string(), "deepseek-reasoner".to_string());
        let plan_d = rtd.prepare_create(&cmd_d).expect("dsh create with model");
        assert_eq!(env_value(&plan_d.env, "CM_MODEL"), Some("deepseek-reasoner"));

        // Invalid model starting with '-' is rejected
        let mut bad = create_command();
        bad.params.insert("model".to_string(), "--evil".to_string());
        let reject = rtd.prepare_create(&bad).err().expect("reject bad model");
        assert_eq!(reject.code, "invalid_params");
    }
}
