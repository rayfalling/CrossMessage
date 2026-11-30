//! Command-line surface for `cmctl`.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(
    name = "cmctl",
    version,
    about = "Local operator CLI for the CrossMessage hub",
    long_about = "Local operator CLI for the CrossMessage hub.\n\
                  It edits the Hub TOML config and asks the running Hub to reload \
                  over loopback-only /_admin endpoints."
)]
pub struct Cli {
    /// Hub base URL. Must be loopback (127.0.0.1, ::1, or localhost).
    #[arg(long, global = true, default_value = "http://127.0.0.1:8787")]
    pub hub: String,

    /// Hub TOML configuration file (single source of truth for tokens).
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,

    /// Admin secret file (default: <state_dir>/admin.secret, falling back to
    /// <data_dir>/admin.secret when [server].state_dir is unset).
    #[arg(long, global = true)]
    pub admin_secret_file: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// List bound agents through the loopback admin endpoint.
    Agents,

    /// Manage role tokens (credential trust).
    Token {
        #[command(subcommand)]
        command: TokenCommand,
    },

    /// Manage machine-bound proxy tokens.
    Proxy {
        #[command(subcommand)]
        command: ProxyCommand,
    },

    /// Disconnect an address and persist the kick block until `unkick`.
    Kick {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
    },

    /// Clear a persistent kick block.
    Unkick {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
    },

    /// Move an offline agent to another machine/harness/name.
    Move {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
        /// Destination machine.
        #[arg(long)]
        machine: String,
        /// Destination harness.
        #[arg(long)]
        harness: String,
        /// Optional new short name.
        #[arg(long)]
        name: Option<String>,
    },

    /// Remove the address binding of an agent.
    Release {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
    },

    /// Issue a new session secret while keeping the id and inbox.
    ReissueSession {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
    },

    /// Clear the session binding so the next hello rebinds.
    ResetSession {
        /// Address (machine/harness/name) or agent uuid.
        target: String,
    },

    /// Ask the running Hub to re-read and apply the configuration.
    Reload,
}

#[derive(Debug, Subcommand)]
pub enum TokenCommand {
    /// Issue a new role token, store its hash, and reload.
    Issue {
        /// Role ceiling granted by the token.
        #[arg(long, value_enum)]
        role: RoleArg,
    },

    /// List configured role token ids, roles, and revocation state.
    List,

    /// Revoke a role token by id and reload.
    Revoke {
        /// Token id (uuidv7) from `token list`.
        id: String,
    },

    /// Replace the shared/global token and reload without disconnecting users.
    Rotate,
}

#[derive(Debug, Subcommand)]
pub enum ProxyCommand {
    /// Issue a machine-bound proxy token and store its hash.
    Issue {
        /// Machine code (hex fingerprint) the token is bound to.
        machine: String,
        /// Optional human-readable machine name.
        #[arg(long)]
        name: Option<String>,
    },

    /// Revoke a proxy token by id and reload.
    Revoke {
        /// Proxy token id (uuidv7).
        id: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RoleArg {
    Member,
    Leader,
}

impl RoleArg {
    pub fn as_str(self) -> &'static str {
        match self {
            RoleArg::Member => "member",
            RoleArg::Leader => "leader",
        }
    }
}

impl std::fmt::Display for RoleArg {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
