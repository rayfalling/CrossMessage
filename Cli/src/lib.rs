//! `cmctl` — the local operator CLI for the CrossMessage hub.
//!
//! This crate is intentionally independent from the Hub crate: it only needs
//! the configuration format (protocol v2 §16) and the loopback `/_admin/*`
//! contract, so it can be distributed alongside the Hub binary.

pub mod admin;
pub mod cli;
pub mod commands;
pub mod config;
pub mod crypto;

pub use commands::run;
