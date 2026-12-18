//! Rust framework services and the application composition root.

pub mod apps;
pub mod cli;
pub mod config;
pub mod db;
pub mod events;
pub mod health;
pub mod http;
pub mod queue;
pub mod scheduler;
pub mod security;
pub mod server;
pub mod ssr;
pub mod url;
pub mod websocket;

pub use server::{App, AppOptions};

pub mod cache;
pub mod logging;
pub mod validation;
pub mod views;

pub mod ai;
pub mod billing;

pub mod network;

pub mod auth;

pub mod mail;

pub mod in_app;
pub mod intercom;

pub mod notifications;

#[cfg(feature = "web-push")]
pub mod push;

pub mod storage;

pub mod media;

pub mod serialization;

pub mod flows;

pub mod devtools;

mod ecmascript;
mod uuid;
