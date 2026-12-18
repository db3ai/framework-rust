//! Transport-independent WebSocket messages and session contracts.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::http::Request;
use crate::server::App;

mod connection;
mod contracts;
mod service;
pub use connection::SocketContext;
pub use contracts::*;
pub use service::{ChannelMembership, PresenceListener, WebSockets};

/// Standalone ES module for the same browser client used by the TypeScript edition.
pub const BROWSER_CLIENT_SOURCE: &str = include_str!("client.js");

/// One WebSocket message exchanged with an application handler.
#[derive(Debug, Eq, PartialEq)]
pub enum Message {
	/// UTF-8 text frame.
	Text(String),
	/// Binary frame.
	Binary(Vec<u8>),
	/// Ping control frame.
	Ping(Vec<u8>),
	/// Pong control frame.
	Pong(Vec<u8>),
	/// Connection close control frame.
	Close,
	/// Close frame carrying an explicit application/protocol status.
	CloseCode(u16),
}

/// Future returned by one socket operation.
pub type SocketFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, String>> + Send + 'a>>;

/// Connection operations that an HTTP adapter supplies after an upgrade.
pub trait Socket: Send {
	/// Receives the next message, or `None` after the connection closes.
	fn receive(&mut self) -> SocketFuture<'_, Option<Message>>;

	/// Sends one message to the connected peer.
	fn send(&mut self, message: Message) -> SocketFuture<'_, ()>;
}

/// Future returned by an application WebSocket handler.
pub type HandlerFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Application handler called after an adapter accepts a WebSocket upgrade.
pub type Handler = Arc<dyn Fn(Box<dyn Socket>, Arc<App>, Request) -> HandlerFuture + Send + Sync>;

#[cfg(test)]
mod tests;
