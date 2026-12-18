//! Cooperative cancellation shared by worker and scheduler process loops.

use tokio::sync::watch;

/// Cloneable, sticky cancellation signal with race-free asynchronous observation.
#[derive(Clone, Debug)]
pub struct Cancellation {
	sender: watch::Sender<bool>,
}

impl Cancellation {
	/// Creates an uncancelled signal without spawning a task.
	pub fn new() -> Self {
		let (sender, _) = watch::channel(false);
		Self { sender }
	}

	/// Permanently cancels every current and future observer.
	pub fn cancel(&self) {
		self.sender.send_replace(true);
	}

	/// Returns whether cancellation has already been requested.
	pub fn is_cancelled(&self) -> bool {
		*self.sender.borrow()
	}

	/// Waits for cancellation, including a signal sent before this call.
	pub async fn cancelled(&self) {
		let mut receiver = self.sender.subscribe();
		while !*receiver.borrow_and_update() {
			if receiver.changed().await.is_err() {
				return;
			}
		}
	}
}

impl Default for Cancellation {
	/// Creates a reusable uncancelled signal.
	fn default() -> Self {
		Self::new()
	}
}
