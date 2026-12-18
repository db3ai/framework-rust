//! Single-process administration with a drainable service generation.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

use super::{AppManagementError, AppManager, InstallationStatus, RuntimeSession};

/// Asynchronous startup or cleanup supplied by the host.
pub type HostFuture<T> =
	Pin<Box<dyn Future<Output = Result<T, Box<dyn std::error::Error + Send + Sync>>> + Send>>;

/// Retryable callback for draining or disposing services owned by a host generation.
pub type GenerationHook = Arc<dyn Fn() -> HostFuture<()> + Send + Sync>;

/// Trusted app operations exposed through single-process online administration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppAction {
	/// Apply reviewed installation assets and enable the app.
	Install,
	/// Restore an installed app after verifying its retained state.
	Enable,
	/// Withdraw an app while retaining its data and installation.
	Disable,
	/// Withdraw an app while retaining its data and migration history.
	Uninstall,
}

impl AppAction {
	/// Recognizes the action names shared by the three editions.
	pub fn parse(value: &str) -> Option<Self> {
		match value {
			"install" => Some(Self::Install),
			"enable" => Some(Self::Enable),
			"disable" => Some(Self::Disable),
			"uninstall" => Some(Self::Uninstall),
			_ => None,
		}
	}

	/// Invokes the same checked operations used by offline maintenance.
	async fn execute(self, manager: &AppManager, id: &str) -> Result<(), AppManagementError> {
		match self {
			Self::Install => manager.install(id, Default::default()).await.map(|_| ()),
			Self::Enable => manager.enable(id).await,
			Self::Disable => manager.disable(id).await,
			Self::Uninstall => manager.uninstall(id).await,
		}
	}
}

/// Administration failures for a host admission boundary.
#[derive(Debug)]
pub enum ManagedHostError {
	/// Another request owns the management transition.
	Busy,
	/// New use of the current services is blocked while they stop or recover.
	Unavailable,
	/// A bounded drain, mutation or recovery exceeded its deadline.
	Deadline,
	/// A trusted app management operation was refused.
	Operation(AppManagementError),
	/// Building or releasing host resources failed.
	Generation(Box<dyn std::error::Error + Send + Sync>),
	/// The app operation and the attempt to restore service both failed.
	Recovery {
		/// Initial action failure.
		operation: Box<ManagedHostError>,
		/// Error from attempting to restore the durable state.
		recovery: Box<ManagedHostError>,
	},
}

impl std::fmt::Display for ManagedHostError {
	/// Reports the failing phase while preserving private diagnostics as error sources.
	fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Busy => output.write_str("another app operation is running"),
			Self::Unavailable => output.write_str("app runtime is closing or closed"),
			Self::Deadline => output.write_str("app management deadline exceeded"),
			Self::Operation(error) => error.fmt(output),
			Self::Generation(_) => output.write_str("app host generation could not be changed"),
			Self::Recovery {
				operation,
				recovery,
			} => {
				write!(
					output,
					"{operation}; app runtime recovery failed: {recovery}"
				)
			}
		}
	}
}

impl std::error::Error for ManagedHostError {
	/// Preserves underlying errors for trusted host logging.
	fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
		match self {
			Self::Operation(error) => Some(error),
			Self::Generation(error) => Some(error.as_ref()),
			Self::Recovery { recovery, .. } => Some(recovery.as_ref()),
			_ => None,
		}
	}
}

impl From<AppManagementError> for ManagedHostError {
	/// Wraps a trusted installation or process admission failure.
	fn from(error: AppManagementError) -> Self {
		Self::Operation(error)
	}
}

/// Owns a live installation snapshot and the host services bound to it.
pub struct ManagedGeneration<T> {
	/// Manager whose compiled catalogue and database produced this runtime.
	pub manager: Arc<AppManager>,
	/// Admitted process for the generation's schema and lifecycle hooks.
	pub runtime: Arc<RuntimeSession>,
	/// Service exposed to admitted callers.
	pub service: T,
	/// Stops long-lived producers or sockets so existing work can finish.
	pub quiesce: Option<GenerationHook>,
	/// Releases host services once the process marker is closed and maintenance finishes.
	pub dispose: Option<GenerationHook>,
}

/// Replaces one admitted app snapshot behind a gate shared by all managed entry points.
pub struct ManagedHost<T> {
	build: Box<dyn Fn() -> HostFuture<ManagedGeneration<T>> + Send + Sync>,
	timeout: Duration,
	state: Mutex<HostState<T>>,
	drained: Notify,
	changed: Notify,
}

struct HostState<T> {
	current: Option<Arc<ManagedGeneration<T>>>,
	operations: usize,
	ready: bool,
	changing: bool,
	stopping: bool,
}

impl<T: Send + Sync + 'static> ManagedHost<T> {
	/// Binds an admitted generation and the normal startup path used to replace it.
	pub fn new(
		initial: ManagedGeneration<T>,
		build: impl Fn() -> HostFuture<ManagedGeneration<T>> + Send + Sync + 'static,
		timeout: Duration,
	) -> Arc<Self> {
		Arc::new(Self {
			build: Box::new(build),
			timeout,
			state: Mutex::new(HostState {
				current: Some(Arc::new(initial)),
				operations: 0,
				ready: true,
				changing: false,
				stopping: false,
			}),
			drained: Notify::new(),
			changed: Notify::new(),
		})
	}

	/// Admits work against the current snapshot until the returned lease is dropped.
	pub fn acquire(self: &Arc<Self>) -> Result<HostLease<T>, ManagedHostError> {
		let mut state = self.state.lock().expect("managed app state poisoned");
		if state.stopping || state.changing || !state.ready {
			return Err(ManagedHostError::Unavailable);
		}
		let generation = state.current.clone().ok_or(ManagedHostError::Unavailable)?;
		state.operations += 1;
		Ok(HostLease {
			host: self.clone(),
			generation,
		})
	}

	/// Drains the only live process, executes one authorized action and restores service.
	/// An admitted operation continues if its caller disconnects.
	pub async fn manage(
		self: &Arc<Self>,
		action: AppAction,
		id: &str,
	) -> Result<Vec<InstallationStatus>, ManagedHostError> {
		self.change(action, id, |current| async move { current.manager.status().await }).await
	}

	/// Returns the portable catalogue of the admitted replacement generation.
	pub async fn manage_description(
		self: &Arc<Self>,
		action: AppAction,
		id: &str,
	) -> Result<Vec<super::AppInventory>, ManagedHostError> {
		self.change(action, id, |current| async move {
			current.manager.describe_running(&current.runtime).await
		}).await
	}

	/// Completes the response snapshot before the transition releases admission.
	async fn change<R, F, Fut>(
		self: &Arc<Self>,
		action: AppAction,
		id: &str,
		project: F,
	) -> Result<R, ManagedHostError>
	where
		R: Send + 'static,
		F: FnOnce(Arc<ManagedGeneration<T>>) -> Fut + Send + 'static,
		Fut: Future<Output = Result<R, AppManagementError>> + Send + 'static,
	{
		let transition = self.begin()?;
		let id = id.to_owned();
		tokio::spawn(async move {
			let current = transition
				.current
				.as_ref()
				.ok_or(ManagedHostError::Unavailable)?;
			let host = &transition.host;
			let mut retired = false;
			let mut handoff = None;
			let operation = tokio::time::timeout(host.timeout, async {
				current.manager.require_managed_app(&id)?;
				handoff = Some(current.manager.reserve_online_change(current.runtime.id()).await?);
				host.retire(current).await?;
				retired = true;
				action.execute(&current.manager, &id).await?;
				Ok::<_, ManagedHostError>(())
			})
			.await
			.unwrap_or(Err(ManagedHostError::Deadline));
			let outcome = if retired {
				let recovery = tokio::time::timeout(host.timeout, async {
					host.dispose(current).await?;
					let replacement = host.rebuild().await?;
					Ok(project(replacement).await?)
				})
				.await
				.unwrap_or(Err(ManagedHostError::Deadline));
				match (operation, recovery) {
					(Ok(()), recovery) => recovery,
					(Err(operation), Ok(_)) => Err(operation),
					(Err(operation), Err(recovery)) => Err(ManagedHostError::Recovery {
						operation: Box::new(operation),
						recovery: Box::new(recovery),
					}),
				}
			} else {
				Err(operation.err().unwrap_or(ManagedHostError::Unavailable))
			};
			if let Some(handoff) = handoff {
				let released = handoff.close().await;
				if outcome.is_ok() {
					released?;
				}
			}
			outcome
		})
		.await
		.map_err(|error| ManagedHostError::Generation(Box::new(error)))?
	}

	/// Retries an interrupted drain or startup without repeating an app mutation.
	pub async fn resume(self: &Arc<Self>) -> Result<(), ManagedHostError> {
		let transition = self.begin()?;
		if self.state.lock().expect("managed app state poisoned").ready {
			return Ok(());
		}
		tokio::time::timeout(self.timeout, async {
			if let Some(current) = &transition.current {
				self.retire(current).await?;
				self.dispose(current).await?;
			}
			self.rebuild().await?;
			Ok(())
		})
		.await
		.unwrap_or(Err(ManagedHostError::Deadline))
	}

	/// Stops admission, waits for any authorized transition, then retires the current generation.
	pub async fn close(self: &Arc<Self>) -> Result<(), ManagedHostError> {
		loop {
			let changed = self.changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			let transition = {
				let mut state = self.state.lock().expect("managed app state poisoned");
				state.stopping = true;
				(!state.changing).then(|| self.transition(&mut state))
			};
			if let Some(transition) = transition {
				if let Some(current) = &transition.current {
					tokio::time::timeout(self.timeout, async {
						self.retire(current).await?;
						self.dispose(current).await
					})
					.await
					.unwrap_or(Err(ManagedHostError::Deadline))?;
				}
				return Ok(());
			}
			changed.await;
		}
	}

	/// Takes the transition gate before starting asynchronous management.
	fn begin(self: &Arc<Self>) -> Result<Transition<T>, ManagedHostError> {
		let mut state = self.state.lock().expect("managed app state poisoned");
		if state.stopping {
			return Err(ManagedHostError::Unavailable);
		}
		if state.changing {
			return Err(ManagedHostError::Busy);
		}
		Ok(self.transition(&mut state))
	}

	/// Captures the current services with a guard that releases the transition on drop.
	fn transition(self: &Arc<Self>, state: &mut HostState<T>) -> Transition<T> {
		state.changing = true;
		Transition {
			host: self.clone(),
			current: state.current.clone(),
		}
	}

	/// Quiesces long-lived work, then lets admitted operations finish before releasing the marker.
	async fn retire(&self, current: &ManagedGeneration<T>) -> Result<(), ManagedHostError> {
		self.state.lock().expect("managed app state poisoned").ready = false;
		if let Some(quiesce) = &current.quiesce {
			quiesce().await.map_err(ManagedHostError::Generation)?;
		}
		loop {
			let drained = self.drained.notified();
			tokio::pin!(drained);
			drained.as_mut().enable();
			if self
				.state
				.lock()
				.expect("managed app state poisoned")
				.operations == 0
			{
				break;
			}
			drained.await;
		}
		Ok(current.runtime.close().await?)
	}

	/// Retains a failed cleanup for a subsequent resume or close attempt.
	async fn dispose(&self, current: &ManagedGeneration<T>) -> Result<(), ManagedHostError> {
		if let Some(dispose) = &current.dispose {
			dispose().await.map_err(ManagedHostError::Generation)?;
		}
		self.state
			.lock()
			.expect("managed app state poisoned")
			.current = None;
		Ok(())
	}

	/// Publishes only a fully admitted replacement and returns its live generation.
	async fn rebuild(&self) -> Result<Arc<ManagedGeneration<T>>, ManagedHostError> {
		let generation = Arc::new((self.build)().await.map_err(ManagedHostError::Generation)?);
		let mut state = self.state.lock().expect("managed app state poisoned");
		state.current = Some(generation.clone());
		state.ready = true;
		Ok(generation)
	}
}

struct Transition<T> {
	host: Arc<ManagedHost<T>>,
	current: Option<Arc<ManagedGeneration<T>>>,
}

impl<T> Drop for Transition<T> {
	/// Releases admission after either a reply or an interrupted transition.
	fn drop(&mut self) {
		self.host
			.state
			.lock()
			.expect("managed app state poisoned")
			.changing = false;
		self.host.changed.notify_waiters();
	}
}

/// Keeps a specific service generation alive for one admitted operation.
pub struct HostLease<T> {
	host: Arc<ManagedHost<T>>,
	generation: Arc<ManagedGeneration<T>>,
}

impl<T> HostLease<T> {
	/// Returns the admitted service for this operation.
	pub fn service(&self) -> &T {
		&self.generation.service
	}
}

impl<T> Drop for HostLease<T> {
	/// Wakes the drain after the final admitted operation completes.
	fn drop(&mut self) {
		let mut state = self.host.state.lock().expect("managed app state poisoned");
		state.operations -= 1;
		if state.operations == 0 {
			self.host.drained.notify_waiters();
		}
	}
}
