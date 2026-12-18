//! Native Responses actions for an application-owned browser.

use super::{AiError, AiFuture, CallContext, ErrorKind, InputItem, ToolCall, ToolContext};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{fmt, sync::Arc, time::Duration};

/// Private normalized name used for provider computer calls inside the tool loop.
pub(super) const NATIVE_CALL: &str = "$computer";
const MAX_ARGUMENT_BYTES: usize = 192 << 10;
const MAX_SCREENSHOT_BYTES: usize = 8 << 20;
const MAX_HISTORY_BYTES: usize = 24 << 20;

/// The original viewport and optional preview protocol selected by trusted app code.
#[derive(Clone, Copy)]
pub struct ComputerToolConfig {
	pub width: u32,
	pub height: u32,
	pub preview: bool,
}

impl ComputerToolConfig {
	/// Checks dimensions before the tool can be advertised or a screenshot accepted.
	pub(super) fn validate(self) -> Result<(), AiError> {
		if !(1..=4096).contains(&self.width) || !(1..=4096).contains(&self.height) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"computer use requires a bounded viewport",
			));
		}
		Ok(())
	}

	/// Defines the native or preview tool on the configured Responses model.
	pub(super) fn wire(self) -> Value {
		if self.preview {
			json!({"type":"computer_use_preview","environment":"browser","display_width":self.width,"display_height":self.height})
		} else {
			json!({"type":"computer"})
		}
	}

	/// Checks that the requested point belongs to the original screenshot.
	fn contains(self, point: ComputerPoint) -> bool {
		point.x >= 0
			&& point.y >= 0
			&& (point.x as u32) < self.width
			&& (point.y as u32) < self.height
	}
}

/// One pixel position in the application's original viewport.
#[derive(Clone, Copy, Deserialize, Serialize)]
pub struct ComputerPoint {
	pub x: i32,
	pub y: i32,
}

/// A validated native browser action delivered to the application driver.
#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ComputerAction {
	Click {
		x: i32,
		y: i32,
		button: String,
	},
	DoubleClick {
		x: i32,
		y: i32,
	},
	Move {
		x: i32,
		y: i32,
	},
	Scroll {
		x: i32,
		y: i32,
		scroll_x: i32,
		scroll_y: i32,
	},
	Type {
		text: String,
	},
	Keypress {
		keys: Vec<String>,
	},
	Drag {
		path: Vec<ComputerPoint>,
	},
	Wait,
	Screenshot,
}

impl ComputerAction {
	/// Validates all coordinates and argument limits before the first action in a batch.
	fn valid(&self, viewport: ComputerToolConfig) -> bool {
		let contains = |x, y| viewport.contains(ComputerPoint { x, y });
		match self {
			Self::Click { x, y, button } => {
				contains(*x, *y)
					&& matches!(
						button.as_str(),
						"left" | "right" | "wheel" | "back" | "forward"
					)
			}
			Self::DoubleClick { x, y } | Self::Move { x, y } => contains(*x, *y),
			Self::Scroll {
				x,
				y,
				scroll_x,
				scroll_y,
			} => {
				contains(*x, *y)
					&& (-4000..=4000).contains(scroll_x)
					&& (-4000..=4000).contains(scroll_y)
			}
			Self::Type { text } => text.encode_utf16().count() <= 4000,
			Self::Keypress { keys } => {
				(1..=4).contains(&keys.len())
					&& keys.iter().all(|key| (1..=24).contains(&key.len()))
			}
			Self::Drag { path } => {
				(2..=50).contains(&path.len()) && path.iter().all(|point| viewport.contains(*point))
			}
			Self::Wait | Self::Screenshot => true,
		}
	}
}

/// A provider-requested review. A page or model response cannot grant its own approval.
#[derive(Clone, Deserialize, Serialize)]
pub struct ComputerSafetyCheck {
	pub id: String,
	pub code: String,
	pub message: String,
}

/// Application-owned browser policy and input. The owner also closes its session.
pub trait ComputerDriver: Send + Sync {
	/// Applies an already validated action, subject to the application's origin and action policy.
	fn act<'a>(&'a self, context: &'a ToolContext, action: &'a ComputerAction) -> AiFuture<'a, ()>;
	/// Captures a PNG at the configured dimensions using the current page.
	fn screenshot<'a>(&'a self, context: &'a ToolContext) -> AiFuture<'a, Vec<u8>>;
	/// Confirms provider-requested safety checks using trusted application approval.
	fn approve<'a>(
		&'a self,
		_context: &'a ToolContext,
		_checks: &'a [ComputerSafetyCheck],
	) -> AiFuture<'a, ()> {
		Box::pin(async { Err(interrupted()) })
	}
}

/// Binds a live app-owned browser to an agent without adding an executable function.
#[derive(Clone)]
pub struct ComputerTool {
	pub config: ComputerToolConfig,
	pub driver: Arc<dyn ComputerDriver>,
}

#[derive(Deserialize)]
struct WirePlan {
	#[serde(default)]
	id: String,
	call_id: String,
	action: Option<ComputerAction>,
	actions: Option<Vec<ComputerAction>>,
	pending_safety_checks: Option<Vec<ComputerSafetyCheck>>,
}

/// An admitted batch and its native provider item, retained only during the current turn.
pub(super) struct ComputerPlan {
	pub(super) id: String,
	pub(super) item: Value,
	actions: Vec<ComputerAction>,
	checks: Vec<ComputerSafetyCheck>,
}

/// Transient provider input backing a safe, durable computer-call marker.
#[derive(Clone, Default)]
pub enum ComputerInput {
	#[default]
	Recorded,
	Call(Value),
	Screenshot {
		bytes: Arc<[u8]>,
		checks: Vec<ComputerSafetyCheck>,
	},
}

impl fmt::Debug for ComputerInput {
	/// Reports the presence of an item without exposing typed input or screenshot data.
	fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
		let kind = match self {
			Self::Recorded => "recorded",
			Self::Call(_) => "call",
			Self::Screenshot { .. } => "screenshot",
		};
		formatter.write_str(kind)
	}
}

impl ComputerInput {
	/// Supplies a screenshot only to the active Responses call it answers.
	pub(super) fn wire(&self, id: &str) -> Result<Value, AiError> {
		match self {
			Self::Recorded => Err(interrupted()),
			Self::Call(item) => Ok(item.clone()),
			Self::Screenshot { bytes, checks } => {
				let mut item = json!({"type":"computer_call_output","call_id":id,
					"output":{"type":"computer_screenshot","image_url":format!("data:image/png;base64,{}", STANDARD.encode(bytes))}});
				if !checks.is_empty() {
					item["acknowledged_safety_checks"] = json!(checks);
				}
				Ok(item)
			}
		}
	}
}

/// Run-local viewport state, action allowance and transient screenshot budget.
#[derive(Clone)]
pub(super) struct ComputerRun<'a> {
	tool: &'a ComputerTool,
	observed: bool,
	remaining_actions: usize,
	remaining_bytes: usize,
}

impl<'a> ComputerRun<'a> {
	/// Initializes one live browser session for this agent invocation.
	pub(super) fn new(tool: &'a ComputerTool) -> Self {
		Self {
			tool,
			observed: false,
			remaining_actions: 60,
			remaining_bytes: MAX_HISTORY_BYTES,
		}
	}

	/// Keeps bytes charged by the real browser when committing a preflighted action budget.
	pub(super) fn copy_screenshot_budget(&mut self, finished: &Self) {
		self.remaining_bytes = finished.remaining_bytes;
	}

	/// Preflights a provider batch on a copy of the current input allowance before any effects.
	pub(super) fn admit(&mut self, call: ToolCall) -> Result<ComputerPlan, AiError> {
		if serde_json::to_vec(&call.arguments)
			.map_or(true, |bytes| bytes.len() > MAX_ARGUMENT_BYTES)
		{
			return Err(interrupted());
		}
		let wire: WirePlan =
			serde_json::from_value(call.arguments.clone()).map_err(|_| interrupted())?;
		let actions = wire
			.actions
			.filter(|actions| !actions.is_empty())
			.unwrap_or_else(|| wire.action.into_iter().collect());
		let checks = wire.pending_safety_checks.unwrap_or_default();
		if wire.id.len() > 200
			|| call.id != wire.call_id
			|| call.id.is_empty()
			|| call.id.len() > 200
			|| !(1..=self.remaining_actions.min(32)).contains(&actions.len())
			|| checks.len() > 8
			|| checks.iter().any(|check| {
				check.id.is_empty()
					|| check.id.len() > 200
					|| check.code.len() > 200
					|| check.message.len() > 4096
			}) {
			return Err(interrupted());
		}
		for action in &actions {
			if !action.valid(self.tool.config)
				|| !self.observed && !matches!(action, ComputerAction::Screenshot)
			{
				return Err(interrupted());
			}
			if matches!(action, ComputerAction::Screenshot) {
				self.observed = true;
			}
		}
		self.remaining_actions -= actions.len();
		let mut item = call.arguments;
		if checks.is_empty() {
			if let Some(fields) = item.as_object_mut() {
				fields.remove("pending_safety_checks");
			}
		}
		Ok(ComputerPlan {
			id: call.id,
			item,
			actions,
			checks,
		})
	}

	/// Validates a bounded PNG from this exact viewport.
	async fn capture(&mut self, context: &ToolContext) -> Result<Vec<u8>, AiError> {
		let png = self
			.tool
			.driver
			.screenshot(context)
			.await
			.map_err(|_| interrupted())?;
		let header = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR";
		let width = self.tool.config.width.to_be_bytes();
		let height = self.tool.config.height.to_be_bytes();
		if png.len() > self.remaining_bytes.min(MAX_SCREENSHOT_BYTES)
			|| !png.starts_with(header)
			|| png.get(16..20) != Some(width.as_slice())
			|| png.get(20..24) != Some(height.as_slice())
		{
			return Err(interrupted());
		}
		self.observed = true;
		Ok(png)
	}

	/// Applies a fully validated batch after review, within the current run deadline.
	pub(super) async fn execute(
		&mut self,
		plan: ComputerPlan,
		context: &CallContext,
		timeout: Duration,
	) -> Result<(InputItem, Value), AiError> {
		let tool = ToolContext {
			call_id: plan.id.clone(),
			call: context.clone(),
		};
		let run = async {
			if !plan.checks.is_empty() {
				self.tool
					.driver
					.approve(&tool, &plan.checks)
					.await
					.map_err(|_| interrupted())?;
			}
			let mut picture = None;
			for action in &plan.actions {
				if matches!(action, ComputerAction::Screenshot) {
					picture = Some(self.capture(&tool).await?);
				} else {
					self.tool
						.driver
						.act(&tool, action)
						.await
						.map_err(|_| interrupted())?;
					picture = None;
				}
			}
			let picture = match picture {
				Some(png) => png,
				None => self.capture(&tool).await?,
			};
			self.remaining_bytes -= picture.len();
			let receipt = json!({"actions":plan.actions.len(),"width":self.tool.config.width,"height":self.tool.config.height});
			Ok((
				InputItem::Computer {
					id: plan.id,
					wire: ComputerInput::Screenshot {
						bytes: picture.into(),
						checks: plan.checks,
					},
				},
				receipt,
			))
		};
		tokio::select! {
			biased;
			_ = context.cancellation.cancelled() => Err(AiError::new(ErrorKind::Cancelled, "computer use cancelled")),
			result = tokio::time::timeout(context.timeout(timeout), run) => result.map_err(|_| interrupted())?,
		}
	}
}

/// Identifies a native browser marker in a saved run or its live model input.
pub(super) fn is_computer_item(item: &InputItem) -> bool {
	matches!(item, InputItem::Computer { .. })
}

/// Browser effects are never replayed under a new worker session.
pub(super) fn interrupted() -> AiError {
	AiError::new(
		ErrorKind::InvalidOutput,
		"computer tool needs a new authorized browser run",
	)
}
