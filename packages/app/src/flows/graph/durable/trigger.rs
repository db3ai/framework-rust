//! Shared definition lookup and public errors for workflow triggers.

use super::super::{GraphDefinition, GraphTrigger};
use super::DurableGraph;
use crate::flows::FlowError;
use crate::queue::QueueError;

/// Public trigger refusals and private framework execution failures.
#[derive(Debug)]
pub enum GraphTriggerError {
	Rejected { status: u16, message: String },
	Execution(FlowError),
}

impl GraphTriggerError {
	/// Builds a client refusal without provider or database details.
	pub(super) fn reject(status: u16, message: impl Into<String>) -> Self {
		Self::Rejected {
			status,
			message: message.into(),
		}
	}
}

impl std::fmt::Display for GraphTriggerError {
	/// Formats the deliberately public message or a generic execution failure.
	fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Rejected { message, .. } => formatter.write_str(message),
			Self::Execution(_) => formatter.write_str("The flow could not be started."),
		}
	}
}

impl std::error::Error for GraphTriggerError {}

impl From<FlowError> for GraphTriggerError {
	/// Retains the framework failure for the application.
	fn from(error: FlowError) -> Self {
		Self::Execution(error)
	}
}

impl From<sqlx::Error> for GraphTriggerError {
	/// Wraps a database failure as a private flow error.
	fn from(error: sqlx::Error) -> Self {
		FlowError::from(error).into()
	}
}

impl From<QueueError> for GraphTriggerError {
	/// Wraps admission failures without exposing queue diagnostics.
	fn from(error: QueueError) -> Self {
		FlowError::from(error).into()
	}
}

impl DurableGraph {
	/// Resolves a declared v2 trigger from this application's catalogue.
	pub(super) async fn find_trigger(
		&self,
		flow: &str,
		trigger: &str,
		kind: &str,
	) -> Result<(GraphDefinition, GraphTrigger), GraphTriggerError> {
		let missing_flow = || GraphTriggerError::reject(404, "There is no such flow.");
		let resolve = self.resolve_flow.as_ref().ok_or_else(missing_flow)?;
		let definition = resolve(flow.into()).await.map_err(|_| missing_flow())?;
		if definition.schema_version != 2 || (definition.id != flow && definition.name != flow) {
			return Err(missing_flow());
		}
		let trigger = definition
			.triggers
			.get(trigger)
			.filter(|trigger| trigger.r#type == kind)
			.cloned()
			.ok_or_else(|| GraphTriggerError::reject(404, "There is no such trigger."))?;
		Ok((definition, trigger))
	}
}
