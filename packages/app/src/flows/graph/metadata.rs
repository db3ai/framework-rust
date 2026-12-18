//! Serializable block contracts for browser editors.

use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

use super::{GraphBlock, GraphBlockKind};
use crate::flows::{ValueDefinitions, ValueKind};

/// Read-only palette and inspector metadata from a registered block.
#[derive(Serialize)]
pub struct GraphBlockMetadata<'a> {
	pub r#type: &'a str,
	pub name: &'a str,
	pub kind: GraphBlockKind,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub description: Option<&'a str>,
	#[serde(serialize_with = "serialize_fields")]
	pub inputs: &'a ValueDefinitions,
	#[serde(serialize_with = "serialize_fields")]
	pub outputs: &'a ValueDefinitions,
	#[serde(
		skip_serializing_if = "ValueDefinitions::is_empty",
		serialize_with = "serialize_fields"
	)]
	pub config: &'a ValueDefinitions,
	#[serde(skip_serializing_if = "<[String]>::is_empty")]
	pub exits: &'a [String],
}

impl<'a> From<&'a GraphBlock> for GraphBlockMetadata<'a> {
	/// Borrows the declared fields and excludes executable callbacks.
	fn from(block: &'a GraphBlock) -> Self {
		Self {
			r#type: &block.r#type,
			name: if block.name.is_empty() {
				&block.r#type
			} else {
				&block.name
			},
			kind: block.kind,
			description: block.description.as_deref(),
			inputs: &block.inputs,
			outputs: &block.outputs,
			config: &block.config,
			exits: &block.exits,
		}
	}
}

/// A field's optional declarations are omitted when they have no value.
#[derive(Serialize)]
struct PaletteField<'a> {
	r#type: ValueKind,
	#[serde(skip_serializing_if = "not_required")]
	required: bool,
	#[serde(skip_serializing_if = "Option::is_none")]
	default: Option<&'a serde_json::Value>,
	#[serde(skip_serializing_if = "Option::is_none")]
	description: Option<&'a str>,
	#[serde(skip_serializing_if = "Option::is_none")]
	editor: Option<&'a serde_json::Value>,
}

/// Omits the default optional flag from the portable field shape.
fn not_required(required: &bool) -> bool {
	!*required
}

/// Preserves the difference between an absent default and a declared JSON null.
fn serialize_fields<S: Serializer>(
	fields: &ValueDefinitions,
	serializer: S,
) -> Result<S::Ok, S::Error> {
	let mut map = serializer.serialize_map(Some(fields.len()))?;
	for (name, field) in fields {
		map.serialize_entry(
			name,
			&PaletteField {
				r#type: field.r#type,
				required: field.required,
				default: field.default.as_ref(),
				description: field.description.as_deref(),
				editor: field.editor.as_ref(),
			},
		)?;
	}
	map.end()
}
