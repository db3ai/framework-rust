//! Compilation of portable designs through the existing record and migration layers.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, Weak};

use super::definition::normalize;
use super::{TableDefinition, TableDesignError, TableFieldDefinition, TableFieldType};
use crate::db::fields::{
	BooleanField, ChoiceStringField, DecimalField, EmailField, IntegerField, JsonField, LinkField,
	ReferentialAction, StringField, TextField, TimestampField, UlidField, UrlField,
};
use crate::db::{DbError, Field, Model, migrations::SchemaSnapshot};

/// Compiles the complete table file set into ordinary record models in caller order.
pub fn compile_table_models(
	definitions: &[TableDefinition],
) -> Result<Vec<Arc<Model>>, TableDesignError> {
	let definitions = normalize_table_set(definitions)?;
	compile_normalized(&definitions)
}

/// Collects the generated schema and the user-facing comments authored in table files.
pub fn table_schema(definitions: &[TableDefinition]) -> Result<SchemaSnapshot, TableDesignError> {
	let definitions = normalize_table_set(definitions)?;
	let models = compile_normalized(&definitions)?;
	designed_table_schema(&definitions, &models)
}

/// Adds the file-authored table and column comments to the compiled field schemas.
pub(super) fn designed_table_schema(
	definitions: &[TableDefinition],
	models: &[Arc<Model>],
) -> Result<SchemaSnapshot, TableDesignError> {
	let mut schema = SchemaSnapshot::from_models(models)
		.map_err(|error| TableDesignError::Invalid(error.to_string()))?;
	for definition in definitions {
		let table = schema
			.tables
			.get_mut(&definition.name)
			.expect("compiled table");
		table.comment = definition.help.clone();
		for field in &definition.fields {
			table
				.columns
				.get_mut(&field.name)
				.expect("compiled column")
				.comment = field.help.clone();
		}
	}
	Ok(schema)
}

/// Rejects duplicate designs and unresolved links before creating any concrete models.
pub(super) fn normalize_table_set(
	definitions: &[TableDefinition],
) -> Result<Vec<TableDefinition>, TableDesignError> {
	let definitions: Vec<_> = definitions
		.iter()
		.cloned()
		.map(normalize)
		.collect::<Result<_, _>>()?;
	let mut names = HashSet::with_capacity(definitions.len());
	for definition in &definitions {
		if !names.insert(definition.name.as_str()) {
			return Err(TableDesignError::Invalid(format!(
				"two table files define {}",
				definition.name
			)));
		}
	}
	for definition in &definitions {
		for field in &definition.fields {
			if let Some(link) = &field.link {
				if !names.contains(link.table.as_str()) {
					return Err(TableDesignError::Invalid(format!(
						"{}.{} links to {}, which has no table file",
						definition.name, field.name, link.table
					)));
				}
			}
		}
	}
	Ok(definitions)
}

/// Creates the registry before any model resolves a relation.
pub(super) fn compile_normalized(
	definitions: &[TableDefinition],
) -> Result<Vec<Arc<Model>>, TableDesignError> {
	let registry = Arc::new(TableRegistry {
		definitions: definitions
			.iter()
			.map(|table| (table.name.clone(), table.clone()))
			.collect(),
		models: Mutex::new(BTreeMap::new()),
	});
	definitions
		.iter()
		.map(|definition| {
			registry
				.model(&definition.name)
				.map_err(|error| TableDesignError::Invalid(error.to_string()))
		})
		.collect()
}

/// Keeps lazy links usable without creating strong reference cycles between models.
struct TableRegistry {
	definitions: BTreeMap<String, TableDefinition>,
	models: Mutex<BTreeMap<String, Weak<Model>>>,
}

impl TableRegistry {
	/// Resolves a canonical active model or reconstructs its immutable definition.
	fn model(self: &Arc<Self>, name: &str) -> Result<Arc<Model>, DbError> {
		let mut models = self
			.models
			.lock()
			.map_err(|_| DbError::Definition("table model registry is unavailable".into()))?;
		if let Some(model) = models.get(name).and_then(Weak::upgrade) {
			return Ok(model);
		}
		let table = self
			.definitions
			.get(name)
			.ok_or_else(|| DbError::Definition("unknown portable table model".into()))?;
		let mut fields = vec![Field::new("id", UlidField::default())];
		fields.extend(table.fields.iter().map(|definition| self.field(definition)));
		let labels = table.display.iter().map(String::as_str).collect::<Vec<_>>();
		let model = Model::from_table_file(&table.name, fields, &labels)?;
		models.insert(name.to_owned(), Arc::downgrade(&model));
		Ok(model)
	}

	/// Reuses concrete Rust fields, including deferred foreign-key declarations for circular links.
	fn field(self: &Arc<Self>, definition: &TableFieldDefinition) -> Field {
		let name = &definition.name;
		let mut field = match definition.kind {
			TableFieldType::Text => Field::new(name, StringField::new(255)),
			TableFieldType::LongText => Field::new(name, TextField::default()),
			TableFieldType::Integer => Field::new(name, IntegerField::default()),
			TableFieldType::Number => Field::new(name, DecimalField::new(20, 6).numeric()),
			TableFieldType::Boolean => Field::new(name, BooleanField::default()),
			TableFieldType::Datetime => Field::new(name, TimestampField::default()),
			TableFieldType::Choice => Field::new(
				name,
				ChoiceStringField::new(definition.choices.clone().expect("validated choices"))
					.length(255),
			),
			TableFieldType::Email => Field::new(name, EmailField::default()),
			TableFieldType::Url => Field::new(name, UrlField::default()),
			TableFieldType::Json => Field::new(name, JsonField::default()),
			TableFieldType::Link => {
				let target = definition
					.link
					.as_ref()
					.expect("validated link")
					.table
					.clone();
				let lookup = target.clone();
				let registry = Arc::clone(self);
				Field::new(
					name,
					LinkField::new(move || {
						registry
							.model(&lookup)
							.expect("validated target definition")
					})
					.target_schema(target, Field::new("id", UlidField::default()).required())
					.on_delete(ReferentialAction::Restrict),
				)
				.column(name)
			}
		};
		if let Some(label) = &definition.label {
			field = field.label(label);
		}
		if definition.required {
			field.required()
		} else {
			field.optional()
		}
	}
}
