//! Deterministic owned-schema snapshots and reviewable MariaDB migration plans.

use super::{Migration, MigrationPolicy, MigrationSafety};
use crate::db::Model;
use crate::db::fields::DbValue;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

/// Safe schema planning failure; automatic generation never runs partial blocked plans.
#[derive(Debug)]
pub enum SchemaError {
	Invalid(&'static str),
	Blocked(Vec<BlockedChange>),
}
impl std::fmt::Display for SchemaError {
	/// Formats a safe declaration or blocked-operation summary.
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Self::Invalid(message) => write!(f, "invalid schema snapshot: {message}"),
			Self::Blocked(changes) => write!(
				f,
				"schema plan contains {} changes requiring reviewed migration",
				changes.len()
			),
		}
	}
}
impl std::error::Error for SchemaError {}

/// One normalized physical column; defaults contain only static JSON-safe data.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaColumn {
	pub name: String,
	pub sql_type: String,
	pub nullable: bool,
	pub primary: bool,
	pub unique: bool,
	pub auto_increment: bool,
	#[serde(serialize_with = "serialize_schema_default")]
	pub default: Option<Json>,
	pub comment: Option<String>,
}
/// Preserves the existing sort order of JSON in portable snapshots and their hashes.
fn serialize_schema_default<S: serde::Serializer>(
	default: &Option<Json>,
	serializer: S,
) -> Result<S::Ok, S::Error> {
	let mut default = default.clone();
	if let Some(value) = &mut default {
		value.sort_all_objects();
	}
	default.serialize(serializer)
}
/// Stable named index with ordered physical columns and explicit native-vector capability.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaIndex {
	pub name: String,
	pub columns: Vec<String>,
	pub unique: bool,
	pub vector: bool,
}
/// Stable foreign-key declaration without executable SQL fragments.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaForeignKey {
	pub name: String,
	pub column: String,
	pub references_table: String,
	pub references_column: String,
	pub on_delete: String,
	pub on_update: String,
}
/// One explicitly owned table; deterministic maps make snapshot hashes reproducible.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaTable {
	pub name: String,
	pub columns: BTreeMap<String, SchemaColumn>,
	pub indexes: BTreeMap<String, SchemaIndex>,
	pub foreign_keys: BTreeMap<String, SchemaForeignKey>,
	pub comment: Option<String>,
}
/// Portable inert schema state, independent from live model imports and callbacks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaSnapshot {
	pub format_version: u32,
	pub dialect: String,
	pub tables: BTreeMap<String, SchemaTable>,
}
impl Default for SchemaSnapshot {
	/// Creates an empty version-one MariaDB snapshot.
	fn default() -> Self {
		Self {
			format_version: 1,
			dialect: "mariadb".into(),
			tables: BTreeMap::new(),
		}
	}
}
impl SchemaSnapshot {
	/// Collects immutable columns/indexes/foreign keys from all concrete field contributions.
	pub fn from_models(models: &[Arc<Model>]) -> Result<Self, SchemaError> {
		let mut snapshot = Self::default();
		for model in models {
			if snapshot.tables.contains_key(model.table()) {
				return Err(SchemaError::Invalid("duplicate model table ownership"));
			}
			let mut table = SchemaTable {
				name: model.table().into(),
				columns: BTreeMap::new(),
				indexes: BTreeMap::new(),
				foreign_keys: BTreeMap::new(),
				comment: None,
			};
			for column in model.schemas().iter().flat_map(|schema| &schema.columns) {
				let sql_type = normalize_type(&column.sql_type)?;
				let default = column
					.default
					.as_ref()
					.map(|value| default_value(value, &sql_type))
					.transpose()?;
				let entry = SchemaColumn {
					name: column.name.clone(),
					sql_type,
					nullable: column.nullable,
					primary: column.primary,
					unique: column.unique,
					auto_increment: column.auto_increment,
					default,
					comment: None,
				};
				table.columns.insert(entry.name.clone(), entry);
			}
			for (field, schema) in model.fields().iter().zip(model.schemas()) {
				for index in &schema.indexes {
					let explicit = if index.vector { field.definition().vector_index_name() } else { None };
					let name = explicit.map(str::to_owned).unwrap_or_else(|| {
						stable_name(
							"idx",
							&format!("{}:{}:{}:{}", model.table(), index.columns.join(","), index.unique, index.vector),
						)
					});
					let index = SchemaIndex {
						name: name.clone(),
						columns: index.columns.clone(),
						unique: index.unique,
						vector: index.vector,
					};
					if table.indexes.get(&name).is_some_and(|existing| existing != &index) {
						return Err(SchemaError::Invalid("index name is assigned to more than one definition"));
					}
					table.indexes.insert(name, index);
				}
				for foreign in &schema.foreign_keys {
					let name = stable_name(
						"fk",
						&format!(
							"{}:{}:{}:{}",
							model.table(),
							foreign.column,
							foreign.references_table,
							foreign.references_column
						),
					);
					table.foreign_keys.insert(
						name.clone(),
						SchemaForeignKey {
							name,
							column: foreign.column.clone(),
							references_table: foreign.references_table.clone(),
							references_column: foreign.references_column.clone(),
							on_delete: action(foreign.on_delete.as_deref())?,
							on_update: action(foreign.on_update.as_deref())?,
						},
					);
				}
			}
			snapshot.tables.insert(table.name.clone(), table);
		}
		snapshot.validate()?;
		Ok(snapshot)
	}
	/// Validates every inert identifier, type, reference and default before rendering any SQL.
	pub fn validate(&self) -> Result<(), SchemaError> {
		if self.format_version != 1 || self.dialect != "mariadb" {
			return Err(SchemaError::Invalid(
				"unsupported snapshot version or dialect",
			));
		}
		for (name, table) in &self.tables {
			if let Some(comment) = &table.comment {
				comment_sql(comment)?;
			}
			if name != &table.name || !identifier(name) || table.columns.is_empty() {
				return Err(SchemaError::Invalid(
					"invalid table identity or missing columns",
				));
			}
			let mut primary = 0;
			for (name, column) in &table.columns {
				validate_column(column)?;
				if name != &column.name
					|| !identifier(name)
					|| normalize_type(&column.sql_type)? != column.sql_type
				{
					return Err(SchemaError::Invalid(
						"invalid column identity or noncanonical type",
					));
				}
				if column.primary {
					primary += 1;
					if column.nullable {
						return Err(SchemaError::Invalid("primary columns cannot be nullable"));
					}
				}
				if !column.nullable && column.default == Some(Json::Null) {
					return Err(SchemaError::Invalid(
						"required columns cannot default to null",
					));
				}
				if let Some(default) = &column.default {
					sql_default(default, &column.sql_type)?;
				}
			}
			if primary != 1 {
				return Err(SchemaError::Invalid("one primary column is required"));
			}
			for (name, index) in &table.indexes {
				if name != &index.name
					|| !identifier(name)
					|| index.columns.is_empty()
					|| index.columns.len() > 16
					|| index
						.columns
						.iter()
						.any(|column| !table.columns.contains_key(column))
				{
					return Err(SchemaError::Invalid("invalid index identity or columns"));
				}
				if index.vector
					&& (index.unique
						|| index.columns.len() != 1
						|| table.columns[&index.columns[0]].nullable)
				{
					return Err(SchemaError::Invalid(
						"vector indexes require one non-null nonunique column",
					));
				}
			}
			for (name, foreign) in &table.foreign_keys {
				if name != &foreign.name
					|| !identifier(name)
					|| !table.columns.contains_key(&foreign.column)
					|| !identifier(&foreign.references_table)
					|| !identifier(&foreign.references_column)
				{
					return Err(SchemaError::Invalid(
						"invalid foreign-key identity or columns",
					));
				}
				validate_foreign(foreign)?;
			}
		}
		Ok(())
	}
	/// Hashes canonical sorted JSON after validation so revisions cannot depend on map insertion order.
	pub fn hash(&self) -> Result<String, SchemaError> {
		self.validate()?;
		let bytes = serde_json::to_vec(self)
			.map_err(|_| SchemaError::Invalid("snapshot serialization failed"))?;
		Ok(format!("{:x}", Sha256::digest(bytes)))
	}
}

/// Change categories understood by the reviewed SQL renderer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SchemaChange {
	CreateTable {
		table: SchemaTable,
	},
	AddColumn {
		table: String,
		column: SchemaColumn,
	},
	AlterColumn {
		table: String,
		column: SchemaColumn,
	},
	AddIndex {
		table: String,
		index: SchemaIndex,
	},
	AddForeignKey {
		table: String,
		foreign_key: SchemaForeignKey,
	},
	AlterTableComment {
		table: String,
		comment: Option<String>,
	},
	DropColumn {
		table: String,
		column: String,
	},
	DropIndex {
		table: String,
		index: String,
	},
	DropForeignKey {
		table: String,
		foreign_key: String,
	},
	DropTable {
		table: String,
	},
}

/// A physical object the next application release has stopped using.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetiredSchema {
	DropColumn { table: String, object: String },
	DropIndex { table: String, object: String },
	DropForeignKey { table: String, object: String },
	DropTable { table: String },
}

impl RetiredSchema {
	/// Records only verified removals produced by ordinary schema comparison.
	fn from_change(change: SchemaChange) -> Option<Self> {
		match change {
			SchemaChange::DropColumn { table, column } => Some(Self::DropColumn {
				table,
				object: column,
			}),
			SchemaChange::DropIndex { table, index } => Some(Self::DropIndex {
				table,
				object: index,
			}),
			SchemaChange::DropForeignKey { table, foreign_key } => Some(Self::DropForeignKey {
				table,
				object: foreign_key,
			}),
			SchemaChange::DropTable { table } => Some(Self::DropTable { table }),
			_ => None,
		}
	}

	/// Gives cleanup the same validated removal operations as the ordinary SQL renderer.
	fn change(&self) -> SchemaChange {
		match self {
			Self::DropColumn { table, object } => SchemaChange::DropColumn {
				table: table.clone(),
				column: object.clone(),
			},
			Self::DropIndex { table, object } => SchemaChange::DropIndex {
				table: table.clone(),
				index: object.clone(),
			},
			Self::DropForeignKey { table, object } => SchemaChange::DropForeignKey {
				table: table.clone(),
				foreign_key: object.clone(),
			},
			Self::DropTable { table } => SchemaChange::DropTable {
				table: table.clone(),
			},
		}
	}

	/// Checks the identifiers stored in a retirement metadata record.
	pub(super) fn is_valid(&self) -> bool {
		validate_change(&self.change()).is_ok()
	}

	/// Detects a later model or relationship that reuses a retired name before cleanup.
	fn is_required(&self, current: &SchemaSnapshot) -> bool {
		/// Checks preserved relationships to an entire table or one of its columns.
		fn referenced(current: &SchemaSnapshot, table: &str, column: Option<&str>) -> bool {
			current.tables.values().any(|definition| {
				definition.foreign_keys.values().any(|key| {
					key.references_table.eq_ignore_ascii_case(table)
						&& column
							.is_none_or(|name| key.references_column.eq_ignore_ascii_case(name))
				})
			})
		}
		let table = match self {
			Self::DropTable { table }
			| Self::DropColumn { table, .. }
			| Self::DropIndex { table, .. }
			| Self::DropForeignKey { table, .. } => table,
		};
		let definition = current
			.tables
			.values()
			.find(|entry| entry.name.eq_ignore_ascii_case(table));
		match self {
			Self::DropTable { .. } => definition.is_some() || referenced(current, table, None),
			Self::DropColumn { object, .. } => {
				definition.is_some_and(|entry| {
					entry
						.columns
						.keys()
						.any(|name| name.eq_ignore_ascii_case(object))
				}) || referenced(current, table, Some(object))
			}
			Self::DropIndex { object, .. } => definition.is_some_and(|entry| {
				entry
					.indexes
					.keys()
					.any(|name| name.eq_ignore_ascii_case(object))
			}),
			Self::DropForeignKey { object, .. } => definition.is_some_and(|entry| {
				entry
					.foreign_keys
					.keys()
					.any(|name| name.eq_ignore_ascii_case(object))
			}),
		}
	}
}
/// A blocked change retains a typed removal proposal only when policy may promote it safely.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BlockedChange {
	pub operation: String,
	pub table: String,
	pub object: String,
	pub removal: Option<SchemaChange>,
}
/// Deterministic comparison result; it is review material, never an execution authorization token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SchemaPlan {
	pub from_hash: String,
	pub to_hash: String,
	pub safe_changes: Vec<SchemaChange>,
	pub blocked_changes: Vec<BlockedChange>,
	#[serde(default, skip_serializing_if = "Vec::is_empty", skip_deserializing)]
	retired: Vec<RetiredSchema>,
	#[serde(
		default,
		rename = "dropsRetired",
		skip_serializing_if = "Vec::is_empty",
		skip_deserializing
	)]
	drops_retired: Vec<String>,
}
impl SchemaPlan {
	/// Compares complete owned snapshots without consulting or mutating a live database.
	pub fn between(
		previous: &SchemaSnapshot,
		desired: &SchemaSnapshot,
	) -> Result<Self, SchemaError> {
		previous.validate()?;
		desired.validate()?;
		let mut plan = Self {
			from_hash: previous.hash()?,
			to_hash: desired.hash()?,
			safe_changes: vec![],
			blocked_changes: vec![],
			retired: vec![],
			drops_retired: vec![],
		};
		for (name, table) in &desired.tables {
			if let Some(old) = previous.tables.get(name) {
				diff_table(old, table, &mut plan);
			} else {
				plan.safe_changes.push(SchemaChange::CreateTable {
					table: table.clone(),
				});
			}
		}
		for name in previous
			.tables
			.keys()
			.filter(|name| !desired.tables.contains_key(*name))
		{
			if !previous.tables[name].foreign_keys.is_empty()
				|| previous.tables.values().any(|table| {
					table
						.foreign_keys
						.values()
						.any(|foreign| &foreign.references_table == name)
				}) {
				plan.blocked("remove_related_table", name, name, None);
				continue;
			}
			plan.blocked(
				"remove_table",
				name,
				name,
				Some(SchemaChange::DropTable {
					table: name.clone(),
				}),
			);
		}
		Ok(plan)
	}

	/// Promotes only explicit reviewed unique additions whose existing rows may need deduplication.
	pub(super) fn allow_unique_indexes(&mut self, desired: &SchemaSnapshot) {
		self.blocked_changes.retain(|change| {
			if change.operation != "add_index_to_existing_columns" {
				return true;
			}
			let Some(index) = desired.tables.get(&change.table).and_then(|table| table.indexes.get(&change.object)) else {
				return true;
			};
			if !index.unique || index.vector {
				return true;
			}
			self.safe_changes.push(SchemaChange::AddIndex { table: change.table.clone(), index: index.clone() });
			false
		});
	}

	/// Stops the current models using removed storage and preserves it for the previous release.
	pub fn retire(
		previous: &SchemaSnapshot,
		desired: &SchemaSnapshot,
	) -> Result<Self, SchemaError> {
		let mut plan = Self::between(previous, desired)?;
		for blocked in std::mem::take(&mut plan.blocked_changes) {
			let Some(item) = blocked.removal.clone().and_then(RetiredSchema::from_change) else {
				plan.blocked_changes.push(blocked);
				continue;
			};
			if item.is_required(desired) {
				plan.blocked_changes.push(blocked);
				continue;
			}
			if let RetiredSchema::DropColumn { table, object } = &item {
				let old = &previous.tables[table].columns[object];
				if old.primary {
					plan.blocked_changes.push(blocked);
					continue;
				}
				if !old.nullable && old.default.is_none() {
					plan.safe_changes.push(SchemaChange::AlterColumn {
						table: table.clone(),
						column: SchemaColumn {
							nullable: true,
							..old.clone()
						},
					});
				}
			}
			plan.retired.push(item);
		}
		Ok(plan)
	}

	/// Plans physical cleanup for retirement assets still outstanding in the committed set.
	pub fn drop_retired(
		current: &SchemaSnapshot,
		set: &super::MigrationSet,
	) -> Result<Self, SchemaError> {
		let mut plan = Self::between(current, current)?;
		let consumed: HashSet<&str> = set
			.migrations()
			.iter()
			.flat_map(|asset| asset.drops_retired().iter().map(String::as_str))
			.collect();
		for migration in set.migrations() {
			if migration.retired().is_empty() || consumed.contains(migration.id()) {
				continue;
			}
			plan.drops_retired.push(migration.id().into());
			for item in migration.retired() {
				if item.is_required(current) {
					return Err(SchemaError::Invalid(
						"the current models still require retired storage",
					));
				}
				plan.safe_changes.push(item.change());
			}
		}
		Ok(plan)
	}

	/// Renders only a complete allowed plan; unsupported risks prevent all automatic SQL generation.
	pub fn render_sql(&self, policy: MigrationPolicy) -> Result<String, SchemaError> {
		let mut changes = self.safe_changes.clone();
		if !policy.allow_destructive
			&& self.drops_retired.is_empty()
			&& changes.iter().any(is_removal)
		{
			return Err(SchemaError::Invalid(
				"destructive changes require explicit policy",
			));
		}
		let mut blocked = vec![];
		for change in &self.blocked_changes {
			if policy.allow_destructive {
				if let Some(removal) = &change.removal {
					if is_removal(removal) {
						changes.push(removal.clone());
						continue;
					}
				}
			}
			blocked.push(change.clone());
		}
		if !blocked.is_empty() {
			return Err(SchemaError::Blocked(blocked));
		}
		let mut statements = vec![];
		let mut foreign_keys = vec![];
		let mut removals = vec![];
		for change in changes {
			validate_change(&change)?;
			match change {
				SchemaChange::CreateTable { table } => {
					let columns = table
						.columns
						.values()
						.map(column_sql)
						.collect::<Result<Vec<_>, _>>()?;
					let mut parts = columns;
					parts.extend(table.indexes.values().map(index_sql));
					statements.push(format!(
						"CREATE TABLE `{}` ({}) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4{}",
						table.name,
						parts.join(", "),
						table
							.comment
							.as_ref()
							.map(|comment| comment_sql(comment)
								.map(|value| format!(" COMMENT={value}")))
							.transpose()?
							.unwrap_or_default()
					));
					for foreign in table.foreign_keys.values() {
						foreign_keys.push(format!(
							"ALTER TABLE `{}` ADD {}",
							table.name,
							foreign_sql(foreign)
						));
					}
				}
				SchemaChange::AddColumn { table, column } => statements.push(format!(
					"ALTER TABLE `{table}` ADD COLUMN {}",
					column_sql(&column)?
				)),
				SchemaChange::AlterColumn { table, column } => statements.push(format!(
					"ALTER TABLE `{table}` MODIFY COLUMN {}",
					column_attributes(&column, false)?
				)),
				SchemaChange::AddIndex { table, index } => {
					statements.push(format!("ALTER TABLE `{table}` ADD {}", index_sql(&index)))
				}
				SchemaChange::AddForeignKey { table, foreign_key } => foreign_keys.push(format!(
					"ALTER TABLE `{table}` ADD {}",
					foreign_sql(&foreign_key)
				)),
				SchemaChange::AlterTableComment { table, comment } => statements.push(format!(
					"ALTER TABLE `{table}` COMMENT={}",
					comment_sql(comment.as_deref().unwrap_or(""))?
				)),
				SchemaChange::DropForeignKey { table, foreign_key } => removals.push((
					0,
					format!("ALTER TABLE `{table}` DROP FOREIGN KEY `{foreign_key}`"),
				)),
				SchemaChange::DropIndex { table, index } => {
					removals.push((1, format!("ALTER TABLE `{table}` DROP INDEX `{index}`")))
				}
				SchemaChange::DropColumn { table, column } => {
					removals.push((2, format!("ALTER TABLE `{table}` DROP COLUMN `{column}`")))
				}
				SchemaChange::DropTable { table } => {
					removals.push((3, format!("DROP TABLE `{table}`")))
				}
			}
		}
		removals.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
		let mut all = removals.into_iter().map(|(_, sql)| sql).collect::<Vec<_>>();
		all.extend(statements);
		all.extend(foreign_keys);
		Ok(if all.is_empty() && !self.retired.is_empty() {
			"SELECT 1;\n".into()
		} else if all.is_empty() {
			String::new()
		} else {
			format!("{};\n", all.join(";\n"))
		})
	}
	/// Freezes reviewed forward SQL into the same immutable migration contract as authored assets.
	pub fn migration(&self, id: &str, policy: MigrationPolicy) -> Result<Migration, SchemaError> {
		let sql = self.render_sql(policy)?;
		if sql.is_empty() {
			return Err(SchemaError::Invalid("schema plan has no changes"));
		}
		if !self.retired.is_empty() || !self.drops_retired.is_empty() {
			return Migration::expand(id, sql.into_bytes(), None)
				.and_then(|asset| {
					asset.with_retirement(self.retired.clone(), self.drops_retired.clone())
				})
				.map_err(|_| SchemaError::Invalid("invalid frozen retirement migration"));
		}
		let safety = if !self.blocked_changes.is_empty() || self.safe_changes.iter().any(is_removal)
		{
			MigrationSafety::Destructive
		} else {
			MigrationSafety::Additive
		};
		Migration::new(id, sql.into_bytes(), None, safety)
			.map_err(|_| SchemaError::Invalid("invalid frozen migration identifier"))
	}
	/// Records a safe failure category without inventing an automatic reversal.
	fn blocked(
		&mut self,
		operation: &str,
		table: &str,
		object: &str,
		removal: Option<SchemaChange>,
	) {
		self.blocked_changes.push(BlockedChange {
			operation: operation.into(),
			table: table.into(),
			object: object.into(),
			removal,
		});
	}
}

/// Compares one table with conservative existing-data and index constraints.
fn diff_table(old: &SchemaTable, new: &SchemaTable, plan: &mut SchemaPlan) {
	if old.comment != new.comment {
		plan.safe_changes.push(SchemaChange::AlterTableComment {
			table: new.name.clone(),
			comment: new.comment.clone(),
		});
	}
	let mut nullable_added = BTreeSet::new();
	for (name, column) in &new.columns {
		if let Some(previous) = old.columns.get(name) {
			let indexed = column_indexed(name, old) || column_indexed(name, new);
			let mut changed =
				previous.comment != column.comment || !defaults_equal(previous, column);
			let mut blocked = false;
			if previous.sql_type != column.sql_type {
				if safe_widening(&previous.sql_type, &column.sql_type) && !indexed {
					changed = true;
				} else {
					plan.blocked("alter_column_type", &new.name, name, None);
					blocked = true;
				}
			}
			if previous.nullable != column.nullable {
				if column.nullable {
					changed = true;
				} else {
					plan.blocked("tighten_column_nullability", &new.name, name, None);
					blocked = true;
				}
			}
			if previous.primary != column.primary
				|| previous.auto_increment != column.auto_increment
			{
				plan.blocked("alter_column_primary", &new.name, name, None);
				blocked = true;
			}
			if previous.unique != column.unique {
				plan.blocked("alter_column_unique", &new.name, name, None);
				blocked = true;
			}
			if changed && !blocked {
				plan.safe_changes.push(SchemaChange::AlterColumn {
					table: new.name.clone(),
					column: column.clone(),
				});
			}
		} else if column.primary || (!column.nullable && column.default.is_none()) {
			plan.blocked("add_required_column", &new.name, name, None);
		} else if column.unique {
			plan.blocked("add_unique_column", &new.name, name, None);
		} else {
			plan.safe_changes.push(SchemaChange::AddColumn {
				table: new.name.clone(),
				column: column.clone(),
			});
			if column.nullable {
				nullable_added.insert(name.clone());
			}
		}
	}
	for name in old
		.columns
		.keys()
		.filter(|name| !new.columns.contains_key(*name))
	{
		plan.blocked(
			"remove_column",
			&new.name,
			name,
			Some(SchemaChange::DropColumn {
				table: new.name.clone(),
				column: name.clone(),
			}),
		);
	}
	for (name, index) in &new.indexes {
		match old.indexes.get(name) {
			Some(previous) if previous == index => {}
			Some(_) => plan.blocked("alter_index", &new.name, name, None),
			None if (!index.unique && !index.vector) || index
				.columns
				.iter()
				.all(|column| nullable_added.contains(column)) =>
			{
				plan.safe_changes.push(SchemaChange::AddIndex {
					table: new.name.clone(),
					index: index.clone(),
				})
			}
			None => plan.blocked("add_index_to_existing_columns", &new.name, name, None),
		}
	}
	for name in old
		.indexes
		.keys()
		.filter(|name| !new.indexes.contains_key(*name))
	{
		plan.blocked(
			"remove_index",
			&new.name,
			name,
			Some(SchemaChange::DropIndex {
				table: new.name.clone(),
				index: name.clone(),
			}),
		);
	}
	for (name, foreign) in &new.foreign_keys {
		match old.foreign_keys.get(name) {
			Some(previous) if previous == foreign => {}
			Some(_) => plan.blocked("alter_foreign_key", &new.name, name, None),
			None if nullable_added.contains(&foreign.column) => {
				plan.safe_changes.push(SchemaChange::AddForeignKey {
					table: new.name.clone(),
					foreign_key: foreign.clone(),
				})
			}
			None => plan.blocked("add_foreign_key_to_existing_column", &new.name, name, None),
		}
	}
	for name in old
		.foreign_keys
		.keys()
		.filter(|name| !new.foreign_keys.contains_key(*name))
	{
		plan.blocked(
			"remove_foreign_key",
			&new.name,
			name,
			Some(SchemaChange::DropForeignKey {
				table: new.name.clone(),
				foreign_key: name.clone(),
			}),
		);
	}
}
/// Reports whether an existing column participates in any constraint that makes widening unsafe.
fn column_indexed(name: &str, table: &SchemaTable) -> bool {
	table.columns[name].primary
		|| table.columns[name].unique
		|| table
			.indexes
			.values()
			.any(|index| index.columns.iter().any(|column| column == name))
		|| table
			.foreign_keys
			.values()
			.any(|foreign| foreign.column == name)
}
/// Treats an implicit nullable default as the same SQL semantics as an explicit NULL default.
fn defaults_equal(old: &SchemaColumn, new: &SchemaColumn) -> bool {
	old.default == new.default
		|| (old.nullable
			&& new.nullable
			&& old.default.as_ref().is_none_or(Json::is_null)
			&& new.default.as_ref().is_none_or(Json::is_null))
}
/// Allows only unindexed string growth and same-signedness integer width growth.
fn safe_widening(old: &str, new: &str) -> bool {
	let ranks = ["tinyint", "smallint", "mediumint", "int", "bigint"];
	let unsigned = old.ends_with(" unsigned") == new.ends_with(" unsigned");
	let old_base = old.trim_end_matches(" unsigned");
	let new_base = new.trim_end_matches(" unsigned");
	if unsigned {
		if let (Some(old), Some(new)) = (
			ranks.iter().position(|kind| *kind == old_base),
			ranks.iter().position(|kind| *kind == new_base),
		) {
			return new > old;
		}
	}
	if let (Some(old), Some(new)) = (
		old.strip_prefix("varchar(")
			.and_then(|value| value.strip_suffix(')'))
			.and_then(|value| value.parse::<u32>().ok()),
		new.strip_prefix("varchar(")
			.and_then(|value| value.strip_suffix(')'))
			.and_then(|value| value.parse::<u32>().ok()),
	) {
		return new > old;
	}
	matches!(
		(old_base, new_base),
		("text", "mediumtext" | "longtext") | ("mediumtext", "longtext")
	)
}

/// Accepts only simple model-owned SQL identifiers, with the database's 64-byte name bound.
fn identifier(value: &str) -> bool {
	let mut bytes = value.bytes();
	value.len() <= 64
		&& bytes
			.next()
			.is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
/// Canonicalizes a restricted SQL type grammar rather than rendering arbitrary fragments.
fn normalize_type(input: &str) -> Result<String, SchemaError> {
	let input = input.trim().to_ascii_lowercase();
	if !input
		.bytes()
		.all(|byte| byte.is_ascii_alphanumeric() || b" (),".contains(&byte))
	{
		return Err(SchemaError::Invalid("SQL type contains unsupported syntax"));
	}
	let input = input.split_whitespace().collect::<Vec<_>>().join(" ");
	let unsigned = input.ends_with(" unsigned");
	let core = input.trim_end_matches(" unsigned");
	let (base, args) = if let Some((base, args)) = core.split_once('(') {
		let args = args
			.strip_suffix(')')
			.ok_or(SchemaError::Invalid("SQL type arguments are invalid"))?;
		if args
			.split(',')
			.any(|value| value.trim().parse::<u32>().is_err())
		{
			return Err(SchemaError::Invalid("SQL type arguments must be numeric"));
		}
		(
			base.trim(),
			Some(args.split(',').map(str::trim).collect::<Vec<_>>().join(",")),
		)
	} else {
		(core, None)
	};
	let base = match base {
		"integer" => "int",
		"bool" | "boolean" => "tinyint",
		"numeric" => "decimal",
		base => base,
	};
	let integer = ["tinyint", "smallint", "mediumint", "int", "bigint"].contains(&base);
	if unsigned && !integer && !["decimal", "float", "double", "real"].contains(&base) {
		return Err(SchemaError::Invalid("unsigned requires a numeric column"));
	}
	let numbers = args
		.as_deref()
		.map(|value| {
			value
				.split(',')
				.map(|value| value.parse::<u32>())
				.collect::<Result<Vec<_>, _>>()
		})
		.transpose()
		.map_err(|_| SchemaError::Invalid("invalid SQL type precision"))?
		.unwrap_or_default();
	let valid_args = match base {
		"char" | "binary" => matches!(numbers.as_slice(), [1..=255]),
		"varchar" => matches!(numbers.as_slice(), [0..=65535]),
		"varbinary" => matches!(numbers.as_slice(), [1..=65535]),
		"vector" => matches!(numbers.as_slice(), [1..=16383]),
		"decimal" => {
			numbers.is_empty()
				|| matches!(numbers.as_slice(), [1..=65])
				|| matches!(numbers.as_slice(), [precision @ 1..=65, scale @ 0..=38] if scale <= precision)
		}
		"timestamp" | "datetime" | "time" => {
			numbers.is_empty() || matches!(numbers.as_slice(), [0..=6])
		}
		_ if integer => numbers.is_empty() || matches!(numbers.as_slice(), [1..=255]),
		_ => numbers.is_empty(),
	};
	if !valid_args {
		return Err(SchemaError::Invalid("unsupported SQL type precision"));
	}
	if ![
		"tinyint",
		"smallint",
		"mediumint",
		"int",
		"bigint",
		"decimal",
		"numeric",
		"float",
		"double",
		"real",
		"varchar",
		"char",
		"text",
		"mediumtext",
		"longtext",
		"json",
		"timestamp",
		"datetime",
		"date",
		"time",
		"blob",
		"tinyblob",
		"mediumblob",
		"longblob",
		"binary",
		"varbinary",
		"vector",
	]
	.contains(&base)
	{
		return Err(SchemaError::Invalid(
			"SQL type is not supported for automatic rendering",
		));
	}
	let args = if ["tinyint", "smallint", "mediumint", "int", "bigint"].contains(&base) {
		None
	} else {
		args
	};
	Ok(format!(
		"{base}{}{}",
		args.map(|args| format!("({args})")).unwrap_or_default(),
		if unsigned { " unsigned" } else { "" }
	))
}
/// Returns stable readable database names while preserving uniqueness after truncation.
fn stable_name(prefix: &str, value: &str) -> String {
	let readable = value
		.chars()
		.map(|character| {
			if character.is_ascii_alphanumeric() {
				character
			} else {
				'_'
			}
		})
		.collect::<String>();
	format!(
		"{prefix}_{}_{:x}",
		readable.chars().take(42).collect::<String>(),
		Sha256::digest(value.as_bytes())
	)
	.chars()
	.take(64)
	.collect()
}
/// Normalizes only the fixed referential actions supported by the schema contract.
fn action(value: Option<&str>) -> Result<String, SchemaError> {
	let value = value.unwrap_or("RESTRICT").to_ascii_uppercase();
	match value.as_str() {
		"CASCADE" | "RESTRICT" | "SET NULL" => Ok(value),
		"NO ACTION" => Ok("RESTRICT".into()),
		_ => Err(SchemaError::Invalid("unsupported foreign-key action")),
	}
}
/// Converts field transport defaults into inert SQL-aware snapshot data.
fn default_value(value: &DbValue, sql_type: &str) -> Result<Json, SchemaError> {
	Ok(match value {
		DbValue::Null => Json::Null,
		DbValue::Text(value) => Json::String(if sql_type.starts_with("decimal") {
			normalize_decimal(value).ok_or(SchemaError::Invalid("invalid decimal default"))?
		} else {
			value.clone()
		}),
		DbValue::Integer(value) => (*value).into(),
		DbValue::Unsigned(value) => (*value).into(),
		DbValue::Float(value) => serde_json::Number::from_f64(*value)
			.map(Json::Number)
			.ok_or(SchemaError::Invalid("nonfinite SQL default"))?,
		DbValue::Boolean(value) => u8::from(*value).into(),
		DbValue::Bytes(value) => serde_json::json!(value),
		DbValue::Vector(_) => {
			return Err(SchemaError::Invalid(
				"vector defaults require a reviewed migration",
			));
		}
	})
}
/// Renders static data as numeric literals or hexadecimal UTF-8/binary literals, never raw SQL.
fn sql_default(value: &Json, sql_type: &str) -> Result<String, SchemaError> {
	Ok(match value {
		Json::Null => "NULL".into(),
		Json::Bool(value) => if *value { "1" } else { "0" }.into(),
		Json::Number(value) => value.to_string(),
		Json::String(value) if sql_type.starts_with("decimal") => {
			normalize_decimal(value).ok_or(SchemaError::Invalid("invalid decimal default"))?
		}
		Json::String(value) => text_sql(value),
		Json::Array(values) if sql_type.contains("binary") || sql_type.contains("blob") => {
			let bytes = values
				.iter()
				.map(|value| {
					value
						.as_u64()
						.and_then(|value| u8::try_from(value).ok())
						.ok_or(SchemaError::Invalid(
							"binary defaults must contain byte values",
						))
				})
				.collect::<Result<Vec<_>, _>>()?;
			format!("0x{}", hex::encode(bytes))
		}
		value => {
			let mut value = value.clone();
			value.sort_all_objects();
			text_sql(&serde_json::to_string(&value).map_err(|_| SchemaError::Invalid("invalid SQL default"))?)
		}
	})
}
/// Emits literal text without quote, backslash, NUL, or SQL-mode ambiguity.
fn text_sql(value: &str) -> String {
	if value.is_empty() {
		"''".into()
	} else {
		format!("0x{}", hex::encode(value.as_bytes()))
	}
}
/// Renders complete validated column attributes, including defaults and generated key metadata.
fn column_sql(column: &SchemaColumn) -> Result<String, SchemaError> {
	column_attributes(column, true)
}
/// Renders MODIFY attributes without redeclaring already existing primary/unique constraints.
fn column_attributes(column: &SchemaColumn, keys: bool) -> Result<String, SchemaError> {
	let mut sql = format!(
		"`{}` {} {}",
		column.name,
		normalize_type(&column.sql_type)?,
		if column.nullable { "NULL" } else { "NOT NULL" }
	);
	if column.auto_increment {
		sql.push_str(" AUTO_INCREMENT");
	}
	if keys && column.primary {
		sql.push_str(" PRIMARY KEY");
	}
	if keys && column.unique {
		sql.push_str(" UNIQUE");
	}
	if let Some(default) = &column.default {
		sql.push_str(&format!(
			" DEFAULT {}",
			sql_default(default, &column.sql_type)?
		));
	}
	if let Some(comment) = &column.comment {
		sql.push_str(&format!(" COMMENT {}", comment_sql(comment)?));
	}
	Ok(sql)
}
/// Renders a validated normal/unique/native-vector index declaration.
fn index_sql(index: &SchemaIndex) -> String {
	format!(
		"{}INDEX `{}` ({})",
		if index.vector {
			"VECTOR "
		} else if index.unique {
			"UNIQUE "
		} else {
			""
		},
		index.name,
		index
			.columns
			.iter()
			.map(|column| format!("`{column}`"))
			.collect::<Vec<_>>()
			.join(", ")
	)
}
/// Renders validated foreign-key identifiers and fixed referential actions.
fn foreign_sql(foreign: &SchemaForeignKey) -> String {
	format!(
		"CONSTRAINT `{}` FOREIGN KEY (`{}`) REFERENCES `{}` (`{}`) ON DELETE {} ON UPDATE {}",
		foreign.name,
		foreign.column,
		foreign.references_table,
		foreign.references_column,
		foreign.on_delete,
		foreign.on_update
	)
}
/// Canonicalizes an ordinary decimal literal without converting exact values through f64.
fn normalize_decimal(value: &str) -> Option<String> {
	let value = value.trim();
	let negative = value.starts_with('-');
	let value = value.trim_start_matches(['-', '+']);
	let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
	if !whole
		.bytes()
		.chain(fraction.bytes())
		.all(|byte| byte.is_ascii_digit())
		|| whole.is_empty()
	{
		return None;
	}
	let whole = whole.trim_start_matches('0');
	let whole = if whole.is_empty() { "0" } else { whole };
	let fraction = fraction.trim_end_matches('0');
	let value = if fraction.is_empty() {
		whole.into()
	} else {
		format!("{whole}.{fraction}")
	};
	Some(if negative && value != "0" {
		format!("-{value}")
	} else {
		value
	})
}

/// Recognizes only explicit destructive removals, including plans restored from portable JSON.
fn is_removal(change: &SchemaChange) -> bool {
	matches!(
		change,
		SchemaChange::DropColumn { .. }
			| SchemaChange::DropIndex { .. }
			| SchemaChange::DropForeignKey { .. }
			| SchemaChange::DropTable { .. }
	)
}
/// Rejects a malformed portable change before any of its values are interpolated into SQL.
fn validate_change(change: &SchemaChange) -> Result<(), SchemaError> {
	let table = match change {
		SchemaChange::CreateTable { table } => {
			let snapshot = SchemaSnapshot {
				tables: BTreeMap::from([(table.name.clone(), table.clone())]),
				..Default::default()
			};
			return snapshot.validate();
		}
		SchemaChange::AddColumn { table, column } | SchemaChange::AlterColumn { table, column } => {
			validate_column(column)?;
			table
		}
		SchemaChange::AddIndex { table, index } => {
			if !identifier(&index.name)
				|| index.columns.is_empty()
				|| index.columns.len() > 16
				|| index.columns.iter().any(|name| !identifier(name))
				|| (index.vector && (index.unique || index.columns.len() != 1))
			{
				return Err(SchemaError::Invalid("invalid portable index declaration"));
			}
			table
		}
		SchemaChange::AddForeignKey { table, foreign_key } => {
			validate_foreign(foreign_key)?;
			table
		}
		SchemaChange::AlterTableComment { table, comment } => {
			if let Some(comment) = comment {
				comment_sql(comment)?;
			}
			table
		}
		SchemaChange::DropColumn { table, column } => {
			if !identifier(column) {
				return Err(SchemaError::Invalid("invalid removed column"));
			}
			table
		}
		SchemaChange::DropIndex { table, index } => {
			if !identifier(index) {
				return Err(SchemaError::Invalid("invalid removed index"));
			}
			table
		}
		SchemaChange::DropForeignKey { table, foreign_key } => {
			if !identifier(foreign_key) {
				return Err(SchemaError::Invalid("invalid removed foreign key"));
			}
			table
		}
		SchemaChange::DropTable { table } => table,
	};
	if !identifier(table) {
		return Err(SchemaError::Invalid("invalid changed table"));
	}
	Ok(())
}
/// Checks column metadata independently so manually restored plan data cannot bypass validation.
fn validate_column(column: &SchemaColumn) -> Result<(), SchemaError> {
	if !identifier(&column.name) || normalize_type(&column.sql_type)? != column.sql_type {
		return Err(SchemaError::Invalid("invalid column identity or type"));
	}
	if column.primary && column.nullable {
		return Err(SchemaError::Invalid("primary columns cannot be nullable"));
	}
	if column.auto_increment
		&& (!column.primary && !column.unique
			|| !["tinyint", "smallint", "mediumint", "int", "bigint"]
				.contains(&column.sql_type.trim_end_matches(" unsigned")))
	{
		return Err(SchemaError::Invalid(
			"automatic increment requires an indexed integer",
		));
	}
	if let Some(value) = &column.default {
		if !column.nullable && value.is_null() {
			return Err(SchemaError::Invalid(
				"required columns cannot default to null",
			));
		}
		sql_default(value, &column.sql_type)?;
	}
	if let Some(comment) = &column.comment {
		comment_sql(comment)?;
	}
	Ok(())
}
/// Restricts referential actions and identifiers to inert canonical declarations.
fn validate_foreign(foreign: &SchemaForeignKey) -> Result<(), SchemaError> {
	if [
		&foreign.name,
		&foreign.column,
		&foreign.references_table,
		&foreign.references_column,
	]
	.iter()
	.any(|value| !identifier(value))
		|| action(Some(&foreign.on_delete))? != foreign.on_delete
		|| action(Some(&foreign.on_update))? != foreign.on_update
	{
		return Err(SchemaError::Invalid("invalid canonical foreign key"));
	}
	Ok(())
}
/// Emits comments with standard quote doubling; mode-dependent backslashes require authored SQL.
fn comment_sql(value: &str) -> Result<String, SchemaError> {
	if value.contains(['\\', '\0']) {
		return Err(SchemaError::Invalid(
			"comments containing backslashes or NUL require authored migration",
		));
	}
	Ok(format!("'{}'", value.replace('\'', "''")))
}
