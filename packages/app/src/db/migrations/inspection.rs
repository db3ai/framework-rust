//! Read-only projections of live MariaDB metadata into the version-one snapshot format.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Number, Value};
use sqlx::{MySqlConnection, MySqlPool};

use crate::db::{is_mariadb, DbError};
use super::SchemaSnapshot;

/// The version-one model-owned catalog format shared by the three framework editions.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionSnapshot {
	pub format_version: u32,
	pub dialect: String,
	pub tables: Vec<InspectionTable>,
}

/// A base table and the version-one objects the model owns.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionTable {
	pub name: String,
	pub comment: Option<String>,
	pub columns: Vec<InspectionColumn>,
	pub indexes: Vec<InspectionIndex>,
	pub foreign_keys: Vec<InspectionForeignKey>,
}

/// Normalized physical column and its optional static JSON default.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionColumn {
	pub name: String,
	#[serde(rename = "type")]
	pub kind: String,
	pub nullable: bool,
	pub primary: bool,
	pub unique: bool,
	#[serde(
		default,
		deserialize_with = "present_json",
		skip_serializing_if = "Option::is_none"
	)]
	pub default: Option<Value>,
	pub comment: Option<String>,
}

/// One index member and its explicitly modeled ordering, if present.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InspectionIndexColumn {
	pub name: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub order: Option<String>,
}

/// A named full-column normal or vector index.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct InspectionIndex {
	pub name: String,
	pub columns: Vec<InspectionIndexColumn>,
	pub unique: bool,
	#[serde(rename = "type")]
	pub kind: String,
}

/// A named single-column reference in the configured database.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionForeignKey {
	pub name: String,
	pub column: String,
	pub references_table: String,
	pub references_column: String,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub on_delete: Option<String>,
	#[serde(skip_serializing_if = "Option::is_none")]
	pub on_update: Option<String>,
}

/// Observable catalog state and compatibility for the requested model requirements.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionReport {
	pub schema_matches: bool,
	pub compatible: bool,
	pub observed: InspectionSnapshot,
}

impl From<&SchemaSnapshot> for InspectionSnapshot {
	/// Projects native model metadata into the catalog checks shared by the edition commands.
	fn from(snapshot: &SchemaSnapshot) -> Self {
		Self {
			format_version: snapshot.format_version,
			dialect: snapshot.dialect.clone(),
			tables: snapshot.tables.values().map(|table| InspectionTable {
				name: table.name.clone(),
				comment: table.comment.clone(),
				columns: table.columns.values().map(|column| InspectionColumn {
					name: column.name.clone(),
					kind: column.sql_type.clone(),
					nullable: column.nullable,
					primary: column.primary,
					unique: column.unique || table.indexes.values().any(|index| index.unique && index.columns.as_slice() == [column.name.as_str()]),
					default: column.default.clone(),
					comment: column.comment.clone(),
				}).collect(),
				indexes: table.indexes.values().map(|index| InspectionIndex {
					name: index.name.clone(),
					columns: index.columns.iter().map(|column| InspectionIndexColumn { name: column.clone(), order: None }).collect(),
					unique: index.unique,
					kind: if index.vector { "vector" } else { "normal" }.into(),
				}).collect(),
				foreign_keys: table.foreign_keys.values().map(|key| InspectionForeignKey {
					name: key.name.clone(),
					column: key.column.clone(),
					references_table: key.references_table.clone(),
					references_column: key.references_column.clone(),
					on_delete: Some(key.on_delete.clone()),
					on_update: Some(key.on_update.clone()),
				}).collect(),
			}).collect(),
		}
	}
}

/// Compares a reviewed portable snapshot to the live database without changing application data.
pub async fn inspect_schema(
	pool: &MySqlPool,
	snapshot: &InspectionSnapshot,
) -> Result<InspectionReport, DbError> {
	let mut connection = pool.acquire().await?;
	inspect_schema_on(&mut connection, snapshot).await
}

/// Uses the guarded connection when catalog inspection proves a ledger transition.
pub(crate) async fn inspect_schema_on(
	connection: &mut MySqlConnection,
	snapshot: &InspectionSnapshot,
) -> Result<InspectionReport, DbError> {
	if snapshot.format_version != 1 || snapshot.dialect != "mariadb" {
		return Err(DbError::Definition(
			"expected a version-one MariaDB schema snapshot".into(),
		));
	}
	if !is_mariadb(connection).await? {
		return Err(DbError::Definition(
			"automatic database schema inspection requires MariaDB".into(),
		));
	}
	let mut desired = snapshot.clone();
	desired
		.tables
		.sort_by(|left, right| left.name.cmp(&right.name));
	for table in &mut desired.tables {
		table
			.columns
			.sort_by(|left, right| left.name.cmp(&right.name));
		table
			.indexes
			.sort_by(|left, right| left.name.cmp(&right.name));
		table
			.foreign_keys
			.sort_by(|left, right| left.name.cmp(&right.name));
		for column in &mut table.columns {
			if let Some(value) = &mut column.default {
				normalize_json_numbers(value);
			}
		}
	}
	let mut observed = InspectionSnapshot {
		format_version: 1,
		dialect: "mariadb".into(),
		tables: Vec::new(),
	};
	for table in &desired.tables {
		let exists: Option<String> = sqlx::query_scalar(
			"SELECT TABLE_NAME FROM information_schema.TABLES
			WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'",
		)
		.bind(&table.name)
		.fetch_optional(&mut *connection)
		.await?;
		if exists.is_some() {
			observed
				.tables
				.push(inspect_table(&mut *connection, table).await?);
		}
	}
	let schema_matches = desired == observed;
	for table in &observed.tables {
		let original = desired
			.tables
			.binary_search_by(|candidate| candidate.name.cmp(&table.name))
			.unwrap();
		let columns = &mut desired.tables[original].columns;
		for field in table.columns.iter().filter(|column| column.nullable) {
			let position = columns
				.binary_search_by(|column| column.name.cmp(&field.name))
				.unwrap();
			columns[position].nullable = true;
		}
	}
	Ok(InspectionReport {
		schema_matches,
		compatible: desired == observed,
		observed,
	})
}

/// Projects only the requested objects from one base table's catalog.
async fn inspect_table(
	connection: &mut MySqlConnection,
	desired: &InspectionTable,
) -> Result<InspectionTable, DbError> {
	let columns: BTreeMap<_, _> =
		sqlx::query_as::<_, (String, String, String, String, String, Option<String>)>(
			"SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,EXTRA,COLUMN_KEY,COLUMN_DEFAULT
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=?",
		)
		.bind(&desired.name)
		.fetch_all(&mut *connection)
		.await?
		.into_iter()
		.map(|(name, kind, nullable, extra, key, default)| {
			(name, (kind, nullable, extra, key, default))
		})
		.collect();
	let checks: Vec<String> = sqlx::query_scalar(
		"SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS
		WHERE CONSTRAINT_SCHEMA=DATABASE() AND BINARY TABLE_NAME=?",
	)
	.bind(&desired.name)
	.fetch_all(&mut *connection)
	.await?;
	let json_columns = checks
		.iter()
		.filter_map(|clause| json_validity_column(clause))
		.collect::<BTreeSet<_>>();
	let indexes = live_indexes(connection, &desired.name).await?;
	let keys = live_foreign_keys(connection, &desired.name).await?;
	let unique_columns: BTreeSet<_> = indexes
		.values()
		.filter_map(|index| match index.columns.as_slice() {
			[column] if index.name != "PRIMARY" && index.unique => Some(column.name.as_str()),
			_ => None,
		})
		.collect();
	let observed_columns = desired
		.columns
		.iter()
		.filter_map(|column| {
			let (raw_type, nullable, extra, key, default) = columns.get(&column.name)?;
			let mut kind = physical_type(raw_type, extra);
			if column.kind == "json"
				&& kind == "longtext"
				&& json_columns.contains(&column.name.to_lowercase())
			{
				kind = "json".into();
			}
			Some(InspectionColumn {
				name: column.name.clone(),
				kind,
				nullable: nullable == "YES",
				primary: key == "PRI",
				unique: unique_columns.contains(column.name.as_str()),
				default: normalize_default(default.as_deref(), column.default.as_ref()),
				comment: column.comment.clone(),
			})
		})
		.collect();
	let observed_indexes = desired
		.indexes
		.iter()
		.filter_map(|wanted| {
			let mut installed = indexes.get(&wanted.name)?.clone();
			for (position, member) in installed.columns.iter_mut().enumerate() {
				if wanted
					.columns
					.get(position)
					.and_then(|column| column.order.as_ref())
					.is_none()
				{
					member.order = None;
				}
			}
			Some(installed)
		})
		.collect();
	let observed_keys = desired
		.foreign_keys
		.iter()
		.filter_map(|wanted| {
			let mut installed = matching_key(&keys, wanted)?.clone();
			installed.name.clone_from(&wanted.name);
			if wanted.on_delete.is_none() {
				installed.on_delete = None;
			}
			if wanted.on_update.is_none() {
				installed.on_update = None;
			}
			Some(installed)
		})
		.collect();
	Ok(InspectionTable {
		name: desired.name.clone(),
		comment: desired.comment.clone(),
		columns: observed_columns,
		indexes: observed_indexes,
		foreign_keys: observed_keys,
	})
}

/// Accepts one structurally matching single-column constraint for an authored unnamed key.
fn matching_key<'a>(
	keys: &'a BTreeMap<String, Vec<InspectionForeignKey>>,
	wanted: &InspectionForeignKey,
) -> Option<&'a InspectionForeignKey> {
	if !wanted.name.is_empty() {
		return match keys.get(&wanted.name)?.as_slice() {
			[installed] => Some(installed),
			_ => None,
		};
	}
	let mut matches = keys.values().filter_map(|rows| match rows.as_slice() {
		[installed] if installed.column == wanted.column && installed.references_table == wanted.references_table
			&& installed.references_column == wanted.references_column => Some(installed),
		_ => None,
	});
	let found = matches.next()?;
	matches.next().is_none().then_some(found)
}

/// Reads full-column indexes and preserves member order from MariaDB's catalog.
async fn live_indexes(
	connection: &mut MySqlConnection,
	table: &str,
) -> Result<BTreeMap<String, InspectionIndex>, DbError> {
	let rows = sqlx::query_as::<_, (String, Option<String>, u64, String, Option<u64>, Option<String>)>(
		"SELECT INDEX_NAME,COLUMN_NAME,CAST(NON_UNIQUE AS UNSIGNED),INDEX_TYPE,CAST(SUB_PART AS UNSIGNED),COLLATION
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=?
		ORDER BY INDEX_NAME,SEQ_IN_INDEX",
	)
	.bind(table)
	.fetch_all(connection)
	.await?;
	let mut indexes = BTreeMap::new();
	let mut unsupported = BTreeSet::new();
	for (name, column, non_unique, family, prefix, collation) in rows {
		let column = match (column, prefix, family.as_str(), non_unique) {
			(Some(column), None, "BTREE" | "VECTOR", _) | (Some(column), None, "HASH", 0) => column,
			_ => {
				unsupported.insert(name);
				continue;
			}
		};
		let index = indexes
			.entry(name.clone())
			.or_insert_with(|| InspectionIndex {
				name,
				columns: Vec::new(),
				unique: non_unique == 0,
				kind: if family == "VECTOR" {
					"vector"
				} else {
					"normal"
				}
				.into(),
			});
		let order = match (family.as_str(), collation.as_deref()) {
			("BTREE" | "VECTOR", Some("A")) => Some("asc".into()),
			("BTREE" | "VECTOR", Some("D")) => Some("desc".into()),
			_ => None,
		};
		index.columns.push(InspectionIndexColumn {
			name: column,
			order,
		});
	}
	indexes.retain(|name, _| !unsupported.contains(name));
	Ok(indexes)
}

/// Groups same-database foreign-key members so composite references cannot appear as single-column keys.
async fn live_foreign_keys(
	connection: &mut MySqlConnection,
	table: &str,
) -> Result<BTreeMap<String, Vec<InspectionForeignKey>>, DbError> {
	let rows = sqlx::query_as::<_, (String, String, String, String, String, String)>(
		"SELECT k.CONSTRAINT_NAME,k.COLUMN_NAME,k.REFERENCED_TABLE_NAME,k.REFERENCED_COLUMN_NAME,r.DELETE_RULE,r.UPDATE_RULE
		FROM information_schema.KEY_COLUMN_USAGE k
		JOIN information_schema.REFERENTIAL_CONSTRAINTS r
			ON r.CONSTRAINT_SCHEMA=k.CONSTRAINT_SCHEMA AND r.TABLE_NAME=k.TABLE_NAME AND r.CONSTRAINT_NAME=k.CONSTRAINT_NAME
		WHERE k.CONSTRAINT_SCHEMA=DATABASE() AND k.REFERENCED_TABLE_SCHEMA=DATABASE() AND BINARY k.TABLE_NAME=?",
	)
	.bind(table)
	.fetch_all(connection)
	.await?;
	let mut keys = BTreeMap::<_, Vec<_>>::new();
	for (name, column, references_table, references_column, on_delete, on_update) in rows {
		keys.entry(name.clone())
			.or_default()
			.push(InspectionForeignKey {
				name,
				column,
				references_table,
				references_column,
				on_delete: Some(foreign_key_action(on_delete)),
				on_update: Some(foreign_key_action(on_update)),
			});
	}
	Ok(keys)
}

/// Maps referential actions to the version-one contract.
fn foreign_key_action(action: String) -> String {
	match action.as_str() {
		"CASCADE" | "RESTRICT" | "SET NULL" | "NO ACTION" => action,
		_ => "NO ACTION".into(),
	}
}

static INTEGER_WIDTH: LazyLock<Regex> =
	LazyLock::new(|| Regex::new(r"\b(bigint|int|mediumint|smallint)\([0-9]+\)").unwrap());
static BOOLEAN_TYPE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bboolean\b").unwrap());

/// Normalizes MariaDB type spelling and includes the auto-increment attribute.
fn physical_type(raw: &str, extra: &str) -> String {
	let text = raw.to_lowercase();
	let normalized = BOOLEAN_TYPE.replace_all(&text, "tinyint(1)");
	let mut kind = INTEGER_WIDTH
		.replace_all(&normalized, "$1")
		.split_whitespace()
		.collect::<Vec<_>>()
		.join(" ");
	if extra.to_ascii_lowercase().contains("auto_increment") && !kind.contains("auto_increment") {
		kind.push_str(" auto_increment");
	}
	kind
}

static JSON_CHECK: LazyLock<Regex> = LazyLock::new(|| {
	Regex::new(r"(?i)^json_valid\s*\(\s*(?:`((?:[^`]|``)+)`|([a-z_][a-z_0-9$]*))\s*\)$").unwrap()
});

/// Identifies a standalone MariaDB JSON validity constraint for one physical column.
fn json_validity_column(clause: &str) -> Option<String> {
	let mut text = clause.trim();
	while let Some(inner) = text
		.strip_prefix('(')
		.and_then(|inner| inner.strip_suffix(')'))
	{
		text = inner.trim();
	}
	let matches = JSON_CHECK.captures(text)?;
	let name = matches.get(1).or_else(|| matches.get(2))?.as_str();
	Some(name.replace("``", "`").to_lowercase())
}

/// Keeps the distinction between an absent default and an explicit JSON null.
fn present_json<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
	Value::deserialize(deserializer).map(Some)
}

/// Aligns numeric defaults with the number semantics of the TypeScript snapshot.
fn normalize_json_numbers(value: &mut Value) {
	match value {
		Value::Number(number) => {
			if let Some(normalized) = number.as_f64().and_then(Number::from_f64) {
				*number = normalized;
			}
		}
		Value::Array(items) => items.iter_mut().for_each(normalize_json_numbers),
		Value::Object(properties) => properties.values_mut().for_each(normalize_json_numbers),
		_ => {}
	}
}

/// Normalizes MariaDB's catalog value to the static JSON type declared by the model.
fn normalize_default(raw: Option<&str>, desired: Option<&Value>) -> Option<Value> {
	let Some(raw) = raw.filter(|raw| !raw.trim().eq_ignore_ascii_case("NULL")) else {
		return desired.filter(|hint| hint.is_null()).cloned();
	};
	let text = unquote_maria_literal(raw);
	let mut value = match desired {
		Some(Value::Bool(_)) if text == "1" => Value::Bool(true),
		Some(Value::Bool(_)) if text == "0" => Value::Bool(false),
		Some(Value::Number(_)) => text
			.trim()
			.parse::<f64>()
			.ok()
			.and_then(Number::from_f64)
			.map(Value::Number)
			.unwrap_or_else(|| Value::String(text)),
		Some(Value::Array(_) | Value::Object(_)) => {
			serde_json::from_str(&text).unwrap_or(Value::String(text))
		}
		_ => Value::String(text),
	};
	normalize_json_numbers(&mut value);
	Some(value)
}

/// Decodes static SQL literal quoting in catalog metadata without evaluating SQL expressions.
fn unquote_maria_literal(raw: &str) -> String {
	let Some(contents) = raw
		.strip_prefix('\'')
		.and_then(|value| value.strip_suffix('\''))
	else {
		return raw.into();
	};
	let mut text = String::with_capacity(contents.len());
	let mut chars = contents.chars().peekable();
	while let Some(character) = chars.next() {
		match (character, chars.peek().copied()) {
			('\'', Some('\'')) => {
				chars.next();
				text.push('\'');
			}
			('\\', Some(escape)) => {
				let decoded = match escape {
					'0' => '\0',
					'b' => '\u{8}',
					'n' => '\n',
					'r' => '\r',
					't' => '\t',
					'Z' => '\u{1a}',
					'\\' => '\\',
					'\'' => '\'',
					_ => {
						text.push(character);
						continue;
					}
				};
				chars.next();
				text.push(decoded);
			}
			_ => text.push(character),
		}
	}
	text
}
