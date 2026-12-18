//! A Notes feature with its own model and reviewed migration history.

use db3_app::apps::{AppDefinition, AppManifest, ModelDefinition, ModelMigrations};
use db3_app::db::fields::{StringField, UlidField};
use db3_app::db::migrations::Migration;
use db3_app::db::{Field, Model};

use super::DemoResult;

/// The original reviewed migration, embedded with its installed bytes and checksum.
const REVIEW_LABELS_INITIAL_SQL: &str = concat!(
	"CREATE TABLE `review_labels_labels` (`id` char(26) NOT NULL PRIMARY KEY, ",
	"`label` varchar(120) NOT NULL) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4;\n",
);

/// Declares an independently installable model-owned Notes feature.
pub(super) fn definition() -> DemoResult<AppDefinition> {
	let mut feature =
		AppDefinition::new(AppManifest::new("review_labels", "Review Labels", "1.0.0")?);
	feature.manifest.description = Some("Labels for reviewing notes.".into());
	let model = Model::new(
		"review_labels_labels",
		"id",
		vec![
			Field::new("id", UlidField::default()),
			Field::new("label", StringField::new(120)).required(),
		],
	)?;
	feature.models.push(ModelDefinition::new("Label", model));
	feature.model_migrations = Some(ModelMigrations {
		assets: None,
		baseline: serde_json::from_str(include_str!(
			"../assets/review_labels.schema.snapshot.json"
		))?,
		authored: vec![Migration::expand(
			"20261214040516_create_review_labels",
			REVIEW_LABELS_INITIAL_SQL.as_bytes().to_vec(),
			None,
		)?],
	});
	Ok(feature)
}
