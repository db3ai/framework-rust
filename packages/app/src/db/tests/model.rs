use crate::db::fields::{IntegerField, StringField, UlidField};
use std::sync::Arc;

use crate::db::RecordBehavior;

use super::{Field, Model};

/// Empty behavior used to verify registry composition.
struct Marker;

impl RecordBehavior for Marker {}

/// Carries inherited fields and rejects unsafe SQL metadata.
#[test]
fn extends_field_registry_safely() {
	let base = Model::new(
		"keywords",
		"id",
		vec![Field::new("id", UlidField::default())],
	)
	.unwrap();
	base.attach_behavior("marker", Arc::new(Marker)).unwrap();
	let child = base
		.extend(
			"scout_keywords",
			vec![Field::new("phrase", StringField::new(255))],
		)
		.unwrap();
	assert_eq!(child.fields().len(), 2);
	assert_eq!(child.behaviors().len(), 1);
	assert!(child.detach_behavior("marker"));
	assert_eq!(base.behaviors().len(), 1);
	assert!(Model::new("keywords;DROP TABLE users", "id", child.fields().to_vec()).is_err());
	assert!(base
		.extend(
			"keywords",
			vec![
				Field::new("id", IntegerField::default()),
				Field::new("other", IntegerField::default()).column("id")
			]
		)
		.is_err());
}
