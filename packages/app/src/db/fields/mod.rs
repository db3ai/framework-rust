//! Concrete field implementations and the public extension contract.

mod core;
pub use core::*;

mod link;
pub use link::{EntityRef, LinkField, LinkState, ReferentialAction};

mod encrypted_json;
mod password;
pub use encrypted_json::EncryptedJsonField;
pub use password::{PasswordField, PasswordState};

mod string;
pub use string::StringField;

mod text;
pub use text::TextField;

mod email;
pub use email::EmailField;

mod url;
pub use url::UrlField;

mod char_uuid;
pub use char_uuid::CharUuidField;

mod ulid;
pub use ulid::UlidField;

mod choice_string;
pub use choice_string::ChoiceStringField;

mod integer;
pub use integer::IntegerField;

mod big_increments;
pub use big_increments::BigIncrementsField;

mod decimal;
pub use decimal::DecimalField;

mod boolean;
pub use boolean::BooleanField;

mod timestamp;
pub use timestamp::{TimestampAuto, TimestampField};

mod json;
mod json_document;
pub use json::JsonField;

mod json_string;
pub use json_string::{JsonStorage, JsonStringField};

mod string_list;
pub use string_list::StringListField;

mod vector;
pub use vector::VectorField;

#[cfg(test)]
#[path = "../tests/scalar_fields.rs"]
mod scalar_fields_tests;
