//! Observable matching, decoding and registration contracts.
use super::*;
/// Captures Unicode and plus signs exactly once while keeping literal route ownership.
#[test]
fn decodes_path_parameters_without_form_rules_or_shared_state() {
	let pattern = PathPattern::new("/api/websites/:id/pages/:page").unwrap();
	let values = pattern
		.captures("/api/websites/a+b/pages/caf%C3%A9")
		.unwrap()
		.unwrap();
	assert_eq!(values["id"], "a+b");
	assert_eq!(values["page"], "café");
	assert!(pattern
		.captures("/api/articles/a/pages/b")
		.unwrap()
		.is_none());
	assert!(pattern
		.captures("/api/websites/a/pages/")
		.unwrap()
		.is_none());
	assert_eq!(
		PathPattern::new("/").unwrap().captures("/").unwrap(),
		Some(BTreeMap::new())
	);
}
/// Rejects malformed encoded segments, traversal and duplicate route capture names.
#[test]
fn refuses_ambiguous_registration_and_unsafe_segment_encoding() {
	for path in [
		"relative",
		"/api/:id/:id",
		"/api/:2bad",
		"/api/..",
		"/api/a?b",
	] {
		assert!(PathPattern::new(path).is_err(), "{path}");
	}
	let pattern = PathPattern::new("/api/:id").unwrap();
	for path in [
		"/api/%",
		"/api/%GG",
		"/api/%2f",
		"/api/%5C",
		"/api/%00",
		"/api/%ff",
		"/api/%2e%2e",
	] {
		assert!(pattern.captures(path).is_err(), "{path}");
	}
}
/// Gives literal routes deterministic precedence without treating capture names as distinct resources.
#[test]
fn reports_stable_route_shape_and_literal_precedence() {
	let generic = PathPattern::new("/api/websites/:id").unwrap();
	let renamed = PathPattern::new("/api/websites/:website").unwrap();
	let specific = PathPattern::new("/api/websites/current").unwrap();
	assert_eq!(generic.shape(), renamed.shape());
	assert!(specific.specificity() > generic.specificity());
	assert_eq!(generic.source(), "/api/websites/:id");
}

/// Matches a scoped path remainder without weakening path encoding or fixed route precedence.
#[test]
fn matches_only_terminal_remainders() {
	let route = PathPattern::new("/guide/*path").unwrap();
	assert_eq!(route.shape(), "/guide/*");
	assert_eq!(
		PathPattern::new("/guide/*key").unwrap().shape(),
		route.shape()
	);
	assert!(PathPattern::new("/guide/:article").unwrap().specificity() > route.specificity());
	assert!(PathPattern::new("/guide/*path/extra").is_err());
	assert!(PathPattern::new("/guide/:path/*path").is_err());
	assert!(route.captures("/api/articles/elsewhere").unwrap().is_none());
	assert!(route.captures("/guide").unwrap().is_none());
	assert_eq!(route.captures("/guide/").unwrap().unwrap()["path"], "");
	assert_eq!(
		route.captures("/guide/long/caf%C3%A9/").unwrap().unwrap()["path"],
		"long/café/"
	);
	assert!(route.captures("/guide/nested/%2F").is_err());
	assert_eq!(
		PathPattern::new("/*path")
			.unwrap()
			.captures("/")
			.unwrap()
			.unwrap()["path"],
		""
	);
}
