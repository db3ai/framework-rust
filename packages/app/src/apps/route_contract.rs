//! Describes mounted app routes for API and agent discovery.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::http::Method;
use crate::media::{upload_accept, upload_kind_for_name, UploadKind};

use super::route_input::RouteParser;

/// JSON Schemas for the named parts of an app request.
#[derive(Clone, Default)]
pub struct RouteInput {
	/// Schema for named path parameters.
	pub params: Option<Value>,
	/// Schema for query fields.
	pub query: Option<Value>,
	/// Schema for the JSON body.
	pub body: Option<Value>,
	pub(super) params_parser: Option<RouteParser>,
	pub(super) query_parser: Option<RouteParser>,
	pub(super) body_parser: Option<RouteParser>,
	pub(super) secret_input: bool,
}

impl RouteInput {
	/// Sets whether the mounted action's request body is hidden from capture.
	pub fn with_secret_input(mut self, secret: bool) -> Self {
		self.secret_input = secret;
		self
	}
}

/// Published metadata and executable policy for a managed upload or an app-owned stream.
#[derive(Clone)]
pub struct RouteUpload {
	/// Accepted file extensions, as displayed by the media library.
	pub accept: String,
	/// Maximum accepted bytes.
	pub max_bytes: u64,
	pub(super) kinds: Vec<UploadKind>,
	pub(super) folder_path: String,
	pub(super) stream: bool,
	type_limits: BTreeMap<UploadKind, u64>,
}

impl RouteUpload {
	/// Shares one accepted-file policy with the generated reference.
	pub fn new(
		kinds: Vec<UploadKind>,
		max_bytes: u64,
		folder_path: impl Into<String>,
	) -> Result<Self, super::AppError> {
		if kinds.is_empty() || max_bytes == 0 {
			return Err(super::AppError::new(
				"upload requires allowed kinds and a positive byte limit",
			));
		}
		Ok(Self {
			accept: upload_accept(&kinds),
			max_bytes,
			kinds,
			folder_path: folder_path.into(),
			stream: false,
			type_limits: BTreeMap::new(),
		})
	}

	/// Declares an app-owned writer. An empty kind list accepts any file name.
	pub fn stream(max_bytes: u64, kinds: Vec<UploadKind>) -> Result<Self, super::AppError> {
		if max_bytes == 0 {
			return Err(super::AppError::new("upload byte limit must be positive"));
		}
		Ok(Self {
			accept: upload_accept(&kinds),
			max_bytes,
			kinds,
			folder_path: String::new(),
			stream: true,
			type_limits: BTreeMap::new(),
		})
	}

	/// Gives selected allowed file kinds their own positive byte limits.
	pub fn with_type_limits(
		mut self,
		limits: impl IntoIterator<Item = (UploadKind, u64)>,
	) -> Result<Self, super::AppError> {
		let limits = BTreeMap::from_iter(limits);
		if limits
			.iter()
			.any(|(kind, limit)| *limit == 0 || !self.kinds.contains(kind))
		{
			return Err(super::AppError::new(
				"upload limits require an allowed kind and a positive byte limit",
			));
		}
		self.type_limits = limits;
		Ok(self)
	}

	/// Selects the declared bound for this file's kind.
	pub(super) fn byte_limit(&self, name: &str) -> u64 {
		upload_kind_for_name(name.trim(), &self.kinds)
			.and_then(|kind| self.type_limits.get(&kind))
			.copied()
			.unwrap_or(self.max_bytes)
	}

	/// Returns the per-kind limits advertised in the published route reference.
	pub(super) fn type_limits(&self) -> &BTreeMap<UploadKind, u64> {
		&self.type_limits
	}

	/// Caps transport admission at the largest file accepted by the route.
	pub(super) fn transport_limit(&self) -> u64 {
		self.type_limits
			.values()
			.copied()
			.fold(self.max_bytes, u64::max)
	}
}

/// A mounted app action and its documented inputs.
#[derive(Clone)]
pub struct RouteContract {
	/// Identity under the app route mount.
	pub app_id: String,
	/// Selected HTTP method.
	pub method: Method,
	/// App-relative path with colon-prefixed variables.
	pub path: String,
	/// Public description of the action.
	pub summary: Option<String>,
	/// Effect used in documentation and tool selection.
	pub risk: Option<RouteRisk>,
	/// Successful HTTP status. Defaults to 200.
	pub status: Option<u16>,
	/// Input descriptions shared by reference and tool schemas.
	pub input: RouteInput,
	/// Raw upload media contract, when this accepts a file.
	pub upload: Option<RouteUpload>,
	/// True when the route streams a file to the client.
	pub download: bool,
}

impl RouteContract {
	/// Returns the same colon-parameter pattern used by the native router.
	pub fn path_at(&self, mount: &str) -> String {
		let mount = if mount.is_empty() { "/api/apps" } else { mount };
		let path = if self.path == "/" { "" } else { &self.path };
		format!("{mount}/{}{path}", self.app_id)
	}

	/// Formats this mounted path with OpenAPI's brace parameters.
	pub fn open_api_path(&self, mount: &str) -> String {
		let route = self.path_at(mount);
		route
			.split('/')
			.map(|part| {
				part.strip_prefix(':')
					.map_or_else(|| part.to_owned(), |name| format!("{{{name}}}"))
			})
			.collect::<Vec<_>>()
			.join("/")
	}

	/// Iterates parameter names in their declared route order.
	pub(super) fn parameters(&self) -> impl Iterator<Item = &str> {
		self.path
			.split('/')
			.filter_map(|part| part.strip_prefix(':'))
	}
}

/// An app action's effect on data, access or infrastructure.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum RouteRisk {
	/// Reads the app's own status.
	Read,
	/// Reads people's data or secrets.
	Private,
	/// Changes something that can be changed back.
	Change,
	/// Can affect money, infrastructure or access.
	Risky,
	/// Irreversibly deletes or overwrites data.
	Destructive,
}

pub(super) const ROUTE_RISKS: [(RouteRisk, &str); 5] = [
	(
		RouteRisk::Read,
		"Reads the app's own state, such as what exists and its status.",
	),
	(
		RouteRisk::Private,
		"Reads people's data or secrets, such as records, messages or key values.",
	),
	(
		RouteRisk::Change,
		"Changes something that can be changed back.",
	),
	(
		RouteRisk::Risky,
		"Costs money, interrupts a service, opens access or changes an address.",
	),
	(
		RouteRisk::Destructive,
		"Deletes or overwrites what can't be brought back.",
	),
];

impl RouteRisk {
	/// The stable risk name used in a documented app contract.
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Read => "read",
			Self::Private => "private",
			Self::Change => "change",
			Self::Risky => "risky",
			Self::Destructive => "destructive",
		}
	}
}
