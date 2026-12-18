//! Generates static feature-app bindings from Cargo's resolved direct dependencies.

use db3_app::apps::BrowserClientDeclaration;
use serde::Deserialize;
use serde_json::Value;
use std::{
	collections::{BTreeMap, BTreeSet},
	env,
	error::Error,
	fmt::Write as _,
	fs::{self, OpenOptions},
	io::{self, Read, Write},
	path::{Path, PathBuf},
	process::{self, Command},
};

const FEATURE_MANIFEST: &str = "db3.feature.json";
type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

#[derive(Deserialize)]
struct Metadata {
	packages: Vec<Package>,
	resolve: Graph,
}

#[derive(Deserialize)]
struct Package {
	id: String,
	version: String,
	manifest_path: PathBuf,
	metadata: Value,
}

#[derive(Deserialize)]
struct Graph {
	nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
	id: String,
	deps: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
	name: String,
	pkg: String,
	dep_kinds: Vec<DependencyKind>,
}

#[derive(Deserialize)]
struct DependencyKind {
	kind: Option<String>,
	target: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Feature {
	id: String,
	name: String,
	version: String,
	api_version: u32,
	client: Option<BrowserClientDeclaration>,
	#[serde(skip)]
	client_files: BTreeMap<String, Vec<u8>>,
}

/// Reports generation errors without loading the selected feature code.
fn main() {
	if let Err(error) = run() {
		eprintln!("{error}");
		process::exit(1);
	}
}

/// Generates bindings for the current host package using its recorded Cargo resolution.
fn run() -> Result {
	let mut args = env::args_os().skip(1).peekable();
	let check = args.next_if(|value| value == "--check").is_some();
	let output = PathBuf::from(args.next().ok_or(
		"Use db3-apps [--check] OUTPUT [-- CARGO_METADATA_OPTIONS] from the host package.",
	)?);
	let options: Vec<_> = match args.next() {
		None => vec![],
		Some(separator) if separator == "--" => args.collect(),
		_ => return Err("Separate Cargo metadata options with --.".into()),
	};
	let target = options.iter().any(|arg| {
		arg == "--filter-platform" || arg.to_string_lossy().starts_with("--filter-platform=")
	});
	let manifest = fs::canonicalize("Cargo.toml")?;
	let result = Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
		.args(["metadata", "--format-version", "1", "--locked"])
		.args(options)
		.output()?;
	if !result.status.success() {
		return Err(format!(
			"cargo metadata did not resolve the host package ({})",
			result.status
		)
		.into());
	}
	let metadata: Metadata = serde_json::from_slice(&result.stdout)?;
	let features = discover(&metadata, &manifest, target)?;
	save(&output, &generate(&features)?, check)
}

/// Uses only resolved normal dependencies of this package, preserving dependency aliases.
fn discover(
	metadata: &Metadata,
	manifest: &Path,
	target: bool,
) -> Result<BTreeMap<String, Feature>> {
	let host = metadata
		.packages
		.iter()
		.find(|package| package.manifest_path == manifest)
		.ok_or("Run db3-apps from a Cargo package directory.")?;
	let node = metadata
		.resolve
		.nodes
		.iter()
		.find(|node| node.id == host.id)
		.ok_or("Cargo omitted the host package.")?;
	let packages: BTreeMap<_, _> = metadata
		.packages
		.iter()
		.map(|package| (&package.id, package))
		.collect();
	let mut features = BTreeMap::new();
	let mut ids = BTreeSet::new();
	for dependency in &node.deps {
		if !dependency.dep_kinds.iter().any(|kind| kind.kind.is_none()) {
			continue;
		}
		let package = packages
			.get(&dependency.pkg)
			.ok_or("Cargo omitted a resolved package.")?;
		if package.metadata["db3"]["app"] != true {
			continue;
		}
		if !target
			&& !dependency
				.dep_kinds
				.iter()
				.any(|kind| kind.kind.is_none() && kind.target.is_none())
		{
			return Err(format!(
				"Feature {} requires an explicit Cargo --filter-platform target.",
				dependency.name
			)
			.into());
		}
		if !crate_name(&dependency.name) {
			return Err(format!("Invalid feature crate alias '{}'.", dependency.name).into());
		}
		let feature = read_feature(package)?;
		if !ids.insert(feature.id.clone()) {
			return Err(format!("Duplicate packaged app '{}'.", feature.id).into());
		}
		if features.insert(dependency.name.clone(), feature).is_some() {
			return Err(format!("Duplicate feature crate alias '{}'.", dependency.name).into());
		}
	}
	Ok(features)
}

/// Reads the reviewed manifest shipped at the feature crate's root.
fn read_feature(package: &Package) -> Result<Feature> {
	let root = package
		.manifest_path
		.parent()
		.ok_or("Cargo omitted the feature source directory.")?;
	let mut raw = Vec::new();
	const LIMIT: usize = 64 << 10;
	fs::File::open(root.join(FEATURE_MANIFEST))?
		.take((LIMIT + 1) as u64)
		.read_to_end(&mut raw)?;
	if raw.len() > LIMIT {
		return Err(format!(
			"The feature manifest for {} exceeds its byte limit.",
			package.id
		)
		.into());
	}
	let mut feature: Feature = serde_json::from_slice(&raw)?;
	let mut bytes = feature.id.bytes();
	let valid_id = feature.id.len() <= 128
		&& bytes
			.next()
			.is_some_and(|initial| initial.is_ascii_lowercase())
		&& bytes.all(|byte| {
			byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
		});
	if !valid_id
		|| feature.name.trim().is_empty()
		|| feature.api_version == 0
		|| feature.version != package.version
	{
		return Err(format!(
			"The feature manifest disagrees with the Cargo release {}.",
			package.id
		)
		.into());
	}
	if let Some(client) = &feature.client {
		feature.client_files = client_files(root, client)?;
	}
	Ok(feature)
}

/// Reads only the declared regular files contained in the resolved crate's source directory.
fn client_files(
	root: &Path,
	client: &BrowserClientDeclaration,
) -> Result<BTreeMap<String, Vec<u8>>> {
	let root = root.canonicalize()?;
	let mut files = BTreeMap::new();
	for (name, _) in client.asset_types()? {
		let file = root
			.join(&name)
			.canonicalize()
			.map_err(|error| format!("declared browser file {name:?}: {error}"))?;
		if !file.starts_with(&root) || !file.is_file() {
			return Err(format!(
				"declared browser file {name:?} must be a regular file inside the crate"
			)
			.into());
		}
		files.insert(name, fs::read(file)?);
	}
	Ok(files)
}

/// Confines generated Rust paths to real crate identifiers.
fn crate_name(name: &str) -> bool {
	if matches!(name, "self" | "super" | "crate" | "Self" | "_") {
		return false;
	}
	let mut bytes = name.bytes();
	bytes
		.next()
		.is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
		&& bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Emits only static calls and checks that the linked definition matches the reviewed release.
fn generate(features: &BTreeMap<String, Feature>) -> Result<String> {
	let mut source = String::from(
		"// Code generated by db3-apps; DO NOT EDIT.\n\nuse db3_app::apps::AppDefinition;\nuse std::error::Error;\n\n",
	);
	source.push_str("/// Binds direct package releases to the host catalogue.\n");
	source.push_str("#[rustfmt::skip]\n");
	source.push_str(
		"pub(super) fn packaged_apps() -> Result<Vec<AppDefinition>, Box<dyn Error + Send + Sync>> {\n",
	);
	for (index, (alias, feature)) in features.iter().enumerate() {
		writeln!(
			source,
			"\tlet feature{index} = ::r#{alias}::definition().map_err(|error| error.to_string())?;"
		)?;
		writeln!(
			source,
			"\tif feature{index}.manifest.id != {:?}\n\t\t|| feature{index}.manifest.version != {:?}\n\t\t|| feature{index}.manifest.api_version != {}\n\t{{",
			feature.id, feature.version, feature.api_version
		)?;
		writeln!(
			source,
			"\t\treturn Err({:?}.into());",
			format!(
				"The compiled feature {alias} disagrees with its package metadata; regenerate the app catalogue."
			)
		)?;
		source.push_str("\t}\n");
		writeln!(source, "\tfeature{index}.validate_packaged_migrations()?;")?;
		if let Some(client) = &feature.client {
			write_browser_bundle(&mut source, index, client, &feature.client_files)?;
		}
	}
	let list = (0..features.len())
		.map(|index| format!("feature{index}"))
		.collect::<Vec<_>>()
		.join(", ");
	writeln!(source, "\tOk(vec![{list}])\n}}")?;
	Ok(source)
}

/// Writes mount metadata and authored bytes as static literals, without package source paths.
fn write_browser_bundle(
	source: &mut String,
	index: usize,
	client: &BrowserClientDeclaration,
	files: &BTreeMap<String, Vec<u8>>,
) -> Result {
	writeln!(
		source,
		"\tlet feature{index} = feature{index}.with_browser_client(db3_app::apps::BrowserClientBundle::new("
	)?;
	writeln!(source, "\t\tdb3_app::apps::BrowserClientDeclaration {{")?;
	writeln!(source, "\t\t\tentry: {:?}.into(),", client.entry)?;
	for (field, paths) in [("styles", &client.styles), ("files", &client.files)] {
		let paths = paths
			.iter()
			.map(|path| format!("{path:?}.into()"))
			.collect::<Vec<_>>()
			.join(", ");
		writeln!(source, "\t\t\t{field}: vec![{paths}],")?;
	}
	writeln!(source, "\t\t\tnavigation: vec![")?;
	for link in &client.navigation {
		writeln!(
			source,
			"\t\t\t\tdb3_app::apps::NavigationItem::new({:?}, {:?}, {:?}),",
			link.id, link.label, link.path
		)?;
	}
	writeln!(source, "\t\t\t],\n\t\t}},")?;
	writeln!(source, "\t\tstd::collections::BTreeMap::from([")?;
	for (name, bytes) in files {
		write!(source, "\t\t\t({name:?}.into(), b\"")?;
		source.extend(
			bytes
				.iter()
				.flat_map(|byte| std::ascii::escape_default(*byte))
				.map(char::from),
		);
		writeln!(source, "\".as_slice()),")?;
	}
	writeln!(source, "\t\t]),\n\t)?);")?;
	Ok(())
}

/// Compares or replaces the generated source only after a complete successful discovery.
fn save(output: &Path, source: &str, check: bool) -> Result {
	match fs::read_to_string(output) {
		Ok(previous) if previous == source => return Ok(()),
		Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
		_ => {}
	}
	if check {
		return Err(format!("{} needs regeneration with db3-apps.", output.display()).into());
	}
	let temporary = output.with_file_name(format!(".db3-apps-{}.tmp", process::id()));
	let mut file = OpenOptions::new()
		.write(true)
		.create_new(true)
		.open(&temporary)?;
	let written = file.write_all(source.as_bytes());
	drop(file);
	let replaced = written.and_then(|_| fs::rename(&temporary, output));
	if replaced.is_err() {
		let _ = fs::remove_file(&temporary);
	}
	Ok(replaced?)
}
