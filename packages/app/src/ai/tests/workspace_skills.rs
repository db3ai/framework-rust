use super::{
	AgentSkill, AiError, AiFuture, ErrorKind, SkillCommandResult, SkillWorkspace, install_skills,
	recover_skills_installation, workspace_skills,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceFixture {
	version: u8,
	file_skill: FixtureSkill,
	path_skill: FixtureSkill,
	large_file: RepeatedFile,
	project_files: BTreeMap<String, String>,
	invalid_file: String,
	expected_revision: String,
}

#[derive(Deserialize)]
struct FixtureSkill {
	name: String,
	description: String,
	path: Option<String>,
	files: Option<BTreeMap<String, String>>,
}

impl From<FixtureSkill> for AgentSkill {
	/// Converts the shared fixture into ordinary SDK input without relying on SDK serialization.
	fn from(skill: FixtureSkill) -> Self {
		Self {
			name: skill.name,
			description: skill.description,
			path: skill.path,
			files: skill.files,
		}
	}
}

#[derive(Deserialize)]
struct RepeatedFile {
	path: String,
	text: String,
	repeat: usize,
}

struct TestWorkspace {
	root: PathBuf,
	calls: Mutex<Vec<String>>,
	fail_publish: bool,
	truncate: bool,
}

impl SkillWorkspace for TestWorkspace {
	/// Runs the fixed workspace operations and captures their output in a disposable checkout.
	fn run_skill_command(
		&self,
		command: String,
		_timeout: Duration,
	) -> AiFuture<'_, SkillCommandResult> {
		Box::pin(async move {
			let operation = command
				.strip_prefix("sh -s -- '")
				.unwrap()
				.split('\'')
				.next()
				.unwrap();
			self.calls.lock().unwrap().push(operation.to_owned());
			if operation == "publish" && self.fail_publish {
				return Err(AiError::new(ErrorKind::Tool, "fixture refused publication"));
			}
			let output = Command::new("sh")
				.args(["-c", &command])
				.current_dir(&self.root)
				.output()
				.unwrap();
			let stdout = if self.truncate {
				&output.stdout[..output.stdout.len().min(16)]
			} else {
				&output.stdout
			};
			Ok(SkillCommandResult {
				stdout: String::from_utf8_lossy(stdout).into_owned(),
				stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
				exit_code: output.status.code(),
			})
		})
	}
}

struct FixtureDirectory(PathBuf);

impl Drop for FixtureDirectory {
	/// Makes the owned fixture files removable after a successful test or assertion failure.
	fn drop(&mut self) {
		let status = Command::new("chmod")
			.args(["-R", "u+w", "."])
			.current_dir(&self.0)
			.status();
		let removed = fs::remove_dir_all(&self.0);
		if !std::thread::panicking() {
			assert!(status.is_ok_and(|status| status.success()));
			removed.unwrap();
		}
	}
}

/// Validates the shared workspace discovery, portable cache revision and publication recovery.
#[tokio::test]
#[ignore = "requires DB3_CONTRACTS_DIR and the shared workspace skills fixture"]
async fn shared_workspace_skills_contract() {
	let contracts = PathBuf::from(env::var("DB3_CONTRACTS_DIR").expect("shared fixture directory"));
	let fixture: WorkspaceFixture = serde_json::from_slice(
		&fs::read(contracts.join("fixtures/workspace-skills-v1.json")).unwrap(),
	)
	.unwrap();
	assert_eq!(fixture.version, 1);
	let path = env::temp_dir().join(format!(
		"db3-workspace-skill-contract-{}",
		ulid::Ulid::new()
	));
	fs::create_dir(&path).unwrap();
	let root = FixtureDirectory(path);
	let cache = root.0.join("cache");
	let cache_path = cache.to_str().unwrap();
	let mut workspace = TestWorkspace {
		root: root.0.join("checkout"),
		calls: Mutex::new(Vec::new()),
		fail_publish: false,
		truncate: false,
	};
	for (path, text) in &fixture.project_files {
		write_fixture_file(&workspace.root.join(path), text);
	}
	let project = AgentSkill::from(fixture.path_skill);
	let discovery = workspace_skills(&workspace, None).await.unwrap();
	assert_eq!(discovery.skills.len(), 1);
	assert_eq!(discovery.skills[0].name, project.name);
	assert_eq!(discovery.skills[0].description, project.description);
	assert_eq!(discovery.skills[0].path, project.path);
	let problems: Vec<_> = discovery
		.problems
		.iter()
		.map(|error| error.split_once(':').unwrap().0)
		.collect();
	assert_eq!(
		problems,
		[
			".agents/skills/broken/SKILL.md",
			".agents/skills/wrong-folder/SKILL.md"
		]
	);
	workspace.truncate = true;
	assert_eq!(
		workspace_skills(&workspace, None).await.unwrap_err().kind,
		ErrorKind::InvalidOutput
	);
	workspace.truncate = false;

	let mut skill = AgentSkill::from(fixture.file_skill);
	skill.files.as_mut().unwrap().insert(
		fixture.large_file.path,
		fixture.large_file.text.repeat(fixture.large_file.repeat),
	);
	let files = skill.files.as_ref().unwrap();
	let installed = install_skills(&workspace, &[skill.clone(), project.clone()], cache_path)
		.await
		.unwrap();
	assert_eq!(installed.len(), 2);
	assert_eq!(installed[0].name, skill.name);
	assert_eq!(installed[0].description, skill.description);
	assert_eq!(
		installed[0].path,
		Some(format!("{cache_path}/{}/SKILL.md", skill.name))
	);
	assert!(installed[0].files.is_none());
	assert_eq!(installed[1].path, project.path);
	for (path, body) in files {
		let target = cache.join(&skill.name).join(path);
		assert_eq!(fs::read_to_string(&target).unwrap(), *body, "{path}");
		let mode = fs::metadata(target).unwrap().permissions().mode();
		assert_eq!(mode & 0o222, 0, "{path}");
		assert_eq!(
			mode & 0o111,
			if path.starts_with("scripts/") {
				0o111
			} else {
				0
			},
			"{path}"
		);
	}
	let marker = cache.join(".version");
	let version = fs::read_to_string(&marker).unwrap();
	assert_eq!(version.trim(), fixture.expected_revision);
	workspace.calls.lock().unwrap().clear();
	install_skills(&workspace, &[project, skill.clone()], cache_path)
		.await
		.unwrap();
	assert_eq!(workspace.calls.lock().unwrap().as_slice(), ["probe"]);

	workspace.calls.lock().unwrap().clear();
	let mut next = AgentSkill {
		name: skill.name.clone(),
		description: skill.description.clone(),
		path: None,
		files: Some(BTreeMap::from([
			("SKILL.md".into(), files["SKILL.md"].clone() + "Updated.\n"),
			(fixture.invalid_file.clone(), "invalid".into()),
		])),
	};
	let invalid = install_skills(&workspace, std::slice::from_ref(&next), cache_path)
		.await
		.unwrap_err();
	assert_eq!(invalid.kind, ErrorKind::Configuration);
	assert!(workspace.calls.lock().unwrap().is_empty());
	next.files.as_mut().unwrap().remove(&fixture.invalid_file);

	workspace.fail_publish = true;
	let failed = install_skills(&workspace, std::slice::from_ref(&next), cache_path)
		.await
		.unwrap_err();
	assert!(failed.message.contains("refused publication"));
	assert_complete_snapshot(&root.0, &marker, &version);

	let guard = root.0.join("cache.db3-install");
	write_fixture_file(&guard.join("owner"), "db3-skills-v1\n");
	fs::rename(&cache, guard.join("previous")).unwrap();
	recover_skills_installation(&workspace, cache_path)
		.await
		.unwrap();
	assert_complete_snapshot(&root.0, &marker, &version);

	workspace.fail_publish = false;
	install_skills(&workspace, std::slice::from_ref(&next), cache_path)
		.await
		.unwrap();
	assert!(!cache.join(&skill.name).join("scripts").exists());
	let unrelated = root.0.join("unrelated");
	let owned = unrelated.join("owned.txt");
	write_fixture_file(&owned, "belongs to the app");
	assert!(
		install_skills(&workspace, &[next], unrelated.to_str().unwrap())
			.await
			.is_err()
	);
	assert_eq!(fs::read_to_string(owned).unwrap(), "belongs to the app");
}

/// Confirms the cache version and the absence of any unpublished staging directories.
fn assert_complete_snapshot(root: &Path, marker: &Path, version: &str) {
	let mut entries: Vec<_> = fs::read_dir(root)
		.unwrap()
		.map(|entry| entry.unwrap().file_name())
		.collect();
	entries.sort();
	assert_eq!(entries, ["cache", "checkout"]);
	assert_eq!(fs::read_to_string(marker).unwrap(), version);
}

/// Writes shared fixture data into a disposable checkout or cache parent.
fn write_fixture_file(path: &Path, text: &str) {
	fs::create_dir_all(path.parent().unwrap()).unwrap();
	fs::write(path, text).unwrap();
}
