//! Skill discovery and catalogue installation through an application-owned workspace.

use std::collections::BTreeMap;
use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

use super::agent_skills::valid_skill_name;
use super::{AgentSkill, AiError, AiFuture, ErrorKind, parse_skill};

const WORKSPACE_SKILL_COMMAND: &str = include_str!("workspace-skills.sh");
const FILE_CHUNK_BYTES: usize = 32_768;
const MANIFEST_END: &str = "db3-skill-manifests-end";

/// Runs the framework's fixed skill commands in an application-selected POSIX workspace.
pub trait SkillWorkspace: Send + Sync {
	/// Runs from the workspace root and stops the operation on timeout.
	fn run_skill_command(
		&self,
		command: String,
		timeout: Duration,
	) -> AiFuture<'_, SkillCommandResult>;
}

/// The completed workspace process output. Discovery rejects truncated stdout.
pub struct SkillCommandResult {
	pub stdout: String,
	pub stderr: String,
	pub exit_code: Option<i32>,
}

/// Usable skill descriptors and per-manifest authoring problems.
#[derive(Debug, Default)]
pub struct WorkspaceSkillDiscovery {
	pub skills: Vec<AgentSkill>,
	pub problems: Vec<String>,
}

/// Lists project skills relative to the workspace root, defaulting to .agents/skills.
pub async fn workspace_skills(
	workspace: &dyn SkillWorkspace,
	directory: Option<&str>,
) -> Result<WorkspaceSkillDiscovery, AiError> {
	let directory = directory.unwrap_or(".agents/skills");
	if !valid_workspace_skill_path(directory) {
		return Err(AiError::new(
			ErrorKind::Configuration,
			"skill discovery requires a relative directory inside the workspace",
		));
	}
	let output = run_workspace_skill_command(workspace, "discover", directory, &[]).await?;
	let (last, records) = output
		.trim_end_matches('\n')
		.rsplit_once('\n')
		.map_or((output.trim_end_matches('\n'), ""), |(records, last)| {
			(last, records)
		});
	if last != MANIFEST_END {
		return Err(AiError::new(
			ErrorKind::InvalidOutput,
			"incomplete workspace skill discovery",
		));
	}
	let mut discovery = WorkspaceSkillDiscovery::default();
	for record in records.lines() {
		let (path, markdown, folder) = decode_workspace_skill_record(record, directory)?;
		match parse_skill(&markdown, Some(&folder)) {
			Ok(skill) => discovery.skills.push(AgentSkill {
				name: skill.name,
				description: skill.description,
				path: Some(path),
				files: None,
			}),
			Err(err) => discovery.problems.push(format!("{path}: {err}")),
		}
	}
	Ok(discovery)
}

/// Checks the portable workspace output before exposing a manifest path to an application.
fn decode_workspace_skill_record(
	record: &str,
	directory: &str,
) -> Result<(String, String, String), AiError> {
	let (encoded_path, encoded_markdown) = record
		.split_once('\t')
		.ok_or_else(|| AiError::new(ErrorKind::InvalidOutput, "invalid workspace skill record"))?;
	let path = decode_workspace_skill_text(encoded_path)?;
	let prefix = format!("{directory}/");
	let (folder, _) = path
		.strip_prefix(&prefix)
		.and_then(|suffix| suffix.split_once('/'))
		.filter(|(folder, filename)| !folder.is_empty() && *filename == "SKILL.md")
		.ok_or_else(|| AiError::new(ErrorKind::InvalidOutput, "invalid workspace skill path"))?;
	let folder = folder.to_owned();
	Ok((path, decode_workspace_skill_text(encoded_markdown)?, folder))
}

/// Decodes one canonical Base64 field independently of separators in the original content.
fn decode_workspace_skill_text(encoded: &str) -> Result<String, AiError> {
	let bytes = STANDARD
		.decode(encoded)
		.map_err(|_| AiError::new(ErrorKind::InvalidOutput, "invalid workspace skill encoding"))?;
	Ok(String::from_utf8_lossy(&bytes).into_owned())
}

struct WorkspaceSkillFile<'a> {
	name: &'a str,
	path: &'a str,
	text: &'a str,
}

struct WorkspaceSkillPlan<'a> {
	selected: Vec<&'a AgentSkill>,
	files: Vec<WorkspaceSkillFile<'a>>,
	revision: String,
}

/// Publishes a read-only snapshot at an app-owned absolute cache path outside the checkout.
/// Returned descriptors refer to installed SKILL.md paths. Files under scripts/ are executable.
pub async fn install_skills(
	workspace: &dyn SkillWorkspace,
	skills: &[AgentSkill],
	directory: &str,
) -> Result<Vec<AgentSkill>, AiError> {
	validate_workspace_skill_cache(directory)?;
	let plan = plan_workspace_skills(skills)?;
	let current = run_workspace_skill_command(workspace, "probe", directory, &[]).await?;
	if current.trim() != plan.revision {
		let generation = hex::encode(ulid::Ulid::new().to_bytes());
		if let Err(mut err) =
			publish_workspace_skills(workspace, directory, &generation, &plan).await
		{
			if let Err(cleanup) =
				run_workspace_skill_command(workspace, "discard", directory, &[&generation]).await
			{
				err.message = format!("{}; stage cleanup failed: {cleanup}", err.message);
			}
			return Err(err);
		}
	}
	Ok(plan
		.selected
		.into_iter()
		.map(|skill| {
			if skill.files.is_some() {
				AgentSkill {
					name: skill.name.clone(),
					description: skill.description.clone(),
					path: Some(format!("{directory}/{}/SKILL.md", skill.name)),
					files: None,
				}
			} else {
				skill.clone()
			}
		})
		.collect())
}

/// Repairs an interrupted publication once the app stops all other installers for the cache.
pub async fn recover_skills_installation(
	workspace: &dyn SkillWorkspace,
	directory: &str,
) -> Result<(), AiError> {
	validate_workspace_skill_cache(directory)?;
	run_workspace_skill_command(workspace, "recover", directory, &[]).await?;
	Ok(())
}

/// Validates the selected files and computes the portable revision before any workspace call.
fn plan_workspace_skills(skills: &[AgentSkill]) -> Result<WorkspaceSkillPlan<'_>, AiError> {
	let mut indexes = BTreeMap::new();
	let mut selected = Vec::with_capacity(skills.len());
	for skill in skills {
		let index = *indexes.entry(skill.name.as_str()).or_insert(selected.len());
		if index == selected.len() {
			selected.push(skill);
		} else {
			selected[index] = skill;
		}
	}
	let mut hash = Sha256::new();
	hash.update(b"db3-workspace-skills-v1\0");
	let mut files = Vec::new();
	for (name, index) in indexes {
		if !valid_skill_name(name) {
			return Err(AiError::new(
				ErrorKind::Configuration,
				"skill names use 1–64 lowercase letters, digits and single hyphens",
			));
		}
		let Some(source) = &selected[index].files else {
			continue;
		};
		if !source.contains_key("SKILL.md") {
			return Err(AiError::new(
				ErrorKind::Configuration,
				format!("the skill {name:?} requires SKILL.md"),
			));
		}
		hash.update(name);
		hash.update([0]);
		for (path, text) in source {
			if !valid_workspace_skill_path(path) {
				return Err(AiError::new(
					ErrorKind::Configuration,
					format!("the skill {name:?} has an unsafe file path"),
				));
			}
			hash.update(format!("{path}\0{}\0", text.len()));
			hash.update(text);
			files.push(WorkspaceSkillFile { name, path, text });
		}
		hash.update([0]);
	}
	Ok(WorkspaceSkillPlan {
		selected,
		files,
		revision: hex::encode(&hash.finalize()[..8]),
	})
}

/// Stages bounded file chunks before promoting the completed content revision.
async fn publish_workspace_skills(
	workspace: &dyn SkillWorkspace,
	directory: &str,
	generation: &str,
	plan: &WorkspaceSkillPlan<'_>,
) -> Result<(), AiError> {
	run_workspace_skill_command(workspace, "prepare", directory, &[generation]).await?;
	for file in &plan.files {
		let bytes = file.text.as_bytes();
		for offset in (0..bytes.len().max(1)).step_by(FILE_CHUNK_BYTES) {
			let encoded =
				STANDARD.encode(&bytes[offset..(offset + FILE_CHUNK_BYTES).min(bytes.len())]);
			run_workspace_skill_command(
				workspace,
				"write",
				directory,
				&[generation, file.name, file.path, &encoded],
			)
			.await?;
		}
	}
	run_workspace_skill_command(
		workspace,
		"publish",
		directory,
		&[generation, &plan.revision],
	)
	.await?;
	Ok(())
}

/// Requires the application to name a specific absolute cache directory.
fn validate_workspace_skill_cache(directory: &str) -> Result<(), AiError> {
	if !directory
		.strip_prefix('/')
		.is_some_and(valid_workspace_skill_path)
	{
		return Err(AiError::new(
			ErrorKind::Configuration,
			"the skill cache requires an absolute path with ordinary directory names",
		));
	}
	Ok(())
}

/// Allows portable path components with no parent, current or empty segments.
fn valid_workspace_skill_path(path: &str) -> bool {
	path.split('/').all(|segment| {
		!matches!(segment, "" | "." | "..")
			&& segment
				.bytes()
				.all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
	})
}

/// Quotes data as arguments to the packaged workspace operations.
async fn run_workspace_skill_command(
	workspace: &dyn SkillWorkspace,
	operation: &str,
	directory: &str,
	args: &[&str],
) -> Result<String, AiError> {
	let args = [operation, directory]
		.into_iter()
		.chain(args.iter().copied())
		.map(|arg| format!("'{}'", arg.replace('\'', "'\\''")))
		.collect::<Vec<_>>()
		.join(" ");
	let command = format!(
		"sh -s -- {args} <<'DB3_WORKSPACE_SKILLS'\n{WORKSPACE_SKILL_COMMAND}\nDB3_WORKSPACE_SKILLS"
	);
	let result = workspace
		.run_skill_command(command, Duration::from_secs(30))
		.await?;
	if result.exit_code != Some(0) {
		let detail = result.stderr.trim();
		let detail = if detail.is_empty() {
			"process exited unsuccessfully"
		} else {
			detail
		};
		return Err(AiError::new(
			ErrorKind::Tool,
			format!("workspace skill {operation}: {detail}"),
		));
	}
	Ok(result.stdout)
}
