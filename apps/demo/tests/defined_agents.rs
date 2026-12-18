//! The portable Notes file agent uses the native runner, real tool and disposable MariaDB.

#[path = "../../../packages/app/src/testing/mod.rs"]
mod database;

use db3_app::ai::*;
use db3_demo::{note_review_spec, NoteWordCount};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

#[derive(Deserialize)]
struct Fixture {
	name: String,
	run: Run,
	overrides: Overrides,
	template: Template,
	format: Vec<Format>,
	invalid: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Run {
	model: String,
	reasoning_effort: ReasoningEffort,
	max_turns: usize,
	context: Map<String, Value>,
	prompt: String,
	tool: String,
	extra_tool: String,
	arguments: Value,
	result: Value,
	reply: String,
	instructions: String,
	edited_instructions: String,
	overlay_suffix: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Overrides {
	alias: String,
	title: String,
	fixed_instructions: String,
	model: String,
	max_turns: usize,
	standalone: String,
	missing: String,
	absent_source: String,
}

#[derive(Deserialize)]
struct Template {
	input: String,
	context: Map<String, Value>,
	output: String,
}

#[derive(Deserialize)]
struct Format {
	definition: Value,
	instructions: String,
	formatted: Formatted,
}

#[derive(Deserialize)]
struct Formatted {
	json: String,
	instructions: String,
	revision: String,
}

/// Reads the same fixture used by the Go and TypeScript contracts.
fn fixture() -> Fixture {
	let root = std::env::var_os("DB3_CONTRACTS_DIR")
		.expect("set DB3_CONTRACTS_DIR for the shared agent cases");
	let data = std::fs::read(PathBuf::from(root).join("fixtures/defined-agents-v1.json")).unwrap();
	serde_json::from_slice(&data).unwrap()
}

/// Locates the application-owned files included in the Rust release.
fn sample_root() -> PathBuf {
	Path::new(env!("CARGO_MANIFEST_DIR")).join("../../db3/agents")
}

/// Matches both persisted bytes and rendered context against the portable version 1 examples.
#[test]
#[ignore = "requires the shared contracts checkout"]
fn shared_defined_agent_files() {
	let fixture = fixture();
	let files = FileAgentStore::new(sample_root());
	let agent = files.read(&fixture.name).unwrap().unwrap();
	let listed = files.list().unwrap();
	assert_eq!(listed.len(), 1);
	assert_eq!(listed[0].revision, agent.revision);
	assert_eq!(
		render_agent_instructions(&agent.instructions, &fixture.run.context).trim_end(),
		fixture.run.instructions
	);
	assert_eq!(
		render_agent_instructions(&fixture.template.input, &fixture.template.context),
		fixture.template.output
	);
	assert_eq!(
		parse_agent_definition(br#"{"version":1.0,"name":"example","maxTurns":8.0}"#)
			.unwrap()
			.max_turns,
		Some(8)
	);
	for invalid in fixture.invalid {
		assert!(
			parse_agent_definition(invalid.as_bytes()).is_err(),
			"{invalid}"
		);
	}
	for example in fixture.format {
		let data = serde_json::to_vec(&example.definition).unwrap();
		let formatted = format_agent_files(&data, &example.instructions).unwrap();
		assert_eq!(formatted.json, example.formatted.json);
		assert_eq!(formatted.instructions, example.formatted.instructions);
		assert_eq!(formatted.revision, example.formatted.revision);
		let reloaded = agent_from_files(
			example.definition["name"].as_str().unwrap(),
			formatted.json.as_bytes(),
			formatted.instructions.as_bytes(),
		)
		.unwrap();
		assert_eq!(reloaded.revision, formatted.revision);
	}
}

/// Composes independent aliases over one file revision and distinguishes explicit empty overrides.
#[test]
#[ignore = "requires the shared contracts checkout"]
fn shared_defined_agent_files_overrides() {
	let Fixture {
		name,
		overrides,
		run,
		..
	} = fixture();
	let files = FileAgentStore::new(sample_root());
	let base = files.read(&name).unwrap().unwrap().description();
	let mut configured = note_review_spec();
	configured.model = Some(overrides.model.clone());
	let alias = AgentSpec {
		name: overrides.alias.clone(),
		from: Some(name.clone()),
		title: Some(overrides.title.clone()),
		max_turns: Some(overrides.max_turns),
		context: Some(vec![]),
		instructions: Some(AgentInstructions::Text(
			overrides.fixed_instructions.clone(),
		)),
		tools: Some(AgentTools::Fixed(vec![])),
		..Default::default()
	};
	let standalone = AgentSpec {
		name: overrides.standalone.clone(),
		instructions: Some(AgentInstructions::Text(
			overrides.fixed_instructions.clone(),
		)),
		..Default::default()
	};
	let missing = AgentSpec {
		name: overrides.missing.clone(),
		from: Some(overrides.absent_source),
		..Default::default()
	};
	let entries = files
		.describe_agents(&[alias, configured, standalone, missing])
		.unwrap();
	assert_eq!(entries.len(), 4);
	let by_name: HashMap<_, _> = entries
		.iter()
		.map(|entry| (entry.name.as_str(), entry))
		.collect();
	let main = by_name[name.as_str()];
	assert_eq!(main.kind, "files+code");
	assert_eq!(main.instructions, None);
	assert_eq!(main.model.as_deref(), Some(overrides.model.as_str()));
	assert_eq!(main.overrides, ["model", "instructions", "tools"]);
	assert_eq!(main.tools, [run.tool]);
	assert_eq!(json!(main.context), json!(base.context));
	assert_eq!(main.revision, base.revision);
	let brief = by_name[overrides.alias.as_str()];
	assert_eq!(brief.kind, "files+code");
	assert_eq!(brief.revision, base.revision);
	assert_eq!(brief.model, base.model);
	assert_eq!(brief.title.as_deref(), Some(overrides.title.as_str()));
	assert_eq!(
		brief.instructions.as_deref(),
		Some(overrides.fixed_instructions.as_str())
	);
	assert_eq!(brief.max_turns, Some(overrides.max_turns));
	assert_eq!(
		brief.overrides,
		["title", "maxTurns", "context", "instructions", "tools"]
	);
	assert!(brief.tools.is_empty() && brief.context.is_empty());
	let code = by_name[overrides.standalone.as_str()];
	assert_eq!(code.kind, "code");
	assert!(code.path.is_none() && code.instructions.is_some());
	let pending = by_name[overrides.missing.as_str()];
	assert_eq!(pending.kind, "files+code");
	assert!(pending.path.is_none() && pending.revision.is_none());
}

#[derive(Deserialize)]
struct EditInput {
	definition: Value,
	instructions: String,
}

impl EditInput {
	/// Encodes the caller's definition for the native public file API.
	fn bytes(&self) -> Vec<u8> {
		serde_json::to_vec(&self.definition).unwrap()
	}
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EditFixture {
	name: String,
	original: EditInput,
	updates: [EditInput; 2],
	unpublished_instructions: String,
	unrelated_file: String,
}

/// Verifies the shared revision, contention and interrupted file recovery cases on disk.
#[test]
#[ignore = "requires the shared contracts checkout"]
fn shared_defined_agent_files_edit() {
	let fixture = edit_fixture();
	let scratch = Scratch::new();
	let root = &scratch.0;
	let name = &fixture.name;
	let target = root.join(name);
	let guard = root.join(".db3").join(format!("{name}.lock"));
	let state = root.join(".db3").join(format!("{name}.json"));
	let store = FileAgentStore::new(root);
	let peer = FileAgentStore::new(root);
	let original = &fixture.original;
	let base = store
		.write(&original.bytes(), &original.instructions, None)
		.unwrap();
	assert_eq!(
		peer.write(&original.bytes(), &original.instructions, None)
			.unwrap_err()
			.kind,
		ErrorKind::Conflict
	);
	let extra = target.join("maintainer-notes.txt");
	std::fs::write(&extra, &fixture.unrelated_file).unwrap();

	let start = Barrier::new(3);
	let results = std::thread::scope(|scope| {
		let gate = &start;
		let revision = base.revision.as_str();
		let jobs = fixture.updates.each_ref().map(|input| {
			scope.spawn(move || {
				gate.wait();
				FileAgentStore::new(root).write(&input.bytes(), &input.instructions, Some(revision))
			})
		});
		start.wait();
		jobs.map(|job| job.join().unwrap())
	});
	let winner = results
		.iter()
		.position(Result::is_ok)
		.expect("one concurrent editor saved");
	assert_eq!(
		results[1 - winner].as_ref().unwrap_err().kind,
		ErrorKind::Conflict
	);
	let selected = &fixture.updates[winner];
	let saved = format_agent_files(&selected.bytes(), &selected.instructions).unwrap();
	let agent_path = target.join("agent.json");
	let prompt_path = target.join("instructions.md");
	assert_eq!(std::fs::read_to_string(&agent_path).unwrap(), saved.json);
	assert_eq!(
		std::fs::read_to_string(&prompt_path).unwrap(),
		saved.instructions
	);
	assert_eq!(
		std::fs::read_to_string(&extra).unwrap(),
		fixture.unrelated_file
	);
	assert_eq!(
		store.remove(name, &base.revision).unwrap_err().kind,
		ErrorKind::Conflict
	);
	std::fs::create_dir(&guard).unwrap();
	assert!(store.recover(name).unwrap());
	assert_eq!(peer.read(name).unwrap().unwrap().revision, saved.revision);
	#[cfg(unix)]
	check_unwritable_agent_folder(&target, &store, &fixture, &saved.revision);

	// Reproduce the on-disk state of a process interrupted between the two file renames.
	let interrupt = |id: &str, before: Value| {
		std::fs::create_dir(&guard).unwrap();
		std::fs::write(
			&state,
			serde_json::to_vec(&json!({"version": 1, "id": id, "before": before})).unwrap(),
		)
		.unwrap();
	};
	let before =
		json!({ "folder": true, "definition": saved.json, "instructions": saved.instructions });
	interrupt("interrupted-save", before.clone());
	std::fs::write(&prompt_path, &fixture.unpublished_instructions).unwrap();
	let readable = peer.read(name).unwrap().unwrap();
	assert_eq!(readable.revision, saved.revision);
	assert_eq!(readable.instructions, saved.instructions);
	assert_eq!(
		peer.write(
			&original.bytes(),
			&original.instructions,
			Some(&saved.revision)
		)
		.unwrap_err()
		.kind,
		ErrorKind::Conflict
	);
	assert!(store.recover(name).unwrap());
	assert_eq!(std::fs::read_to_string(&agent_path).unwrap(), saved.json);
	assert_eq!(
		std::fs::read_to_string(&prompt_path).unwrap(),
		saved.instructions
	);
	assert!(!store.recover(name).unwrap());

	interrupt("interrupted-removal", before);
	std::fs::rename(&target, guard.join("removed")).unwrap();
	let listed = peer.list().unwrap();
	assert_eq!(listed.len(), 1);
	assert_eq!(listed[0].revision, saved.revision);
	assert!(store.recover(name).unwrap());
	assert_eq!(
		std::fs::read_to_string(&extra).unwrap(),
		fixture.unrelated_file
	);
	store.remove(name, &saved.revision).unwrap();
	assert!(peer.list().unwrap().is_empty());
	assert_eq!(
		peer.write(
			&original.bytes(),
			&original.instructions,
			Some(&saved.revision)
		)
		.unwrap_err()
		.kind,
		ErrorKind::Conflict
	);

	interrupt(
		"interrupted-creation",
		json!({ "folder": false, "definition": null, "instructions": null }),
	);
	std::fs::create_dir(&target).unwrap();
	std::fs::write(&prompt_path, &fixture.unpublished_instructions).unwrap();
	assert!(peer.read(name).unwrap().is_none());
	assert!(store.recover(name).unwrap());
	assert!(!target.exists());
}

/// Forces an operating system write failure when the test process lacks permission to bypass it.
#[cfg(unix)]
fn check_unwritable_agent_folder(
	folder: &Path,
	store: &FileAgentStore,
	fixture: &EditFixture,
	revision: &str,
) {
	use std::fs::{self, File, Permissions};
	use std::io::ErrorKind as IoErrorKind;
	use std::os::unix::fs::PermissionsExt;
	let permissions = fs::metadata(folder).unwrap().permissions();
	fs::set_permissions(folder, Permissions::from_mode(0o555)).unwrap();
	let probe_path = folder.join(".permission-test");
	let probe = File::create_new(&probe_path);
	let attempted = probe
		.as_ref()
		.err()
		.filter(|error| error.kind() == IoErrorKind::PermissionDenied)
		.map(|_| {
			let original = &fixture.original;
			store.write(&original.bytes(), &original.instructions, Some(revision))
		});
	fs::set_permissions(folder, permissions).unwrap();
	if let Some(result) = attempted {
		assert_eq!(result.unwrap_err().kind, ErrorKind::Persistence);
		assert_eq!(
			store.read(&fixture.name).unwrap().unwrap().revision,
			revision
		);
		assert!(!store.recover(&fixture.name).unwrap());
	} else {
		drop(probe.unwrap());
		fs::remove_file(probe_path).unwrap();
	}
}

/// Replaces the Go revision in the scratch checkout first created by the TypeScript store.
#[test]
#[ignore = "requires the shared agent edit interchange checkout"]
fn shared_agent_edit_interchange() {
	let root = PathBuf::from(std::env::var_os("DB3_AGENT_EDIT_INTEROP_ROOT").unwrap());
	assert_eq!(root.parent(), Some(std::env::temp_dir().as_path()));
	assert!(root
		.file_name()
		.and_then(|name| name.to_str())
		.unwrap()
		.starts_with("db3-agent-edit-interchange-"));
	let store = FileAgentStore::new(&root);
	let fixture = edit_fixture();
	let original = &fixture.original;
	let old = format_agent_files(&original.bytes(), &original.instructions).unwrap();
	let go = &fixture.updates[0];
	let go_saved = format_agent_files(&go.bytes(), &go.instructions).unwrap();
	let current = store.read(&fixture.name).unwrap().unwrap();
	assert_eq!(current.revision, go_saved.revision);
	let update = &fixture.updates[1];
	assert_eq!(
		store
			.write(
				&update.bytes(),
				&update.instructions,
				Some(&go_saved.revision)
			)
			.unwrap_err()
			.kind,
		ErrorKind::Conflict
	);
	assert!(store.recover(&fixture.name).unwrap());
	assert_eq!(
		std::fs::read_to_string(root.join(&fixture.name).join("instructions.md")).unwrap(),
		go_saved.instructions
	);
	assert_eq!(
		store
			.write(&update.bytes(), &update.instructions, Some(&old.revision))
			.unwrap_err()
			.kind,
		ErrorKind::Conflict
	);
	store
		.write(
			&update.bytes(),
			&update.instructions,
			Some(&go_saved.revision),
		)
		.unwrap();
}

/// Loads the same edit sequence used by Go and TypeScript.
fn edit_fixture() -> EditFixture {
	let root = PathBuf::from(std::env::var_os("DB3_CONTRACTS_DIR").unwrap());
	serde_json::from_slice(&std::fs::read(root.join("fixtures/agent-edits-v1.json")).unwrap())
		.unwrap()
}

/// Owns the temporary repository where the test edits the sample files.
struct Scratch(PathBuf);
impl Scratch {
	/// Creates a unique root for this test's agent files.
	fn new() -> Self {
		let path = std::env::temp_dir().join(format!("db3-file-agent-{}", ulid::Ulid::new()));
		std::fs::create_dir(&path).unwrap();
		Self(path)
	}
}
impl Drop for Scratch {
	/// Removes only the directory created by this test.
	fn drop(&mut self) {
		std::fs::remove_dir_all(&self.0).expect("remove file-agent test directory");
	}
}

/// Registers a file tool that the application's selector must exclude from the provider request.
struct FixtureExtraTool(String);

impl Tool for FixtureExtraTool {
	/// Uses the real tool's input schema under the extra fixture name.
	fn definition(&self) -> ToolDefinition {
		ToolDefinition {
			name: self.0.clone(),
			..NoteWordCount.definition()
		}
	}

	/// Fails if an excluded tool reaches the execution engine.
	fn execute<'a>(&'a self, _arguments: Value, _context: ToolContext) -> AiFuture<'a, Value> {
		Box::pin(async {
			Err(AiError::new(
				ErrorKind::Configuration,
				"excluded tool was called",
			))
		})
	}
}

/// Supplies a model tool call followed by an answer once it sees the real tool result.
struct SimulatedReview {
	run: Arc<Run>,
	calls: AtomicUsize,
}

impl Provider for SimulatedReview {
	/// Identifies the fixture provider in durable request records.
	fn id(&self) -> &str {
		"file-agent-fixture"
	}

	/// Supplies a different fallback model so the file's override is exercised.
	fn model(&self) -> &str {
		"fixture-default-model"
	}

	/// Processes the actual provider request assembled by the native runner.
	fn complete<'a>(
		&'a self,
		request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			assert_eq!(request.model.as_deref(), Some(self.run.model.as_str()));
			assert_eq!(request.reasoning_effort, Some(self.run.reasoning_effort));
			let call = self.calls.fetch_add(1, Ordering::Relaxed);
			let instructions = match call {
				0 | 1 => &self.run.instructions,
				2 | 3 => &self.run.edited_instructions,
				_ => panic!("unexpected provider request"),
			};
			assert_eq!(
				request.instructions,
				format!("{instructions}{}", self.run.overlay_suffix)
			);
			assert_eq!(request.tools.len(), 1);
			assert_eq!(request.tools[0].name, self.run.tool);
			let (text, tool_calls) = match call {
				0 | 2 => {
					assert!(
						matches!(request.input.last(), Some(InputItem::Message { role, content }) if role == "user" && content == &self.run.prompt)
					);
					(
						String::new(),
						vec![ToolCall {
							id: "word-count".into(),
							name: self.run.tool.clone(),
							arguments: self.run.arguments.clone(),
						}],
					)
				}
				_ => {
					assert!(
						matches!(request.input.last(), Some(InputItem::ToolResult { id, output })
						if id == "word-count" && output == &self.run.result)
					);
					(self.run.reply.clone(), vec![])
				}
			};
			Ok(ProviderResponse {
				text,
				tool_calls,
				hosted_calls: vec![],
				citations: vec![],
				file_citations: vec![],
				model: self.run.model.clone(),
				usage: TokenUsage::default(),
				provider_response_id: None,
			})
		})
	}
}

/// Saves and executes the shared agent through the native tool engine and durable conversation store.
#[tokio::test]
#[ignore = "requires the shared contract fixture and disposable MariaDB"]
async fn shared_defined_agent_run() {
	let fixture = fixture();
	let scratch = Scratch::new();
	let source = sample_root().join(&fixture.name);
	let prompt = std::fs::read_to_string(source.join("instructions.md")).unwrap();
	let mut definition: Value =
		serde_json::from_slice(&std::fs::read(source.join("agent.json")).unwrap()).unwrap();
	definition["model"] = Value::String(fixture.run.model.clone());
	definition["reasoningEffort"] = serde_json::to_value(fixture.run.reasoning_effort).unwrap();
	definition["maxTurns"] = serde_json::to_value(fixture.run.max_turns).unwrap();
	definition["tools"]
		.as_array_mut()
		.unwrap()
		.insert(0, json!({"kind":"function", "name":fixture.run.extra_tool}));
	let files = FileAgentStore::new(&scratch.0);
	let encoded = serde_json::to_vec(&definition).unwrap();
	let written = files.write(&encoded, &prompt, None).unwrap();
	let loaded = files.read(&fixture.name).unwrap().unwrap();
	assert_eq!(loaded.revision, written.revision);
	let run = Arc::new(fixture.run);
	let stored = &loaded;
	let file_store = &files;
	let name = &fixture.name;
	database::with_database("file_agent", |db| async move {
		let storage = Arc::new(AiStore::new(db));
		storage.install().await.unwrap();
		let provider = Arc::new(SimulatedReview { run: run.clone(), calls: AtomicUsize::new(0) });
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![provider.clone()],
			store: Some(storage.clone()),
			..Default::default()
		}).unwrap());
		assert!(stored.bind(ai.clone(), &run.context, &HashMap::new()).is_err());
		assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
		let tools: HashMap<String, Arc<dyn Tool>> = HashMap::from([
			(run.tool.clone(), Arc::new(NoteWordCount) as Arc<dyn Tool>),
			(run.extra_tool.clone(), Arc::new(FixtureExtraTool(run.extra_tool.clone())) as Arc<dyn Tool>),
		]);
		let spec = note_review_spec();
		let agent = spec.bind(file_store, ai.clone(), &run.context, &tools).await.unwrap();
		file_store.write(&encoded, &run.edited_instructions, Some(&written.revision)).unwrap();
		let reloaded = file_store.read(name).unwrap().unwrap();
		assert_ne!(reloaded.revision, stored.revision);
		assert_eq!(reloaded.instructions, format!("{}\n", run.edited_instructions));
		let updated = spec.bind(file_store, ai, &run.context, &tools).await.unwrap();
		let context = CallContext { user: Some("fixture-owner".into()), scope: Some("file-note-review".into()), ..Default::default() };
		let result = agent.run(&run.prompt, context.clone()).await.unwrap();
		assert_eq!(result.text, run.reply);
		assert_eq!(provider.calls.load(Ordering::Relaxed), 2);
		let conversation = result.conversation_id.as_deref().expect("file agent run should have a durable identity");
		assert_eq!(&storage.conversation(conversation, &context).await.unwrap().agent, name);
		let messages = storage.messages(conversation, &context, None, 100).await.unwrap();
		assert!(matches!(messages.last().map(|message| &message.item), Some(InputItem::Message { role, content }) if role == "assistant" && content == &run.reply));
		let stranger = CallContext { user: Some("stranger".into()), ..context.clone() };
		assert!(storage.messages(conversation, &stranger, None, 100).await.is_err());
		let next = updated.run(&run.prompt, context).await.unwrap();
		assert_eq!(next.text, run.reply);
		assert_eq!(provider.calls.load(Ordering::Relaxed), 4);
	}).await;
}
