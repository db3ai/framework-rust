//! Real Notes gateway and agent turns with a loopback Responses provider.
#![cfg(unix)]
#[path = "../../../packages/app/src/testing/http_provider.rs"]
mod loopback;
#[allow(dead_code)]
#[path = "../src/workspace_command.rs"]
mod workspace_command;

use db3_app::ai::{
	Agent, AgentOptions, Ai, AiOptions, ApiStyle, CallContext, CodingShell, HttpProvider,
};
use serde_json::{json, Value};
use std::{
	fs,
	os::unix::fs::PermissionsExt,
	path::PathBuf,
	sync::{
		atomic::{AtomicUsize, Ordering},
		Arc,
	},
	time::Duration,
};
use workspace_command::WorkspaceCommand;

/// Owns one disposable command directory even if a provider assertion fails.
struct Workspace(PathBuf);
impl Drop for Workspace {
	/// Remove only the test's own executable and recorded child PID.
	fn drop(&mut self) {
		let _ = fs::remove_dir_all(&self.0);
	}
}

/// Runs a fixed application-owned operation. Model arguments are never interpreted by a shell.
async fn run_turn(action: &'static str) {
	let path = std::env::temp_dir().join(format!("db3-notes-{}", ulid::Ulid::new()));
	fs::create_dir(&path).unwrap();
	let workspace = Workspace(path);
	let executable = workspace.0.join("gateway");
	fs::write(
		&executable,
		r#"#!/bin/sh
set -eu
test "$1" = build
printf 'started'
sleep 2 &
echo $! > child
wait
printf 'finished'
"#,
	)
	.unwrap();
	fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
	let command = WorkspaceCommand::new(workspace.0.clone(), executable).unwrap();
	let shell = CodingShell::new(Arc::new(command), Default::default())
		.unwrap()
		.with_check_in(Duration::from_millis(800));
	let count = Arc::new(AtomicUsize::new(0));
	let calls = count.clone();
	let server=loopback::Server::start(move |request| {
		let body:Value=serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
		let mut reply=json!({"id":"test","status":"completed","model":"test","usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}});
		match calls.fetch_add(1,Ordering::SeqCst) {
			0 => reply["output"]=json!([{"type":"shell_call","call_id":"shell-1","status":"completed","action":{"commands":["build"]}}]),
			1 => {
				let item=body["input"].as_array().unwrap().iter().find(|item|item["type"]=="shell_call_output").unwrap();
				assert_eq!(item["output"][0]["stdout"],"started", "{item}");
				assert!(item["output"][0]["stderr"].as_str().unwrap().contains("running_command"));
				if action=="end" {
					reply["output_text"]=json!("done");
				} else {
					let args=json!({"action":action,"id":1,"seconds":5});
					reply["output"]=json!([{"type":"function_call","name":"running_command","call_id":"decision","arguments":args.to_string()}]);
				}
			}
			2 => {
				let item=body["input"].as_array().unwrap().iter().find(|item|item["type"]=="function_call_output").unwrap();
				let output=item["output"].as_str().unwrap();
				assert!(!output.contains("started"));
				assert!(if action=="wait"{output.ends_with("finished")}else{output.contains("Stopped command 1")}, "{output}");
				reply["output_text"]=json!("done");
			}
			_ => panic!("unexpected provider call")
		}
		(200,"application/json".into(),reply.to_string())
	}).await;
	let provider = HttpProvider::new(
		"openai",
		"test",
		&server.url,
		"test-only",
		ApiStyle::Responses,
	)
	.unwrap();
	let ai = Ai::new(AiOptions {
		providers: vec![Arc::new(provider)],
		..Default::default()
	})
	.unwrap();
	let agent = Agent::new(
		Arc::new(ai),
		"coder",
		"Run the build",
		vec![Arc::new(shell)],
		AgentOptions::default(),
	)
	.unwrap();
	assert_eq!(
		agent
			.run("build", CallContext::default())
			.await
			.unwrap()
			.text,
		"done"
	);
	assert_eq!(
		count.load(Ordering::SeqCst),
		if action == "end" { 2 } else { 3 }
	);
	let pid = fs::read_to_string(workspace.0.join("child"))
		.unwrap()
		.trim()
		.parse()
		.unwrap();
	// Give the OS time to reap the orphan after its process group has exited.
	tokio::time::sleep(Duration::from_millis(100)).await;
	assert_eq!(
		nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
		Err(nix::errno::Errno::ESRCH)
	);
}

/// Check explicit wait, explicit stop and early turn completion through the provider adapter.
#[tokio::test]
async fn notes_reaps_workspace_children_on_all_terminal_paths() {
	for action in ["wait", "stop", "end"] {
		run_turn(action).await;
	}
}
