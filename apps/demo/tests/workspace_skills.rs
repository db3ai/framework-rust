//! Runs the framework workspace contract through the public SDK linked by Notes.
#![cfg(unix)]

use db3_app::ai::{
	AgentSkill, AiError, AiFuture, ErrorKind, SkillCommandResult, SkillWorkspace, install_skills,
	recover_skills_installation, workspace_skills,
};

#[path = "../../../packages/app/src/ai/tests/workspace_skills.rs"]
mod workspace_skills_contract;
