//! Durable AI ownership, tracking, attention and remote cancellation on real MariaDB.

#[path = "../../testing/mod.rs"]
mod support;
#[path="tool_checkpoint.rs"]
mod tool_checkpoint;

use db3_app::ai::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use support::{with_database, TestResult};

/// Grants one app member access to approved shared conversations.
struct PastReaderFixture(String);

impl ConversationReadPolicy for PastReaderFixture {
	/// Filters each candidate after the framework checks exact family identity.
	fn authorize<'a>(&'a self, reader: &'a ConversationReader, conversation: &'a PastConversation) -> AiFuture<'a, bool> {
		Box::pin(async move { Ok(reader.user_id == "member" && conversation.user.is_none() && conversation.id != self.0) })
	}
}

/// Exercises real no-owner history, metadata filtering, delegated access and text-only paging.
#[tokio::test]
async fn past_conversation_family_requires_exact_membership_and_reader_policy() -> TestResult {
	with_database("ai_past", |database| async move {
		let store = Arc::new(AiStore::new(database));
		store.install().await?;
		let provider = Arc::new(ProviderFixture { calls: Arc::new(AtomicUsize::new(0)), wait: false });
		let ai = Ai::new(AiOptions { providers: vec![provider.clone()], store: Some(store.clone()), ..Default::default() })?;
		let mut ids = Vec::new();
		for (agent, user, metadata) in [
			("Planning", None, serde_json::json!({"project":"shop"})),
			("Review", None, serde_json::json!({"project":"shop","region":null})),
			("Planning", None, serde_json::json!({"project":"shop","region":"west"})),
			("Review", Some("someone"), serde_json::json!({"project":"shop"})),
		] {
			let context = CallContext { user: user.map(str::to_owned), scope: Some("project".into()), ..Default::default() };
			let options = TextGenerationOptions { agent: Some(agent.into()), title: Some("Shared work".into()),
				metadata: metadata.as_object().cloned(), ..Default::default() };
			let result = ai.generate_text_with_options(TextInput::new("Private system prompt.", "Saved question."), context, options).await?;
			ids.push(result.conversation_id.expect("tracked conversation"));
		}
		let family = ConversationFamily { scope: "project".into(), agents: vec!["Planning".into(),"Review".into()],
			metadata: [("project".into(), Some("shop".into())), ("region".into(), None)].into(), ..Default::default() };
		let reader = ConversationReader { user_id: "member".into(), scope_id: Some("project".into()) };
		let policy = PastReaderFixture(ids[1].clone());
		let inputs = PastConversationPage::default();
		let family_list = store.find_past_conversations(&family, &inputs).await?;
		assert_eq!(family_list.len(), 2);
		let allowed = store.list_past_conversations(&reader, &family, &inputs, Some(&policy)).await?;
		assert_eq!(allowed.into_iter().map(|item| item.id).collect::<Vec<_>>(), [ids[0].clone()]);
		assert!(store.list_past_conversations(&reader, &family, &inputs, None).await?.is_empty());
		let wrong = ConversationReader { scope_id: Some("other".into()), ..reader.clone() };
		assert!(store.list_past_conversations(&wrong, &family, &inputs, Some(&policy)).await?.is_empty());
		for id in [&ids[1], &ids[2]] {
			let denied = store.read_past_conversation(&reader, &family, id, &PastTranscriptPage::default(), Some(&policy)).await.unwrap_err();
			assert_eq!(denied.kind, ErrorKind::Ownership);
		}
		let recent = store.read_past_conversation(&reader, &family, &ids[0], &PastTranscriptPage { before: None, limit: Some(1) }, Some(&policy)).await?;
		assert_eq!(recent.messages[0].content, "saved answer");
		assert!(recent.older.is_some());
		let older = store.read_past_conversation(&reader, &family, &ids[0], &PastTranscriptPage { before: recent.older, limit: Some(1) }, Some(&policy)).await?;
		assert_eq!(older.messages[0].content, "Saved question.");
		assert_eq!(older.older, None);
		assert_eq!(provider.calls.load(Ordering::SeqCst), 4);
		let agent = Agent::new(Arc::new(ai), "Planning", "Help with the project", Vec::new(), Default::default())?;
		let allowed = CallContext { user: Some("member".into()), scope: Some("project".into()),
			conversation_metadata: Some([("project".into(), Some("shop".into()))].into()), ..Default::default() };
		let saved = agent.run("Plan the saved project", allowed.clone()).await?;
		let wrong = CallContext { conversation_id: saved.conversation_id,
			conversation_metadata: Some([("project".into(), Some("blog".into()))].into()), ..allowed };
		assert_eq!(agent.run("Different project", wrong).await.unwrap_err().kind, ErrorKind::Ownership);
		assert_eq!(provider.calls.load(Ordering::SeqCst), 5);
		Ok(())
	}).await
}

/// Synthetic external provider with one real counted execution boundary.
struct ProviderFixture {
	calls: Arc<AtomicUsize>,
	wait: bool,
}
impl Provider for ProviderFixture {
	/// Uses an explicit stable synthetic provider identity.
	fn id(&self) -> &str {
		"fixture"
	}
	/// Uses an explicit synthetic model rather than environment configuration.
	fn model(&self) -> &str {
		"fixture-model"
	}
	/// Returns known usage or waits until its caller's cancellation drops the request future.
	fn complete<'a>(
		&'a self,
		_request: &'a ProviderRequest,
		_context: &'a CallContext,
	) -> AiFuture<'a, ProviderResponse> {
		Box::pin(async move {
			self.calls.fetch_add(1, Ordering::SeqCst);
			if self.wait {
				std::future::pending::<()>().await;
			}
			Ok(ProviderResponse {
				hosted_calls:vec![],citations:vec![],file_citations:vec![],text: "saved answer".into(),
				model: "fixture-model".into(),
				tool_calls: vec![],
				usage: TokenUsage {
					input_tokens: Some(10),
					output_tokens: Some(4),
					total_tokens: Some(14),
					..TokenUsage::default()
				},
				provider_response_id: Some("synthetic-response".into()),
			})
		})
	}
}
/// Produces trusted actor/scope metadata independently of untrusted request bodies.
fn context(user: &str) -> CallContext {
	CallContext {
		user: Some(user.into()),
		scope: Some("team-one".into()),
		..CallContext::default()
	}
}

/// External publisher fixture observes committed SQL while deliberately refusing delivery.
struct ChangedFixture {
	database:db3_app::db::Database,
	states:std::sync::Mutex<Vec<String>>,
}
impl AiStoreChanges for ChangedFixture {
	/// Reads through another pooled connection, proving that no uncommitted state escaped acceptance.
	fn changed<'a>(&'a self,id:&'a str)->AiFuture<'a,()> {
		Box::pin(async move {
			let state:Option<String>=sqlx::query_scalar("SELECT status FROM db3_ai_conversations WHERE id=?").bind(id).fetch_optional(self.database.pool()).await.map_err(|_|AiError::new(ErrorKind::Persistence,"fixture SQL failed"))?;
			self.states.lock().unwrap().push(state.unwrap_or_else(||"uncommitted".into()));
			Err(AiError::new(ErrorKind::Unavailable,"external publication unavailable"))
		})
	}
}

/// Publisher failure cannot reject saved history, terminal attention, or an exact read receipt.
#[tokio::test]
async fn conversation_changes_observe_commits_without_changing_durable_success() -> TestResult {
	with_database("ai_changes",|database|async move {
		let observer=Arc::new(ChangedFixture {database:database.clone(),states:std::sync::Mutex::new(vec![])});
		let store=Arc::new(AiStore::new(database).with_changes(observer.clone()));store.install().await?;
		let ai=Arc::new(Ai::new(AiOptions {providers:vec![Arc::new(ProviderFixture{calls:Arc::new(AtomicUsize::new(0)),wait:false})],store:Some(store.clone()),..Default::default()})?);
		let agent=Agent::new(ai,"help","Help",vec![],Default::default())?;
		let result=agent.run("hello",context("alice")).await?;
		let id=result.conversation_id.as_deref().unwrap();
		let conversation=store.conversation(id,&context("alice")).await?;
		assert_eq!(conversation.status,"completed");
		let attention=conversation.attention.unwrap()["id"].as_str().unwrap().to_owned();
		store.mark_read(id,&attention,&context("alice")).await?;
		let states=observer.states.lock().unwrap().clone();
		assert!(states.len()>=4);
		assert_eq!(states.first().map(String::as_str),Some("running"));
		assert_eq!(states.last().map(String::as_str),Some("completed"));
		assert!(!states.contains(&"uncommitted".into()));
		assert_eq!(store.messages(id,&context("alice"),None,100).await?.len(),2);
		Ok(())
	}).await
}

/// Audit lineage cannot be attached to another user, another scope or a nonexistent request.
/// Synthetic provider counts each actual operation independently of admission and bookkeeping.
struct AuxiliaryFixture(Arc<AtomicUsize>);
impl Provider for AuxiliaryFixture {
	/// Declares a local provider fixture with no live account or transport.
	fn id(&self)->&str {"aux-fixture"}
	/// Supplies the selected request model used by this synthetic provider.
	fn model(&self)->&str {"fixture-model"}
	/// Records a real text dispatch so forged auxiliary metadata can be tested independently.
	fn complete<'a>(&'a self,_request:&'a ProviderRequest,_context:&'a CallContext)->AiFuture<'a,ProviderResponse> {
		Box::pin(async move {self.0.fetch_add(1,Ordering::SeqCst);Ok(ProviderResponse{hosted_calls:vec![],citations:vec![],file_citations:vec![],text:"text".into(),model:"fixture-model".into(),tool_calls:vec![],usage:TokenUsage::default(),provider_response_id:None})})
	}
	/// Returns image bytes only after the actual image admission boundary.
	fn image<'a>(&'a self,input:&'a ImageInput,_context:&'a CallContext)->AiFuture<'a,ImageResult> {
		Box::pin(async move {self.0.fetch_add(1,Ordering::SeqCst);Ok(ImageResult{bytes:vec![1,2,3],model:input.model.clone(),output_format:input.output_format.clone(),usage:TokenUsage::default()})})
	}
	/// Returns finite embedding evidence only after the embedding admission boundary.
	fn embedding<'a>(&'a self,_text:&'a str,model:&'a str,_context:&'a CallContext)->AiFuture<'a,EmbeddingResult> {
		Box::pin(async move {self.0.fetch_add(1,Ordering::SeqCst);Ok(EmbeddingResult{vector:vec![1.0,0.0],model:model.into(),usage:TokenUsage::default()})})
	}
}
/// Policy fixture requires a visible durable audit identity before accepting any external call.
struct AuxiliaryPolicy {
	database:db3_app::db::Database,
	deny:std::sync::atomic::AtomicBool,
	observed:std::sync::Mutex<Vec<(String,String,Option<AuxiliaryOperation>)>>,
}
impl ProviderBudget for AuxiliaryPolicy {
	/// Captures only trusted operation metadata and denies before the provider when requested.
	fn reserve<'a>(&'a self,_provider:&'a str,_request:&'a ProviderRequest,context:&'a CallContext)->AiFuture<'a,Option<Arc<dyn BudgetHold>>> {
		Box::pin(async move {
			let id=context.request_id.clone().expect("actual audit identity before policy");
			let root=context.root_request_id.clone().expect("actual root identity before policy");
			let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM db3_ai_requests WHERE id=?").bind(&id).fetch_one(self.database.pool()).await.map_err(|_|AiError::new(ErrorKind::Persistence,"fixture audit read failed"))?;
			assert_eq!(count,1);
			self.observed.lock().unwrap().push((id,root,context.auxiliary.clone()));
			if self.deny.load(Ordering::SeqCst) {return Err(AiError::new(ErrorKind::Quota,"fixture funding exhausted"));}
			Ok(None)
		})
	}
}

/// Stable auxiliary IDs prevent replay, typed settings reach policy, and preflight refusals are not HTTP usage.
#[tokio::test]
async fn auxiliary_admission_is_typed_durable_and_fail_closed_on_repeated_identity()->TestResult {
	with_database("ai_aux_policy",|database|async move {
		let store=Arc::new(AiStore::new(database.clone()));store.install().await?;store.install().await?;
		let calls=Arc::new(AtomicUsize::new(0));
		let policy=Arc::new(AuxiliaryPolicy{database,deny:std::sync::atomic::AtomicBool::new(false),observed:std::sync::Mutex::new(vec![])});
		let ai=Ai::new(AiOptions{providers:vec![Arc::new(AuxiliaryFixture(calls.clone()))],store:Some(store.clone()),budget:Some(policy.clone()),..Default::default()})?;
		let id=ulid::Ulid::new().to_string();let mut image_context=context("alice");image_context.request_id=Some(id.clone());image_context.auxiliary=Some(AuxiliaryOperation::Embedding{model:"forged".into()});
		let input=ImageInput{model:"fixture-image".into(),prompt:"synthetic image".into(),size:Some("1536x1024".into()),quality:Some("high".into()),output_format:"png".into()};
		ai.generate_image(&input,image_context.clone()).await?;
		assert_eq!(store.request(&id,&context("alice")).await?.status,"completed");
		assert_eq!(ai.generate_image(&input,image_context.clone()).await.unwrap_err().kind,ErrorKind::Conflict);
		assert_eq!(calls.load(Ordering::SeqCst),1);
		policy.deny.store(true,Ordering::SeqCst);let denied=ulid::Ulid::new().to_string();image_context.request_id=Some(denied.clone());
		assert_eq!(ai.generate_image(&input,image_context).await.unwrap_err().kind,ErrorKind::Quota);
		assert_eq!(store.request(&denied,&context("alice")).await?.status,"denied");assert_eq!(calls.load(Ordering::SeqCst),1);
		policy.deny.store(false,Ordering::SeqCst);ai.generate_embedding("synthetic text","fixture-embedding",context("alice")).await?;
		let mut forged=context("alice");forged.auxiliary=Some(AuxiliaryOperation::Embedding{model:"forged".into()});ai.generate_text(TextInput::new("","text"),forged).await?;
		let observed=policy.observed.lock().unwrap().clone();assert_eq!(observed.len(),4);assert_eq!(observed[0].0,id);assert_eq!(observed[0].1,id);
		assert_eq!(observed[0].2,Some(AuxiliaryOperation::Image{size:Some("1536x1024".into()),quality:Some("high".into()),output_format:"png".into()}));
		assert_eq!(observed[2].2,Some(AuxiliaryOperation::Embedding{model:"fixture-embedding".into()}));assert_eq!(observed[3].2,None);
		assert_eq!(calls.load(Ordering::SeqCst),3);Ok(())
	}).await
}

/// Audit lineage cannot be attached to another user, another scope or a nonexistent request.
#[tokio::test]
async fn request_lineage_is_owned_before_provider_admission() -> TestResult {
	with_database("ai_lineage", |database| async move {
		let store = Arc::new(AiStore::new(database.clone()));
		store.install().await?;
		let calls = Arc::new(AtomicUsize::new(0));
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: calls.clone(),
				wait: false,
			})],
			store: Some(store.clone()),
			..AiOptions::default()
		})?);
		let own = ai
			.generate_text(TextInput::new("", "owned root"), context("alice"))
			.await?;
		let mut another_actor = context("bob");
		another_actor.parent_request_id = Some(own.request_id.clone());
		let mut another_scope = context("alice");
		another_scope.scope = Some("team-two".into());
		another_scope.root_request_id = Some(own.request_id.clone());
		let mut missing = context("alice");
		missing.parent_request_id = Some(ulid::Ulid::new().to_string());
		for denied in [another_actor.clone(), another_scope, missing] {
			assert_eq!(
				ai.generate_text(TextInput::new("", "rejected"), denied)
					.await
					.unwrap_err()
					.kind,
				ErrorKind::Ownership
			);
		}
		let agent = Agent::new(ai, "help", "Help", vec![], AgentOptions::default())?;
		assert_eq!(
			agent.run("rejected", another_actor).await.unwrap_err().kind,
			ErrorKind::Ownership
		);
		let untrusted_scope = CallContext {
			scope: Some(ulid::Ulid::new().to_string()),
			..Default::default()
		};
		assert_eq!(agent.run("rejected", untrusted_scope).await.unwrap_err().kind, ErrorKind::Ownership);
		assert_eq!(calls.load(Ordering::SeqCst), 1);
		let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM db3_ai_conversations")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(count, 1);
		let history = store.messages(own.conversation_id.as_deref().ok_or("direct conversation missing")?, &context("alice"), None, 10).await?;
		assert_eq!(history.len(), 3);
		Ok(())
	})
	.await
}

/// Real records preserve ownership, root/child audit links and exact attention acknowledgements.
#[tokio::test]
async fn durable_agent_tracks_owned_history_and_attention() -> TestResult {
	with_database("ai_history",|database|async move{
		let store=Arc::new(AiStore::new(database));store.install().await?;let calls=Arc::new(AtomicUsize::new(0));let ai=Arc::new(Ai::new(AiOptions{providers:vec![Arc::new(ProviderFixture{calls:calls.clone(),wait:false})],store:Some(store.clone()),..AiOptions::default()})?);let agent=Agent::new(ai,"help","Help",vec![],AgentOptions::default())?;
		let result=agent.run("hello",context("alice")).await?;let id=result.conversation_id.as_deref().unwrap();let conversation=store.conversation(id,&context("alice")).await?;assert_eq!(conversation.status,"completed");assert!(conversation.active_request.is_none());let messages=store.messages(id,&context("alice"),None,40).await?;assert_eq!(messages.len(),2);assert!(matches!(&messages[0].item,InputItem::Message{role,..}if role=="user"));assert!(matches!(&messages[1].item,InputItem::Message{role,content}if role=="assistant"&&content=="saved answer"));
		assert_eq!(store.conversation(id,&context("bob")).await.unwrap_err().kind,ErrorKind::Ownership);assert_eq!(store.conversation(id,&CallContext::default()).await.unwrap_err().kind,ErrorKind::Ownership);
		let child=store.request(&result.request_id,&context("alice")).await?;let root_id=child.parent_request_id.as_deref().expect("durable root link");let root=store.request(root_id,&context("alice")).await?;assert_eq!(root.status,"completed");assert_eq!(root.response.unwrap().usage.total_tokens,Some(14));assert_eq!(calls.load(Ordering::SeqCst),1);
		let attention=conversation.attention.unwrap();let attention_id=attention["id"].as_str().unwrap();store.mark_read(id,"stale-occurrence",&context("alice")).await?;assert_eq!(store.conversation(id,&context("alice")).await?.attention.unwrap()["readers"],serde_json::json!([]));store.mark_read(id,attention_id,&context("alice")).await?;assert_eq!(store.conversation(id,&context("alice")).await?.attention.unwrap()["readers"],serde_json::json!(["alice"]));Ok(())
	}).await
}

/// A trusted approval is published after commit and repeated IDs keep the original occurrence.
#[tokio::test]
async fn approval_attention_is_scoped_and_idempotent() -> TestResult {
	/// Reads durable state during delivery and deliberately fails the optional transport.
	struct Delivery {
		database: db3_app::db::Database,
		observed: std::sync::Mutex<Vec<String>>,
	}
	impl AttentionDelivery for Delivery {
		/// Records the committed occurrence seen by an independent database query.
		fn deliver(&self, event: AttentionEvent) -> AiFuture<'_, ()> {
			Box::pin(async move {
				let durable: String = sqlx::query_scalar(
					"SELECT attention FROM db3_ai_conversations WHERE id=?",
				)
				.bind(&event.conversation_id).fetch_one(self.database.pool()).await
				.map_err(|_| AiError::new(ErrorKind::Persistence, "fixture SQL failed"))?;
				let payload: serde_json::Value = serde_json::from_str(&durable).unwrap();
				assert_eq!(payload["id"], event.attention.summary.id);
				self.observed.lock().unwrap().push(event.attention.summary.id);
				Err(AiError::new(ErrorKind::Unavailable, "fixture delivery is unavailable"))
			})
		}
	}
	with_database("ai_attention", |database| async move {
		let delivery = Arc::new(Delivery { database: database.clone(), observed: Default::default() });
		let store = Arc::new(AiStore::new(database));
		store.install().await?;
		store.set_attention_delivery(delivery.clone())?;
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: Arc::new(AtomicUsize::new(0)),
				wait: false,
			})],
			store: Some(store.clone()),
			..Default::default()
		})?);
		let agent = Agent::new(ai, "help", "Help", vec![], Default::default())?;
		let actor = context("alice");
		let result = agent.run("Prepare the handoff", actor.clone()).await?;
		let id = result.conversation_id.as_deref().ok_or("missing conversation")?;
		/// Uses equal IDs to exercise the trusted producer's replay path.
		fn approval() -> AttentionRequest {
			AttentionRequest {
				id: "approval-1".into(), kind: AttentionKind::Approval,
				recipients: vec!["alice".into(), "alice".into()],
				urgency: AttentionUrgency::Urgent,
				note: Some("Please approve the handoff.".into()),
			}
		}
		store.request_attention(id, &actor, approval()).await?;
		store.request_attention(id, &actor, approval()).await?;
		assert_eq!(
			store.request_attention(id, &context("bob"), approval()).await.unwrap_err().kind,
			ErrorKind::Ownership,
		);
		store.mark_read(id, "approval-1", &actor).await?;
		let snapshot = store.snapshot("help", id, &actor, ConversationPage::default()).await?;
		assert_eq!(snapshot.attention.unwrap().kind, AttentionKind::Approval);
		let observed = delivery.observed.lock().unwrap();
		assert_eq!(observed.len(), 2);
		assert!(observed[0].ends_with(":completed"));
		assert_eq!(observed[1], "approval-1");
		Ok(())
	}).await
}

/// A remote stop fences and cancels a silent provider, retaining only already committed messages.
#[tokio::test]
async fn remote_stop_cancels_silent_provider_and_keeps_history() -> TestResult {
	with_database("ai_stop", |database| async move {
		let store = Arc::new(AiStore::new(database.clone()));
		store.install().await?;
		let calls = Arc::new(AtomicUsize::new(0));
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: calls.clone(),
				wait: true,
			})],
			store: Some(store.clone()),
			..AiOptions::default()
		})?);
		let agent = Agent::new(ai, "help", "Help", vec![], AgentOptions::default())?;
		let task = tokio::spawn(async move { agent.run("wait", context("alice")).await });
		tokio::time::timeout(Duration::from_secs(3), async {
			while calls.load(Ordering::SeqCst) == 0 {
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		})
		.await?;
		let id: String = sqlx::query_scalar("SELECT id FROM db3_ai_conversations")
			.fetch_one(database.pool())
			.await?;
		store.stop(&id, &context("alice")).await?;
		let result = tokio::time::timeout(Duration::from_secs(7), task).await??;
		assert_eq!(result.unwrap_err().kind, ErrorKind::Cancelled);
		let conversation = store.conversation(&id, &context("alice")).await?;
		assert_eq!(conversation.status, "cancelled");
		assert!(conversation.attention.is_none());
		assert_eq!(
			store
				.messages(&id, &context("alice"), None, 40)
				.await?
				.len(),
			1
		);
		Ok(())
	})
	.await
}

/// Another agent identity cannot reuse an owned conversation even with the correct actor/scope.
#[tokio::test]
async fn conversation_agent_identity_cannot_be_rebound() -> TestResult {
	with_database("ai_identity", |database| async move {
		let store = Arc::new(AiStore::new(database));
		store.install().await?;
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: Arc::new(AtomicUsize::new(0)),
				wait: false,
			})],
			store: Some(store.clone()),
			..AiOptions::default()
		})?);
		let first = Agent::new(ai.clone(), "help", "Help", vec![], AgentOptions::default())?;
		let result = first.run("hello", context("alice")).await?;
		let mut resume = context("alice");
		resume.conversation_id = result.conversation_id;
		let second = Agent::new(ai, "other", "Other", vec![], AgentOptions::default())?;
		assert_eq!(
			second.run("wrong agent", resume).await.unwrap_err().kind,
			ErrorKind::Ownership
		);
		Ok(())
	})
	.await
}

/// Independent service instances coordinate the same provider quota through locked SQL state.
#[tokio::test]
async fn distributed_capacity_serializes_independent_service_instances() -> TestResult {
	with_database("ai_capacity", |database| async move {
		let store = Arc::new(AiStore::new(database.clone()));
		store.install().await?;
		let calls = Arc::new(AtomicUsize::new(0));
		let first = Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: calls.clone(),
				wait: false,
			})],
			store: Some(store.clone()),
			requests_per_minute: Some(1),
			..AiOptions::default()
		})?;
		let second = Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: calls.clone(),
				wait: false,
			})],
			store: Some(Arc::new(AiStore::new(database.clone()))),
			requests_per_minute: Some(1),
			..AiOptions::default()
		})?;
		let (left, right) = tokio::join!(
			first.generate_text(TextInput::new("", "left"), context("alice")),
			second.generate_text(TextInput::new("", "right"), context("alice"))
		);
		assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
		assert_eq!(calls.load(Ordering::SeqCst), 1);
		let error = left.err().or_else(|| right.err()).unwrap();
		assert_eq!(error.kind, ErrorKind::RateLimited);
		let requests: u64 = sqlx::query_scalar("SELECT minute_requests FROM db3_ai_capacity")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(requests, 1);
		Ok(())
	})
	.await
}

/// Actual provider usage reconciles conservative token holds without turning unknown costs into zero.
#[tokio::test]
async fn token_reservations_reconcile_actual_usage_and_cost_summaries() -> TestResult {
	with_database("ai_token_cost", |database| async move {
		let store = Arc::new(AiStore::new(database.clone()));
		store.install().await?;
		let mut limits = std::collections::BTreeMap::new();
		limits.insert(
			"fixture".into(),
			ProviderLimits {
				requests_per_minute: Some(10),
				tokens_per_minute: Some(1000),
				requests_per_day: Some(10),
				..ProviderLimits::default()
			},
		);
		let mut catalog = PricingCatalog::new("fixture-v1", "synthetic integration prices")?;
		catalog.insert(
			"fixture",
			"fixture-model",
			ModelPrice::new(2.0, None, Some(10.0)),
		)?;
		let ai = Arc::new(Ai::new(AiOptions {
			providers: vec![Arc::new(ProviderFixture {
				calls: Arc::new(AtomicUsize::new(0)),
				wait: false,
			})],
			store: Some(store.clone()),
			rate_limits: limits,
			pricing: Some(Arc::new(catalog)),
			..AiOptions::default()
		})?);
		let mut call = context("alice");
		call.estimated_tokens = Some(900);
		let first = ai
			.generate_text(TextInput::new("", "first"), call.clone())
			.await?;
		ai.generate_text(TextInput::new("", "second"), call).await?;
		let tokens: u64 = sqlx::query_scalar("SELECT minute_tokens FROM db3_ai_capacity")
			.fetch_one(database.pool())
			.await?;
		assert_eq!(tokens, 28);
		let summary = store
			.run_cost_summary(&first.request_id, &context("alice"))
			.await?;
		assert_eq!(summary.provider_request_count, 1);
		assert_eq!(summary.total_tokens, Some(14));
		assert_eq!(summary.complete_cost_usd, Some(0.00006));
		assert_eq!(summary.unpriced_request_count, 0);
		assert_eq!(
			store
				.request(&first.request_id, &context("alice"))
				.await?
				.response
				.unwrap()
				.usage
				.cost_source
				.as_deref(),
			Some("catalog:fixture-v1")
		);
		Ok(())
	})
	.await
}
