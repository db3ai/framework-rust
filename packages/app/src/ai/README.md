# AI service

AI is implemented through provider-independent requests, real OpenAI-compatible
HTTP adapters, application tools and optional durable MariaDB state. Tests use
synthetic external providers and owned localhost HTTP servers; no live API key
or paid operation is used by the test suite or the default demo.

```rust
let provider = HttpProvider::new(
	"openai",
	std::env::var("OPENAI_MODEL")?,
	"https://api.openai.com/v1",
	std::env::var("OPENAI_API_KEY")?,
	ApiStyle::Responses,
)?;
let ai = Ai::new(AiOptions {
	providers: vec![Arc::new(provider)],
	store: Some(Arc::new(AiStore::new(database.clone()))),
	..AiOptions::default()
})?;
```

`AiStore::install()` runs only during explicit maintenance/bootstrap. Runtime
calls never install SQL. The host can share this configured service through its
normal provided-service API. A configured model is required; no model name or
credential is guessed in the service.

## Provider calls

`generate_text`, `generate_structured`, `generate_embedding` and `generate_image`
share allowance, budget, capacity, deadline, cancellation and audit boundaries.
Structured output is validated against the local JSON schema. Embeddings reject
empty, nonnumeric or nonfinite vectors. Images return decoded bytes and leave
storage destinations to the application.

`HttpProvider` supports Responses and Chat Completions. OpenAI and OpenRouter
accept direct text and structured requests. Groq, xAI and DeepSeek are
available for ordinary agent turns. An explicitly configured custom adapter
can still use Chat Completions for direct text and structured output.
Ordered fallback uses each provider's
configured model. Request-specific OpenAI model overrides apply to the
OpenAI entry. Authentication and request errors remain terminal. Transient
retries are bounded, opt-in and request-local. Once an agent accepts a
provider response, it keeps that account for subsequent tool turns.
[Shared provider failover contract](../../../../contracts/README.md#configure-ai-provider-failover)

Choose the app's default provider order with `AiOptions.provider_selection`.
Use `CallContext.provider_selection` for an individual request,
`TextGenerationOptions.providers` for direct generation, or
`Agent::with_providers` for an agent. Each ordered choice can pin its model.
`HttpProvider::named` can register an account without a default model for
features that supply a pin. `provider_targets_for` resolves the effective
account names and models without making provider requests.
[Shared provider selection contract](../../../../contracts/README.md#select-providers-for-a-call-or-agent)

For an HTTPS provider signed by a private CA, pass its PEM bundle to
`HttpProvider::with_additional_ca_bundle`. The client verifies the server's
certificate and hostname against its default roots and the supplied roots.
Notes reads this bundle from `DB3_AI_CA_FILE` in live mode.
[Shared provider credentials contract](../../../../contracts/README.md#add-your-own-ai-key)

Streaming accepts fragmented UTF-8 with CR, LF, CRLF and multiline SSE data.
Events are bounded to1 MiB and complete streams to32 MiB. Completion requires an
explicit terminal event and clean EOF. Once text has escaped an attempt, retry
and failover are vetoed; queued delivery treats that failure as terminal.
Chat streams request a usage frame for accounting, including when a context
observer enables streaming. That frame carries token usage and xAI's reported
billed cost when available.

### Reserve provider budget

Attach `HttpProviderBudget` to an account with
`HttpProvider::with_provider_budget`. The policy receives the actual outbound
JSON, provider and model, endpoint pathname and the trusted `CallContext`.
A hold can replace the JSON object and shorten the request deadline. The
configured endpoint and credential stay attached to the connection. Document
uploads use their own multipart path.

The hold settles once with the HTTP status, decoded JSON or terminal stream
evidence. Cancellation after dispatch and streams that end before a terminal
event can produce uncertain outcomes. A failed or slow settlement emits a
safe deferred notice and preserves paid provider output. Own the hold and
reconciliation in application storage. `AiOptions.budget` remains available
for policies based on normalized attempts, including custom provider adapters.
[Shared provider budget contract](../../../../contracts/README.md#reserve-provider-budget)

### Track direct AI conversations

On a service with an `AiStore`, `generate_text` and `generate_structured`
save the current instructions and prompt before provider dispatch. They
retain reported usage and append the assistant text when the provider
completes. Pass a trusted `CallContext` with actor, scope and optional
`conversation_id` or parent request ID. The provider receives only this
call's input. The stored conversation groups its audits and messages.

The corresponding `*_with_options` methods accept `TextGenerationOptions`
for a feature name, title, metadata, processing tier or tracking opt-out.
Without a store or when opting out, the runtime can still use a transient
request identity for provider events. Expose a saved receipt only for a
tracked call. The Notes API projects null request and conversation IDs
when the caller opts out.
[Shared direct generation contract](../../../../contracts/README.md#track-direct-ai-conversations)

### Retain an embedding or store a generated image

Call `Ai::generate_embedding_with_options` with `EmbeddingOptions { retain_result: true }`
on an AI service with an `AiStore` to save the vector with its provider request.
Pass the returned request ID, exact text, requested model and trusted actor and
scope to `AiStore::retained_embedding` for recovery. The default audit saves
vector dimensions. Application policy chooses which inputs to retain.

`Ai::generate_image_with_storage` accepts a `GeneratedImageStore`. The app
receives the request ID and verified image bytes, saves the image and returns
its own storage reference for the request audit. Generate through
`Ai::generate_image` when the caller needs just the bytes.
[Shared Notes generation contract](../../../../contracts/README.md#generate-embeddings-and-illustrations)

### Prepare embedding passages

`chunk_embedding_text` keeps a fitting document whole and splits larger
documents at natural boundaries. Each passage includes a bounded context
prefix, the active heading, exact source text with UTF-16 offsets, and the
token count of its complete provider input. Rust uses the pinned edition
vocabulary and ECMAScript character classes with its existing BPE engine.
[Shared passage contract](../../../../contracts/README.md#prepare-embedding-passages)

### Provider inactivity

`HttpProvider::with_inactivity_timeout` limits the wait for headers and each
body chunk. The default is four minutes. Set `CallContext::deadline` or
`AiOptions::timeout` for an overall cap. Custom providers use a bounded
default operation timeout.

## Capacity and prices

`AiOptions.rate_limits` configures per-provider RPM, TPM and daily request limits,
with optional shared model groups. These require an AI store. Independent service
instances reserve under SQL row locks using database time, then release the
connection before external IO. Credential/endpoint/model identities separate
capacity. Actual usage reconciles conservative token estimates; unknown or
interrupted usage retains its reservation until the window resets. Reservations
are idempotently finalized. `requests_per_minute` automatically becomes durable
when a store is configured; without one it is explicitly process-local.

The default capacity estimate is serialized request bytes plus the output cap,
not a claimed tokenizer measurement. Trusted code may supply exact estimated
capacity in `CallContext.estimated_tokens`. Estimates never become billed usage.
Provider response-header adaptation and project-level/token-reset heuristics from
the TypeScript limiter remain a separate parity item.

`PricingCatalog` requires an explicit source and version. No current price table
is hardcoded. Configured rates support cache reads/writes, processing tiers,
long context, image modalities and hosted tools. Unsupported dimensions retain
unknown complete cost. OpenRouter/xAI authoritative reported costs take priority.
Every real provider attempt is audited separately from aggregate logical turns.
`AiStore::run_cost_summary` avoids counting aggregate parents twice and exposes
known subtotal, nullable complete cost and the number of unpriced attempts.
Stored historical costs are not recalculated when configuration changes.

## Agents and conversations

`AiStore::list_past_conversations` searches a `ConversationFamily` after checking
the reader and app policy. Select the scope, optional owner, agent names and
metadata. `read_past_conversation` applies the same policy and pages saved user
and assistant text. Trusted agent code can use `find_past_conversations` after
establishing the family's access. [Shared history contract](../../../../contracts/README.md#search-saved-ai-conversations)

`Agent` accepts immutable instructions and registered `Tool` objects. Tools expose
JSON parameter schemas and execute with trusted actor/scope/root identity,
cooperative cancellation and typed progress events. The default ceiling is eight
model turns,32 calls per turn, four concurrent tools and128 KiB per tool result.
Tool completions are saved as they finish rather than waiting for a batch.

### Coding agents

Register `CodingFileEditor::new` with the authorized disk and `CodingShell::new`
with the app's isolated runner. Add `CodingPlan` for visible steps. Calls
retain their identity and result on resume.
With `image-processing`, `CodingImageViewer::new` takes an authorized
`CodingImageReader`. Responses receives the current preview while the
checkpoint stores its path and dimensions.

### Hosted file search

Pass `HostedTool::FileSearch` to `Agent::with_hosted_tools` after authorizing
the vector stores for the acting user. The Responses connection accepts
result limits, metadata filters and ranking options. Source annotations and
terminal receipts survive queued recovery on the original OpenAI account.
[Shared file search contract](../../../../contracts/README.md#search-a-reference-file-collection)

### Agent skills

Select guides with `built_in_skills` or construct an app-owned guide with
`skill_from_files`. Merge framework, organization and app lists with
`merge_skills` in that order, then call `Agent::with_skills`.
The model reads the selected `SKILL.md` and reference files through
`skill_open`. Each read resolves an entry of the selected catalogue.
[Shared skill contract](../../../../contracts/README.md#use-agent-skills)

### Files and other tool attachments

Tools may implement `model_attachments` to load authorized managed images from
their saved JSON result. The executor rebuilds those ephemeral attachments on
every model turn, including recovery; capture and publication effects are not
repeated. `ModelImage` holds supported raster bytes in shared memory with explicit
MIME/detail/digest. Serde and Debug exclude private bytes, so conversation history
and request audit cannot accidentally store base64 images. A deserialized audit
descriptor requires its application's managed-media loader before it is usable.
Direct provider requests accept at most16 images and40,000,000 decoded image
bytes, with an8MiB per-image ceiling. Agent tool history retains a smaller rolling
maximum of8 images/16MiB across previous tool results. Applications decode images and enforce
pixel and tenant limits. HTTP adapters send real Responses `input_image` or chat
`image_url` content; ordinary JSON URLs are never fetched implicitly.

Install `Agent::with_user_files` to resolve authorized managed IDs into
`UserAttachment::Image` or `UserAttachment::Document`. A document source
checks the current file scope and uses the selected Responses account to
look up its stored upload receipt. If needed, `DocumentUploader` streams
the bytes and returns an ID for that account. The model request receives
the ID, and the durable conversation keeps its application-managed file ID.
Document requests use one eligible Responses connection with retries on
that account.
[Shared document request](../../../../contracts/README.md#attach-a-document-to-an-ai-turn)

Attach an `AttachedRowsReader` with `Agent::with_attached_rows` to offer
`read_attached_rows` when the conversation has managed file references.
The tool only passes IDs accepted in that conversation to the app's reader.
Recheck the actor and resource binding in the reader before opening media.
[Shared spreadsheet tool](../../../../contracts/README.md#read-spreadsheet-rows-in-an-ai-turn)

`HostedTool::WebSearch` is a separate typed provider capability with bounded
context size and at most eight calls; a function whose name contains `web_search`
does not acquire it. The Responses adapter translates the actual hosted tool,
retains real `HostedToolCall` observations and URL citations, and rejects this
capability before HTTP when the selected adapter cannot support it. Failed hosted
invocations remain potentially billable; missing token usage is never an invented
zero cost. Canonical provider messages retain stable request/item identity across
recovery. Ordinary assistant messages keep their original representation; actual
citations use attributed messages with validated UTF16 ranges.

Source optional function schemas are normalized to strict provider schemas without
changing their runtime contract: optional nonnullable fields become required/null
on the wire, and only those synthetic null sentinels become omissions before
execution or recovery. Declared nullable values remain explicit null. Original
argument validation still runs locally and original schemas remain unchanged.

Concurrent tools keep progressing while their ordered canonical checkpoint waits
for a row held by another tool. One bounded checkpoint queue preserves completion
order and incremental history; it does not spawn detached tool tasks. Dependency
waits let the bounded sibling calls finish their independent admissions before the
parent defers, leaving waiting calls unresolved. Recovery inspects every pending
sibling before deferring again. Cancellation/timeouts drop unfinished tool futures
before flushing completed results. Several admitted image children can therefore
run concurrently while the parent releases its worker slot.

`CallContext.usage` is an application-owned fixed credit charge. Provider usage
and billed cost remain measured separately. `AiError.usage` privately retains
reported usage from failed HTTP payloads so accounting does not infer zero spend
from HTTP status alone.

A durable run verifies user/scope/agent identity before reading history. Each
writer has a generation fence checked at every saved output boundary and every
five seconds during silent waits. Stop fences the current writer and cancels
pending followups. Public read methods require trusted actor identity; knowing a
conversation ID grants no access. This initial policy is exact-owner matching;
application-defined multi-reader projection policies are still pending.

Queued runs use the normal app-owned `JobDefinition` and queue dispatch API:
register each agent in `QueuedAgentRegistry`, contribute its `job_definition`,
then construct `QueuedAgents` after runtime admission. API and worker bootstrap
register the same agent names and compatible application code.

Admission persists the user message/root before queue dispatch and returns the
opaque driver receipt. Actor/scope/agent-scoped submission keys deduplicate exact
input and retain receipts after completion; changed input conflicts. Followers
join FIFO, defer without spending attempts and never enter the current turn's
prompt. Saved current-run tools survive history limits and queue retries.
Interrupted tools call `Tool::recover` for application-owned durable checkpoints;
the default reports interruption and never replays external effects.

Provider final output is persisted before `QueuedRunHooks::settle`. Settlement
retries reuse that output and never call the model again. Exhausted settlement
retains the result as blocked for explicit application reconciliation. Queue
claims and AI writer generations fence stale attempts. SQL/queue dispatch is not
an atomic outbox: a process crash before confirmed dispatch can leave an admission
without a receipt, matching the explicitly documented TypeScript boundary.

Attach `QueuedCredits` to the same registry in the API and worker to check
spendable credit for new submissions and settle a finalized run. Select its
wallet from the trusted agent, actor and scope. Set `with_max_per_run` to lower
the provider's token ceiling to fit the run limit. An explicit HTTP budget
overrides the wallet's provider holds. Accounting retries reuse saved output
and the `ai-run:<request-id>` receipt.
Failed and cancelled deliveries keep their saved outcome during debit retries.
The queue's existing expired-delivery handler settles the same receipt.
Attach the same `AgentCredits` with `Agent::with_credits` for foreground
runs. `AgentResult::credit_cost` reports the debit after the result commits.
[Direct credit contract](../../../../contracts/README.md#charge-a-direct-agent-run)

`QueuedAgents::steer` accepts text for the running conversation under its
owner/scope check and writer lock. A retry of the same key preserves its first
input. Guidance read before a model call joins the saved current-run items.
Completing a run with unread guidance inserts the new queued roots and their
jobs atomically. Use the queue in the same database as the AI store and bind
the service in each execution host so it can complete the handoff.

The replacement restores queued agent checkpoints after a lease expires,
including when the abandoned claim used its last ordinary try. It loads
finalized provider output for a settlement-only continuation. For a legacy
delivery or a delivery configured to end on final expiry, recovery records
the abandoned run and queues unread guidance behind earlier questions in the
same transaction. Finalized output then remains available in a blocked run.
The run state, canonical history and agent checkpoints use both the
conversation generation and the queue lease to reject a stale writer.
[Queue recovery](../queue/README.md#outcomes-timeouts-and-panic-handling)

### Compact a long AI conversation

Set a nonzero token threshold with `Agent::with_compaction_threshold`, or
use `HttpProvider::with_compaction_threshold` for the connection's agents.
Use a Responses model that supports server-side compaction. The continuation
keeps the encrypted item, ordered provider outputs and completed tool results.
The assistant transcript stays readable. Saved checkpoints use an account and
model binding, and a new connection can replay the ordinary transcript.
[OpenAI server-side compaction](https://developers.openai.com/api/docs/guides/compaction#server-side-compaction)

Set `HttpProvider::with_context_window(model, tokens)` to supply a known
capacity. `AiStore::conversation` returns the last model call's context state
to the authorized actor and scope. A `CallContext` event sink receives
`AiEvent::ContextChanged` after the store checks its writer and queue lease.
Use the same snapshot after a reconnect. The run usage summary provides
the separate cumulative counts.

`AiError::is_context_limit_exceeded` identifies a refusal that ends an agent
delivery. An app can offer a deliberate new turn on the same conversation.
The stored error code is available to the app's authorized run projection.

### Notify the user about a conversation

Apply `AiStore::install` before starting either role. Register an
`AttentionDelivery` with `AiStore::set_attention_delivery` to receive
committed occurrences. Resolve the audience and destination in that callback
and pass a `ConversationAttentionNotification` to the notification service.
The model's `notify_user` tool saves a note and urgency under the current
writer fence. It cannot supply a destination or recipient.

Use `AiStore::request_attention` for a trusted approval or input request.
Supply the owner's `CallContext`, a stable occurrence ID and the authorized
recipient IDs. A duplicate keeps the original occurrence. An authorized
snapshot exposes its kind, urgency and note. Read receipts and cancellation
leave prior attention intact. The application decides how to approve or
resume the work.

## Run commands with a coding agent

Register `CodingShell` only on agents allowed to run commands. An agent that
reviews security can use read-only inspection tools without inheriting a shell.
The caller supplies a `CodingCommandRunner` that checks the workspace and
command policy. Notes enables its runner only when the operator provides an
absolute `DB3_NOTES_SHELL_RUNNER` path. That program receives one argument.
It must enforce isolation, resource limits and allowed operations.

```rust
let shell = CodingShell::new(runner, CodingShellOptions::default())?
	.with_check_in(std::time::Duration::from_secs(30));
let agent = Agent::new(ai, "coder", instructions, vec![std::sync::Arc::new(shell)], AgentOptions::default())?;
```

A command defaults to ten minutes and is capped at thirty minutes by default.
The call deadline can shorten either limit. Each stream keeps at most 20,000
UTF-16 units of command text by default, plus the omission marker. A smaller
requested limit applies to both streams. The Responses receipt echoes the
requested `max_output_length` exactly and omits it when absent.

After a check-in, the shell reports the command number, elapsed time and
remaining unstarted commands. The provider can issue the following tool call.

```json
{"id":1,"action":"wait","seconds":60}
```

`running_command` accepts `wait` for 5–300 seconds or `stop` for one command.
The wait window never extends the command deadline. The model receives only
new output. Runners can implement `run_with_output` and call `CommandOutput::write`
with decoded chunks. The default runner supplies output on completion.
Handles are local to the current turn, with up to 32 outstanding handles.
Turn exit, retry and cancellation end their tasks. The Notes gateway kills its
Unix process group. Other runners must clean up their own child processes.

## Interrupt a turn for a waiting message

Use an authorized actor and scope from the application. Offer **Send now**
only after accepting guidance. An ordinary stop also cancels queued follow-ups.

```rust
let accepted = queued.steer("help", "Use the blue logo", context.clone(), key).await?;
if accepted.accepted {
	let receipt = store.interrupt(conversation_id, &context).await?;
	if receipt.interrupted {
		println!("Interrupted {:?}", receipt.request_id);
	}
}
```

The `context` includes `conversation_id`. A true receipt identifies the
interrupted request. Idle, already-read and provider-finalized turns return
false. One SQL transaction queues unread messages with their files, closes the
old request with `agent_interrupted` and revokes its writer fence. An enqueue
failure rolls the transaction back. The old provider cannot commit a late reply.
Workers sharing the store wake on the committed interrupt. Other processes
observe the fence on their existing five-second ownership check.

In a `QueuedAttemptScope`, `QueuedAgentEvent::Steered` reports guidance
read by this turn. Implement `followups` for messages passed to successor jobs.
Use the submission key for idempotent application effects. The SQL receipt
remains authoritative if an observer is unavailable.

## Include pictures from Word files

With the `document-images` feature, a scoped `DocumentSource::pictures` can
call `Media::document_images`, render each private picture and return
`DocumentPictures`. See the [Notes resolver](../../../../apps/demo/src/note_files.rs).
The Responses adapter adds placement text and images only after the receiving
account accepts the parent file. It preserves the existing request limit of
16 images and 40,000,000 bytes, including standalone pictures. The media
extractor admits up to 20 pictures, so surplus entries can be reported as
skipped. A failed picture extraction leaves the document usable.

## Coordinate provider capacity

Initialize the AI schema with `AiStore::install`. Share the MariaDB database
and a stable account scope across web and workers. Enable observation on the
compatible HTTP adapter with
`provider.with_rate_limiter(ProviderRateLimiter::new(database, "primary-models")?)`.

The limiter uses separate buckets for text, embeddings and image generation.
Within each, it tracks requests, tokens and project tokens for the selected
model. Active reservations expire after ten minutes if a process disappears.
Normal execution settles the reservation when response headers arrive. The
queued agent defers without consuming an ordinary attempt when the adapter
returns a local capacity delay. OpenAI image defaults supply missing quota
fields for the GPT Image 2 and GPT Image 2.5 Flare families. Tracked provider
requests keep the actual response quota headers and parsed reset times in
`db3_ai_requests.rate_limit_snapshot`. Use `AiOptions::rate_limits` to add
quotas from explicit application configuration.
[Shared Notes provider-capacity test](../../../../contracts/README.md#coordinate-provider-capacity)

## Remaining TypeScript leaves

Remaining work includes the computer-use SDK adapter and broader browser and
application projections. Native hosted-tool execution
uses provider-owned calls and configured cost metadata. Budget hooks currently
adjust text output caps and deadlines.

Contracts were reviewed first in `CONTRACTS.md`. Unit tests are under `ai/tests/`;
real disposable MariaDB targets are `ai_runtime` and `ai_queued` in the same folder.
