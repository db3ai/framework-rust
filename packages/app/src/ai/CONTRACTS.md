# AI TypeScript contract review

Reviewed source before implementation: `ai/README.md`, `contracts/AI.ts`,
`contracts/Providers.ts`, `contracts/AIProviderBudget.ts`, `contracts/RateLimits.ts`,
`contracts/AgentProtocol.ts`, `AIProviders.ts`, `AIFailover.ts`,
`AIProviderTransport.ts`, `ProviderSseObserver.ts`, `providerBudgetFetch.ts`,
and the provider budget, transport, failure-isolation tests.

The service owns provider execution, capacity, request tracking and agent protocol.
Applications own prompts, tools, authorization, destinations and commercial policy.
Provider IDs are persisted stable identifiers. Supported TypeScript connections
are OpenAI-compatible OpenAI/OpenRouter/Groq/xAI/DeepSeek; native Anthropic is not
an existing contract and should not displace compatibility work.

## Required boundaries

- Immutable provider configuration and an ordered, per-operation fallback chain.
- Responses and chat-completions wire adapters, locally validated JSON schemas,
  finite embedding vectors and generated-image bytes.
- Request-owned cancellation/deadlines; bounded provider concurrency and rate
  capacity. No persistent account outage switch or implicit sibling cancellation.
- Typed quota, throttling, availability, request, malformed-output and cancellation
  errors. Authentication/input failures are terminal; transient failures and quota
  may select another provider before output. Never replay after emitted output.
- Every external HTTP attempt obtains its own allowance/budget hold. Settlement
  records observed usage or uncertainty and never turns paid output into a retry.
- Agents expose application tools with declared JSON parameter schemas, cooperative
  cancellation, bounded result bytes, bounded turns (eight by default), usage and
  typed progress/text/completion events. Completed tools are not rerun during an
  in-process model retry.
- SSE framing supports fragmented UTF-8, LF/CR/CRLF, multiline data, bounded event
  storage and explicit terminal completion plus clean EOF; truncated output fails.
- Optional durable request/conversation models preserve actor/scope ownership,
  parentage, outcomes and unknown costs as unknown. Queued conversation admission,
  idempotency, FIFO followups, writer fencing, settlement-only retry, attention/read
  receipts, native compaction and browser reconciliation are separate required
  TypeScript contracts, not satisfied by an in-memory agent loop.

## Verification plan

Real framework services and owned synthetic localhost HTTP endpoints test request
construction, response parsing, embeddings, schema validation, tool continuation,
stream fragments, cancellation, bounded retries, fallback, quota isolation and
bookkeeping failures. Tests never consume a live provider key or perform paid work.
Durable contracts require disposable MariaDB integration tests before claiming
parity. README maintains implemented and remaining items explicitly.

## Version 1 agent files

The pinned `defined/AgentDefinition.ts`, `FileAgentDefinitionStore.ts` and
`DefinedAgent.ts` specify the two-file format, context rendering and tool
binding. Rust reads regular files through the app's agent directory capability
and hashes the original UTF-8 bytes. Bind trusted context and registered tools
to an ordinary `Agent`, then use the existing provider and durable store.
The Responses adapter sends `reasoning.effort` and Chat Completions sends
`reasoning_effort` when the definition selects an effort.
`FileAgentStore::write` and `remove` check the expected revision under the
shared edit guard. `recover` restores an interrupted edit under exclusive
workspace ownership. The cross-edition test replaces the same agent files in
turn from TypeScript, Go and Rust.

## Reviewed vision and usage extension

The source `InputItem` / `agentToolOutputWithModelAttachments` boundary separates
ordinary durable tool JSON from model-only raster bytes. `Tool::model_attachments`
rehydrates authorized managed media from each saved result on the next model turn,
including after a worker resumes. Capture or other paid tool effects are not
rerun to reconstruct an attachment. Untrusted URLs in tool JSON never cause an
implicit network image fetch.

`InputItem::Image` carries the stable source tool call identity and a typed
`ModelImage`. Its private shared bytes are skipped by Serde and Debug. Audit JSON
retains only MIME, detail, digest and byte count; deserializing that metadata does
not produce replayable image data. Applications own tenant authorization, raster
decode/pixel limits and managed storage. The framework requires supported raster
signatures, at most8MiB per image,8images and16MiB decoded bytes in one provider
request, before audit/policy/provider admission. Responses and chat-completions
adapters emit actual base64 image content only at their final HTTP boundary.

`CallContext::usage` holds the trusted application `UsageCharge` contract
(`bucket`, `credits`, optional stable idempotency key). It is separate from actual
provider cost and capacity. Failed HTTP responses may report measured usage;
`AiError::usage` preserves that normalized private value without exposing usage
or raw vendor bodies in browser errors. Settlement must inspect that usage before
assuming a rejected HTTP response consumed no billable work.

`AgentCredits::with_starts_without_credits` admits a trusted cleanup run with
an unfunded wallet. This skips the built-in provider hold. Direct and queued
settlement both use the saved request tree and its original billing receipt.

`AiOptions::allowance` checks trusted actor, scope and usage before provider
dispatch. One agent execution keeps its approval for later tool turns on the
same route. Provider switches and replacement deliveries evaluate policy again.

## Agent commands and worker interruption

Reviewed TypeScript `5e2318d` in `ai/coding/codingCommands.ts`, `Agent.ts`,
`AgentConversations.ts` and `AgentStreaming.test.ts`. The shell result echoes
the requested maximum exactly when present, while local policy bounds both
streams. A check-in hands a running command back to the same turn, skips the
rest of the batch and allows incremental wait or stop. Closing the turn
cancels outstanding work. Recovery never repeats a shell side effect.

An authorized interrupt requires unread steering for the active writer.
It preserves saved work and promotes unread input for the next turn.
It is distinct from stopping all work in the conversation. A stale worker
must not commit over its replacement or retry the interrupted provider call.

Reviewed TypeScript agentFiles.documentImageParts. A successfully resolved Word
file can be followed by labelled private pictures and a skipped list. Hydration
must respect request image budgets, provider account isolation and the original
file's authorization. The saved conversation keeps only the parent ID.
