# Remaining database contracts reviewed before implementation

Reference: TypeScript Database.transaction, ActiveRecord.save/delete/restore,
ActiveQueryBuilder scopes/forUpdate and row-locking tests; migration collector,
differ/rendering contracts and durable migration-manager behavior. Existing
Rust immutable migration assets/plans/ledger are preserved.

Transactions form one real connection boundary. Every participating record/query
must retain that connection until explicit commit or rollback; query locks end
with that transaction. A failed callback rolls back before returning, including
cleanup on panic/cancellation. Rust uses explicit scoped handles rather than
ambient global task state: `Database::begin`, `Database::transaction`,
`TransactionScope`, `Model::create_in/query_in`. Scopes fail closed after their
owner ends; they never fall back to an unrelated pooled connection. Savepoints
isolate failed per-record insertion/hydration inside a broader transaction.
Nested transaction/savepoint handles are explicit and parent/child admission
must not silently interleave incompatible savepoint lifetimes. In-memory record
snapshots are transaction-scoped; reload after completion rather than claiming
arbitrary custom private field state can be reconstructed after rollback.

Soft deletion is opt-in model metadata naming a nullable timestamp field.
Ordinary queries exclude deleted rows; with/only/without-trashed scopes also
apply to bulk writes. Record and query delete soft-mark; forceDelete removes;
restore clears the marker. Serializer references inherit the model's current
query scope. Relations explicitly included in a query must preserve projection,
selection and transaction ownership. Existing request-derived validation rules
and RequestPolicy remain intact.

Rollback executes only an immutable, authored latest down asset, with explicit
destructive policy, quiescent runtime admission, no outstanding app work and
owner/dependency checks. It retains the checksum/history row. Reverse execution
is durably marked before DDL; failed/uncertain reverse work requires explicit
inspected repair. Uninstall still retains data and never implicitly rolls back.

Schema automation is a deterministic reviewable plan, not a request-time DDL
mutation. Model/column/index/FK snapshots produce safe additive SQL and blocked
unsafe/destructive changes. Required adds without safe defaults, type/nullability
changes and ambiguous existing-data FK/unique changes remain blocked. Explicit
policy can promote supported destructive removals. Generated MariaDB DDL has no
invented automatic down migration. Live execution remains the reviewed app
migration installer under maintenance locking.

All new tests belong to db/tests, db/migrations/tests or
apps/installation/tests. Integration uses disposable schemas and independent
connections to prove actual lock release/atomicity rather than timer assumptions.
