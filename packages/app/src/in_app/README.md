# Durable in-app inbox

`InApp::new(auth, options)` uses the host's Auth and MariaDB database. Use
`schema_statement()` in new installations and `subject_upgrade_statement()`
in the migration for an existing inbox. `install_schema()` applies both in
order and preserves earlier messages and keys.

## Send from trusted application code

```rust
let receipts = inbox.send(
	std::slice::from_ref(&recipient_id),
	InAppMessage {
		title: "Report ready".into(),
		body: "Open your workspace to review the report.".into(),
		context: Some([("app".into(), "reports".into())].into()),
		presentation: Presentation::Banner,
		..InAppMessage::default()
	},
	SendOptions {
		scope: Scope::account(),
		kind: "report.ready".into(),
		key: Some(report_id.clone()),
		subject: Some(format!("report:{report_id}")),
	},
).await?;
```

Send to up to 100 input IDs. Repeated identities share one receipt in
first-input order. A key identifies one occurrence per recipient, scope and
type. A retry returns the existing ID and preserves its state. A different
message for the same key returns `InAppError::Conflict` and rolls back the
batch. Provide `ScopePolicy` for named scopes to check current access on
receive, read and update. When set, it also governs account scope.

Call `send_in_transaction` to include a batch in an outer transaction.
The service uses a savepoint so a failed batch can roll back while the
caller keeps its own writes. Pass its receipt handle to `publish_committed`
after the outer commit and drop it after rollback. `send` commits and
publishes itself. Provide `InboxChanged` to invalidate the recipient's
authorized socket group when a change commits. A policy that queries
MariaDB needs a connection available while acceptance holds its transaction.

## Read and update the inbox

Run `inbox`, `update`, `read_subject` and `read_all` within the
authenticated request managed by `Auth::run` or `run_with_user`. Choose
the default inbox, the banner view or the unread view in `InboxQuery`.
Each page includes the same scoped unread count. `read_subject` marks
matching items read and `read_all` clears the unread state of unarchived
items within the scope. Trusted jobs can check a receipt with `is_unread`.

Display the plain-text body by default. Sanitize optional `body_html`
with your application's markup policy before rendering it. An item carries
presentation intent and up to eight short context labels. The native
item projection uses epoch milliseconds. Call `Item::to_http_json()`
for the shared HTTP projection with ISO 8601 timestamps.
[Shared inbox contract](../../../../contracts/README.md#read-and-update-the-inbox)
