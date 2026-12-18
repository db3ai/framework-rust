# Intercom notifications

Use `db3_app::intercom` from server code. The client uses the framework's
existing HTTP and URL dependencies.

```rust
let client = intercom::Notifications::new(intercom::Options {
	access_token: token,
	admin_id: Some(sender),
	timeout_ms: None,
})?;
let metadata = intercom::Metadata::from_iter([("review_count".into(), 2.into())]);
client.send(&user_id, "note_review_ready", &metadata).await?;
```

`send_message` accepts `Message` with plain text and an optional `Action`.
It returns an `Acceptance` with the provider message ID and requires a teammate
sender ID. `Error::Delivery` exposes the failed operation and HTTP status.
`Notifications::with_extra_ca` adds a trusted PEM root to the fixed API client.
[Shared Intercom contract](../../../../contracts/README.md#send-an-intercom-notification)
