# Notifications

`Notification` is an application-owned pure type/channel/scope/key/content policy.
`Notifications` resolves and deduplicates every recipient before any delivery,
accepts the durable inbox channel first, then invokes immediate mail delivery.
A selected channel requires a renderer; renderers run before delivery so missing
content cannot cause an avoidable partial send. Channel values are typed.

`mail_delivery_key(type,key,user)` matches the reference SHA256 JSON-envelope
identity unless a mail renderer supplied its own retry key. A later mail failure
returns accepted inbox/prior-recipient outcomes; explicit retries preserve inbox
acceptance and eligible provider idempotency. There is no cross-channel
transaction, implicit background dispatch or exactly-once delivery promise.

Tests in `notifications/tests/` use real identities/inbox persistence and simulate
only external mail acceptance/refusal. They prove complete audience resolution,
deduplication and stable retry identity after a later channel failure.

## Deliver while a notice is unread

Install `DurableNotifications::install_schema` in application maintenance.
Build `DurableNotifications` from the host's existing `Notifications` service,
the app path, and `DurableNotificationOptions`. Declare
`JobDefinition::new(FOLLOW_UP_JOB, 1)` in maintenance and attach
`service.job()` to the installed runtime. Workers serving `FOLLOW_UP_QUEUE`
need the same channel drivers and access to the same MariaDB database.

```rust
let notifications = Arc::new(DurableNotifications::new(
	Notifications::new(auth, inbox, mail),
	AppPath::new("reports")?,
	DurableNotificationOptions::default(),
)?);
definition.jobs.push(notifications.job());
// After starting the app runtime and constructing its Queue.
let receipts = notifications.send(&queue, &[Recipient::Id(recipient_id)], &report_ready).await?;
```

Implement `subject`, `important` and `hold_until_unread` on an application's
`Notification` alongside its existing renderers. Mail uses the configured
`Mail` transport. Add custom named channels with `ChannelDriver`. App
options, reachability and the recipient's saved preference narrow delivery.
`level` and `set_level` read and write the trusted user's preference.

Each held row and queue job commit together. The worker claims delivery
while the inbox item remains unread and unarchived. `history` reads the
recipient's rows for a given type. Apply a public projection when returning
them from HTTP. `without_content` and `ChannelDriver::stored` govern
history retention. The queue still stores rendered data in its job record.
`prune` expires completed rows. A provider refusal returns held delivery
to the worker's retry path. A process exit during submission can leave
history at `sending`. Check the provider outcome before retrying it.
[Shared Notes notification contract](../../../../contracts/README.md#deliver-while-a-notice-is-unread)

## Record an immediate notification

Use `send_record` with a `ComposedNotification` for a trusted one-off
message. Supply the account, type, channel and rendered message. Omit
`address` to use the driver's route. The service bypasses inbox preferences,
records the attempt before submitting it and returns its history ID and
provider receipt on acceptance. The account's history retains failed
attempts. Repeated submissions create separate audit rows. To recover
a provider receipt, use the same retry identity in the rendered message.
