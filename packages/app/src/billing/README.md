# Metered billing usage

Call `db3_app::billing::Usage::install` from the host's migration step. Read
`db3/billing.json` using `Pricing::parse`. Pass the application's database
and the parsed prices to `Usage::new`.

Await `start(owner, resource, price, at)` when an owned resource begins
running or changes price. Await `stop(owner, resource, at)` to close its
span. Call `record(owner, &entry)` with a `Use` and retain its globally
unique key across retries.

Await `preview(owner, end)` to read an owner's period, lines and total in
minor units. The owner comes from the application's authorization policy.
For independently supplied intervals, use `Pricing::preview` with an explicit
period. [Shared metering contract](../../../../contracts/README.md#preview-metered-usage)

## Collect metered invoices

Call `Invoicing::install` during migration and compose `Invoicing::new`
with `Usage` and the host's `InvoiceProvider`. Use `set_customer` after the
host verifies a provider customer and `history` with the authorized owner.
`invoice_period` saves the month's lines before charging. Keep the payment
object stable across retries and pass authenticated account-scoped results
to `apply_verified_payment`.
[Notes invoice example](../../../../contracts/README.md#collect-metered-invoices)

## Check billing standing and spend

Use `standing` for account display, `has_billing` for card and standing
checks, and `check_spend` for a signed monthly cost change. Apply trusted
spend overrides through `set_spend_limit`. Pass provider-confirmed card
display changes to `save_verified_card` and `remove_verified_card`. Use
`apply_verified_adjustment` for refunds, disputes and fraud warnings.
[Shared billing policy](../../../../contracts/README.md#check-billing-standing-and-spend)

## Open Stripe billing

Create a client with `StripeApi::new(key, None)` and pass it to `Invoicing::new`.
Use `card_setup_url`, `portal_url`, and `invoice_period`. Billing binds the
draft before adding items or requesting payment.
[Shared Stripe contract](../../../../contracts/README.md#open-stripe-billing)

## Buy a credit pack with Stripe

Pass the authorized owner, pack and wallet in `PackCheckoutOptions` to
`pack_checkout_url`. Install both `Invoicing` and `Credits` before handling
the signed callback. Read `credit_purchases` for the owner's purchase history.
[Shared pack contract](../../../../contracts/README.md#buy-a-credit-pack-with-stripe)

## Buy a pack with a saved card

Use `buy_pack` with an authorized `Wallet`, a configured pack and a stable
purchase key. It returns the latest payment status and any hosted payment
page. `credit_purchases` includes pending and declined purchases.
[Shared saved-card contract](../../../../contracts/README.md#buy-a-pack-with-a-saved-card)

## Start a billing plan

Call `set_plan` with a `PlanSelection` for the authorized owner. Set
`bill_from` to defer metering or use `None` to cancel. Read the active
selection with `plan`. For an upfront month, use `plan_checkout_url`.
`with_plan_started` registers an idempotent listener for the committed payment.
[Shared plan contract](../../../../contracts/README.md#start-a-billing-plan)

## Receive signed invoice events

Install `Invoicing` and pass the raw body and signature to `handle_webhook`.
`StripeInvoiceWebhook::new` verifies paid and failed invoice snapshots.
Create `StripeApi::new` with the server API key and pass the client to
`verifier.with_api(api)` for Checkout, saved cards and reversals. The client uses
the framework's existing HTTP transport. Use `replay_webhook` to retry a
saved event without another provider lookup.
[Webhook contract](../../../../contracts/README.md#receive-signed-invoice-events)

## Prepaid wallets

Call `Credits::install` during migration. Compose `Credits::new` with the
database and parsed pricing. Pass an authorized `Wallet` to `grant`,
`balance`, `hold`, `spend` and `settle`. Use `for_cost` for measured minor
units and retain the same globally unique work key for `release` or `refund`.
[Credit contract](../../../../contracts/README.md#spend-ai-credits)

Call `Invoicing::install` during migration and compose `with_billing_accounts`
to apply standing to `can_start` and `spend_for_admission`. The latter accepts
a prior approved receipt. Use `settle` for already dispatched work, including
after an account hold.
[Admission contract](../../../../contracts/README.md#check-the-account-allowance)

Use `set_allowance`, `pause_allowance` and `resume_allowance` for monthly
credits. Pass `None` to `set_allowance` to end refills. Grant issuance and
its period receipt commit under the wallet lock on first access.
[Allowance contract](../../../../contracts/README.md#refill-a-monthly-allowance)

Use `with_pack_payments` and `set_auto_top_up` to refill an opted-in wallet
after a credit operation. Inspect `auto_top_ups` or pass `None` to clear a
selection. A refused operation can report `BillingError::CreditTopUpStarted`.
[Shared top-up contract](../../../../contracts/README.md#refill-a-wallet-automatically)
