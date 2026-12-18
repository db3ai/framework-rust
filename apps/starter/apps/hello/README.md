# Hello feature app

This independent Cargo crate contributes the Hello app and its Reports child via
`definition()`. The host consumes only the public app contract. An external
dependency can expose the same function. The example ships with the starter.

Both scopes reuse `GreetingService`. Calls through HTTP and commands share the
same service inside an app; the child keeps separate state. Framework database
connections, auth and process lifetime remain host-owned.

The example contributes an owned model, immutable SQL asset, a versioned refresh
handler and an hourly schedule. The handler uses the same app-scoped greeting
service. Boot never executes migrations; scheduler startup is an explicit mode.
There is no authored down migration: uninstall must retain this table, and an
explicit rollback plan will be refused. Backend-only apps such as this one do not
need a client entry. Vue apps add client metadata and build assets separately.

From the workspace root:

```sh
cargo run -p db3-starter-rust -- commands
# Supply a development DATABASE_URL, then explicitly initialize and install.
cargo run -p db3-starter-rust -- apps:init
cargo run -p db3-starter-rust -- apps:install hello
cargo run -p db3-starter-rust -- apps:install hello/reports
cargo run -p db3-starter-rust -- hello:greet Steve
cargo run -p db3-starter-rust -- queue:dispatch hello.refresh '{"name":"Steve"}'
cargo run -p db3-starter-rust -- queue:once
cargo run -p db3-starter-rust -- serve-all 16
curl http://127.0.0.1:3001/hello/greeting/show
curl http://127.0.0.1:3001/hello/reports/greeting/show
```

`cargo test -p db3-example-hello` exercises the actual public framework exports,
command and HTTP dispatch, model ownership and parent/child service isolation.

`queue:work 16` runs bounded async workers without web or scheduling; `work 16`
adds scheduling. All modes use the same app definitions. Stop every runtime before
uninstalling, then remove `hello/reports` before `hello`. Tables and history remain.
