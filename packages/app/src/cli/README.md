# Command line

`CommandDefinition` and `CommandRegistry` expose the same application service
operations to programmatic callers and terminal adapters. Reusable definitions
scope canonical names and aliases together, and reject collisions atomically.
Detached metadata includes arguments, typed options, aliases and execution kind.
Neither registration, discovery, help nor `list --json` constructs an application.

Long options support strings, finite bounded/integer numbers, booleans and repeated
strings. Both `--name=value` and `--name value` work; `--` preserves following
literal positional values. Unknown switches, duplicates, missing required values,
invalid defaults and extra arguments fail before startup. Explicit repeated values
replace their default array. Help uses the same declarations as validation.

`CommandRegistry::execute` uses an existing caller-owned host and never closes it.
`Cli::new(registry).create_app(factory)` creates a host lazily after validation,
awaits service-owned worker drain after cooperative cancellation, and always closes
its owned host after success, failure or controller panic. Standalone definitions
receive no application handle. `context.prepare_app()` memoizes one optional
operational bootstrap, including failure, per invocation. Maintenance commands need
not activate installed apps. `CommandContext` runs in fresh RequestContext/Auth
scope; a nested command cannot inherit an unrelated HTTP actor.

The adapter returns `CliResult { exit_code, output, errors }`; consuming binaries
own printing and OS signal selection. `run_with_signal` accepts the framework's
cooperative cancellation signal. `Worker`/`Interactive` discovery flags tell
one-shot visual runners to exclude commands requiring a continuing lifecycle.
Built-in metadata includes `list --json` and the interactive `repl` adapter.

`run_terminal` selects an interactive console when `repl` is requested, using
caller-supplied asynchronous input/output streams and one shared app factory.
`run_repl_owned` always closes that host after EOF, `.exit` or stream failure.
A lower-level `ReplSession`/`run_repl` keeps host ownership with its caller.

The JSON console exposes compiled registered operations through `.call command`,
registered model reads through `.query Model [limit]`, persistent JSON values with
`let name = JSON`, dotted binding reads, `.clear`, `.help` and `.exit`. Clearing
restores the initial app/model bindings. Quoted arguments are parsed without a
shell or command substitution.

Notes uses `launch_script_repl` for its JavaScript terminal. The executable
dispatches the internal worker to `ScriptConsole::serve` with its existing
database, registered models and explicit `ScriptMethod` handlers. The host
owns resource cleanup. The evaluator invokes model reads, writes and app
methods over the worker's standard streams.
[Shared scripting contract](../../../../contracts/README.md#explore-the-app-in-the-console)

Tests remain under `cli/tests/` and cover typed flags/aliases, metadata isolation,
pre-startup rejection, preparation, owned cleanup on failures/panics, cooperative
worker drain, nested authentication isolation, persistent console state and stream
lifecycle. Rust binaries compile their factories/registration; TypeScript module
loading and source-generation scripts are outside this runtime interface.
`queue:make-job` creates source before any app is opened. Use
`queue::job_template` for an editor preview and `queue::create_job` for an
exclusive write under the application's `src/jobs` directory.
[Shared generation contract](../../../../contracts/README.md#generate-a-background-job)

`agent_guide::run` manages the framework block in a consuming app's
`AGENTS.md`. Notes exposes it as `db3-agents` before starting the app.
[Shared guidance contract](../../../../contracts/README.md#configure-coding-tools)
