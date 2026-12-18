# CLI contract review

Reviewed TypeScript Cli, parseCommandArguments, command/option/context/config
contracts, runRepl, README and Cli/Repl/discovery tests before implementation.

- Definition/discovery/help must not create an app, open DB, or operationally boot
  installed apps. Aliases reference one canonical handler and collide atomically.
- Validate positional arity, declared long options, repeated-string policy, types,
  numeric bounds/defaults and required values before startup. Preserve literal
  positional tokens after `--`, and '=' characters inside option values.
- App factories and operational preparation are lazy and shared once per invocation.
  Services own worker drain; cancellation does not abruptly drop their futures.
  Runner always awaits owned host shutdown after success, failure or worker drain.
- Detached metadata includes arguments/options/aliases/execution/interactive.
  A serializable catalogue never includes executable callbacks or configuration.
- Interactive lifecycle persists user values, restores app/model bindings on
  `.clear`, and releases the owned host after `.exit`, EOF or stream failure.
  The scripting adapter runs JavaScript in Node.js. Model operations and app
  calls dispatch through directly registered Rust services.
- Registry programmatic execution continues to use a caller-owned existing host;
  it never closes that shared app. Standalone commands expose no implicit host.
