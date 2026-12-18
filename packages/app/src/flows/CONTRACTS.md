# Flows contract review

Reference: FlowDefinition/FlowValue/FlowBlock/FlowsService contracts, compiler,
Flows.ts, FileFlowDefinitionStore and compiler/value/trigger/durable integrationtests.

The current TypeScript compiler supports one connected sequential execution path;
branches, merges, cycles, undeclared ports/config, mismatchedtypes, invalidULIDs
and disconnected executable blocks are rejected. Definitions contain graphlayout
and stable sourceIDs; runtime snapshots retain resolved contracts and revisions,
not executablecode. Value validation rejects undeclaredfields, applies detached
defaults, normalizes missingoptional to null and checks nested JSON budgets.

Runs persist immutable definitions/input, every block input/output/state/event and
replay lineage. Each block boundary executes through the existing durablequeue,
with retries not advancing latersteps. Original vs latest replay is explicit.
Framework boundaries flow.input/output, subflows and triggers have namedports;
external trigger dispatch and genericDB operations never bypass app-owned rules.
Definition file writes are deterministic and revision-checked. Tests belong to
flows/tests with real DB and queue fixtures.
